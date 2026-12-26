package query

import (
	"bytes"
	"fmt"
	"time"

	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
)

// Unpacking to rows (design section 5.5). A collection's row is
// {<timeField>: Date, <metaField>: <meta as stored>, <field>: <value>, ...}
// with fields in field-id order and the meta field left out when the
// collection has none or the row's document had none; a TS.* sample is
// {time: Date, value: double, meta: {__key, <labels>}} (design 3.7). Rows
// come in partition, entity, window, time order, and Row.ID is
// appendRowID's 28 bytes.

// unpacker builds rows; it is not safe for concurrent use.
type unpacker struct {
	timeField, metaField string
	redis                bool
	dict                 tsstore.Dict
	names                map[uint32]string
	w                    builder
}

func newUnpacker(p *tsPlan) *unpacker {
	return &unpacker{timeField: p.tso.TimeField, metaField: p.tso.MetaField, redis: p.redis,
		dict: p.c.Fields(), names: make(map[uint32]string)}
}

func (u *unpacker) name(id uint32) (string, bool) {
	if n, ok := u.names[id]; ok {
		return n, true
	}
	n, ok := u.dict.Name(id)
	if ok {
		u.names[id] = n
	}
	return n, ok
}

// row builds row r of unit t.
func (u *unpacker) row(t *tsUnit, r int) Row {
	b := t.blk
	ts := b.Time[r]
	u.w.b = u.w.b[:0]
	u.w.begin()
	u.w.elem(u.timeField, dateV(ts))
	meta := t.ent.meta
	if !u.redis && u.metaField != "" && meta.Type != 0 {
		u.w.elem(u.metaField, meta)
	}
	for ci := range b.Cols {
		if !b.Cols[ci].Has(r) {
			continue
		}
		if n, ok := u.name(b.Cols[ci].Field); ok {
			u.w.elem(n, b.Value(ci, r))
		}
	}
	if u.redis && meta.Type != 0 {
		u.w.elem(u.metaField, meta)
	}
	seq, row := t.rowSeq(r)
	return Row{Doc: clone(u.w.end()), ID: appendRowID(make([]byte, 0, rowIDLen), t.ent.ver, ts, seq, row)}
}

// rowItem is one produced row and the unit it came from, which a restart
// resumes after.
type rowItem struct {
	row Row
	k   ukey
}

type rowMsg struct {
	items []rowItem
	err   error
}

// rowBatch is how many rows the producer sends at once.
const rowBatch = 256

// tsRowsOp is the source of a time-series row plan. The scan pushes units
// through View.Headers callbacks, so it runs on a producer goroutine that
// hands rows over a channel. Suspend and Close stop it, which closes its
// iterators and releases its snapshot; the next Next starts a new one on
// the run's current reader, after the last row the operator received.
type tsRowsOp struct {
	x      *Exec
	p      *tsPlan
	filter *doc.Matcher

	buf  []rowItem
	pos  int
	last *rowItem // the last row received
	prod *rowProducer
	done bool
}

func newTSRowsOp(x *Exec, p *tsPlan, filter *doc.Matcher) *tsRowsOp {
	return &tsRowsOp{x: x, p: p, filter: filter}
}

type rowProducer struct {
	out  chan rowMsg
	stop chan struct{}
	done chan struct{}
}

func (o *tsRowsOp) Next() (Row, bool, error) {
	for {
		for o.pos < len(o.buf) {
			it := o.buf[o.pos]
			o.pos++
			if err := o.x.countRow(); err != nil {
				return Row{}, false, err
			}
			if o.filter != nil {
				ok, err := o.filter.Match(it.row.Doc)
				if err != nil {
					return Row{}, false, err
				}
				if !ok {
					continue
				}
			}
			return it.row, true, nil
		}
		if o.done {
			return Row{}, false, nil
		}
		if o.prod == nil {
			o.start()
		}
		msg, ok, err := o.recv()
		if err != nil {
			o.stopProducer()
			return Row{}, false, err
		}
		if !ok {
			o.stopProducer()
			o.done = true
			continue
		}
		if msg.err != nil {
			o.stopProducer()
			return Row{}, false, msg.err
		}
		o.buf, o.pos = msg.items, 0
		o.last = &o.buf[len(o.buf)-1]
	}
}

func (o *tsRowsOp) recv() (rowMsg, bool, error) {
	if o.x.deadline.IsZero() {
		m, ok := <-o.prod.out
		return m, ok, nil
	}
	t := time.NewTimer(max(time.Until(o.x.deadline), 0))
	defer t.Stop()
	select {
	case m, ok := <-o.prod.out:
		return m, ok, nil
	case <-t.C:
		return rowMsg{}, false, ErrTimeout
	}
}

// start runs a producer from the start, or after the last row received.
func (o *tsRowsOp) start() {
	pr := &rowProducer{out: make(chan rowMsg, 2), stop: make(chan struct{}), done: make(chan struct{})}
	o.prod = pr
	rp := o.x.readParams()
	rp.stop = pr.stop
	resume := tsMinTime
	var rk *ukey
	var rid []byte
	if o.last != nil {
		k := o.last.k
		rk, rid, resume = &k, clone(o.last.row.ID), k.part
	}
	go pr.run(o.x, rp, o.p, resume, rk, rid)
}

func (pr *rowProducer) run(x *Exec, rp readParams, p *tsPlan, resume int64, rk *ukey, rid []byte) {
	defer close(pr.done)
	defer close(pr.out)
	defer func() {
		if r := recover(); r != nil {
			pr.send(rowMsg{err: fmt.Errorf("query: time-series row scan: %v", r)})
		}
	}()
	rd, err := p.openRead(x, rp, nil, nil, resume)
	if err != nil {
		pr.send(rowMsg{err: err})
		return
	}
	defer rd.close()
	scratch := int64(tscodec.MaxPartRows * 8 * (p.c.Fields().Len() + 2))
	if err := x.mem.Grow("time-series scan", scratch); err != nil {
		x.mem.Shrink(scratch)
		pr.send(rowMsg{err: err})
		return
	}
	defer x.mem.Shrink(scratch)
	sink := &rowSink{pr: pr, rd: rd, up: newUnpacker(p), rk: rk, rid: rid}
	err = newScanner(rd).run(rd.ents, sink)
	if err == nil {
		err = sink.flush()
	}
	if err != nil && err != errStopped {
		pr.send(rowMsg{err: err})
	}
}

// send hands m to the operator; it returns errStopped when the operator
// stopped the producer instead.
func (pr *rowProducer) send(m rowMsg) error {
	select {
	case pr.out <- m:
		return nil
	case <-pr.stop:
		return errStopped
	}
}

// stopProducer stops the producer and waits until it has closed its
// iterators. Rows it had produced and not handed over are dropped; the
// next producer makes them again.
func (o *tsRowsOp) stopProducer() {
	pr := o.prod
	if pr == nil {
		return
	}
	o.prod = nil
	close(pr.stop)
	for range pr.out {
	}
	<-pr.done
}

func (o *tsRowsOp) Suspend() { o.stopProducer() }

func (o *tsRowsOp) Close() {
	o.stopProducer()
	o.done = true
	o.buf, o.pos = nil, 0
}

// rowSink turns units into rows for the producer.
type rowSink struct {
	pr    *rowProducer
	rd    *tsRead
	up    *unpacker
	rk    *ukey // resume after this unit's row rid
	rid   []byte
	items []rowItem
}

func (s *rowSink) skip(k ukey) bool { return s.rk != nil && k.cmp(*s.rk) < 0 }

func (s *rowSink) prune(h *tscodec.Header) bool { return s.rd.prune(h) }

func (s *rowSink) fromHeader(*tsEnt, *tscodec.Header) bool { return false }

func (s *rowSink) header(*tsUnit) error { return nil }

func (s *rowSink) block(u *tsUnit) error {
	resuming := s.rk != nil && u.k == *s.rk
	for r := range u.blk.N {
		row := s.up.row(u, r)
		if resuming && bytes.Compare(row.ID, s.rid) <= 0 {
			continue
		}
		s.items = append(s.items, rowItem{row: row, k: u.k})
		if len(s.items) >= rowBatch {
			if err := s.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *rowSink) flush() error {
	if len(s.items) == 0 {
		return nil
	}
	items := s.items
	s.items = nil
	return s.pr.send(rowMsg{items: items})
}
