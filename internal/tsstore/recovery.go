package tsstore

import (
	"encoding/binary"
	"math"
	"slices"
	"time"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// Crash recovery (design 4.6), run by Open before the server listens:
//
//  1. delete the ts keys of every coll_id the catalog does not have;
//  2. bump each collection's epoch and persist it;
//  3. find the head windows and count their rows per epoch;
//  4. rebuild the watermark from the newest head rows and headers;
//  5. seal every sealable window synchronously;
//  6. scan the remaining open windows to rebuild tails, last samples,
//     unsealed counts and the window table.
//
// A read-only store runs only the reads of steps 3, 4 and 6. It builds
// tails as a read-write store does (ts-performance-phase2.md 4.5 step 2).

// removeOrphans is step 1: one skip-scan over ts (seek a coll_id, read
// one key, seek coll_id + 1).
func (s *Store) removeOrphans() error {
	var orphans []uint32
	it := s.st.Iter(store.CFTS, nil, nil, store.IterOpts{})
	for it.SeekToFirst(); it.Valid(); {
		k := it.Key()
		if len(k) < 4 {
			it.Next()
			continue
		}
		id := binary.BigEndian.Uint32(k)
		if coll, ok := s.cat.ByID(id); !ok || coll.TimeSeries() == nil {
			orphans = append(orphans, id)
		}
		if id == math.MaxUint32 {
			break
		}
		it.Seek(binary.BigEndian.AppendUint32(nil, id+1))
	}
	err := it.Err()
	it.Close()
	if err != nil {
		return err
	}
	for _, id := range orphans {
		if err := s.deleteBounds(nil, id, false); err != nil {
			return err
		}
	}
	return nil
}

// recover runs steps 2 to 6 for one collection.
func (s *Store) recover(c *Collection) error {
	if !s.readOnly {
		e := c.epoch.Load() + 1
		txn := s.st.Begin()
		txn.Put(store.CFTS, layout.TSEpochKey(c.id), binary.BigEndian.AppendUint32(nil, e))
		if err := txn.Commit(); err != nil {
			return err
		}
		c.epoch.Store(e)
	}
	maxSeq, err := s.countHead(c)
	if err != nil {
		return err
	}
	if g := s.st.VersionGen(); maxSeq >= g.Last() {
		g.Next(time.UnixMicro(int64(maxSeq>>layout.VersionCounterBits) + 1))
	}
	if err := s.headerWatermark(c); err != nil {
		return err
	}
	if !s.readOnly {
		hook("recovery", c)
		c.maint.Lock()
		_, err := s.sealPassLocked(c, false)
		c.maint.Unlock()
		if err != nil {
			return err
		}
	}
	return s.rebuild(c)
}

// countHead is step 3 and the head half of step 4: one keys-only pass
// over the head that fills the window table (rows per epoch, entities)
// and raises the watermark. It returns the highest cmdseq it saw.
func (s *Store) countHead(c *Collection) (uint64, error) {
	lo, hi := layout.TSHeadBounds(c.id)
	it := s.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	nowMS := s.now().UnixMilli()
	var maxSeq uint64
	c.wmu.Lock()
	defer c.wmu.Unlock()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, w, gen, ts, ent, seq, _, ok := layout.SplitTSHeadKey(it.Key())
		if !ok {
			continue
		}
		ws := c.winLocked(w)
		ws.gens[gen]++
		ws.lastWrite = nowMS
		ws.mayParts = true // parts may exist from an earlier pass
		if e := c.byVersion[ent]; e != nil {
			ws.ents[e] = struct{}{}
		}
		if val := it.Value(); len(val) > 0 {
			switch tscodec.RowKind(val[0]) {
			case tscodec.RowSample:
				c.raiseWatermark(ts)
			case tscodec.RowDelete:
				c.noteMarkerLocked(w)
			}
		}
		maxSeq = max(maxSeq, seq)
	}
	return maxSeq, it.Err()
}

// headerWatermark is the chunk half of step 4: the newest partition's
// headers raise the watermark.
func (s *Store) headerWatermark(c *Collection) error {
	lo := binary.BigEndian.AppendUint32(nil, c.id)
	lo = append(lo, layout.TSChunk)
	hi := append(binary.BigEndian.AppendUint32(nil, c.id), layout.TSChunk+1)
	it := s.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	it.SeekToLast()
	var newest int64
	have := false
	if it.Valid() {
		if _, p, _, _, _, _, ok := layout.SplitTSChunkKey(it.Key()); ok {
			newest, have = p, true
		}
	}
	err := it.Err()
	it.Close()
	if err != nil || !have {
		return err
	}
	hlo, hhi := layout.TSHeaderBounds(c.id, newest)
	hit := s.st.Iter(store.CFTS, hlo, hhi, store.IterOpts{})
	defer hit.Close()
	var h tscodec.Header
	for hit.SeekToFirst(); hit.Valid(); hit.Next() {
		if err := tscodec.ParseHeader(hit.Value(), &h); err != nil {
			return err
		}
		c.raiseWatermark(h.MaxTime)
	}
	return hit.Err()
}

// rebuild is step 6: every window still holding head rows is read once
// through the seal's head stream (seal_stream.go), and as its rows pass
// each entity gets its tail, its unsealed count and its last sample. A
// read-only store does the same: nothing commits there, so the tails it
// builds stay valid. Tails grow within ts-cache-mb; the cache evicts
// while the scan runs, and an evicted entity stays "tail incomplete"
// until its windows are sealed. An entity with no head row left takes
// its last sample from its sealed statistics, which the recovery seal
// may have moved back (a marker deleted the newest samples).
func (s *Store) rebuild(c *Collection) error {
	if c.redis {
		for _, e := range c.entities() {
			e.mu.Lock()
			e.hasLast, e.lastTS, e.lastVal = e.sealed.rows > 0, e.sealed.last, e.sealed.lastVal
			e.mu.Unlock()
		}
	}
	wins := c.headWindows()
	if len(wins) == 0 {
		return nil
	}
	newest := make(map[*Entity]int64)   // newest window with head rows
	lasts := make(map[*Entity]*lastRow) // last merged sample of that window
	for _, w := range wins {
		if err := s.rebuildWindow(c, w, newest, lasts); err != nil {
			return err
		}
	}
	for e, w := range newest {
		if err := s.recoverLast(c, e, w, lasts[e]); err != nil {
			return err
		}
	}
	s.cache.evictIfOver()
	return nil
}

// lastRow is the newest sample of an entity's window: its time and its
// value field (NaN when the row has none as a double).
type lastRow struct {
	ts  int64
	val float64
}

// rbEnt is what the rebuild of one window holds of one entity. An entity
// with parts in the window keeps the rows its parts did not absorb and is
// merged with them at the end of the window, as before the stream. Any
// other entity is merged as its rows pass, and its tail takes the samples
// the merge keeps, in time order: with no part in the window, a marker it
// has applied has nothing left to hide, so the tail needs neither the
// marker nor the rows' commit order.
type rbEnt struct {
	rb   *rebuilder
	e    *Entity
	skip bool // no entity: the sealer drops its rows

	buffered bool
	hdrs     []mpart // buffered: the window's part headers
	maxAbs   int64
	live     []urow

	m       entMerge
	n       int64 // samples the merge kept
	hasRow  bool
	lastTS  int64
	lastVal float64

	any    bool // a row the parts did not absorb was read
	minTS  int64
	maxGen uint32
}

// rebuilder is the rebuild of one window: the tail bytes it added since
// it last told the cache.
type rebuilder struct {
	s     *Store
	w     int64
	grown int
}

// rebuildTailBatch is how many tail bytes the rebuild adds before it
// reports them to the cache, which then evicts if it is over budget.
const rebuildTailBatch = 64 << 10

func (rb *rebuilder) report() {
	if rb.grown != 0 {
		rb.s.cache.grew(rb.grown)
		rb.grown = 0
	}
}

// emit takes one sample the merge of a streaming entity kept: it counts
// it, remembers it as the newest, and appends it to the tail, unless the
// cache evicted the tail of the window (appendSampleLocked then adds
// nothing).
func (re *rbEnt) emit(ts int64, gen uint32, vals []tscodec.FieldValue) error {
	re.n++
	re.hasRow, re.lastTS, re.lastVal = true, ts, valueOf(vals)
	rb, e := re.rb, re.e
	e.mu.Lock()
	rb.grown += e.appendSampleLocked(rb.w, gen, ts, vals, rb.s.partCap)
	e.mu.Unlock()
	return nil
}

// valueOf returns the value field of a row as a double, or NaN.
func valueOf(vals []tscodec.FieldValue) float64 {
	for _, fv := range vals {
		if fv.Field == valueField {
			if f, ok := fv.V.DoubleOK(); ok {
				return f
			}
		}
	}
	return math.NaN()
}

// rebuildWindow is step 6 for window w.
func (s *Store) rebuildWindow(c *Collection, w int64, newest map[*Entity]int64, lasts map[*Entity]*lastRow) error {
	hs := s.openHeadStream(c, w, math.MaxUint32)
	defer hs.close()
	rb := &rebuilder{s: s, w: w}
	ents := make(map[uint64]*rbEnt)
	for ; hs.valid(); hs.advance() {
		_, _, g, ts, ver, seq, row, _ := layout.SplitTSHeadKey(hs.key())
		val := hs.value()
		if len(val) == 0 {
			continue
		}
		re := ents[ver]
		if re == nil {
			var err error
			if re, err = s.rebuildEntity(c, w, ver); err != nil {
				return err
			}
			re.rb = rb
			ents[ver] = re
		}
		if re.skip || re.buffered && int64(g) <= re.maxAbs {
			continue
		}
		re.any = true
		re.maxGen = max(re.maxGen, g)
		if re.buffered {
			u, err := parseURow(val, g, ts, seq, row)
			if err != nil {
				return err
			}
			if u.kind == tscodec.RowSample {
				re.minTS = min(re.minTS, ts)
			}
			re.live = append(re.live, u)
			continue
		}
		ord := rowOrd{seq: seq, row: row}
		if err := re.m.at(ts, re); err != nil {
			return err
		}
		switch tscodec.RowKind(val[0]) {
		case tscodec.RowSample:
			re.minTS = min(re.minTS, ts)
			if !re.m.hidden(ord) {
				vals, fast, err := re.m.parse(val, c.redis)
				if err != nil {
					return err
				}
				re.m.keep(vals, fast, c.redis, g)
			}
		case tscodec.RowDelete:
			to, err := markerTo(val)
			if err != nil {
				return err
			}
			re.m.mark(to, ord)
		default:
			return corrupt("head row of kind %d", val[0])
		}
		if rb.grown >= rebuildTailBatch {
			rb.report()
		}
	}
	rb.report()
	if hs.err != nil {
		return hs.err
	}
	vers := make([]uint64, 0, len(ents))
	for v := range ents {
		vers = append(vers, v)
	}
	slices.Sort(vers)
	for _, ver := range vers {
		re := ents[ver]
		delete(ents, ver)
		if re.skip {
			continue
		}
		if err := s.finishRebuild(c, w, ver, re, newest, lasts); err != nil {
			return err
		}
		if rb.grown >= rebuildTailBatch {
			rb.report()
		}
	}
	rb.report()
	s.cache.evictIfOver()
	return nil
}

// rebuildEntity resolves entity ver the first time the rebuild of window
// w meets one of its rows, and reads the headers of its parts there when
// its sealed statistics overlap the window.
func (s *Store) rebuildEntity(c *Collection, w int64, ver uint64) (*rbEnt, error) {
	re := &rbEnt{maxAbs: -1, minTS: math.MaxInt64}
	e := c.entity(ver)
	if e == nil {
		re.skip = true // a key swept or never recorded: the sealer drops its rows
		return re, nil
	}
	re.e = e
	e.mu.Lock()
	sealed := e.sealed
	e.mu.Unlock()
	if sealed.rows > 0 && sealed.first < w+c.spanMS && sealed.last >= w {
		hdrs, err := c.partHeaders(s.st, store.IterOpts{}, ver, w, nil)
		if err != nil {
			return nil, err
		}
		if len(hdrs) > 0 {
			re.buffered, re.hdrs, re.maxAbs = true, hdrs, maxAbsorbed(hdrs)
		}
	}
	return re, nil
}

// finishRebuild records what the rebuild of window w found for one
// entity: its unsealed count and window table entry, the tail of a
// buffered entity, and the newest sample of the window.
func (s *Store) finishRebuild(c *Collection, w int64, ver uint64, re *rbEnt, newest map[*Entity]int64, lasts map[*Entity]*lastRow) error {
	e := re.e
	c.wmu.Lock()
	c.winLocked(w).ents[e] = struct{}{}
	c.wmu.Unlock()
	newest[e] = w
	if !re.buffered {
		if err := re.m.flush(re); err != nil {
			return err
		}
		if re.any {
			e.mu.Lock()
			ew := &entWin{minTS: re.minTS}
			ew.add(re.maxGen, re.n)
			e.wins[w] = ew
			e.mu.Unlock()
		}
		lasts[e] = nil
		if re.hasRow {
			lasts[e] = &lastRow{ts: re.lastTS, val: re.lastVal}
		}
		return nil
	}
	if len(re.live) == 0 {
		// Every row is in the parts: the newest part's header holds the
		// window's newest sample.
		h := &re.hdrs[len(re.hdrs)-1].hdr
		val := math.NaN()
		if ch, ok := h.Col(valueField); ok && ch.Kind == tscodec.KindDouble {
			val = ch.Stats.FLast
		}
		lasts[e] = &lastRow{ts: h.MaxTime, val: val}
		return nil
	}
	parts, err := c.readParts(s.st, store.IterOpts{}, ver, w, nil, nil)
	if err != nil {
		return err
	}
	sortBySeq(re.live)
	live := liveRows(re.live, maxAbsorbed(parts))
	m := mergeWindow(parts, live, c.redis)
	var partRows int64
	for i := range parts {
		partRows += int64(parts[i].hdr.Rows)
	}
	e.mu.Lock()
	if len(live) > 0 {
		ew := &entWin{minTS: re.minTS}
		ew.add(re.maxGen, int64(len(m))-partRows)
		e.wins[w] = ew
		for _, r := range live {
			if r.kind == tscodec.RowSample {
				re.rb.grown += e.appendSampleLocked(w, r.gen, r.ts, r.vals, s.partCap)
			} else {
				re.rb.grown += e.appendMarkerLocked(w, r.gen, r.ts, r.to)
			}
		}
	}
	e.mu.Unlock()
	lasts[e] = nil
	if len(m) > 0 {
		last := m[len(m)-1]
		lasts[e] = &lastRow{ts: last.ts, val: valueOf(last.vals)}
	}
	return nil
}

// recoverLast sets e's last sample: the newest sealed sample when its
// window is newer than every window with head rows, else the newest
// sample of the newest such window merged with its parts, else (that
// window lost every row to markers) a read of the whole series through
// the head.
func (s *Store) recoverLast(c *Collection, e *Entity, w int64, last *lastRow) error {
	e.mu.Lock()
	sealed := e.sealed
	e.mu.Unlock()
	switch {
	case sealed.rows > 0 && c.Window(sealed.last) > w:
		e.mu.Lock()
		e.hasLast, e.lastTS, e.lastVal = true, sealed.last, sealed.lastVal
		e.mu.Unlock()
		return nil
	case last != nil:
		e.mu.Lock()
		e.hasLast, e.lastTS, e.lastVal = true, last.ts, last.val
		e.mu.Unlock()
		return nil
	}
	v := &View{c: c, r: s.st, mode: viewReader, forceHead: true, asOfMS: s.now().UnixMilli()}
	var hasLast bool
	var ts int64
	var val float64
	err := v.series(e, minTime, maxTime, true, []uint32{valueField}, nil, false, func(_ *tscodec.Header, b *tscodec.Block) error {
		if hasLast || b.N == 0 {
			return nil
		}
		i := b.N - 1
		hasLast, ts = true, b.Time[i]
		if len(b.Cols) > 0 && b.Cols[0].Has(i) {
			val = columnFloat(&b.Cols[0], i)
		}
		return nil
	})
	if err != nil {
		return err
	}
	e.mu.Lock()
	e.hasLast, e.lastTS, e.lastVal = hasLast, ts, val
	e.mu.Unlock()
	return nil
}
