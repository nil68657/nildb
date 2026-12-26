package tsstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// CommitHooks is implemented by *command.TxnState.
type CommitHooks interface{ AfterCommit(fn func()) }

// TxnValues is implemented by *command.TxnState.
type TxnValues interface {
	Value(key any) any
	SetValue(key, v any)
}

// WriteCtx binds one command's writes. Pass the same *WriteCtx to every
// tsstore call of one command: it numbers the command's rows and
// collects the cache changes that its Hooks run after the commit. Without
// Hooks the changes apply when each call returns, as if the commit had
// already happened; only tests do that.
//
// The caller holds the locks of design 4.3: LockColl of the collection
// (shared, or exclusive for DOC.DELETE), then the LockDoc stripes of
// LockKeys for DOC.INSERT, or LockRedis of each TS.* key.
type WriteCtx struct {
	Txn    store.Txn    // Ctx.Txn
	Reader store.Reader // Ctx.Reader(): the indexed batch inside EXEC
	Hooks  CommitHooks  // Ctx.State
	Now    time.Time
	Seq    uint64    // store.VersionGen().Next(Now), once per command
	State  TxnValues // Ctx.State: the per-transaction overlay of last samples

	rows uint32
	pend *pendingWrites
}

// seqKey keys a command's row counter in its TxnValues, so two WriteCtx
// values of one command never reuse a row number.
type seqKey struct{ seq uint64 }

type seqRows struct{ next uint32 }

func (w *WriteCtx) nextRow() uint32 {
	if w.State != nil {
		k := seqKey{w.Seq}
		sr, _ := w.State.Value(k).(*seqRows)
		if sr == nil {
			sr = &seqRows{next: w.rows}
			w.State.SetValue(k, sr)
		}
		r := sr.next
		sr.next++
		return r
	}
	r := w.rows
	w.rows++
	return r
}

func (w *WriteCtx) reader(s *Store) store.Reader {
	if w.Reader != nil {
		return w.Reader
	}
	return s.st
}

// pendingWrites are the cache changes of one WriteCtx, applied in order
// after the commit.
type pendingWrites struct {
	s   *Store
	ops []pendOp
}

type pendOp struct {
	row *pendRow
	fn  func()
}

// pendRow is one head row a command wrote: its tail append, window table
// entry, counters and last-sample change.
type pendRow struct {
	c      *Collection
	e      *Entity
	w      int64
	gen    uint32
	ts     int64
	kind   tscodec.RowKind
	to     int64
	vals   []tscodec.FieldValue
	net    int64
	last   lastMode
	lastV  float64
	newTS  int64 // lastSet: the new last sample
	hasNew bool
	valLen int // head-row value bytes, for BytesWrittenSince
	bytes  int // tail growth, set when applied
}

// headKeyLen is the size of a head key (design 3.2).
const headKeyLen = 45

type lastMode uint8

const (
	lastNone    lastMode = iota
	lastAdvance          // the row may be the newest sample
	lastSet              // a delete moved the last sample to (newTS, lastV)
)

func (w *WriteCtx) pending(s *Store) *pendingWrites {
	if w.pend == nil {
		w.pend = &pendingWrites{s: s}
		if w.Hooks != nil {
			p := w.pend
			w.Hooks.AfterCommit(func() { p.apply() })
		}
	}
	return w.pend
}

func (w *WriteCtx) addRow(s *Store, r *pendRow) {
	p := w.pending(s)
	p.ops = append(p.ops, pendOp{row: r})
}

func (w *WriteCtx) addFn(s *Store, fn func()) {
	p := w.pending(s)
	p.ops = append(p.ops, pendOp{fn: fn})
}

// flushNoHooks applies the pending changes at once when the caller gave
// no Hooks.
func (w *WriteCtx) flushNoHooks() {
	if w.Hooks == nil && w.pend != nil {
		p := w.pend
		w.pend = nil
		p.apply()
	}
}

func (p *pendingWrites) apply() {
	ops := p.ops
	p.ops = nil
	var c *Collection
	unlock := func() {
		if c != nil {
			c.wmu.Unlock()
			c = nil
		}
	}
	for _, op := range ops {
		if op.fn != nil {
			unlock()
			op.fn()
			continue
		}
		r := op.row
		if r.c != c {
			unlock()
			c = r.c
			c.wmu.Lock()
		}
		p.s.applyRowLocked(r)
	}
	unlock()
	var grow int
	for _, op := range ops {
		if op.row != nil {
			grow += op.row.bytes
		}
	}
	p.s.cache.grew(grow)
}

// applyRowLocked records one committed head row. The caller holds
// r.c.wmu.
func (s *Store) applyRowLocked(r *pendRow) {
	c, e := r.c, r.e
	nowMS := s.now().UnixMilli()
	ws := c.winLocked(r.w)
	ws.gens[r.gen]++
	ws.lastWrite = nowMS
	ws.ents[e] = struct{}{}
	if ws.sealed && r.kind == tscodec.RowSample {
		s.stats.lateRows.Add(1)
	}
	e.mu.Lock()
	ew := e.wins[r.w]
	if ew == nil {
		ew = &entWin{minTS: math.MaxInt64}
		e.wins[r.w] = ew
	}
	ew.add(r.gen, r.net)
	grow := 0
	if r.kind == tscodec.RowSample {
		ew.minTS = min(ew.minTS, r.ts)
		grow = e.appendSampleLocked(r.w, r.gen, r.ts, r.vals, s.partCap)
	} else {
		grow = e.appendMarkerLocked(r.w, r.gen, r.ts, r.to)
	}
	switch r.last {
	case lastAdvance:
		switch {
		case !e.hasLast || r.ts > e.lastTS:
			e.hasLast, e.lastTS, e.lastVal = true, r.ts, r.lastV
		case r.ts == e.lastTS:
			e.lastVal = r.lastV
		}
	case lastSet:
		e.hasLast, e.lastTS, e.lastVal = r.hasNew, r.newTS, r.lastV
	}
	e.mu.Unlock()
	e.ref.Store(true)
	if r.kind == tscodec.RowSample {
		c.raiseWatermark(r.ts)
	}
	r.bytes = grow
	s.written.add(nowMS, int64(headKeyLen+r.valLen))
}

// putHead writes one head row of e and queues its after-commit change.
func (c *Collection) putHead(w *WriteCtx, e *Entity, ts int64, val []byte, pr *pendRow) {
	gen := c.epoch.Load()
	win := c.Window(ts)
	if pr.kind == tscodec.RowDelete {
		c.noteMarker(win) // before the commit, so no reader sees the marker first
	}
	key := layout.TSHeadKey(nil, c.id, win, gen, ts, e.Version, w.Seq, w.nextRow())
	w.Txn.Put(store.CFTS, key, val)
	pr.c, pr.e, pr.w, pr.gen, pr.ts, pr.valLen = c, e, win, gen, ts, len(val)
	w.addRow(c.s, pr)
}

// Overlay of one transaction: what its earlier commands wrote to TS.*
// entities, so later slots of the same TS.MADD or EXEC see it before the
// commit (design 4.2 step 7).

type ovKey struct{ coll uint32 }

type overlay struct{ ents map[uint64]*ovEnt }

type ovEnt struct {
	known    bool // last below is this transaction's view
	hasLast  bool
	lastTS   int64
	lastVal  float64
	samples  map[int64]float64 // value this transaction left at each timestamp
	deleted  [][2]int64
	attrs    *Attrs
	floor    int64
	hasAttrs bool
}

func (c *Collection) overlay(w *WriteCtx) *overlay {
	if w.State == nil {
		return nil
	}
	k := ovKey{c.id}
	ov, _ := w.State.Value(k).(*overlay)
	if ov == nil {
		ov = &overlay{ents: make(map[uint64]*ovEnt)}
		w.State.SetValue(k, ov)
	}
	return ov
}

func (ov *overlay) ent(ver uint64) *ovEnt {
	if ov == nil {
		return nil
	}
	oe := ov.ents[ver]
	if oe == nil {
		oe = &ovEnt{samples: make(map[int64]float64)}
		ov.ents[ver] = oe
	}
	return oe
}

func (ov *overlay) peek(ver uint64) *ovEnt {
	if ov == nil {
		return nil
	}
	return ov.ents[ver]
}

// InsertError is one document DOC.INSERT refused.
type InsertError struct {
	Index int
	Code  int
	Msg   string
}

// maxMeasurement is MongoDB's limit on one measurement (L5 M21).
const maxMeasurement = 4194304

// LockKeys returns the LockDoc stripes that serialise entity creation for
// the documents' meta values; the KeysFunc adds them to the collection
// lock.
func (c *Collection) LockKeys(docs []bson.Raw) []store.LockKey {
	seen := make(map[uint64]bool)
	var out []store.LockKey
	for _, d := range docs {
		var meta bson.RawValue
		if c.Opts.MetaField != "" {
			if v, err := d.LookupErr(c.Opts.MetaField); err == nil {
				meta = v
			}
		}
		h := metaHash(nil)
		if meta.Type != 0 {
			if cv, err := canonValue(meta); err == nil {
				h = metaHash(canonBytes(cv))
			}
		}
		if seen[h] {
			continue
		}
		seen[h] = true
		out = append(out, store.LockKey{Kind: store.LockDoc, NS: c.id, Key: binary.BigEndian.AppendUint64(nil, h)})
	}
	return out
}

// Insert writes documents into a time-series collection (design 4.1). n
// counts the documents taken, including those older than the TTL, which
// are counted and not written. With ordered set the first refused
// document stops the insert. A document with a top-level name that folds
// to an alias of the collection is refused with W1 (server-aliases.md 7),
// older than the TTL or not; Insert reads the alias set once, and the
// caller's shared collection lock keeps DOC.ALIAS ADD out until the
// commit.
func (c *Collection) Insert(w *WriteCtx, docs []bson.Raw, ordered bool) (n int, errs []InsertError) {
	defer w.flushNoHooks()
	if c.redis {
		for i := range docs {
			errs = append(errs, InsertError{Index: i, Code: 2, Msg: c.Coll.NS + " holds the TS.* keys of a database; use TS.* commands"})
			if ordered {
				break
			}
		}
		return 0, errs
	}
	if c.isDropped() {
		return 0, []InsertError{{Index: 0, Code: catalog.ErrCollectionDropped.Code, Msg: catalog.ErrCollectionDropped.Msg}}
	}
	ins := &inserter{c: c, w: w, aliases: c.Coll.Aliases(), local: make(map[string]*Entity), mrec: make(map[uint64][]byte)}
	for i, d := range docs {
		if err := ins.insert(d); err != nil {
			errs = append(errs, InsertError{Index: i, Code: err.code, Msg: err.msg})
			if ordered {
				break
			}
			continue
		}
		n++
	}
	return n, errs
}

type insertErr struct {
	code int
	msg  string
}

type inserter struct {
	c       *Collection
	w       *WriteCtx
	aliases *catalog.Aliases   // read once per Insert; nil when the collection has none
	local   map[string]*Entity // entities this call created, by canonical meta
	mrec    map[uint64][]byte  // M values this call wrote
}

// aliasRefusal is the W1 refusal of document d, or nil. The insert loop
// calls it only after Lookup matched a top-level name; CheckDoc then finds
// the same name, since the loop has checked every earlier one, and builds
// the catalog's text.
func (ins *inserter) aliasRefusal(d bson.Raw) *insertErr {
	err := ins.aliases.CheckDoc(ins.c.Coll.NS, d)
	if err == nil {
		return nil
	}
	var de *doc.Error
	if errors.As(err, &de) {
		return &insertErr{de.Code, de.Msg}
	}
	return &insertErr{2, err.Error()}
}

func (ins *inserter) insert(d bson.Raw) *insertErr {
	c, w := ins.c, ins.w
	if len(d) > maxMeasurement {
		return &insertErr{2, fmt.Sprintf("measurement is %d bytes, more than %d", len(d), maxMeasurement)}
	}
	elems, err := bsoncore.Document(d).Elements()
	if err != nil {
		return &insertErr{2, "malformed BSON document"}
	}
	var ts int64
	haveTime := false
	var meta bson.RawValue
	seen := make(map[string]bool, len(elems))
	type fv struct {
		name string
		v    bson.RawValue
	}
	fields := make([]fv, 0, len(elems))
	for _, el := range elems {
		name := el.Key()
		if strings.HasPrefix(name, "$") {
			return &insertErr{2, "Document can't have $ prefixed field names: " + name}
		}
		if strings.IndexByte(name, '.') >= 0 {
			return &insertErr{57, fmt.Sprintf("The dotted field '%s' in '%s' is not valid for storage.", name, name)}
		}
		if seen[name] {
			return &insertErr{2, fmt.Sprintf("duplicate field name '%s'", name)}
		}
		seen[name] = true
		if ins.aliases != nil {
			if _, ok := ins.aliases.Lookup(name); ok {
				if ierr := ins.aliasRefusal(d); ierr != nil {
					return ierr
				}
			}
		}
		v := bson.RawValue{Type: bson.Type(el.Value().Type), Value: el.Value().Data}
		switch name {
		case c.Opts.TimeField:
			if v.Type != bson.TypeDateTime || len(v.Value) != 8 {
				return &insertErr{2, "'" + c.Opts.TimeField + "' must be present and contain a valid BSON UTC datetime value"}
			}
			ts = int64(binary.LittleEndian.Uint64(v.Value))
			haveTime = true
			continue
		case c.Opts.MetaField:
			if c.Opts.MetaField != "" {
				if v.Type == bson.TypeArray {
					return &insertErr{2, "'" + c.Opts.MetaField + "' cannot be an array"}
				}
				meta = v
				continue
			}
		}
		fields = append(fields, fv{name, v})
	}
	if !haveTime || ts < minTime || ts > maxTime {
		return &insertErr{2, "'" + c.Opts.TimeField + "' must be present and contain a valid BSON UTC datetime value"}
	}
	if c.ttlMS > 0 && ts < w.Now.UnixMilli()-c.ttlMS {
		return nil // design 4.1 step 1: counted, not written
	}
	e, ierr := ins.entity(meta)
	if ierr != nil {
		return ierr
	}
	vals := make([]tscodec.FieldValue, 0, len(fields))
	for _, f := range fields {
		id, need, err := c.dict.lookupOrAdd(f.name)
		if err != nil {
			return &insertErr{2, err.Error()}
		}
		if need {
			w.Txn.Put(store.CFTS, layout.TSFieldKey(nil, c.id, id), []byte(f.name))
			w.addFn(c.s, func() { c.dict.markDurable(id) })
		}
		vals = append(vals, tscodec.FieldValue{Field: id, V: bson.RawValue{Type: f.v.Type, Value: slices.Clone(f.v.Value)}})
	}
	slices.SortFunc(vals, func(a, b tscodec.FieldValue) int { return cmpU64(uint64(a.Field), uint64(b.Field)) })
	c.putHead(w, e, ts, tscodec.AppendHeadRow(nil, vals), &pendRow{kind: tscodec.RowSample, vals: vals, net: 1, last: lastNone})
	return nil
}

// entity finds or creates the entity of a meta value (design 4.1 step 2).
func (ins *inserter) entity(meta bson.RawValue) (*Entity, *insertErr) {
	c, w := ins.c, ins.w
	rk := rawKey(meta)
	c.emu.RLock()
	e := c.byRaw[rk]
	c.emu.RUnlock()
	if e != nil {
		c.s.cache.hits.Add(1)
		e.ref.Store(true)
		return e, nil
	}
	c.s.cache.misses.Add(1)
	var cv bson.RawValue
	if meta.Type != 0 {
		var err error
		if cv, err = canonValue(meta); err != nil {
			return nil, &insertErr{2, err.Error()}
		}
	}
	canon := canonBytes(cv)
	h := metaHash(canon)
	c.emu.RLock()
	for _, x := range c.byHash[h] {
		if bytes.Equal(x.canon, canon) {
			e = x
			break
		}
	}
	pend := c.byCanonP[string(canon)]
	c.emu.RUnlock()
	if e != nil {
		c.emu.Lock()
		c.byRaw[rk] = e
		c.emu.Unlock()
		return e, nil
	}
	if e = ins.local[string(canon)]; e != nil {
		return e, nil
	}
	if pend != nil {
		return pend, nil
	}
	r := w.reader(c.s)
	mkey := layout.TSMetaKey(nil, c.id, h)
	mval, have := ins.mrec[h]
	if !have {
		v, ok, err := r.Get(store.CFTS, mkey)
		if err != nil {
			return nil, &insertErr{2, err.Error()}
		}
		if ok {
			mval = v
		}
	}
	if ver, ok, err := findMetaEntry(mval, canon); err != nil {
		return nil, &insertErr{2, err.Error()}
	} else if ok {
		x, err := c.entityAt(r, ver)
		if err != nil {
			return nil, &insertErr{2, err.Error()}
		}
		if x != nil {
			return x, nil
		}
	}
	ver := c.s.st.VersionGen().Next(w.Now)
	e = newEntity(c, ver, w.Now.UnixMilli())
	e.Meta, e.canon = cv, canon
	w.Txn.Put(store.CFTS, layout.TSEntityKey(nil, c.id, ver), encodeCollEntity(cv, e.Created))
	mval = appendMetaEntry(slices.Clone(mval), ver, canon)
	w.Txn.Put(store.CFTS, mkey, mval)
	ins.mrec[h] = mval
	ins.local[string(canon)] = e
	c.addPending(e, w.Now)
	w.addFn(c.s, func() { c.commitEntity(e, rk) })
	return e, nil
}

// addPending records an entity whose creating batch has not committed.
func (c *Collection) addPending(e *Entity, now time.Time) {
	c.emu.Lock()
	c.pending[e.Version] = &pendingEnt{e: e, added: now}
	if !c.redis {
		c.byCanonP[string(e.canon)] = e
	}
	c.emu.Unlock()
}

// commitEntity moves a created entity from pending into the cache once
// its batch committed.
func (c *Collection) commitEntity(e *Entity, rk string) {
	c.emu.Lock()
	delete(c.pending, e.Version)
	if !c.redis {
		if c.byCanonP[string(e.canon)] == e {
			delete(c.byCanonP, string(e.canon))
		}
	}
	cur := c.installLocked(e)
	if !c.redis {
		c.byRaw[rk] = cur
	}
	c.emu.Unlock()
}
