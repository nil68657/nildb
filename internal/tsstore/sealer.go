package tsstore

import (
	"cmp"
	"encoding/binary"
	"errors"
	"slices"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// The sealer (design 4.6). One goroutine per store wakes every
// ts-seal-interval and runs a pass over every collection that has a
// sealable window. A pass over collection C:
//
//  1. under LockColl(C, exclusive) bumps C's epoch from E to E+1 and
//     persists it, so no writer can still add a head row of epoch <= E;
//  2. per sealable window streams its head rows of epochs 0..E
//     (seal_stream.go), in entity-range sub-passes when the window would
//     not fit ts-seal-mem-mb;
//  3. merges each entity's rows with the parts the window already has;
//  4. writes the parts with absorbed gen E and the T records, in batches
//     each committed under LockColl(C, shared) after checking that C was
//     not dropped;
//  5. deletes the window's head rows of epochs 0..E with one range delete
//     (sub-ranges on pgheap);
//  6. drops the sealed rows from the tails and the window table.
//
// A crash anywhere repeats safely: parts carry the highest epoch they
// absorbed, and every merge drops head rows at or below it. Close stops a
// pass (errAbandoned) between windows, between sub-passes, every
// stopEvery head rows it reads, between entities and before each batch
// commit, which leaves the state a crash would leave
// (ts-performance-phase2.md 4.7 step 3). A window whose parts all
// committed still gets its head range delete, one commit on every engine
// but pgheap, so the next Open does not read that head again.

// errStop ends a maintenance pass because the collection was dropped.
var errStop = errors.New("tsstore: collection dropped during maintenance")

// SealStats report one NIL.TSADMIN SEAL.
type SealStats struct {
	Windows, Entities, Chunks, Parts int
	Rows                             int64
	Elapsed                          time.Duration
}

func (a *SealStats) add(b SealStats) {
	a.Windows += b.Windows
	a.Entities += b.Entities
	a.Chunks += b.Chunks
	a.Parts += b.Parts
	a.Rows += b.Rows
}

func (s *Store) runSealer() {
	defer s.wg.Done()
	for {
		t := time.NewTimer(s.knobs().TSSealInterval)
		select {
		case <-s.stop:
			t.Stop()
			return
		case <-t.C:
		}
		_, _ = s.Seal(nil, false)
	}
}

// Seal runs a seal pass over coll (nil: every collection). includeOpen
// seals every window with head rows, the open ones included.
func (s *Store) Seal(coll *catalog.Collection, includeOpen bool) (SealStats, error) {
	start := time.Now()
	if s.readOnly {
		return SealStats{}, ErrReadOnlyCall
	}
	colls, err := s.target(coll)
	if err != nil {
		return SealStats{}, err
	}
	var total SealStats
	for _, c := range colls {
		c.maint.Lock()
		st, err := s.sealPassLocked(c, includeOpen)
		c.maint.Unlock()
		total.add(st)
		if err != nil && !errors.Is(err, errStop) {
			total.Elapsed = time.Since(start)
			return total, err
		}
	}
	total.Elapsed = time.Since(start)
	return total, nil
}

// target returns the runtime collection of coll, or every loaded one.
func (s *Store) target(coll *catalog.Collection) ([]*Collection, error) {
	if coll != nil {
		c, err := s.Collection(coll)
		if err != nil {
			return nil, err
		}
		return []*Collection{c}, nil
	}
	return s.collections(), nil
}

// sealPassLocked runs one pass over c. The caller holds c.maint.
func (s *Store) sealPassLocked(c *Collection, includeOpen bool) (SealStats, error) {
	var st SealStats
	if c.isDropped() {
		return st, nil
	}
	if s.stopping() {
		return st, errAbandoned
	}
	k := s.knobs()
	cands := c.sealable(s.now().UnixMilli(), includeOpen, k.TSSealGrace.Milliseconds(), k.TSSealIdle.Milliseconds())
	if len(cands) == 0 {
		return st, nil
	}
	start := time.Now()
	unlock := s.st.Lock([]store.LockKey{catalog.CollLock(c.id, true)})
	if c.isDropped() {
		unlock()
		return st, nil
	}
	e := c.epoch.Load()
	txn := s.st.Begin()
	txn.Put(store.CFTS, layout.TSEpochKey(c.id), binary.BigEndian.AppendUint32(nil, e+1))
	err := txn.Commit()
	if err == nil {
		c.epoch.Store(e + 1)
	}
	unlock()
	if err != nil {
		return st, err
	}
	hook("seal:epoch", c)
	ps := &passStats{}
	defer func() { s.stats.sealPeakBytes.Store(ps.peak) }()
	for _, w := range cands {
		if s.stopping() {
			return st, errAbandoned
		}
		ws, err := s.sealWindow(c, w, e, ps)
		st.add(ws)
		if err != nil {
			return st, err
		}
	}
	s.stats.sealPasses.Add(1)
	s.stats.sealRows.Add(st.Rows)
	s.stats.sealParts.Add(int64(st.Parts))
	s.stats.sealLastMS.Store(time.Since(start).Milliseconds())
	return st, nil
}

// srow is one head row of the buffered path: 32 bytes plus its value in
// the entity's arena.
type srow struct {
	ts   int64
	seq  uint64
	row  uint32
	gen  uint32
	off  uint32
	n    uint32
	kind tscodec.RowKind
}

// compactEvery is how often one window's head range may be scheduled for
// compaction: store.ScheduleCompact waits 60 s anyway, and a window that
// NIL.TSADMIN SEAL seals again and again (the open one) must not queue a
// compaction per pass, which on the Rust LSM ran dozens of full
// compactions at once.
const compactEvery = time.Minute

// scheduleCompact schedules the compaction of window w's deleted head
// range unless one was scheduled within compactEvery. The range starts at
// gen 0 and ends past the highest gen, so one compaction covers every
// pass's tombstone.
func (c *Collection) scheduleCompact(w int64, lo, hi []byte) {
	now := time.Now()
	c.compactMu.Lock()
	last, ok := c.compactAt[w]
	if ok && now.Sub(last) < compactEvery {
		c.compactMu.Unlock()
		return
	}
	if c.compactAt == nil || len(c.compactAt) > 4096 {
		c.compactAt = make(map[int64]time.Time)
	}
	c.compactAt[w] = now
	c.compactMu.Unlock()
	_, whole := layout.TSHeadWindowBounds(c.id, w, ^uint32(0))
	_ = hi
	c.s.st.ScheduleCompact(store.CFTS, lo, whole)
}

// buildWindow merges one entity's head rows of a window with the
// window's parts and encodes the result at absorbed gen gen. It returns
// nil parts and 0 rows when the parts already absorbed every row.
func (s *Store) buildWindow(c *Collection, rs []srow, arena []byte, parts []mpart, gen uint32) ([]builtPart, int64, error) {
	maxAbs := maxAbsorbed(parts)
	live := rs[:0:0]
	marker := false
	for _, r := range rs {
		if maxAbs >= 0 && int64(r.gen) <= maxAbs {
			continue
		}
		live = append(live, r)
		marker = marker || r.kind == tscodec.RowDelete
	}
	if len(live) == 0 {
		return nil, 0, nil
	}
	pb := newPartBuilder(s.partCap, gen, len(parts) > 0)
	var n int64
	if len(parts) == 0 && !marker {
		slices.SortFunc(live, func(a, b srow) int {
			if x := cmp.Compare(a.ts, b.ts); x != 0 {
				return x
			}
			if x := cmp.Compare(a.seq, b.seq); x != 0 {
				return x
			}
			return cmp.Compare(a.row, b.row)
		})
		var vals []tscodec.FieldValue
		for i, r := range live {
			if c.redis && i+1 < len(live) && live[i+1].ts == r.ts {
				continue
			}
			kind, out, _, err := tscodec.ParseHeadRow(arena[r.off:r.off+r.n], vals)
			if err != nil {
				return nil, 0, err
			}
			if kind != tscodec.RowSample {
				continue
			}
			vals = out
			pb.add(r.ts, vals)
			n++
		}
	} else {
		slices.SortStableFunc(live, func(a, b srow) int {
			if x := cmp.Compare(a.seq, b.seq); x != 0 {
				return x
			}
			return cmp.Compare(a.row, b.row)
		})
		us := make([]urow, 0, len(live))
		for _, r := range live {
			u, err := parseURow(arena[r.off:r.off+r.n], r.gen, r.ts, r.seq, r.row)
			if err != nil {
				return nil, 0, err
			}
			us = append(us, u)
		}
		for _, m := range mergeWindow(parts, us, c.redis) {
			pb.add(m.ts, m.vals)
			n++
		}
	}
	built, err := pb.finish()
	if err != nil {
		return nil, 0, err
	}
	if built == nil {
		built = []builtPart{} // every row was deleted: the old parts go
	}
	return built, n, nil
}

// liveVersions keeps the versions whose TS.* key is live in the version
// map: the sealer skips the head rows of dead keys (design 4.6 step 2).
func (s *Store) liveVersions(c *Collection, vers []uint64) ([]uint64, error) {
	keys := make([][]byte, len(vers))
	for i, v := range vers {
		keys[i] = layout.VersionKey(nil, v)
	}
	vals, err := s.st.MultiGet(store.CFMeta, keys)
	if err != nil {
		return nil, err
	}
	nowMS := s.now().UnixMilli()
	out := vers[:0]
	for i, v := range vers {
		if vals[i] == nil {
			continue
		}
		ve, err := layout.DecodeVersionEntry(vals[i])
		if err != nil || ve.DB != c.db || ve.Expired(nowMS) {
			continue
		}
		out = append(out, v)
	}
	return out, nil
}

// sealBatch is one commit of the sealer's step 4.
//
// The batch that holds the store's first part with tscodec.FlagStrStats
// also writes layout.LayoutMarker3 (ts-performance-phase2.md 3.5,
// server-aliases.md 3.2): a phase 1 binary reads such a header as corrupt
// only when a seal or a query reaches it, and the marker makes it refuse
// the store at open instead. A store already at level 3, raised by an
// earlier seal or by its first field alias, gets no marker write, and
// nothing here writes a lower level.
type sealBatch struct {
	s      *Store
	c      *Collection
	txn    store.Txn
	ents   int
	bytes  int
	apply  []func()
	marker bool // the batch writes LayoutMarker3
}

func (b *sealBatch) full() bool { return b.ents >= sealBatchEntities || b.bytes >= sealBatchBytes }

// add writes entity e's new parts of window w over its old ones and its
// T record.
func (b *sealBatch) add(e *Entity, w int64, old []mpart, built []builtPart) error {
	c := b.c
	p := c.Partition(w)
	var oldRows, oldBytes int64
	oldMin, oldMax := int64(maxTime), int64(minTime)
	for _, mp := range old {
		oldRows += int64(mp.hdr.Rows)
		oldBytes += int64(len(mp.hdr.Append(nil))) + int64(mp.hdr.BodyLen) + 64
		oldMin, oldMax = min(oldMin, mp.hdr.MinTime), max(oldMax, mp.hdr.MaxTime)
	}
	var newRows, newBytes int64
	newMin, newMax := int64(maxTime), int64(minTime)
	var lastVal float64
	for i, bp := range built {
		if bp.hdr.Flags&tscodec.FlagStrStats != 0 && !b.marker && b.s.st.LayoutLevel() < 3 {
			b.txn.Put(store.CFDefault, layout.LayoutMarkerKey, []byte(layout.LayoutMarker3))
			b.marker = true
		}
		b.txn.Put(store.CFTS, layout.TSChunkKey(nil, c.id, p, layout.ChunkHeader, e.Version, w, uint16(i)), bp.head)
		b.txn.Put(store.CFTS, layout.TSChunkKey(nil, c.id, p, layout.ChunkBody, e.Version, w, uint16(i)), bp.body)
		newRows += int64(bp.hdr.Rows)
		newBytes += int64(len(bp.head)+len(bp.body)) + 64
		newMin, newMax = min(newMin, bp.hdr.MinTime), max(newMax, bp.hdr.MaxTime)
		if ch, ok := bp.hdr.Col(valueField); ok && ch.Kind == tscodec.KindDouble {
			lastVal = ch.Stats.FLast
		}
		b.bytes += len(bp.head) + len(bp.body) + 64
	}
	for _, mp := range old {
		if int(mp.num) >= len(built) {
			b.txn.Delete(store.CFTS, layout.TSChunkKey(nil, c.id, p, layout.ChunkHeader, e.Version, w, mp.num))
			b.txn.Delete(store.CFTS, layout.TSChunkKey(nil, c.id, p, layout.ChunkBody, e.Version, w, mp.num))
		}
	}
	e.mu.Lock()
	ns := e.sealed
	e.mu.Unlock()
	ns.rows += newRows - oldRows
	ns.parts += int64(len(built) - len(old))
	ns.bytes += newBytes - oldBytes
	lostEdge := len(old) > 0 && (oldMin <= ns.first && newMin > oldMin || oldMax >= ns.last && newMax < oldMax)
	if newRows > 0 {
		ns.first = min(ns.first, newMin)
		if newMax >= ns.last {
			ns.last, ns.lastVal = newMax, lastVal
		}
	}
	if lostEdge {
		if err := b.s.recomputeEdges(c, e, w, built, &ns); err != nil {
			return err
		}
	}
	if ns.rows <= 0 {
		ns = sealedStats{first: maxTime, last: minTime}
	}
	b.txn.Put(store.CFTS, layout.TSStatsKey(nil, c.id, e.Version), encodeStats(ns, c.redis))
	b.ents++
	b.apply = append(b.apply, func() {
		e.mu.Lock()
		e.sealed = ns
		e.mu.Unlock()
	})
	return nil
}

// commit writes the batch under LockColl(C, shared), unless C was
// dropped (errStop) or Close began (errAbandoned).
func (b *sealBatch) commit() error {
	if b.txn.Len() == 0 {
		return nil
	}
	s, c := b.s, b.c
	if s.stopping() {
		b.txn.Discard()
		return errAbandoned
	}
	unlock := s.st.Lock([]store.LockKey{catalog.CollLock(c.id, false)})
	if c.isDropped() {
		unlock()
		b.txn.Discard()
		return errStop
	}
	n := b.bytes
	err := b.txn.Commit()
	unlock()
	if err != nil {
		return err
	}
	for _, fn := range b.apply {
		fn()
	}
	s.written.add(s.now().UnixMilli(), int64(n))
	marker := b.marker
	b.txn, b.ents, b.bytes, b.apply, b.marker = s.st.Begin(), 0, 0, nil, false
	hook("seal:batch", c)
	if marker {
		// A test hook point beside those options.go lists: after a
		// batch that wrote LayoutMarker3 commits.
		hook("seal:marker", c)
	}
	return nil
}

// recomputeEdges sets st.first and st.last (and the last value) from
// every part of e outside window w plus built, after a merge removed the
// rows at an edge.
func (s *Store) recomputeEdges(c *Collection, e *Entity, w int64, built []builtPart, st *sealedStats) error {
	first, last := int64(maxTime), int64(minTime)
	var lastVal float64
	for _, bp := range built {
		first = min(first, bp.hdr.MinTime)
		if bp.hdr.MaxTime >= last {
			last = bp.hdr.MaxTime
			if ch, ok := bp.hdr.Col(valueField); ok && ch.Kind == tscodec.KindDouble {
				lastVal = ch.Stats.FLast
			}
		}
	}
	v := &View{c: c, r: s.st, mode: viewReader, io: store.IterOpts{}}
	parts, err := v.partitions(minTime, maxTime)
	if err != nil {
		return err
	}
	for _, p := range parts {
		err := v.entityHeaders(e.Version, p, p, p+c.partMS-c.spanMS, func(win int64, mp mpart) {
			if win == w {
				return
			}
			first = min(first, mp.hdr.MinTime)
			if mp.hdr.MaxTime >= last {
				last = mp.hdr.MaxTime
				if ch, ok := mp.hdr.Col(valueField); ok && ch.Kind == tscodec.KindDouble {
					lastVal = ch.Stats.FLast
				}
			}
		})
		if err != nil {
			return err
		}
	}
	st.first, st.last, st.lastVal = first, last, lastVal
	return nil
}
