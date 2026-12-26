package tsstore

import (
	"bytes"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// ByteTaker charges bytes read to a rate limit; *query.Bucket implements
// it.
type ByteTaker interface{ Take(n int) }

// ReadOpts tune one view.
type ReadOpts struct {
	Analytic bool          // fill_cache off; IO_LOW when nildb.ts-scan-io-low
	Deadline time.Duration // per iterator
	Bucket   ByteTaker
	AsOf     time.Time // clamp time for TTL collections: the lease's creation time
}

type viewMode uint8

const (
	viewTail   viewMode = iota // OLTP TS.* reads: tail copies plus a command snapshot
	viewReader                 // a snapshot or lease reader: never tails
	viewTxn                    // inside EXEC: head rows first, then parts, through the transaction
)

// View is one consistent read of a collection (design 5.1).
//
// NewView(nil, o) takes a command-scoped snapshot that Close releases
// (TS.GET, TS.RANGE, TS.MRANGE). The view then reads each entity's
// unsealed rows from a copy of its tail, taken at the entity's first read,
// and its sealed rows from the snapshot. A seal that drops tail rows after
// the snapshot was taken makes the view read that entity's head through
// the snapshot instead, so a row is never lost between the two; a row in
// both is dropped by the absorbed-gen filter.
//
// NewView with a snapshot or lease reader (NIL.*, DOC.*) reads head rows
// through the reader and never uses tails. Inside EXEC pass Ctx.Reader():
// the view then reads head rows first and parts second through the
// transaction, so it sees the transaction's own writes. Analytic changes
// only the I/O profile of head scans: no block-cache fill, and IO_LOW
// under nildb.ts-scan-io-low. Header iterators fill the block cache in
// every view NewView makes, since headers are a few percent of the bytes
// and neighbouring series share their blocks (ts-performance-phase2.md
// 4.6 step 3); bodies are Gets with default read options.
//
// A View is safe for concurrent use by several goroutines.
type View struct {
	c       *Collection
	r       store.Reader
	snap    *store.Snapshot
	o       ReadOpts
	mode    viewMode
	asOfMS  int64
	sealSeq uint64
	io      store.IterOpts // head scans and the partition probe
	hio     store.IterOpts // header iterators: io with the block-cache fill

	// forceHead makes OLTP reads scan the head instead of using tails;
	// the property test compares the two.
	forceHead bool

	mu        sync.Mutex
	states    map[uint64]*oltpState
	clamps    map[uint64]int64
	headLast  map[uint64]int64
	liveSet   map[uint64]*Entity
	liveList  []*Entity
	liveDone  bool
	headsDone bool
	parts     map[[2]int64][]int64 // partitions(from, to) by (first, last partition)
}

// oltpState is what an OLTP view copied of an entity at its first use.
type oltpState struct {
	hasLast bool
	last    int64
	attrs   *Attrs
	floor   int64
}

// NewView starts a consistent read of the collection.
func (c *Collection) NewView(r store.Reader, o ReadOpts) (*View, error) {
	if c.isDropped() {
		return nil, ErrDropped
	}
	v := &View{c: c, o: o, sealSeq: c.sealSeq.Load()}
	switch {
	case r == nil:
		snap := c.s.st.Snapshot()
		if snap == nil {
			return nil, ErrStoreClosed
		}
		v.snap, v.r, v.mode = snap, c.s.st.At(snap), viewTail
	case isTxn(r):
		v.r, v.mode = r, viewTxn
	default:
		v.r, v.mode = r, viewReader
	}
	switch {
	case !o.AsOf.IsZero():
		v.asOfMS = o.AsOf.UnixMilli()
	case v.snap != nil:
		v.asOfMS = v.snap.Created.UnixMilli()
	default:
		v.asOfMS = c.s.now().UnixMilli()
	}
	v.io = store.IterOpts{FillCache: !o.Analytic, Deadline: o.Deadline}
	if o.Analytic && c.s.knobs().TSScanIOLow {
		v.io.LowPriority = true
	}
	v.hio = v.io
	v.hio.FillCache = true
	return v, nil
}

// Close releases the view's own snapshot.
func (v *View) Close() {
	if v.snap != nil {
		v.c.s.st.Release(v.snap)
		v.snap = nil
	}
}

func (v *View) take(n int) {
	if v.o.Bucket != nil {
		v.o.Bucket.Take(n)
	}
}

// EntitySet selects entities by version; nil means every entity.
type EntitySet interface{ Has(version uint64) bool }

// Entities returns the collection's entities as the view's reader sees
// them, ordered by version: every entity of a collection, and the TS.*
// keys whose version-map entry is live at the view's clamp time. A view
// on a transaction's reader (inside EXEC) also lists the entities that
// earlier commands of the same transaction created, which stay out of
// the cache until the commit (lead decision 8 of the build plan).
func (v *View) Entities() ([]*Entity, error) {
	if err := v.loadLive(); err != nil {
		return nil, err
	}
	return v.liveList, nil
}

func (v *View) loadLive() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.liveDone {
		return nil
	}
	c := v.c
	// Pending entities are read before the cache: one whose commit moves
	// it into the cache in between then shows up in both, never in
	// neither, and the merge drops the copy.
	var pend []*Entity
	if v.mode == viewTxn {
		var err error
		if pend, err = v.txnPending(); err != nil {
			return err
		}
	}
	all := c.entities()
	if len(pend) > 0 {
		all = mergeEntities(all, pend)
	}
	if c.redis {
		c.emu.RLock()
		for _, g := range c.grave {
			all = append(all, g.e)
		}
		c.emu.RUnlock()
	}
	set := make(map[uint64]*Entity, len(all))
	list := make([]*Entity, 0, len(all))
	if !c.redis {
		for _, e := range all {
			set[e.Version] = e
		}
		list = all
	} else {
		live, err := v.liveOf(all)
		if err != nil {
			return err
		}
		for _, e := range live {
			if _, dup := set[e.Version]; dup {
				continue
			}
			set[e.Version] = e
			list = append(list, e)
		}
		sortEntities(list)
	}
	v.liveSet, v.liveList, v.liveDone = set, list, true
	return nil
}

// liveOf returns the TS.* keys of ents whose version-map entry the view's
// reader sees live at the view's clamp time, in the order of ents.
func (v *View) liveOf(ents []*Entity) ([]*Entity, error) {
	c := v.c
	keys := make([][]byte, len(ents))
	for i, e := range ents {
		keys[i] = layout.VersionKey(nil, e.Version)
	}
	vals, err := v.r.MultiGet(store.CFMeta, keys)
	if err != nil {
		return nil, err
	}
	out := make([]*Entity, 0, len(ents))
	for i, e := range ents {
		if vals[i] == nil {
			continue
		}
		ve, err := layout.DecodeVersionEntry(vals[i])
		if err != nil || ve.DB != c.db || ve.Expired(v.asOfMS) {
			continue
		}
		out = append(out, e)
	}
	return out, nil
}

func sortEntities(l []*Entity) {
	slices.SortFunc(l, func(a, b *Entity) int { return cmpU64(a.Version, b.Version) })
}

// txnPending returns the pending entities whose E record the view's
// transaction reader sees. Those are the entities this transaction
// created, plus any whose batch committed and whose after-commit hook has
// not yet moved them into the cache. Another transaction's uncommitted
// entity has no E record outside its own batch, so it stays out.
func (v *View) txnPending() ([]*Entity, error) {
	c := v.c
	c.emu.RLock()
	cand := make([]*Entity, 0, len(c.pending))
	for _, p := range c.pending {
		cand = append(cand, p.e)
	}
	c.emu.RUnlock()
	if len(cand) == 0 {
		return nil, nil
	}
	keys := make([][]byte, len(cand))
	for i, e := range cand {
		keys[i] = layout.TSEntityKey(nil, c.id, e.Version)
	}
	vals, err := v.r.MultiGet(store.CFTS, keys)
	if err != nil {
		return nil, err
	}
	out := cand[:0]
	for i, e := range cand {
		if vals[i] != nil {
			out = append(out, e)
		}
	}
	return out, nil
}

// mergeEntities adds the entities of extra that sorted (ordered by
// version) lacks and returns the union ordered by version.
func mergeEntities(sorted, extra []*Entity) []*Entity {
	have := make(map[uint64]bool, len(sorted))
	for _, e := range sorted {
		have[e.Version] = true
	}
	out := sorted
	for _, e := range extra {
		if !have[e.Version] {
			have[e.Version] = true
			out = append(out, e)
		}
	}
	sortEntities(out)
	return out
}

// liveFilter returns the set that Headers and Head apply when ents is nil:
// the live keys of the hidden collection, nil (everything) for others.
func (v *View) liveFilter(ents EntitySet) (EntitySet, error) {
	if ents != nil || !v.c.redis {
		return ents, nil
	}
	if err := v.loadLive(); err != nil {
		return nil, err
	}
	return versionSet(v.liveSet), nil
}

type versionSet map[uint64]*Entity

func (s versionSet) Has(ver uint64) bool { _, ok := s[ver]; return ok }

// ChunkRef names one stored part.
type ChunkRef struct {
	Entity            uint64
	Partition, Window int64
	Part              uint16
	Header            *tscodec.Header // valid until the callback returns
}

// readWork is what one read looked at: seeks, Next calls and keys. Tests
// assert it through workHook instead of timing reads (design 4.5).
type readWork struct {
	op     string // "head", "headers", "newest", "partitions", "pass" or "cursor"
	epochs int    // head scans: the (window, epoch) pairs entered
	iters  int    // cursors: header iterators opened
	seeks  int
	nexts  int // head scans: Next calls past other entities' keys
	run    int // head scans: the longest run of those Next calls
	keys   int // keys looked at
	own    int // head scans: keys of the scanned entity
}

// workHook, when a test sets it, receives the work of every read that
// readWork describes. Production code never sets it.
var workHook atomic.Pointer[func(readWork)]

func (w *readWork) report() {
	if f := workHook.Load(); f != nil {
		(*f)(*w)
	}
}

// seekShare is the largest part of a view's entities, as 1/seekShare,
// for which Headers and Head seek to each entity instead of walking every
// key and dropping the other entities' (design 3.2).
const seekShare = 8

// members returns the entities of ents that the view lists, in version
// order, when they are at most 1/seekShare of the list. ok is false for
// a nil set and for a larger one. Entities the view does not list (a dead
// TS.* key) are left out.
//
// On the TS.* collection, before the view has read its list, members
// tests Has over the entities that list is drawn from and reads the
// version-map entries of the members alone: a read of one key among
// 40,000 then makes one point read instead of 40,000. The share is then
// taken of that larger set, live or not.
func (v *View) members(ents EntitySet) (out []*Entity, ok bool, err error) {
	if ents == nil {
		return nil, false, nil
	}
	v.mu.Lock()
	listed := v.liveDone
	v.mu.Unlock()
	if !listed && v.c.redis {
		return v.liveMembers(ents)
	}
	list, err := v.Entities()
	if err != nil {
		return nil, false, err
	}
	limit := len(list) / seekShare
	for _, e := range list {
		if !ents.Has(e.Version) {
			continue
		}
		if len(out) == limit {
			return nil, false, nil
		}
		out = append(out, e)
	}
	return out, true, nil
}

// liveMembers is members on the TS.* collection without the view's list.
// It draws on what loadLive draws on, in the same order: the cache, the
// transaction's pending entities (read before the cache, as loadLive
// reads them), then the graveyard, keeping the first entity of each
// version.
func (v *View) liveMembers(ents EntitySet) ([]*Entity, bool, error) {
	c := v.c
	var pend []*Entity
	if v.mode == viewTxn {
		var err error
		if pend, err = v.txnPending(); err != nil {
			return nil, false, err
		}
	}
	// Has runs under the read lock, which spares a copy of the cache. The
	// sets callers pass are map lookups, so the lock is held for one pass
	// over the cache map: about 40 µs at 4,000 keys.
	var out, extra []*Entity
	c.emu.RLock()
	limit := (len(c.byVersion) + len(pend) + len(c.grave)) / seekShare
	over := false
	for _, e := range c.byVersion {
		if ents.Has(e.Version) {
			if over = len(out) == limit; over {
				break
			}
			out = append(out, e)
		}
	}
	if !over {
		extra = append(extra, pend...)
		for _, g := range c.grave {
			extra = append(extra, g.e)
		}
	}
	c.emu.RUnlock()
	if over {
		return nil, false, nil
	}
	if len(extra) > 0 {
		seen := make(map[uint64]bool, len(out))
		for _, e := range out {
			seen[e.Version] = true
		}
		for _, e := range extra {
			if seen[e.Version] || !ents.Has(e.Version) {
				continue
			}
			if len(out) == limit {
				return nil, false, nil
			}
			seen[e.Version] = true
			out = append(out, e)
		}
	}
	out, err := v.liveOf(out)
	if err != nil {
		return nil, false, err
	}
	sortEntities(out)
	return out, true, nil
}

// partitions returns the partitions in [from, to] that hold chunk keys,
// with one seek per partition. A view keeps the answer for each pair of
// first and last partition, so the series of one read share one probe
// (design 4.6 step 2). Callers must not change the slice.
func (v *View) partitions(from, to int64) ([]int64, error) {
	c := v.c
	plo, phi := c.Partition(from), c.Partition(to)
	k := [2]int64{plo, phi}
	v.mu.Lock()
	out, ok := v.parts[k]
	v.mu.Unlock()
	if ok {
		return out, nil
	}
	wk := readWork{op: "partitions"}
	lo, _ := layout.TSPartitionBounds(c.id, plo)
	_, hi := layout.TSPartitionBounds(c.id, phi)
	// Each seek goes to a partition's first header key, past its bodies
	// ('b' sorts before 'h'), so the probe lands on the header blocks that
	// the header reads cache and fills the cache like them. A body key
	// lands only when the first partition of the range holds nothing.
	it := v.r.Iter(store.CFTS, lo, hi, v.hio)
	defer it.Close()
	seek := func(p int64) {
		k, _ := layout.TSHeaderBounds(c.id, p)
		it.Seek(k)
		wk.seeks++
	}
	for seek(plo); it.Valid(); {
		wk.keys++
		_, p, _, _, _, _, ok := layout.SplitTSChunkKey(it.Key())
		if !ok {
			break
		}
		out = append(out, p)
		if p > maxTime-c.partMS {
			break
		}
		seek(p + c.partMS)
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	wk.report()
	v.mu.Lock()
	if v.parts == nil {
		v.parts = make(map[[2]int64][]int64)
	}
	v.parts[k] = out
	v.mu.Unlock()
	return out, nil
}

// Headers visits the headers of chunks that overlap [from, to],
// partition by partition, entity by entity, window by window. Parts of
// a TTL collection below the clamp are skipped.
//
// When ents holds at most an eighth of the entities the view lists,
// Headers seeks to each of them in each partition and reads only their
// headers, and entities the view does not list are left out. Otherwise
// it walks every header of each partition and drops the other entities'.
func (v *View) Headers(ents EntitySet, from, to int64, fn func(*ChunkRef) error) error {
	c := v.c
	from, to = clampTime(from), clampTime(to)
	from = max(from, c.ttlBound(v.asOfMS))
	if from > to {
		return nil
	}
	ents, err := v.liveFilter(ents)
	if err != nil {
		return err
	}
	few, seek, err := v.members(ents)
	if err != nil || seek && len(few) == 0 {
		return err
	}
	parts, err := v.partitions(from, to)
	if err != nil {
		return err
	}
	wk := readWork{op: "headers"}
	defer wk.report()
	var h tscodec.Header
	ref := ChunkRef{Header: &h}
	// visit hands fn the header under the iterator; ok is false for a
	// key outside the range, which the caller skips.
	visit := func(it store.Iterator) error {
		wk.keys++
		_, part, _, ent, win, num, ok := layout.SplitTSChunkKey(it.Key())
		if !ok || (ents != nil && !ents.Has(ent)) || win > to || win+c.spanMS <= from {
			return nil
		}
		v.take(len(it.Key()) + len(it.Value()))
		if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
			return err
		}
		if h.MaxTime < from || h.MinTime > to {
			return nil
		}
		ref.Entity, ref.Partition, ref.Window, ref.Part = ent, part, win, num
		return fn(&ref)
	}
	for _, p := range parts {
		lo, hi := layout.TSHeaderBounds(c.id, p)
		it := v.r.Iter(store.CFTS, lo, hi, v.hio)
		if seek {
			err = v.seekHeaders(it, p, few, from, to, &wk, visit)
		} else {
			for it.SeekToFirst(); it.Valid() && err == nil; it.Next() {
				err = visit(it)
			}
			wk.seeks++
		}
		if err == nil {
			err = it.Err()
		}
		it.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

// seekHeaders runs visit over the headers of ents in partition p for the
// windows of [from, to], seeking it to each entity's range
// (layout.TSEntityChunkBounds). An entity whose range starts where the
// previous one's ended needs no seek.
func (v *View) seekHeaders(it store.Iterator, p int64, ents []*Entity, from, to int64, wk *readWork, visit func(store.Iterator) error) error {
	c := v.c
	wlo, whi := max(c.Window(from), p), min(c.Window(to), p+c.partMS-c.spanMS)
	if wlo > whi {
		return nil
	}
	var at []byte // the iterator sits on the first key at or after at
	for _, e := range ents {
		lo, hi := layout.TSEntityChunkBounds(c.id, p, layout.ChunkHeader, e.Version, wlo, whi)
		if !positioned(it, at, lo) {
			it.Seek(lo)
			wk.seeks++
		}
		at = nil
		for ; it.Valid() && bytes.Compare(it.Key(), hi) < 0; it.Next() {
			if err := visit(it); err != nil {
				return err
			}
		}
		if err := it.Err(); err != nil {
			return err
		}
		at = hi
	}
	return nil
}

// positioned reports whether an iterator that sits on the first key at
// or after at (or is exhausted) also sits on the first key at or after
// lo, so a seek to lo would not move it.
func positioned(it store.Iterator, at, lo []byte) bool {
	if at == nil || bytes.Compare(at, lo) > 0 {
		return false
	}
	return !it.Valid() || bytes.Compare(it.Key(), lo) >= 0
}

// NewestParts visits, for each entity of ents that the view lists (nil:
// every one), in version order, the stored parts of its newest window
// that holds a part starting at or before to, oldest part first. It finds
// that window with one SeekForPrev per entity in the newest partition
// holding the entity's parts, through one header iterator per partition.
// A part of a TTL collection below the clamp is skipped, and with it
// every older one.
//
// When that window may hold a delete marker (mayHoldMarker), which can
// hide every row of its parts, NewestParts visits instead what Headers
// would visit for the entity over [clamp, to]: every part, partition by
// partition, window by window. The caller finds the newest visible row
// among them (design 3.2).
func (v *View) NewestParts(ents EntitySet, to int64, fn func(*ChunkRef) error) error {
	c := v.c
	to = clampTime(to)
	from := max(minTime, c.ttlBound(v.asOfMS))
	if from > to {
		return nil
	}
	list, few, err := v.members(ents)
	if err == nil && !few {
		list, err = v.Entities()
	}
	if err != nil {
		return err
	}
	parts, err := v.partitions(from, to)
	if err != nil || len(parts) == 0 {
		return err
	}
	wk := readWork{op: "newest"}
	defer wk.report()
	its := make(map[int64]store.Iterator)
	defer func() {
		for _, it := range its {
			it.Close()
		}
	}()
	iter := func(p int64) store.Iterator {
		it := its[p]
		if it == nil {
			lo, hi := layout.TSHeaderBounds(c.id, p)
			it = v.r.Iter(store.CFTS, lo, hi, v.hio)
			its[p] = it
		}
		return it
	}
	var key []byte
	var h tscodec.Header
	ref := ChunkRef{Header: &h}
	var older []mpart // earlier parts of the newest window, newest first
	for _, e := range list {
		if ents != nil && !ents.Has(e.Version) {
			continue
		}
		// Find the newest part that starts at or before to, newest
		// partition first.
		var it store.Iterator
		var p, w int64
		var num uint16
		found := false
		for i := len(parts) - 1; i >= 0 && !found; i-- {
			p = parts[i]
			it = iter(p)
			key = layout.TSChunkKey(key[:0], c.id, p, layout.ChunkHeader, e.Version, min(c.Window(to), p+c.partMS-c.spanMS), math.MaxUint16)
			it.SeekForPrev(key)
			wk.seeks++
			for it.Valid() {
				wk.keys++
				_, kp, kind, ke, kw, kn, ok := layout.SplitTSChunkKey(it.Key())
				if !ok || kp != p || kind != layout.ChunkHeader || ke != e.Version {
					break
				}
				if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
					return err
				}
				v.take(len(it.Key()) + len(it.Value()))
				if h.MinTime <= to {
					w, num, found = kw, kn, true
					break
				}
				it.Prev()
			}
			if err := it.Err(); err != nil {
				return err
			}
		}
		if !found || h.MaxTime < from {
			continue
		}
		if c.mayHoldMarker(w) {
			if err := v.entityParts(e.Version, parts, iter, from, to, &wk, fn); err != nil {
				return err
			}
			continue
		}
		if num == 0 { // the window's only part, still in h
			ref.Entity, ref.Partition, ref.Window, ref.Part = e.Version, p, w, 0
			if err := fn(&ref); err != nil {
				return err
			}
			continue
		}
		// Earlier parts of the same window, read backwards.
		older = older[:0]
		newest := mpart{num: num, hdr: h}
		newest.hdr.Cols = slices.Clone(h.Cols)
		for n := num; n > 0; {
			it.Prev()
			if !it.Valid() {
				break
			}
			wk.keys++
			_, kp, kind, ke, kw, kn, ok := layout.SplitTSChunkKey(it.Key())
			if !ok || kp != p || kind != layout.ChunkHeader || ke != e.Version || kw != w {
				break
			}
			mp := mpart{num: kn}
			if err := tscodec.ParseHeader(it.Value(), &mp.hdr); err != nil {
				return err
			}
			v.take(len(it.Key()) + len(it.Value()))
			if mp.hdr.MaxTime < from {
				break
			}
			mp.hdr.Cols = slices.Clone(mp.hdr.Cols)
			older = append(older, mp)
			n = kn
		}
		if err := it.Err(); err != nil {
			return err
		}
		slices.Reverse(older)
		older = append(older, newest)
		for i := range older {
			h = older[i].hdr
			ref.Entity, ref.Partition, ref.Window, ref.Part = e.Version, p, w, older[i].num
			if err := fn(&ref); err != nil {
				return err
			}
		}
	}
	return nil
}

// entityParts visits the headers of entity ent's parts that overlap
// [from, to], partition by partition, through the iterators iter opens.
func (v *View) entityParts(ent uint64, parts []int64, iter func(int64) store.Iterator, from, to int64, wk *readWork, fn func(*ChunkRef) error) error {
	c := v.c
	var h tscodec.Header
	ref := ChunkRef{Header: &h}
	for _, p := range parts {
		wlo, whi := max(c.Window(from), p), min(c.Window(to), p+c.partMS-c.spanMS)
		if wlo > whi {
			continue
		}
		lo, hi := layout.TSEntityChunkBounds(c.id, p, layout.ChunkHeader, ent, wlo, whi)
		it := iter(p)
		wk.seeks++
		for it.Seek(lo); it.Valid() && bytes.Compare(it.Key(), hi) < 0; it.Next() {
			wk.keys++
			_, _, _, _, w, num, ok := layout.SplitTSChunkKey(it.Key())
			if !ok {
				continue
			}
			if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
				return err
			}
			v.take(len(it.Key()) + len(it.Value()))
			if h.MaxTime < from || h.MinTime > to {
				continue
			}
			ref.Entity, ref.Partition, ref.Window, ref.Part = ent, p, w, num
			if err := fn(&ref); err != nil {
				return err
			}
		}
		if err := it.Err(); err != nil {
			return err
		}
	}
	return nil
}

// Body returns the body of the part ref names.
func (v *View) Body(ref *ChunkRef) ([]byte, error) {
	key := layout.TSChunkKey(nil, v.c.id, ref.Partition, layout.ChunkBody, ref.Entity, ref.Window, ref.Part)
	b, ok, err := v.r.Get(store.CFTS, key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, corrupt("chunk body %x is missing", key)
	}
	v.take(len(key) + len(b))
	return b, nil
}

// Clamp is the lowest timestamp a read of e may return (design 5.10):
// for a TS.* key max(last - retention, floor) when retention > 0, else the
// floor; for a TTL collection the view's clamp time minus the TTL. An
// OLTP view takes last, retention and floor from the copies it made at
// the entity's first use; any other view derives them through its reader
// (the E and T records and the newest head row, the last two only when
// retention > 0) and keeps them for its life.
func (v *View) Clamp(e *Entity) int64 {
	c := v.c
	if !c.redis {
		return c.ttlBound(v.asOfMS)
	}
	v.mu.Lock()
	if x, ok := v.clamps[e.Version]; ok {
		v.mu.Unlock()
		return x
	}
	v.mu.Unlock()
	var st oltpState
	if v.mode == viewTail {
		st = *v.state(e)
	} else {
		st = v.readerState(e)
	}
	clamp := max(st.floor, minTime)
	if st.attrs != nil && st.attrs.Retention > 0 && st.hasLast {
		clamp = max(clamp, st.last-st.attrs.Retention)
	}
	v.mu.Lock()
	if v.clamps == nil {
		v.clamps = make(map[uint64]int64)
	}
	if x, ok := v.clamps[e.Version]; ok {
		clamp = x
	} else {
		v.clamps[e.Version] = clamp
	}
	v.mu.Unlock()
	return clamp
}

// state returns what an OLTP view copied of e, copying it now at the
// first use.
func (v *View) state(e *Entity) *oltpState {
	v.mu.Lock()
	defer v.mu.Unlock()
	if st := v.states[e.Version]; st != nil {
		return st
	}
	e.mu.Lock()
	st := &oltpState{hasLast: e.hasLast, last: e.lastTS, attrs: e.Attrs.clone(), floor: e.Floor}
	e.mu.Unlock()
	if v.states == nil {
		v.states = make(map[uint64]*oltpState)
	}
	v.states[e.Version] = st
	return st
}

// readerState derives e's retention, floor and last through the reader.
// Clamp uses last only when retention > 0, so without retention it skips
// the T record and the head pass, which reads every head key of the
// collection.
func (v *View) readerState(e *Entity) oltpState {
	st := oltpState{floor: minTime, last: minTime}
	c := v.c
	if b, ok, err := v.r.Get(store.CFTS, layout.TSEntityKey(nil, c.id, e.Version)); err == nil && ok {
		if rec, err := decodeEntity(b, true); err == nil {
			st.attrs, st.floor = rec.attrs, rec.floor
		}
	}
	if st.attrs == nil || st.attrs.Retention <= 0 {
		return st
	}
	if b, ok, err := v.r.Get(store.CFTS, layout.TSStatsKey(nil, c.id, e.Version)); err == nil && ok {
		if s, err := decodeStats(b, true); err == nil && s.rows > 0 {
			st.hasLast, st.last = true, s.last
		}
	}
	if hl, ok := v.headLasts()[e.Version]; ok && (!st.hasLast || hl > st.last) {
		st.hasLast, st.last = true, hl
	}
	return st
}
