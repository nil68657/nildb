package tsstore

import (
	"bytes"
	"cmp"
	"math"
	"slices"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// HeadRow is one unsealed head row.
type HeadRow struct {
	Entity   uint64
	TS       int64
	Gen      uint32
	CmdSeq   uint64 // the writing command's VersionGen value
	Row      uint32 // the row's index within that command
	Kind     tscodec.RowKind
	Vals     []tscodec.FieldValue
	DeleteTo int64
}

// Before orders rows by (CmdSeq, Row), the byte order of the head key's
// last 12 bytes. CmdSeq is about 2^61.7 in 2026 (unix_micros << 11), so no
// rule may pack both into one uint64.
func (a *HeadRow) Before(b *HeadRow) bool {
	if a.CmdSeq != b.CmdSeq {
		return a.CmdSeq < b.CmdSeq
	}
	return a.Row < b.Row
}

// Head visits unsealed rows in [from, to] that no chunk absorbed, window
// by window, in time order inside a window (its epochs merged; equal
// times by entity, then (CmdSeq, Row)). It reports delete markers as rows
// of kind tscodec.RowDelete whose [TS, DeleteTo] overlaps the range and
// applies neither markers nor supersession: callers that need them merged
// read through Series. Vals stay valid until fn returns.
//
// Head keys sort by (window, epoch, time), so inside each epoch of a
// window Head seeks past the rows newer than to, and past the rows older
// than from unless the window may hold a delete marker (mayHoldMarker): a
// marker older than from can still reach into the range. When ents holds
// at most an eighth of the entities the view lists, Head skip-scans each
// of them instead (headScan) and leaves out entities the view does not
// list.
func (v *View) Head(ents EntitySet, from, to int64, fn func(*HeadRow) error) error {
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
	if err != nil {
		return err
	}
	if seek {
		return v.headSeek(few, from, to, fn)
	}
	return v.headWalk(ents, from, to, fn)
}

// headWalk is Head over every key of the windows of [from, to].
func (v *View) headWalk(ents EntitySet, from, to int64, fn func(*HeadRow) error) error {
	c := v.c
	lo, _ := layout.TSHeadWindowBounds(c.id, c.Window(from), 0)
	_, hi := layout.TSHeadWindowBounds(c.id, c.Window(to), math.MaxUint32)
	it := v.r.Iter(store.CFTS, lo, hi, v.io)
	defer it.Close()
	var rows []HeadRow
	cur := int64(math.MinInt64)
	flush := func() error {
		err := v.emitHead(cur, rows, fn)
		rows = rows[:0]
		return err
	}
	seekFrom := false // rows of cur older than from may be skipped
	for it.SeekToFirst(); it.Valid(); {
		_, w, gen, ts, ent, seq, row, ok := layout.SplitTSHeadKey(it.Key())
		if !ok {
			it.Next()
			continue
		}
		if w != cur {
			if err := flush(); err != nil {
				return err
			}
			cur = w
			seekFrom = from > w && !c.mayHoldMarker(w)
		}
		switch {
		case ts > to:
			// Every later row of this epoch of w is newer still, a marker
			// included, since a marker's key carries its first time.
			_, next := layout.TSHeadWindowBounds(c.id, w, gen)
			it.Seek(next)
			continue
		case ts < from && seekFrom:
			it.Seek(layout.TSHeadKey(nil, c.id, w, gen, from, 0, 0, 0))
			continue
		}
		if ents != nil && !ents.Has(ent) {
			it.Next()
			continue
		}
		v.take(len(it.Key()) + len(it.Value()))
		kind, vals, toMS, err := tscodec.ParseHeadRow(it.Value(), nil)
		if err != nil {
			return err
		}
		it.Next()
		if kind == tscodec.RowSample && (ts < from || ts > to) {
			continue
		}
		if kind == tscodec.RowDelete && (toMS < from || ts > to) {
			continue
		}
		rows = append(rows, HeadRow{Entity: ent, TS: ts, Gen: gen, CmdSeq: seq, Row: row, Kind: kind, Vals: vals, DeleteTo: toMS})
	}
	if err := it.Err(); err != nil {
		return err
	}
	return flush()
}

// headSeek is Head over the rows of a few entities, one skip-scan each.
func (v *View) headSeek(ents []*Entity, from, to int64, fn func(*HeadRow) error) error {
	if len(ents) == 0 {
		return nil
	}
	c := v.c
	sc := v.newHeadScan(c.Window(from), c.Window(to))
	defer sc.close()
	byWin := make(map[int64][]HeadRow)
	for _, e := range ents {
		ver := e.Version
		err := sc.entity(ver, from, to, nil, false, func(w int64, gen uint32, ts int64, seq uint64, row uint32, val []byte) error {
			v.take(headKeyLen + len(val))
			kind, vals, toMS, err := tscodec.ParseHeadRow(val, nil)
			if err != nil {
				return err
			}
			if kind == tscodec.RowSample && ts < from || kind == tscodec.RowDelete && toMS < from {
				return nil
			}
			byWin[w] = append(byWin[w], HeadRow{Entity: ver, TS: ts, Gen: gen, CmdSeq: seq, Row: row, Kind: kind, Vals: vals, DeleteTo: toMS})
			return nil
		})
		if err != nil {
			return err
		}
	}
	wins := make([]int64, 0, len(byWin))
	for w := range byWin {
		wins = append(wins, w)
	}
	slices.Sort(wins)
	for _, w := range wins {
		if err := v.emitHead(w, byWin[w], fn); err != nil {
			return err
		}
	}
	return nil
}

// emitHead hands fn the rows of window w that no part absorbed, ordered
// by time, entity, then (CmdSeq, Row).
func (v *View) emitHead(w int64, rows []HeadRow, fn func(*HeadRow) error) error {
	if len(rows) == 0 {
		return nil
	}
	abs, err := v.absorbedIn(w, rows)
	if err != nil {
		return err
	}
	out := rows[:0:0]
	for _, r := range rows {
		if a, ok := abs[r.Entity]; ok && int64(r.Gen) <= a {
			continue
		}
		out = append(out, r)
	}
	slices.SortStableFunc(out, func(a, b HeadRow) int {
		if c := cmp.Compare(a.TS, b.TS); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Entity, b.Entity); c != 0 {
			return c
		}
		if c := cmp.Compare(a.CmdSeq, b.CmdSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.Row, b.Row)
	})
	for i := range out {
		if err := fn(&out[i]); err != nil {
			return err
		}
	}
	return nil
}

// absorbedIn returns, for the entities of rows, the highest absorbed gen
// of their parts in window w. A window the window table holds and no seal
// pass has touched has no parts, so it skips the lookups.
func (v *View) absorbedIn(w int64, rows []HeadRow) (map[uint64]int64, error) {
	c := v.c
	c.wmu.Lock()
	ws := c.wins[w]
	fresh := ws != nil && !ws.mayParts
	c.wmu.Unlock()
	if fresh {
		return nil, nil
	}
	out := make(map[uint64]int64)
	for _, r := range rows {
		if _, ok := out[r.Entity]; ok {
			continue
		}
		a, err := v.maxAbsorbedAt(r.Entity, w)
		if err != nil {
			return nil, err
		}
		out[r.Entity] = a
	}
	return out, nil
}

// maxAbsorbedAt returns the highest absorbed gen of entity ent's parts in
// window w, or -1 when it has none.
func (v *View) maxAbsorbedAt(ent uint64, w int64) (int64, error) {
	c := v.c
	lo, hi := layout.TSEntityChunkBounds(c.id, c.Partition(w), layout.ChunkHeader, ent, w, w)
	it := v.r.Iter(store.CFTS, lo, hi, v.hio)
	defer it.Close()
	m := int64(-1)
	var h tscodec.Header
	for it.SeekToFirst(); it.Valid(); it.Next() {
		if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
			return 0, err
		}
		m = max(m, int64(h.AbsorbedGen))
	}
	return m, it.Err()
}

// skipNexts is the most Next calls a head skip-scan spends stepping past
// other entities' keys before it seeks (design 4.5 step 1).
const skipNexts = 16

// headScan skip-scans the head windows [wlo, whi] one entity at a time
// through one iterator (design 4.5 step 1). Head keys order rows by
// (window, epoch, time, entity), so inside an epoch a seek to (time,
// entity) reaches the entity's rows of one timestamp, and the next
// timestamp needs another seek. Between the two, up to skipNexts Next
// calls step past other entities' keys first, so jittered data, which
// holds one row per timestamp, does not pay a seek per row. When a whole
// run of Next calls stays inside one timestamp the data is dense, and the
// scan steps once and seeks; a step that meets a new timestamp restores
// the full budget.
type headScan struct {
	v   *View
	it  store.Iterator
	key []byte // seek scratch
}

func (v *View) newHeadScan(wlo, whi int64) *headScan {
	c := v.c
	lo, _ := layout.TSHeadWindowBounds(c.id, wlo, 0)
	_, hi := layout.TSHeadWindowBounds(c.id, whi, math.MaxUint32)
	return &headScan{v: v, it: v.r.Iter(store.CFTS, lo, hi, v.io)}
}

func (sc *headScan) close() { sc.it.Close() }

// winGens is one window of a head plan and the epochs to read in it,
// ascending.
type winGens struct {
	w    int64
	gens []uint32
}

// headRowFn receives one head row of a skip-scan: its window, epoch, key
// time, cmdseq and row index, and its value, valid until it returns.
type headRowFn func(w int64, gen uint32, ts int64, seq uint64, row uint32, val []byte) error

// epochEnd says how the scan of one epoch ended.
type epochEnd uint8

const (
	epochLeft epochEnd = iota // the iterator left the epoch: a later key, or none
	epochPast                 // the iterator is inside the epoch past (to, ent)
)

// entity calls fn for entity ent's head rows whose key time lies in
// [lo, to] of each window of [Window(from), Window(to)] inside the scan's
// windows, where lo is from, or the window's start in a window that may
// hold a delete marker (a marker that starts before from can reach into
// the range). Rows come window by window and epoch by epoch, each epoch
// in key order. With usePlan, plan names the (window, epoch) pairs that
// may hold the rows and the scan seeks each pair once; without it the
// scan finds the windows and epochs by seeking.
func (sc *headScan) entity(ent uint64, from, to int64, plan []winGens, usePlan bool, fn headRowFn) error {
	c := sc.v.c
	wk := readWork{op: "head"}
	defer wk.report()
	whi := c.Window(to)
	st := &skipState{sc: sc, ent: ent, to: to, budget: skipNexts, wk: &wk}
	start := func(w int64) int64 {
		if c.mayHoldMarker(w) {
			return w
		}
		return max(from, w)
	}
	if usePlan {
		end := epochPast
		for _, p := range plan {
			lo := start(p.w)
			for _, g := range p.gens {
				if !st.at(end, p.w, g, lo) {
					st.seek(p.w, g, lo)
				}
				wk.epochs++
				var err error
				if end, err = st.epoch(p.w, g, fn); err != nil {
					return err
				}
			}
		}
		return sc.it.Err()
	}
	w := c.Window(from)
	st.seek(w, 0, start(w))
	for sc.it.Valid() {
		_, kw, kg, ts, ke, _, _, ok := layout.SplitTSHeadKey(sc.it.Key())
		if !ok || kw > whi {
			break
		}
		lo := start(kw)
		if ts < lo || ts == lo && ke < ent {
			st.seek(kw, kg, lo)
			continue
		}
		wk.epochs++
		end, err := st.epoch(kw, kg, fn)
		if err != nil {
			return err
		}
		if end == epochPast {
			switch {
			case kg < math.MaxUint32:
				st.seek(kw, kg+1, lo)
			case kw < whi:
				st.seek(kw+c.spanMS, 0, start(kw+c.spanMS))
			default:
				return sc.it.Err()
			}
		}
	}
	return sc.it.Err()
}

// skipState is one entity's skip-scan.
type skipState struct {
	sc     *headScan
	ent    uint64
	to     int64
	budget int // Next calls allowed before a seek: skipNexts, or 1 while the data looks dense
	wk     *readWork
}

func (st *skipState) seek(w int64, gen uint32, ts int64) {
	sc := st.sc
	sc.key = layout.TSHeadKey(sc.key[:0], sc.v.c.id, w, gen, ts, st.ent, 0, 0)
	sc.it.Seek(sc.key)
	st.wk.seeks++
}

// at reports whether a scan whose last epoch ended with end already sits
// where a seek to (w, gen, lo, ent) would put it: an epoch that ended by
// leaving stopped on the first key after it, and when that key is at or
// past the target there is no key between the two.
func (st *skipState) at(end epochEnd, w int64, gen uint32, lo int64) bool {
	sc := st.sc
	if end != epochLeft {
		return false
	}
	if !sc.it.Valid() {
		return true
	}
	sc.key = layout.TSHeadKey(sc.key[:0], sc.v.c.id, w, gen, lo, st.ent, 0, 0)
	return bytes.Compare(sc.it.Key(), sc.key) >= 0
}

// epoch reads the entity's rows of epoch gen of window w up to (to, ent)
// from where the iterator sits, which is at or after (lo, ent) of that
// epoch.
func (st *skipState) epoch(w int64, gen uint32, fn headRowFn) (epochEnd, error) {
	it := st.sc.it
	run, runTS, mixed := 0, int64(0), false
	for it.Valid() {
		_, kw, kg, ts, ke, seq, row, ok := layout.SplitTSHeadKey(it.Key())
		if !ok || kw != w || kg != gen {
			return epochLeft, nil
		}
		st.wk.keys++
		if ts > st.to || ts == st.to && ke > st.ent {
			return epochPast, nil
		}
		if ke == st.ent {
			st.wk.own++
			if err := fn(w, gen, ts, seq, row, it.Value()); err != nil {
				return epochLeft, err
			}
			it.Next()
			run = 0
			continue
		}
		switch {
		case run == 0:
			runTS, mixed = ts, false
		case ts != runTS:
			mixed, st.budget = true, skipNexts
		}
		if run < st.budget {
			it.Next()
			run++
			st.wk.nexts++
			st.wk.run = max(st.wk.run, run)
			continue
		}
		if !mixed {
			st.budget = 1 // the whole run stayed inside one timestamp
		}
		run = 0
		if ke < st.ent {
			st.seek(w, gen, ts)
		} else {
			st.seek(w, gen, ts+1)
		}
	}
	return epochLeft, it.Err()
}

// headPlan returns, for an OLTP view (NewView(nil, o)), the windows of
// [wlo, whi] that may hold e's unsealed rows and the epochs to read in
// each: the window table's epochs, up to e's highest epoch in the window
// when e's own window record has it. Those structures change in the
// after-commit hooks that fill tails, so the plan covers every row a
// complete tail would hold, which is what an OLTP view promises. ok is
// false for other views, whose reader may see rows the hooks have not
// recorded yet or a lease's rows that a seal has since dropped from the
// table; for an entity the cache does not hold; and when a seal or
// retention drop ran after the view was made.
func (v *View) headPlan(e *Entity, wlo, whi int64) (plan []winGens, ok bool) {
	c := v.c
	if v.mode != viewTail || c.entity(e.Version) != e {
		return nil, false
	}
	// The lock order is wmu, then e.mu, as in the after-commit hooks.
	c.wmu.Lock()
	e.mu.Lock()
	tops := make(map[int64]uint32)
	for w, ew := range e.wins {
		if w >= wlo && w <= whi {
			tops[w] = ew.maxGen
		}
	}
	e.mu.Unlock()
	broken := false
	for w := range tops {
		if c.wins[w] == nil {
			broken = true // an entity window the table lacks: read by seeking
			break
		}
	}
	for w, ws := range c.wins {
		if broken || w < wlo || w > whi {
			continue
		}
		top, mine := tops[w]
		if _, listed := ws.ents[e]; !mine && !listed {
			continue
		}
		if !mine {
			top = math.MaxUint32
		}
		p := winGens{w: w}
		for g := range ws.gens {
			if g <= top {
				p.gens = append(p.gens, g)
			}
		}
		if len(p.gens) > 0 {
			slices.Sort(p.gens)
			plan = append(plan, p)
		}
	}
	c.wmu.Unlock()
	if broken || c.sealSeq.Load() != v.sealSeq {
		return nil, false
	}
	slices.SortFunc(plan, func(a, b winGens) int { return cmp.Compare(a.w, b.w) })
	return plan, true
}

// entityHead returns e's unsealed rows for a read of [from, to], grouped
// by window, each window in (cmdseq, row) order (mergeWindow's order),
// through the skip-scan scan returns. It reads the rows the skip-scan
// returns: key times in [from, to], or from the window's start in a
// window that may hold a marker. An OLTP read whose head plan is empty
// opens no iterator.
func (v *View) entityHead(scan func() *headScan, e *Entity, from, to int64) (map[int64][]urow, error) {
	c := v.c
	plan, usePlan := v.headPlan(e, c.Window(from), c.Window(to))
	out := make(map[int64][]urow)
	if usePlan && len(plan) == 0 {
		return out, nil
	}
	err := scan().entity(e.Version, from, to, plan, usePlan, func(w int64, gen uint32, ts int64, seq uint64, row uint32, val []byte) error {
		v.take(headKeyLen + len(val))
		u, err := parseURow(val, gen, ts, seq, row)
		if err != nil {
			return err
		}
		out[w] = append(out[w], u)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for w := range out {
		sortBySeq(out[w])
	}
	return out, nil
}

func parseURow(val []byte, gen uint32, ts int64, seq uint64, row uint32) (urow, error) {
	kind, vals, toMS, err := tscodec.ParseHeadRow(val, nil)
	if err != nil {
		return urow{}, err
	}
	return urow{ts: ts, gen: gen, cmdSeq: seq, row: row, kind: kind, to: toMS, vals: vals}, nil
}

// headLasts returns the newest head-row sample time of every entity, read
// once per view through its reader (design 5.10).
func (v *View) headLasts() map[uint64]int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.headsDone {
		return v.headLast
	}
	v.headsDone = true
	v.headLast = make(map[uint64]int64)
	lo, hi := layout.TSHeadBounds(v.c.id)
	it := v.r.Iter(store.CFTS, lo, hi, v.io)
	defer it.Close()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, _, _, ts, ent, _, _, ok := layout.SplitTSHeadKey(it.Key())
		if !ok {
			continue
		}
		if val := it.Value(); len(val) == 0 || tscodec.RowKind(val[0]) != tscodec.RowSample {
			continue
		}
		if cur, ok := v.headLast[ent]; !ok || ts > cur {
			v.headLast[ent] = ts
		}
	}
	return v.headLast
}
