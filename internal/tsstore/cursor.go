package tsstore

import (
	"bytes"
	"math"
	"slices"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// passMinEntities is how many entities of a cursor must lack a complete
// tail before it reads the head once for all of them instead of
// skip-scanning each (design 4.5 step 3).
const passMinEntities = 16

// headRowMem estimates the memory one head row takes once a head pass
// holds it as a urow with its values.
const headRowMem = 128

// Cursor reads many series of one view in entity-version order. It
// keeps one header iterator per partition and seeks it forward from
// series to series. Not safe for concurrent use; Close releases it.
//
// Entities without a complete tail read their unsealed rows through a
// skip-scan of the head (headScan), one seek per (window, epoch) and
// timestamp, or, when more than 16 of the cursor's entities lack one and
// the window table puts their head rows at no more than a quarter of
// nildb.ts-cache-mb, from one pass over the head that the first such
// read runs for all of them (design 4.5 step 3).
type Cursor struct {
	v        *View
	from, to int64 // the range Cursor was given

	parts        []int64 // partitions of [pfrom, pto] holding chunk keys
	pfrom, pto   int64
	partsOK      bool
	hdr          map[int64]*hdrIter
	head         *headScan // over the windows of [from, to], opened at first use
	pass         map[uint64]bool
	passRows     map[uint64]map[int64][]urow
	passDone     bool
	passTodo     int // entities of the pass not read yet
	singleEntity bool
	wk           readWork // the header reads, reported at Close
}

// hdrIter is a cursor's header iterator over one partition.
type hdrIter struct {
	it   store.Iterator
	last uint64 // entity version of the last read
	at   []byte // the iterator sits on the first key at or after at; nil: unknown
}

// Cursor starts a read of ents over [from, to]. Series calls should come
// in ents' order; a call for an entity below the previous one still
// works.
func (v *View) Cursor(ents []*Entity, from, to int64) *Cursor {
	cu := &Cursor{v: v, from: clampTime(from), to: clampTime(to), singleEntity: len(ents) == 1, wk: readWork{op: "cursor"}}
	cu.planPass(ents)
	return cu
}

// Series is View.Series through the cursor's iterators.
func (cu *Cursor) Series(e *Entity, from, to int64, reverse bool, fields []uint32,
	headerOK func(*tscodec.Header) bool, fn func(*tscodec.Header, *tscodec.Block) error) error {
	return cu.series(e, from, to, reverse, fields, headerOK, true, fn)
}

// Close releases the cursor's iterators and rows.
func (cu *Cursor) Close() {
	if cu.wk.iters > 0 {
		cu.wk.report()
		cu.wk = readWork{op: "cursor"}
	}
	for _, h := range cu.hdr {
		h.it.Close()
	}
	cu.hdr = nil
	if cu.head != nil {
		cu.head.close()
		cu.head = nil
	}
	cu.passRows = nil
}

// lacksTail reports whether a read of e through the view takes its
// unsealed rows from the head.
func (v *View) lacksTail(e *Entity) bool {
	if v.mode != viewTail || v.forceHead || v.c.sealSeq.Load() != v.sealSeq {
		return true
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.incomplete != 0 || e.gone.Load()
}

// planPass picks the entities whose unsealed rows the cursor reads in one
// head pass. In an OLTP view an entity whose head plan is empty needs no
// head read and does not count.
func (cu *Cursor) planPass(ents []*Entity) {
	v := cu.v
	c := v.c
	if len(ents) <= passMinEntities || cu.from > cu.to {
		return
	}
	wlo, whi := c.Window(cu.from), c.Window(cu.to)
	var lacking []*Entity
	for _, e := range ents {
		if !v.lacksTail(e) {
			continue
		}
		if plan, ok := v.headPlan(e, wlo, whi); ok && len(plan) == 0 {
			continue
		}
		lacking = append(lacking, e)
	}
	if len(lacking) <= passMinEntities {
		return
	}
	set := make(map[uint64]bool, len(lacking))
	for _, e := range lacking {
		set[e.Version] = true
	}
	// Head rows of the lacking entities by the window table: each window's
	// rows times the share of its entities that lack a tail.
	var rows int64
	c.wmu.Lock()
	for w, ws := range c.wins {
		if w < wlo || w > whi || len(ws.ents) == 0 {
			continue
		}
		n := 0
		for e := range ws.ents {
			if set[e.Version] {
				n++
			}
		}
		rows += ws.rows() * int64(n) / int64(len(ws.ents))
	}
	c.wmu.Unlock()
	if rows*headRowMem > c.s.cacheBudget()/4 {
		return
	}
	cu.pass, cu.passTodo = set, len(set)
}

// series is Series with the clamp only when clampIt is set.
func (cu *Cursor) series(e *Entity, from, to int64, reverse bool, fields []uint32,
	headerOK func(*tscodec.Header) bool, clampIt bool, fn func(*tscodec.Header, *tscodec.Block) error) error {
	v := cu.v
	c := v.c
	from, to = clampTime(from), clampTime(to)
	if clampIt {
		from = max(from, v.Clamp(e))
	}
	if from > to {
		return nil
	}
	wlo, whi := c.Window(from), c.Window(to)
	var fieldSet map[uint32]bool
	if fields != nil {
		fieldSet = make(map[uint32]bool, len(fields))
		for _, f := range fields {
			fieldSet[f] = true
		}
	}
	wins := make(map[int64]*winData)
	get := func(w int64) *winData {
		wd := wins[w]
		if wd == nil {
			wd = &winData{w: w}
			wins[w] = wd
		}
		return wd
	}

	useTail := v.mode == viewTail && !v.forceHead
	if useTail {
		v.state(e)
		e.mu.Lock()
		var cp *entCopy
		var err error
		if e.incomplete == 0 && !e.gone.Load() {
			cp, err = e.copyLocked(wlo, whi, fields)
		}
		e.mu.Unlock()
		if err != nil {
			return err
		}
		if cp == nil || !cp.ok || c.sealSeq.Load() != v.sealSeq {
			useTail = false
		} else {
			for w, items := range cp.wins {
				wd := get(w)
				wd.items, wd.tail = items, true
			}
		}
	}
	if !useTail {
		rows, err := cu.headRows(e, from, to)
		if err != nil {
			return err
		}
		for w, rs := range rows {
			get(w).rows = rs
		}
	}
	parts, err := cu.partitions(from, to)
	if err != nil {
		return err
	}

	// Partitions in the scan direction: those holding chunk keys, and those
	// of windows with unsealed rows only.
	plo, phi := c.Partition(from), c.Partition(to)
	stored := make(map[int64]bool, len(parts))
	order := make([]int64, 0, len(parts)+len(wins))
	for _, p := range parts {
		if p >= plo && p <= phi {
			stored[p] = true
			order = append(order, p)
		}
	}
	for w := range wins {
		if p := c.Partition(w); !stored[p] && !slices.Contains(order, p) {
			order = append(order, p)
		}
	}
	slices.Sort(order)
	if reverse {
		slices.Reverse(order)
	}
	em := &emitter{v: v, ent: e.Version, from: from, to: to, fields: fields, reverse: reverse, fn: fn}
	var ws []int64
	for _, p := range order {
		if stored[p] {
			lo, hi := max(wlo, p), min(whi, p+c.partMS-c.spanMS)
			if err := cu.headers(p, e.Version, lo, hi, func(w int64, mp mpart) {
				wd := get(w)
				wd.parts = append(wd.parts, mp)
			}); err != nil {
				return err
			}
		}
		ws = ws[:0]
		for w := range wins {
			if c.Partition(w) == p {
				ws = append(ws, w)
			}
		}
		slices.Sort(ws)
		if reverse {
			slices.Reverse(ws)
		}
		for _, w := range ws {
			if err := em.window(wins[w], fieldSet, headerOK); err != nil {
				return err
			}
			delete(wins, w)
		}
	}
	return nil
}

// partitions returns partitions holding chunk keys, a superset of those
// in [from, to]: the cursor keeps the first answer and reuses it for
// every call inside its range.
func (cu *Cursor) partitions(from, to int64) ([]int64, error) {
	if cu.partsOK && from >= cu.pfrom && to <= cu.pto {
		return cu.parts, nil
	}
	pfrom, pto := from, to
	if !cu.partsOK && !cu.singleEntity && cu.from <= from && to <= cu.to {
		pfrom, pto = cu.from, cu.to
	}
	ps, err := cu.v.partitions(pfrom, pto)
	if err != nil {
		return nil, err
	}
	if !cu.partsOK {
		cu.parts, cu.pfrom, cu.pto, cu.partsOK = ps, pfrom, pto, true
	}
	return ps, nil
}

// headers reads the headers of entity ent's parts in partition p for
// windows [wlo, whi] through the cursor's iterator over p.
func (cu *Cursor) headers(p int64, ent uint64, wlo, whi int64, fn func(w int64, mp mpart)) error {
	v := cu.v
	c := v.c
	if wlo > whi {
		return nil
	}
	h := cu.hdr[p]
	if h != nil && ent < h.last {
		h.it.Close()
		h = nil
	}
	if h == nil {
		lo, hi := layout.TSHeaderBounds(c.id, p)
		h = &hdrIter{it: v.r.Iter(store.CFTS, lo, hi, v.hio)}
		cu.wk.iters++
		if cu.hdr == nil {
			cu.hdr = make(map[int64]*hdrIter)
		}
		cu.hdr[p] = h
	}
	h.last = ent
	lo, hi := layout.TSEntityChunkBounds(c.id, p, layout.ChunkHeader, ent, wlo, whi)
	it := h.it
	if !positioned(it, h.at, lo) {
		it.Seek(lo)
		cu.wk.seeks++
	}
	h.at = nil
	for ; it.Valid(); it.Next() {
		k := it.Key()
		if bytes.Compare(k, hi) >= 0 {
			break
		}
		cu.wk.keys++
		_, _, _, _, w, num, ok := layout.SplitTSChunkKey(k)
		if !ok {
			continue
		}
		v.take(len(k) + len(it.Value()))
		mp := mpart{num: num}
		if err := tscodec.ParseHeader(it.Value(), &mp.hdr); err != nil {
			return err
		}
		mp.hdr.Cols = slices.Clone(mp.hdr.Cols)
		fn(w, mp)
	}
	if err := it.Err(); err != nil {
		return err
	}
	h.at = hi
	return nil
}

// headRows returns e's unsealed rows for a read of [from, to], grouped by
// window, each window in (cmdseq, row) order: from the head pass when e
// is one of its entities and the read lies inside the cursor's range,
// else through the skip-scan.
func (cu *Cursor) headRows(e *Entity, from, to int64) (map[int64][]urow, error) {
	v := cu.v
	c := v.c
	if cu.pass[e.Version] && from >= cu.from && to <= cu.to {
		if !cu.passDone {
			if err := cu.runPass(); err != nil {
				return nil, err
			}
		}
		delete(cu.pass, e.Version)
		rows := cu.passRows[e.Version]
		delete(cu.passRows, e.Version)
		if cu.passTodo--; cu.passTodo == 0 {
			cu.passRows = nil
		}
		out := make(map[int64][]urow, len(rows))
		for w, rs := range rows {
			if w < c.Window(from) || w > c.Window(to) {
				continue
			}
			lo := from
			if c.mayHoldMarker(w) {
				lo = w
			}
			keep := rs[:0:0]
			for _, r := range rs {
				if r.ts >= lo && r.ts <= to {
					keep = append(keep, r)
				}
			}
			if len(keep) > 0 {
				out[w] = keep
			}
		}
		return out, nil
	}
	wlo, whi := c.Window(from), c.Window(to)
	if wlo < c.Window(cu.from) || whi > c.Window(cu.to) {
		var sc *headScan
		defer func() {
			if sc != nil {
				sc.close()
			}
		}()
		return v.entityHead(func() *headScan {
			sc = v.newHeadScan(wlo, whi)
			return sc
		}, e, from, to)
	}
	return v.entityHead(func() *headScan {
		if cu.head == nil {
			cu.head = v.newHeadScan(c.Window(cu.from), c.Window(cu.to))
		}
		return cu.head
	}, e, from, to)
}

// runPass reads the head windows of the cursor's range once and keeps
// the rows of the pass's entities that a skip-scan of [from, to] would
// return: key times in [from, to], or from the window's start in a
// window that may hold a marker.
func (cu *Cursor) runPass() error {
	v := cu.v
	c := v.c
	cu.passDone = true
	from, to := cu.from, cu.to
	wk := readWork{op: "pass"}
	defer wk.report()
	lo, _ := layout.TSHeadWindowBounds(c.id, c.Window(from), 0)
	_, hi := layout.TSHeadWindowBounds(c.id, c.Window(to), math.MaxUint32)
	it := v.r.Iter(store.CFTS, lo, hi, v.io)
	defer it.Close()
	rows := make(map[uint64]map[int64][]urow)
	curW, curGen, curLo := int64(math.MinInt64), uint32(0), int64(0)
	wk.seeks++
	for it.SeekToFirst(); it.Valid(); {
		wk.keys++
		_, w, gen, ts, ent, seq, row, ok := layout.SplitTSHeadKey(it.Key())
		if !ok {
			it.Next()
			continue
		}
		if w != curW || gen != curGen {
			curW, curGen, curLo = w, gen, max(from, w)
			if c.mayHoldMarker(w) {
				curLo = w
			}
		}
		switch {
		case ts > to:
			_, next := layout.TSHeadWindowBounds(c.id, w, gen)
			it.Seek(next)
			wk.seeks++
			continue
		case ts < curLo:
			it.Seek(layout.TSHeadKey(nil, c.id, w, gen, curLo, 0, 0, 0))
			wk.seeks++
			continue
		}
		if !cu.pass[ent] {
			it.Next()
			continue
		}
		v.take(len(it.Key()) + len(it.Value()))
		u, err := parseURow(it.Value(), gen, ts, seq, row)
		if err != nil {
			return err
		}
		byWin := rows[ent]
		if byWin == nil {
			byWin = make(map[int64][]urow)
			rows[ent] = byWin
		}
		byWin[w] = append(byWin[w], u)
		it.Next()
	}
	if err := it.Err(); err != nil {
		return err
	}
	for _, byWin := range rows {
		for w := range byWin {
			sortBySeq(byWin[w])
		}
	}
	cu.passRows = rows
	return nil
}
