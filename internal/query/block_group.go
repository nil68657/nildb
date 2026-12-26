package query

import (
	"encoding/binary"
	"slices"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/datefn"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The block $group (design section 5.4). A $group is eligible when its
// _id is null, a constant, a meta path, $dateTrunc of the time field with
// constant unit, binSize, timezone and startOfWeek, $ifNull of constants,
// meta paths and documents or arrays of those (ts-performance-phase2.md
// 4.2), or a document or array of any of these, and each accumulator is
// $sum, $avg, $min, $max, $count, $first or $last of a top-level field
// (the time field included) or, for $sum, a constant. The key then
// depends only on the entity and on the $dateTrunc bins of the row's
// time, so a block splits into runs of rows with one key: one run when
// its first and last times share every bin. Keys come from the $group's
// own _id expression, evaluated on {<timeField>: <a time in the run>,
// <metaField>: meta}, so they equal the row path's keys byte for byte;
// SQL's {$ifNull: ["$tags.hostname", null]} key therefore puts an entity
// without the tag and one whose tag is null in one group, as the row
// path does.

// bgSpec is an eligible $group, or $count, run on blocks.
type bgSpec struct {
	g      *groupSpec
	accs   []accSpec
	truncs []dateTruncExpr
	count  string // $count: the output field; the plan emits {count: n} when n > 0
	stage  string // the stage MAXMEM errors name
	o      catalog.TimeSeriesOptions
}

// newBGSpec returns g as a block $group, or false when it is not eligible.
func newBGSpec(g *groupSpec, o catalog.TimeSeriesOptions) (*bgSpec, bool) {
	s := &bgSpec{g: g, stage: "$group", o: o}
	if !s.keyOK(g.id) {
		return nil, false
	}
	for _, f := range g.fields {
		a := accSpec{name: f.name, op: accOps[f.op], col: -1}
		switch {
		case a.op == 0:
			return nil, false
		case a.op == accCount:
			a.src = srcNone
		default:
			switch e := f.expr.(type) {
			case pathExpr:
				if len(e.parts) != 1 || isMetaPath(e.parts[0], o.MetaField) {
					return nil, false
				}
				if e.parts[0] == o.TimeField {
					a.src = srcTime
				} else {
					a.src, a.field = srcField, e.parts[0]
				}
			case constExpr:
				if a.op != accSum {
					return nil, false
				}
				a.src, a.cv = srcConst, e.v
			default:
				return nil, false
			}
		}
		s.accs = append(s.accs, a)
	}
	return s, true
}

// countSpec is the $count stage as a block $group of one counter.
func countSpec(name string, o catalog.TimeSeriesOptions) *bgSpec {
	return &bgSpec{g: &groupSpec{id: constExpr{nullV}}, accs: []accSpec{{name: name, op: accCount, col: -1}},
		count: name, stage: "$count", o: o}
}

// keyOK walks the _id expression and collects its $dateTrunc parts.
func (s *bgSpec) keyOK(e Expr) bool {
	switch e := e.(type) {
	case constExpr:
		return true
	case pathExpr:
		return len(e.parts) > 0 && isMetaPath(e.parts[0], s.o.MetaField)
	case ifNullExpr:
		// Every argument reads only meta paths and constants, so the
		// value is one per entity. A $dateTrunc at any depth inside
		// refuses the key.
		n := len(s.truncs)
		for _, x := range e {
			if !s.keyOK(x) {
				return false
			}
		}
		return len(s.truncs) == n
	case dateTruncExpr:
		p, ok := e.date.(pathExpr)
		if !ok || len(p.parts) != 1 || p.parts[0] != s.o.TimeField {
			return false
		}
		if _, ok := e.unit.constValue(); !ok {
			return false
		}
		if _, ok := e.binSize.constValue(); !ok {
			return false
		}
		if _, ok := e.tz.constValue(); !ok {
			return false
		}
		if _, ok := e.sow.constValue(); !ok {
			return false
		}
		s.truncs = append(s.truncs, e)
		return true
	case objectExpr:
		for _, x := range e.exprs {
			if !s.keyOK(x) {
				return false
			}
		}
		return true
	case arrayExpr:
		for _, x := range e.exprs {
			if !s.keyOK(x) {
				return false
			}
		}
		return true
	}
	return false
}

// fieldNames lists the measurement fields the accumulators read; it is
// never nil, since a nil list decodes every field.
func (s *bgSpec) fieldNames() []string {
	out := []string{}
	for _, a := range s.accs {
		if a.src == srcField && !slices.Contains(out, a.field) {
			out = append(out, a.field)
		}
	}
	return out
}

// headerPlan reports whether every part may come from its header when the
// collection's windows are span seconds wide: the accumulators can take
// statistics, and each $dateTrunc bin holds whole windows. The bins are
// checked again per part at run time; this is what EXPLAIN predicts.
func (s *bgSpec) headerPlan(span int64) bool {
	for _, t := range s.truncs {
		if !windowAligned(t, span*1000) {
			return false
		}
	}
	return true
}

// windowAligned reports whether every window of spanMS lies inside one
// bin of t: UTC calendar bins hold whole windows when the span divides a
// day, and fixed UTC bins counted from 2000-01-01 when their width is a
// multiple of the span.
func windowAligned(t dateTruncExpr, spanMS int64) bool {
	loc, _ := t.tz.constValue()
	if loc != time.UTC {
		return false
	}
	u, _ := t.unit.constValue()
	size, _ := t.binSize.constValue()
	const day = 86_400_000
	var unit int64
	switch u {
	case datefn.Hour:
		unit = 3_600_000
	case datefn.Minute:
		unit = 60_000
	case datefn.Second:
		unit = 1000
	default:
		return day%spanMS == 0
	}
	const ref = 946_684_800_000 // 2000-01-01T00:00:00Z
	if size > (1<<62)/unit {
		return false
	}
	return size*unit%spanMS == 0 && ref%spanMS == 0
}

// bgSlot is one group of a block $group.
type bgSlot struct {
	key   []byte
	id    bson.RawValue
	first gpos // the scan position of the group's first row
	accs  []accState
}

// bgSink is one worker's block $group: its group table, bin caches and
// scratch. It implements unitSink.
type bgSink struct {
	sp    *bgSpec
	rd    *tsRead
	bins  []*datefn.BinCache
	index map[string]int
	slots []*bgSlot

	// accumulator columns and filter columns of the run
	accs []accSpec
	cols []int // filter column per comparison

	charged int64 // bytes the table charged to the Accountant

	rows    []int32
	cur     []int64 // bins of the current run
	nxt     []int64
	lastEnt uint64
	lastOK  bool
	lastKey []int64
	last    int
	syn     builder
	sbuf    []byte // a string value from a header (strHeader)
}

func newBGSink(sp *bgSpec, rd *tsRead) *bgSink {
	s := &bgSink{sp: sp, rd: rd, index: make(map[string]int)}
	for _, t := range sp.truncs {
		u, _ := t.unit.constValue()
		size, _ := t.binSize.constValue()
		loc, _ := t.tz.constValue()
		sow, _ := t.sow.constValue()
		s.bins = append(s.bins, datefn.NewBinCache(u, size, loc, sow))
	}
	s.accs = rd.accs
	s.cols = rd.cmpCols
	s.cur = make([]int64, len(sp.truncs))
	s.nxt = make([]int64, len(sp.truncs))
	s.lastKey = make([]int64, len(sp.truncs))
	return s
}

func (s *bgSink) skip(ukey) bool { return false }

func (s *bgSink) prune(h *tscodec.Header) bool { return s.rd.prune(h) }

// fromHeader reports whether the part h describes can be answered from
// its header (design 5.3): no measurement filter or one that every row of
// the part passes (tsRead.unfiltered), one key for the whole part, and
// every accumulator decomposes from the statistics.
func (s *bgSink) fromHeader(te *tsEnt, h *tscodec.Header) bool {
	if !s.rd.headers || !s.rd.unfiltered(h) {
		return false
	}
	for _, b := range s.bins {
		if b.Trunc(h.MinTime) != b.Trunc(h.MaxTime) {
			return false
		}
	}
	for i := range s.accs {
		a := &s.accs[i]
		if ch := strPick(a, h); ch != nil {
			if !s.rd.strStats || !strHeaderOK(a.op, ch, h.Rows) {
				return false
			}
		} else if !a.headerOK(h) {
			return false
		}
	}
	return true
}

func (s *bgSink) header(u *tsUnit) error {
	if err := s.rd.x.chargeRows(1); err != nil {
		return err
	}
	slot, err := s.slot(u.ent, u.hdr.MinTime)
	if err != nil {
		return err
	}
	if p := (gpos{k: u.k, idx: int64(u.num) * partStride}); p.less(slot.first) {
		slot.first = p
	}
	var grew int64
	for i := range s.accs {
		a := &s.accs[i]
		if ch := strPick(a, u.hdr); ch != nil {
			grew += s.strHeader(a, &slot.accs[i], ch, u)
		} else {
			grew += a.addHeader(&slot.accs[i], u.hdr, u.k, u.num)
		}
	}
	return s.grow(grew)
}

// strPick returns the KindString column of h that a $min, $max, $first or
// $last reads, or nil. Sums, averages and counts of a string column need
// no summary: strings add nothing to them, as accSpec.headerOK says.
func strPick(a *accSpec, h *tscodec.Header) *tscodec.ColumnHeader {
	switch a.op {
	case accMin, accMax, accFirst, accLast:
	default:
		return nil
	}
	if a.src != srcField || !a.known {
		return nil
	}
	if ch, ok := h.Col(a.fid); ok && ch.Kind == tscodec.KindString {
		return ch
	}
	return nil
}

// strHeaderOK reports whether ch's string summary answers op over a part
// of rows rows (ts-performance-phase2.md 3.5): $min and $max when the
// bound they need is not cut, $first and $last when every row holds the
// column's one value.
func strHeaderOK(op accOp, ch *tscodec.ColumnHeader, rows uint32) bool {
	st := &ch.Stats.Str
	switch op {
	case accMin:
		_, cut := st.Min()
		return !cut
	case accMax:
		_, cut := st.Max()
		return !cut
	}
	return ch.Stats.Present == rows && st.Exact() && st.Distinct == 1
}

// strHeader folds the string summary of ch, which strHeaderOK accepted,
// into a, at the positions addHeader gives numeric statistics.
func (s *bgSink) strHeader(a *accSpec, st *accState, ch *tscodec.ColumnHeader, u *tsUnit) int64 {
	first := gpos{k: u.k, idx: int64(u.num) * partStride}
	sum := &ch.Stats.Str
	var v []byte
	switch a.op {
	case accMin:
		v, _ = sum.Min()
	case accMax:
		v, _ = sum.Max()
	default:
		v = sum.Val(0)
	}
	s.sbuf = appendStrValue(s.sbuf[:0], v)
	val := bson.RawValue{Type: bson.TypeString, Value: s.sbuf}
	if a.op == accLast {
		return st.offer(accLast, val, gpos{k: u.k, idx: first.idx + int64(u.hdr.Rows) - 1})
	}
	return st.offer(a.op, val, first)
}

// appendStrValue appends the BSON string value of b to dst.
func appendStrValue(dst, b []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)+1))
	dst = append(dst, b...)
	return append(dst, 0)
}

func (s *bgSink) block(u *tsUnit) error {
	b := u.blk
	x := s.rd.x
	if err := x.chargeRows(int64(b.N)); err != nil {
		return err
	}
	x.countBlocks(1, 0, 0, 0)
	rows := s.rows[:0]
	for r := range b.N {
		rows = append(rows, int32(r))
	}
	var err error
	if len(s.rd.split.cmps) > 0 && !u.unfiltered {
		if rows, err = filterRows(s.rd.split.cmps, s.cols, b, rows); err != nil {
			return err
		}
	}
	s.rows = rows
	for i := 0; i < len(rows); {
		j := len(rows)
		if len(s.bins) > 0 {
			s.binsOf(b.Time[rows[i]], s.cur)
			if s.binsOf(b.Time[rows[j-1]], s.nxt); !slices.Equal(s.cur, s.nxt) {
				j = i + 1
				for j < len(rows) {
					if s.binsOf(b.Time[rows[j]], s.nxt); !slices.Equal(s.cur, s.nxt) {
						break
					}
					j++
				}
			}
		}
		slot, err := s.slot(u.ent, b.Time[rows[i]])
		if err != nil {
			return err
		}
		if p := (gpos{k: u.k, idx: u.base + int64(rows[i])}); p.less(slot.first) {
			slot.first = p
		}
		var grew int64
		for a := range s.accs {
			g, err := s.accs[a].addRows(&slot.accs[a], b, rows[i:j], u.k, u.base)
			if err != nil {
				return err
			}
			grew += g
		}
		if err := s.grow(grew); err != nil {
			return err
		}
		i = j
	}
	return nil
}

func (s *bgSink) binsOf(t int64, dst []int64) {
	for i, b := range s.bins {
		dst[i] = b.Trunc(t)
	}
}

// slot returns the group of entity te's rows at time t, creating it.
func (s *bgSink) slot(te *tsEnt, t int64) (*bgSlot, error) {
	s.binsOf(t, s.nxt)
	if s.lastOK && s.lastEnt == te.ver && slices.Equal(s.lastKey, s.nxt) {
		return s.slots[s.last], nil
	}
	s.syn.b = s.syn.b[:0]
	s.syn.begin()
	s.syn.elem(s.sp.o.TimeField, dateV(t))
	if te.meta.Type != 0 && s.sp.o.MetaField != "" {
		s.syn.elem(s.sp.o.MetaField, te.meta)
	}
	key, idv, err := s.sp.g.key(s.syn.end())
	if err != nil {
		return nil, err
	}
	i, ok := s.index[string(key)]
	if !ok {
		sl := &bgSlot{key: key, id: bson.RawValue{Type: idv.Type, Value: clone(idv.Value)},
			first: gpos{k: ukey{part: tsMaxTime + 1}}, accs: make([]accState, len(s.accs))}
		i = len(s.slots)
		s.index[string(key)] = i
		s.slots = append(s.slots, sl)
		if err := s.grow(int64(2*len(key)+len(idv.Value)) + 8*int64(len(s.accs)) + 8 + 48); err != nil {
			return nil, err
		}
	}
	s.lastOK, s.lastEnt, s.last = true, te.ver, i
	copy(s.lastKey, s.nxt)
	return s.slots[i], nil
}

func (s *bgSink) grow(n int64) error {
	if n == 0 {
		return nil
	}
	s.charged += n
	return s.rd.x.mem.Grow(s.sp.stage, n)
}

// mergeSinks folds every worker's table into the first one and returns the
// groups in the order of their first rows, the order the hash $group
// emits them in.
func mergeSinks(sinks []*bgSink) ([]*bgSlot, error) {
	into := sinks[0]
	for _, o := range sinks[1:] {
		for _, sl := range o.slots {
			i, ok := into.index[string(sl.key)]
			if !ok {
				into.index[string(sl.key)] = len(into.slots)
				into.slots = append(into.slots, sl)
				continue
			}
			t := into.slots[i]
			if sl.first.less(t.first) {
				t.first = sl.first
			}
			var grew int64
			for a := range into.accs {
				grew += t.accs[a].merge(into.accs[a].op, &sl.accs[a])
			}
			if err := into.grow(grew); err != nil {
				return nil, err
			}
		}
	}
	out := into.slots
	slices.SortFunc(out, func(a, b *bgSlot) int {
		switch {
		case a.first.less(b.first):
			return -1
		case b.first.less(a.first):
			return 1
		}
		return 0
	})
	return out, nil
}

// slotRow builds a group's output document, as groupSpec.result does.
func (s *bgSpec) slotRow(sl *bgSlot) Row {
	var w builder
	w.begin()
	if s.count != "" {
		w.elem(s.count, sl.accs[0].result(accCount))
		return Row{Doc: w.end()}
	}
	w.elem("_id", sl.id)
	for i := range s.accs {
		w.elem(s.accs[i].name, sl.accs[i].result(s.accs[i].op))
	}
	return Row{Doc: w.end(), ID: sl.key}
}
