package query

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The lastpoint rewrite (design section 5.4, ts-performance-phase2.md 4.3):
//
//	[{$sort: {<time>: -1}}, {$group: {_id: <constants, meta paths, $ifNull of them>,
//	    f: {$first: <path>}, t: {$max: "$<time>"}, ...}}]
//
// The sort orders rows newest first and breaks ties by Row.ID, so each
// group's $first values come from its row with the greatest time and,
// among those, the least Row.ID, and the groups come out in that row's
// sort order. $max of the time field is that row's time too, which is
// what SQL's MAX(time) with bare columns translates to. Per entity that
// row is in its newest window with a visible row: from the newest stored
// part's header and statistics when its last row stands alone at its
// time, by decoding that part otherwise, or by merging the window with
// its unsealed rows. A string field comes from the header when its
// summary shows one value in every row (ts-performance-phase2.md 3.5), as
// tsbench's $first of measurement does. View.NewestParts finds the newest window's parts
// with one seek per entity. The ascending form with $last orders its
// groups by their oldest rows, which this rewrite does not track, and
// $min of the time field needs the oldest row; both run as row plans.

// lpSpec is an eligible lastpoint pipeline.
type lpSpec struct {
	g    *groupSpec
	accs []lpAcc
}

// lpAcc is one $first of the time field, a top-level measurement field or
// a meta path, or $max of the time field.
type lpAcc struct {
	name  string
	src   accSrc // srcTime, srcField, or srcNone for a meta path
	field string
	path  []string
	fid   uint32
	known bool
	col   int
}

// newLPSpec returns the lastpoint form of a $sort and the $group after it.
func newLPSpec(sort *stage, g *groupSpec, o catalog.TimeSeriesOptions) (*lpSpec, bool) {
	if sort.name != "$sort" || len(sort.sort) != 1 || sort.sort[0].Field != o.TimeField || !sort.sort[0].Desc || sort.topK > 0 {
		return nil, false
	}
	key := &bgSpec{o: o}
	if !key.keyOK(g.id) || len(key.truncs) > 0 {
		return nil, false
	}
	s := &lpSpec{g: g}
	for _, f := range g.fields {
		p, ok := f.expr.(pathExpr)
		if !ok || len(p.parts) == 0 {
			return nil, false
		}
		switch f.op {
		case "$first":
		case "$max":
			if len(p.parts) != 1 || p.parts[0] != o.TimeField {
				return nil, false
			}
		default:
			return nil, false
		}
		a := lpAcc{name: f.name, col: -1}
		switch {
		case isMetaPath(p.parts[0], o.MetaField):
			a.src, a.path = srcNone, p.parts
		case len(p.parts) != 1:
			return nil, false
		case p.parts[0] == o.TimeField:
			a.src = srcTime
		default:
			a.src, a.field = srcField, p.parts[0]
		}
		s.accs = append(s.accs, a)
	}
	return s, true
}

func (s *lpSpec) fieldNames() []string {
	out := []string{}
	for _, a := range s.accs {
		if a.src == srcField && !slices.Contains(out, a.field) {
			out = append(out, a.field)
		}
	}
	return out
}

// lpRow is one entity's newest visible row.
type lpRow struct {
	ent  *tsEnt
	ts   int64
	id   []byte
	vals []bson.RawValue
}

// newer reports whether a sorts before b newest first: a later time, or
// the same time and a lesser Row.ID.
func (a *lpRow) newer(b *lpRow) bool {
	if a.ts != b.ts {
		return a.ts > b.ts
	}
	return bytes.Compare(a.id, b.id) < 0
}

// lpNewest is the newest window with stored parts of one entity.
type lpNewest struct {
	win   int64
	part  int64
	parts []bufPart
}

// runLastpoint returns the rewritten $group's output rows and the bytes
// their slots hold charged.
func (p *tsPlan) runLastpoint(x *Exec) ([]Row, int64, error) {
	rd, err := p.openRead(x, x.readParams(), p.lp.fieldNames(), nil, tsMinTime)
	if err != nil {
		return nil, 0, err
	}
	defer rd.close()
	lp := &lpSpec{g: p.lp.g, accs: slices.Clone(p.lp.accs)}
	for i := range lp.accs {
		a := &lp.accs[i]
		if a.src == srcField {
			if id, ok := p.c.Fields().ID(a.field); ok {
				a.fid, a.known, a.col = id, true, slices.Index(rd.fields, id)
			}
		}
	}
	newest, err := p.newestParts(rd)
	if err != nil {
		return nil, 0, rd.readErr(err)
	}
	sc := newScanner(rd)
	type slot struct {
		key []byte
		id  bson.RawValue
		row *lpRow
	}
	index := make(map[string]*slot)
	var slots []*slot
	var charged int64
	// The key reads only meta paths and constants (keyOK refused any
	// $dateTrunc), so the document it is evaluated on holds the meta
	// alone, in one buffer reused across entities. g.key returns a fresh
	// key, and idv is cloned before the buffer is reused.
	var kw builder
	for _, te := range rd.ents {
		row, err := lp.newest(sc, te, newest[te.ver])
		if err != nil {
			return nil, charged, err
		}
		if row == nil {
			continue
		}
		kw.b, kw.starts = kw.b[:0], kw.starts[:0]
		kw.begin()
		if te.meta.Type != 0 && p.tso.MetaField != "" {
			kw.elem(p.tso.MetaField, te.meta)
		}
		key, idv, err := lp.g.key(kw.end())
		if err != nil {
			return nil, charged, err
		}
		sl := index[string(key)]
		if sl == nil {
			sl = &slot{key: key, id: bson.RawValue{Type: idv.Type, Value: clone(idv.Value)}, row: row}
			index[string(key)] = sl
			slots = append(slots, sl)
			cost := int64(2*len(key)+len(idv.Value)+len(row.id)) + 8*int64(len(lp.accs)) + 8 + 48
			for _, v := range row.vals {
				cost += int64(len(v.Value))
			}
			charged += cost
			if err := x.mem.Grow("$group", cost); err != nil {
				return nil, charged, err
			}
		} else if row.newer(sl.row) {
			sl.row = row
		}
	}
	slices.SortFunc(slots, func(a, b *slot) int {
		switch {
		case a.row.newer(b.row):
			return -1
		case b.row.newer(a.row):
			return 1
		}
		return 0
	})
	out := make([]Row, len(slots))
	var w builder
	for i, sl := range slots {
		n := 4 + 1 + 5 + len(sl.id.Value)
		for j, a := range lp.accs {
			n += 2 + len(a.name) + len(sl.row.vals[j].Value)
		}
		w.b, w.starts = make([]byte, 0, n), w.starts[:0]
		w.begin()
		w.elem("_id", sl.id)
		for j, a := range lp.accs {
			w.elem(a.name, sl.row.vals[j])
		}
		out[i] = Row{Doc: w.end(), ID: sl.key}
	}
	return out, charged, nil
}

// newestParts reads each entity's newest window with stored parts in
// [te.lo, rd.to] through View.NewestParts. NewestParts has no lower
// bound, so parts that end before te.lo are dropped here. When the
// window may hold a delete marker it hands over every part of the entity
// in time order, and only the newest window's parts are kept.
func (p *tsPlan) newestParts(rd *tsRead) (map[uint64]*lpNewest, error) {
	newest := make(map[uint64]*lpNewest, len(rd.ents))
	if rd.from > rd.to || len(rd.ents) == 0 {
		return newest, nil
	}
	// One lpNewest per entity and the copied column headers come from
	// shared chunks, so thousands of entities cost a few allocations. A
	// full chunk is replaced, never grown, so earlier pointers into it
	// stay valid.
	slab := make([]lpNewest, 0, len(rd.ents))
	var cols []tscodec.ColumnHeader
	err := rd.v.NewestParts(rd.set, rd.to, func(ref *tsstore.ChunkRef) error {
		te := rd.set[ref.Entity]
		if te == nil || ref.Header.MaxTime < te.lo {
			return nil
		}
		n := newest[ref.Entity]
		switch {
		case n == nil:
			if len(slab) == cap(slab) {
				slab = make([]lpNewest, 0, 64)
			}
			slab = append(slab, lpNewest{win: ref.Window, part: ref.Partition})
			n = &slab[len(slab)-1]
			newest[ref.Entity] = n
		case ref.Window > n.win:
			n.win, n.part, n.parts = ref.Window, ref.Partition, n.parts[:0]
		case ref.Window < n.win:
			return nil
		}
		h := *ref.Header
		if len(h.Cols) > cap(cols)-len(cols) {
			cols = make([]tscodec.ColumnHeader, 0, max(len(h.Cols)*min(len(rd.ents), 256), len(h.Cols)))
		}
		at := len(cols)
		cols = append(cols, h.Cols...)
		h.Cols = cols[at:len(cols):len(cols)]
		n.parts = append(n.parts, bufPart{num: ref.Part, h: h})
		return rd.checkDeadline()
	})
	return newest, err
}

// newest finds te's newest visible row. It looks at the windows newer
// than te's newest window with stored parts, which hold only unsealed
// rows, and at that window itself; when none of them holds a visible row,
// older windows may, and their parts were not kept, so it scans the whole
// entity.
func (s *lpSpec) newest(sc *tsScanner, te *tsEnt, nw *lpNewest) (*lpRow, error) {
	rd := sc.rd
	var wins []int64
	for w := range rd.heads[te.ver] {
		if nw == nil || w >= nw.win {
			wins = append(wins, w)
		}
	}
	if nw != nil && !slices.Contains(wins, nw.win) {
		wins = append(wins, nw.win)
	}
	slices.Sort(wins)
	slices.Reverse(wins)
	sink := &lpSink{s: s, te: te}
	for _, w := range wins {
		var parts []bufPart
		if nw != nil && nw.win == w {
			parts = nw.parts
		}
		k := ukey{part: rd.c.Partition(w), ent: te.ver, win: w}
		if hw := rd.heads[te.ver][w]; hw != nil {
			if err := sc.merged(te, k, parts, hw, sink); err != nil {
				return nil, err
			}
		} else if err := s.fromParts(sc, te, k, parts, sink); err != nil {
			return nil, err
		}
		if sink.best != nil {
			return sink.best, nil
		}
	}
	if nw == nil && len(wins) == len(rd.heads[te.ver]) {
		return nil, nil
	}
	if err := sc.run([]*tsEnt{te}, sink); err != nil {
		return nil, err
	}
	return sink.best, nil
}

// fromParts finds the newest visible row among the stored parts of a
// window without unsealed rows, newest part first.
func (s *lpSpec) fromParts(sc *tsScanner, te *tsEnt, k ukey, parts []bufPart, sink *lpSink) error {
	rd := sc.rd
	for i := len(parts) - 1; i >= 0 && sink.best == nil; i-- {
		p := &parts[i]
		h := &p.h
		if h.MaxTime < te.lo || h.MinTime > rd.to {
			continue
		}
		if h.MaxTime <= rd.to && h.Flags&tscodec.FlagDuplicates == 0 && rd.headers && s.headerOK(h, rd.strStats) {
			if err := rd.x.chargeRows(1); err != nil {
				return err
			}
			rd.x.countBlocks(0, 0, 1, 0)
			// The row ID (28 bytes) and the values share one buffer.
			n := 28
			for i := range s.accs {
				n += s.accs[i].headerSize(h)
			}
			buf := make([]byte, 0, n)
			buf = appendRowID(buf, te.ver, h.MaxTime, 0, uint32(p.num)*partStride+h.Rows-1)
			row := &lpRow{ent: te, ts: h.MaxTime, id: buf[:len(buf):len(buf)], vals: make([]bson.RawValue, len(s.accs))}
			for i := range s.accs {
				row.vals[i], buf = s.accs[i].headerValue(te, h, buf)
			}
			sink.offer(row)
			return nil
		}
		ref := tsstore.ChunkRef{Entity: k.ent, Partition: k.part, Window: k.win, Part: p.num}
		body, err := rd.v.Body(&ref)
		if err != nil {
			return err
		}
		if err := tscodec.Decode(h, body, rd.fields, &sc.blk); err != nil {
			return err
		}
		rd.x.countBlocks(0, 1, 0, 0)
		off := trimRows(&sc.blk, te.lo, rd.to)
		if sc.blk.N == 0 {
			continue
		}
		u := tsUnit{ent: te, k: k, num: p.num, hdr: h, blk: &sc.blk, base: int64(p.num)*partStride + int64(off)}
		if err := sink.block(&u); err != nil {
			return err
		}
	}
	return nil
}

// headerOK reports whether the newest row's values come from statistics:
// every field the $first list reads is in every row of the part, or in
// none, and is a number, a date or, with strStats, a string column whose
// summary holds one value.
func (s *lpSpec) headerOK(h *tscodec.Header, strStats bool) bool {
	for _, a := range s.accs {
		if a.src != srcField || !a.known {
			continue
		}
		ch, ok := h.Col(a.fid)
		if !ok {
			continue
		}
		if ch.Stats.Present != h.Rows {
			return false
		}
		switch {
		case intStatsKind(ch.Kind), ch.Kind == tscodec.KindDouble:
		case ch.Kind == tscodec.KindString && strStats && ch.Stats.Str.Exact() && ch.Stats.Str.Distinct == 1:
		default:
			return false
		}
	}
	return true
}

// headerSize is the bytes headerValue appends to buf for a.
func (a *lpAcc) headerSize(h *tscodec.Header) int {
	switch a.src {
	case srcTime:
		return 8
	case srcField:
		if ch, ok := h.Col(a.fid); ok && a.known {
			if ch.Kind == tscodec.KindString {
				return 5 + len(ch.Stats.Str.Val(0))
			}
			return 8
		}
	}
	return 0
}

// headerValue is the value of a's field in the last row of the part h
// describes, which headerOK accepted. A time, number or string goes into
// buf, whose extended form it also returns; the value is the bytes dateV,
// f64, statValue and strV would give.
func (a *lpAcc) headerValue(te *tsEnt, h *tscodec.Header, buf []byte) (bson.RawValue, []byte) {
	switch a.src {
	case srcTime:
		return appendLE(buf, bson.TypeDateTime, uint64(h.MaxTime), 8)
	case srcNone:
		return metaValue(te, a.path), buf
	}
	if !a.known {
		return nullV, buf
	}
	ch, ok := h.Col(a.fid)
	if !ok {
		return nullV, buf
	}
	switch ch.Kind {
	case tscodec.KindString:
		at := len(buf)
		buf = appendStrValue(buf, ch.Stats.Str.Val(0))
		return bson.RawValue{Type: bson.TypeString, Value: buf[at:len(buf):len(buf)]}, buf
	case tscodec.KindDouble:
		return appendLE(buf, bson.TypeDouble, math.Float64bits(ch.Stats.FLast), 8)
	case tscodec.KindInt32:
		return appendLE(buf, bson.TypeInt32, uint64(uint32(int32(ch.Stats.ILast))), 4)
	case tscodec.KindDate:
		return appendLE(buf, bson.TypeDateTime, uint64(ch.Stats.ILast), 8)
	}
	return appendLE(buf, bson.TypeInt64, uint64(ch.Stats.ILast), 8)
}

// appendLE appends the low size bytes of v, little-endian, to buf and
// returns them as a value of type t.
func appendLE(buf []byte, t bson.Type, v uint64, size int) (bson.RawValue, []byte) {
	at := len(buf)
	if size == 4 {
		buf = binary.LittleEndian.AppendUint32(buf, uint32(v))
	} else {
		buf = binary.LittleEndian.AppendUint64(buf, v)
	}
	return bson.RawValue{Type: t, Value: buf[at:len(buf):len(buf)]}, buf
}

// metaValue is $first of a meta path: the path's value in the row's meta,
// null when missing.
func metaValue(te *tsEnt, path []string) bson.RawValue {
	if te.meta.Type == 0 {
		return nullV
	}
	var w builder
	w.begin()
	w.elem(path[0], te.meta)
	v := aggPath(w.end(), path)
	if v.Type == 0 {
		return nullV
	}
	return bson.RawValue{Type: v.Type, Value: clone(v.Value)}
}

// lpSink keeps the newest row of the blocks it is given.
type lpSink struct {
	s    *lpSpec
	te   *tsEnt
	best *lpRow
}

func (k *lpSink) skip(ukey) bool                          { return false }
func (k *lpSink) prune(*tscodec.Header) bool              { return false }
func (k *lpSink) fromHeader(*tsEnt, *tscodec.Header) bool { return false }
func (k *lpSink) header(*tsUnit) error                    { return nil }

func (k *lpSink) offer(r *lpRow) {
	if k.best == nil || r.newer(k.best) {
		k.best = r
	}
}

// block offers the first row of the block's newest time: rows of one time
// come in Row.ID order, so it has the least Row.ID among them.
func (k *lpSink) block(u *tsUnit) error {
	b := u.blk
	r := b.N - 1
	for r > 0 && b.Time[r-1] == b.Time[b.N-1] {
		r--
	}
	ts := b.Time[r]
	if k.best != nil && k.best.ts > ts {
		return nil
	}
	seq, rowNum := u.rowSeq(r)
	row := &lpRow{ent: u.ent, ts: ts, id: appendRowID(nil, u.ent.ver, ts, seq, rowNum)}
	if k.best != nil && !row.newer(k.best) {
		return nil
	}
	row.vals = make([]bson.RawValue, 0, len(k.s.accs))
	for _, a := range k.s.accs {
		var v bson.RawValue
		switch a.src {
		case srcTime:
			v = dateV(ts)
		case srcNone:
			v = metaValue(u.ent, a.path)
		default:
			if a.known && a.col >= 0 {
				v = b.Value(a.col, r)
			}
			if v.Type == 0 {
				v = nullV
			} else {
				v = bson.RawValue{Type: v.Type, Value: clone(v.Value)}
			}
		}
		row.vals = append(row.vals, v)
	}
	k.best = row
	return nil
}
