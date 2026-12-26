package tsstore

import (
	"cmp"
	"slices"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// The merge of one entity's window (design 3.5, 4.6 step 3, 4.7). The
// sealer and every read use mergeWindow, so a read through tails, a read
// that scans the head and a sealed chunk always agree.
//
// Rules:
//   - A head row whose epoch is at or below the highest absorbed gen of
//     the window's parts is already in them and is dropped.
//   - A delete marker hides the window's chunk rows in [from, to] of parts
//     whose absorbed gen is below the marker's epoch, and the head rows in
//     [from, to] that precede it in (cmdseq, row) order.
//   - Rows come out in time order; at equal times chunk rows come first,
//     then head rows in (cmdseq, row) order.
//   - For TS.* keys (supersede) the last row of each timestamp wins.

// urow is one unsealed row of one entity's window: a head row, or the
// same row taken from a tail. Rows of a window are kept in (cmdseq, row)
// order, which for tail rows is commit order.
type urow struct {
	ts     int64
	gen    uint32
	cmdSeq uint64
	row    uint32
	kind   tscodec.RowKind
	to     int64
	vals   []tscodec.FieldValue
}

// mpart is one stored part of a window, decoded.
type mpart struct {
	num uint16
	hdr tscodec.Header
	blk *tscodec.Block
}

// mrow is one row of a merged window.
type mrow struct {
	ts   int64
	vals []tscodec.FieldValue
}

func maxAbsorbed(parts []mpart) int64 {
	m := int64(-1)
	for i := range parts {
		m = max(m, int64(parts[i].hdr.AbsorbedGen))
	}
	return m
}

// liveRows drops the rows the parts already absorbed.
func liveRows(rows []urow, maxAbs int64) []urow {
	if maxAbs < 0 {
		return rows
	}
	out := make([]urow, 0, len(rows))
	for _, r := range rows {
		if int64(r.gen) > maxAbs {
			out = append(out, r)
		}
	}
	return out
}

type marker struct {
	ord      int
	gen      uint32
	from, to int64
}

func markersOf(rows []urow) []marker {
	var ms []marker
	for i, r := range rows {
		if r.kind == tscodec.RowDelete {
			ms = append(ms, marker{ord: i, gen: r.gen, from: r.ts, to: r.to})
		}
	}
	return ms
}

// mergeWindow merges a window's parts with its unsealed rows. rows must
// already exclude what the parts absorbed (liveRows) and be in (cmdseq,
// row) order. The result's values alias parts and rows.
func mergeWindow(parts []mpart, rows []urow, supersede bool) []mrow {
	ms := markersOf(rows)
	type src struct {
		m    mrow
		head bool
	}
	n := len(rows)
	for i := range parts {
		n += parts[i].blk.N
	}
	all := make([]src, 0, n)
	for i := range parts {
		p := &parts[i]
		b := p.blk
		for r := range b.N {
			ts := b.Time[r]
			if slices.ContainsFunc(ms, func(m marker) bool { return m.gen > p.hdr.AbsorbedGen && ts >= m.from && ts <= m.to }) {
				continue
			}
			all = append(all, src{m: mrow{ts: ts, vals: blockRow(b, r, nil)}})
		}
	}
	for i, r := range rows {
		if r.kind != tscodec.RowSample {
			continue
		}
		if slices.ContainsFunc(ms, func(m marker) bool { return m.ord > i && r.ts >= m.from && r.ts <= m.to }) {
			continue
		}
		all = append(all, src{m: mrow{ts: r.ts, vals: r.vals}, head: true})
	}
	slices.SortStableFunc(all, func(a, b src) int {
		if c := cmp.Compare(a.m.ts, b.m.ts); c != 0 {
			return c
		}
		switch {
		case !a.head && b.head:
			return -1
		case a.head && !b.head:
			return 1
		}
		return 0
	})
	out := make([]mrow, 0, len(all))
	for i, x := range all {
		if supersede && i+1 < len(all) && all[i+1].m.ts == x.m.ts {
			continue
		}
		out = append(out, x.m)
	}
	return out
}

// sortBySeq orders rows by (cmdseq, row), the order mergeWindow needs.
func sortBySeq(rows []urow) {
	slices.SortStableFunc(rows, func(a, b urow) int {
		if c := cmp.Compare(a.cmdSeq, b.cmdSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.row, b.row)
	})
}

// builtPart is one part the sealer writes.
type builtPart struct {
	hdr  tscodec.Header
	head []byte // encoded header
	body []byte
}

// partBuilder cuts rows that arrive in time order into parts.
type partBuilder struct {
	b        *tscodec.Builder
	cap      int
	absorbed uint32
	merged   bool
	parts    []builtPart
	err      error
}

func newPartBuilder(capBytes int, absorbed uint32, merged bool) *partBuilder {
	return &partBuilder{b: tscodec.NewBuilder(), cap: capBytes, absorbed: absorbed, merged: merged}
}

func (pb *partBuilder) add(ts int64, vals []tscodec.FieldValue) {
	if pb.err != nil {
		return
	}
	pb.b.Add(ts, vals)
	if pb.b.Full(pb.cap) {
		pb.cut()
	}
}

func (pb *partBuilder) cut() {
	if pb.b.Rows() == 0 || pb.err != nil {
		return
	}
	h, body, err := pb.b.Finish(pb.absorbed)
	if err != nil {
		pb.err = err
		return
	}
	if pb.merged {
		h.Flags |= tscodec.FlagMerged
	}
	pb.parts = append(pb.parts, builtPart{hdr: h, head: h.Append(nil), body: body})
	pb.b.Reset()
}

func (pb *partBuilder) finish() ([]builtPart, error) {
	pb.cut()
	return pb.parts, pb.err
}

// partHeaders returns the headers of entity ent's parts in window w
// through r, in part order, with no body read. take, when set, is
// charged the bytes read.
func (c *Collection) partHeaders(r store.Reader, o store.IterOpts, ent uint64, w int64, take func(int)) ([]mpart, error) {
	lo, hi := layout.TSEntityChunkBounds(c.id, c.Partition(w), layout.ChunkHeader, ent, w, w)
	it := r.Iter(store.CFTS, lo, hi, o)
	defer it.Close()
	var parts []mpart
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, _, _, _, _, num, ok := layout.SplitTSChunkKey(it.Key())
		if !ok {
			continue
		}
		mp := mpart{num: num}
		if err := tscodec.ParseHeader(it.Value(), &mp.hdr); err != nil {
			return nil, err
		}
		if take != nil {
			take(len(it.Key()) + len(it.Value()))
		}
		parts = append(parts, mp)
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return parts, nil
}

// readParts returns the stored parts of entity ent in window w through r,
// decoded with fields (nil: every field). take, when set, is charged the
// bytes read.
func (c *Collection) readParts(r store.Reader, o store.IterOpts, ent uint64, w int64, fields []uint32, take func(int)) ([]mpart, error) {
	p := c.Partition(w)
	parts, err := c.partHeaders(r, o, ent, w, take)
	if err != nil {
		return nil, err
	}
	for i := range parts {
		mp := &parts[i]
		key := layout.TSChunkKey(nil, c.id, p, layout.ChunkBody, ent, w, mp.num)
		body, ok, err := r.Get(store.CFTS, key)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, corrupt("chunk body %x is missing", key)
		}
		if take != nil {
			take(len(key) + len(body))
		}
		mp.blk = new(tscodec.Block)
		if err := tscodec.Decode(&mp.hdr, body, fields, mp.blk); err != nil {
			return nil, err
		}
	}
	return parts, nil
}
