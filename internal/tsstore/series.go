package tsstore

import (
	"slices"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// Series reads one entity's rows in [from, to], chunks and head merged,
// markers and supersession applied, in time order, one block per chunk
// part or tail segment. With reverse the blocks come newest first; the
// rows inside each block stay in ascending time order, so a REVRANGE
// walks each block backwards. Series reads partitions in the order it
// emits them and returns fn's first error, so a reverse read that stops
// early reads no older partition than it needs.
//
// The range starts at Clamp(e) at the earliest. headerOK lets the caller
// take a whole stored part from its header instead: for a part inside
// the range whose window holds no unsealed row in the range, fn then
// gets b == nil. h describes the block; for a block that is not one
// stored part (a tail segment, or a window merged with its unsealed
// rows) it is the header those rows would have, with AbsorbedGen 0.
// Columns follow fields (nil: every field the block has, in field-id
// order). h and b stay valid until fn returns.
//
// Series is a Cursor over one entity; read many series of one view
// through one Cursor.
func (v *View) Series(e *Entity, from, to int64, reverse bool, fields []uint32,
	headerOK func(*tscodec.Header) bool, fn func(h *tscodec.Header, b *tscodec.Block) error) error {
	return v.series(e, from, to, reverse, fields, headerOK, true, fn)
}

// winData is one window of a Series read.
type winData struct {
	w     int64
	parts []mpart // headers; bodies decoded on demand
	rows  []urow  // unsealed rows from a head scan, in (cmdseq, row) order
	items []copyItem
	tail  bool // rows come from items
}

// series is Series without the clamp when clampIt is false.
func (v *View) series(e *Entity, from, to int64, reverse bool, fields []uint32,
	headerOK func(*tscodec.Header) bool, clampIt bool, fn func(*tscodec.Header, *tscodec.Block) error) error {
	cu := v.Cursor([]*Entity{e}, from, to)
	defer cu.Close()
	return cu.series(e, from, to, reverse, fields, headerOK, clampIt, fn)
}

// entityHeaders reads the headers of entity ent's parts in partition p
// for windows [wlo, whi] through an iterator of its own.
func (v *View) entityHeaders(ent uint64, p, wlo, whi int64, fn func(w int64, mp mpart)) error {
	lo, hi := layout.TSEntityChunkBounds(v.c.id, p, layout.ChunkHeader, ent, wlo, whi)
	it := v.r.Iter(store.CFTS, lo, hi, v.hio)
	defer it.Close()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, _, _, _, w, num, ok := layout.SplitTSChunkKey(it.Key())
		if !ok {
			continue
		}
		v.take(len(it.Key()) + len(it.Value()))
		mp := mpart{num: num}
		if err := tscodec.ParseHeader(it.Value(), &mp.hdr); err != nil {
			return err
		}
		mp.hdr.Cols = slices.Clone(mp.hdr.Cols)
		fn(w, mp)
	}
	return it.Err()
}

type emitter struct {
	v        *View
	ent      uint64
	from, to int64
	fields   []uint32
	reverse  bool
	fn       func(*tscodec.Header, *tscodec.Block) error
	blk      tscodec.Block
}

func (em *emitter) window(wd *winData, fieldSet map[uint32]bool, headerOK func(*tscodec.Header) bool) error {
	maxAbs := maxAbsorbed(wd.parts)
	var rows []urow
	var items []copyItem
	if wd.tail {
		for _, it := range wd.items {
			if maxAbs < 0 || int64(it.gen) > maxAbs {
				items = append(items, it)
			}
		}
	} else {
		rows = liveRows(wd.rows, maxAbs)
	}
	if len(rows) == 0 && len(items) == 0 {
		return em.parts(wd, headerOK)
	}
	if len(wd.parts) == 0 && len(items) > 0 && em.tailInOrder(items) {
		return em.tailBlocks(items)
	}
	if err := em.decodeParts(wd); err != nil {
		return err
	}
	if wd.tail {
		rows = copyItemsToRows(items, fieldSet)
	} else if fieldSet != nil {
		for i := range rows {
			rows[i].vals = slices.DeleteFunc(slices.Clone(rows[i].vals), func(fv tscodec.FieldValue) bool { return !fieldSet[fv.Field] })
		}
	}
	merged := mergeWindow(wd.parts, rows, em.v.c.redis)
	lo, hi := 0, len(merged)
	for lo < hi && merged[lo].ts < em.from {
		lo++
	}
	for hi > lo && merged[hi-1].ts > em.to {
		hi--
	}
	return em.rows(merged[lo:hi])
}

// parts emits the window's stored parts as they are.
func (em *emitter) parts(wd *winData, headerOK func(*tscodec.Header) bool) error {
	n := len(wd.parts)
	for i := range n {
		j := i
		if em.reverse {
			j = n - 1 - i
		}
		mp := &wd.parts[j]
		h := &mp.hdr
		if h.MaxTime < em.from || h.MinTime > em.to {
			continue
		}
		if h.MinTime >= em.from && h.MaxTime <= em.to && headerOK != nil && headerOK(h) {
			if err := em.fn(h, nil); err != nil {
				return err
			}
			continue
		}
		body, err := em.body(wd, mp.num)
		if err != nil {
			return err
		}
		if err := tscodec.Decode(h, body, em.fields, &em.blk); err != nil {
			return err
		}
		trimBlock(&em.blk, em.from, em.to)
		if em.blk.N == 0 {
			continue
		}
		if err := em.fn(h, &em.blk); err != nil {
			return err
		}
	}
	return nil
}

func (em *emitter) body(wd *winData, num uint16) ([]byte, error) {
	c := em.v.c
	key := layout.TSChunkKey(nil, c.id, c.Partition(wd.w), layout.ChunkBody, em.ent, wd.w, num)
	b, ok, err := em.v.r.Get(store.CFTS, key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, corrupt("chunk body %x is missing", key)
	}
	em.v.take(len(key) + len(b))
	return b, nil
}

// decodeParts decodes the bodies of the window's parts for a merge.
func (em *emitter) decodeParts(wd *winData) error {
	for i := range wd.parts {
		mp := &wd.parts[i]
		if mp.blk != nil {
			continue
		}
		body, err := em.body(wd, mp.num)
		if err != nil {
			return err
		}
		mp.blk = new(tscodec.Block)
		if err := tscodec.Decode(&mp.hdr, body, em.fields, mp.blk); err != nil {
			return err
		}
	}
	return nil
}

// tailInOrder reports whether the window's tail segments can be emitted
// as they are: no marker, segments that do not overlap in time, and for
// TS.* keys no timestamp twice.
func (em *emitter) tailInOrder(items []copyItem) bool {
	strict := em.v.c.redis
	prev, have := int64(0), false
	for _, it := range items {
		if it.blk == nil {
			return false
		}
		b := it.blk
		for i := range b.N {
			t := b.Time[i]
			if have && (t < prev || strict && t == prev) {
				return false
			}
			prev, have = t, true
		}
	}
	return true
}

func (em *emitter) tailBlocks(items []copyItem) error {
	n := len(items)
	for i := range n {
		j := i
		if em.reverse {
			j = n - 1 - i
		}
		b := items[j].blk
		trimBlock(b, em.from, em.to)
		if b.N == 0 {
			continue
		}
		h := blockHeader(b)
		if err := em.fn(&h, b); err != nil {
			return err
		}
	}
	return nil
}

// rows emits merged rows as blocks of at most MaxPartRows rows.
func (em *emitter) rows(rows []mrow) error {
	var chunks [][]mrow
	for len(rows) > 0 {
		n := min(len(rows), tscodec.MaxPartRows)
		chunks = append(chunks, rows[:n])
		rows = rows[n:]
	}
	if em.reverse {
		slices.Reverse(chunks)
	}
	b := tscodec.NewBuilder()
	for _, ch := range chunks {
		b.Reset()
		for _, r := range ch {
			b.Add(r.ts, r.vals)
		}
		h, body, err := b.Finish(0)
		if err != nil {
			return err
		}
		if err := tscodec.Decode(&h, body, em.fields, &em.blk); err != nil {
			return err
		}
		if err := em.fn(&h, &em.blk); err != nil {
			return err
		}
	}
	return nil
}

// blockHeader summarises a decoded block: rows and time range.
func blockHeader(b *tscodec.Block) tscodec.Header {
	h := tscodec.Header{Rows: uint32(b.N)}
	if b.N > 0 {
		h.MinTime, h.MaxTime = b.Time[0], b.Time[b.N-1]
	}
	return h
}

// trimBlock keeps the rows of b in [from, to]. Times are sorted, so the
// kept rows are one contiguous run.
func trimBlock(b *tscodec.Block, from, to int64) {
	lo, hi := 0, b.N
	for lo < hi && b.Time[lo] < from {
		lo++
	}
	for hi > lo && b.Time[hi-1] > to {
		hi--
	}
	if lo == 0 && hi == b.N {
		return
	}
	n := hi - lo
	b.Time = b.Time[lo:hi]
	for i := range b.Cols {
		col := &b.Cols[i]
		if col.Present != nil {
			col.Present = shiftBits(col.Present, lo, n)
		}
		switch {
		case col.Ints != nil:
			col.Ints = col.Ints[lo:hi]
		case col.Floats != nil:
			col.Floats = col.Floats[lo:hi]
		case col.Strs != nil:
			col.Strs = col.Strs[lo:hi]
		case col.Raw != nil:
			col.Raw = col.Raw[lo:hi]
		}
		if col.Kind == tscodec.KindBool && col.Bools != nil {
			col.Bools = shiftBits(col.Bools, lo, n)
		}
	}
	b.N = n
	b.Sel = nil
}

func shiftBits(src tscodec.Bitmap, lo, n int) tscodec.Bitmap {
	out := make(tscodec.Bitmap, (n+63)/64)
	for i := range n {
		if src.Get(lo + i) {
			out.Set(i)
		}
	}
	return out
}
