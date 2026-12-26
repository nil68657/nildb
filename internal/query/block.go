package query

import (
	"cmp"
	"encoding/binary"
	"math"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Shared pieces of the time-series read path (design sections 5.2 to
// 5.5): unit keys and scan positions, row ids, the numeric order the block
// operators share with internal/doc, and block trimming.

// tsMinTime and tsMaxTime bound the timestamps tsstore stores and reads,
// in Unix milliseconds.
const (
	tsMinTime int64 = -1 << 62
	tsMaxTime int64 = 1 << 62
)

// ukey names one (partition, entity, window) of a scan. Every scan visits
// units in this order, which is the order rows reach later stages.
type ukey struct {
	part int64
	ent  uint64
	win  int64
}

func (a ukey) cmp(b ukey) int {
	if c := cmp.Compare(a.part, b.part); c != 0 {
		return c
	}
	if c := cmp.Compare(a.ent, b.ent); c != 0 {
		return c
	}
	return cmp.Compare(a.win, b.win)
}

// gpos is a row's scan position: its unit, then its index in the window.
// $first, $last, the tie rule of $min and $max, and the order of $group's
// output follow it, so a plan gives the same answer on any number of
// workers.
type gpos struct {
	k   ukey
	idx int64
}

func (a gpos) less(b gpos) bool {
	if c := a.k.cmp(b.k); c != 0 {
		return c < 0
	}
	return a.idx < b.idx
}

// headSeq is the sequence of an unsealed row: the writing command's cmdseq,
// the row's index in that command, and the epoch it was written under.
// Sequences compare as the pair (cmdseq, row), never packed (design 3.5).
type headSeq struct {
	cmdSeq uint64
	row    uint32
	gen    uint32
}

func (a headSeq) before(b headSeq) bool {
	if a.cmdSeq != b.cmdSeq {
		return a.cmdSeq < b.cmdSeq
	}
	return a.row < b.row
}

// partStride spaces the row numbers of a window's parts in Row.ID: a part
// holds at most tscodec.MaxPartRows rows, so part*partStride + row is
// unique in its window, grows with time, and does not depend on which
// parts a query's time range reaches.
const partStride = tscodec.MaxPartRows

// rowIDLen is the length of a time-series Row.ID.
const rowIDLen = 28

// appendRowID appends a time-series Row.ID (design 5.5):
// | version (8) | t8(ts) (8) | cmdseq (8) | row (4) |. A sealed row has
// cmdseq 0, so it sorts before an unsealed row of the same time.
func appendRowID(dst []byte, ver uint64, ts int64, seq uint64, row uint32) []byte {
	dst = binary.BigEndian.AppendUint64(dst, ver)
	dst = layout.AppendTime(dst, ts)
	dst = binary.BigEndian.AppendUint64(dst, seq)
	return binary.BigEndian.AppendUint32(dst, row)
}

// cmpNums orders two numbers as doc.Compare does: exactly across int64 and
// double, with NaN below every other number and equal to itself.
func cmpNums(a, b num) int {
	switch {
	case a.isInt() && b.isInt():
		return cmp.Compare(a.i, b.i)
	case !a.isInt() && !b.isInt():
		return cmpFloats(a.f, b.f)
	case a.isInt():
		return cmpIntFloat(a.i, b.f)
	}
	return -cmpIntFloat(b.i, a.f)
}

func cmpFloats(x, y float64) int {
	xn, yn := math.IsNaN(x), math.IsNaN(y)
	switch {
	case xn && yn:
		return 0
	case xn:
		return -1
	case yn:
		return 1
	case x < y:
		return -1
	case x > y:
		return 1
	}
	return 0
}

// cmpIntFloat compares an int64 with a double exactly.
func cmpIntFloat(i int64, f float64) int {
	switch {
	case math.IsNaN(f):
		return 1
	case f >= 9223372036854775808.0:
		return -1
	case f < -9223372036854775808.0:
		return 1
	}
	t := math.Trunc(f)
	if c := cmp.Compare(i, int64(t)); c != 0 {
		return c
	}
	switch frac := f - t; {
	case frac > 0:
		return -1
	case frac < 0:
		return 1
	}
	return 0
}

func (n num) isNaN() bool { return n.kind == bson.TypeDouble && math.IsNaN(n.f) }

// numericKind reports a column kind whose values are numbers.
func numericKind(k tscodec.Kind) bool {
	return k == tscodec.KindInt32 || k == tscodec.KindInt64 || k == tscodec.KindDouble
}

// intStatsKind reports a column kind whose header stats are the I fields.
func intStatsKind(k tscodec.Kind) bool {
	return k == tscodec.KindInt32 || k == tscodec.KindInt64 || k == tscodec.KindDate
}

// colNum reads row r of a numeric column.
func colNum(c *tscodec.Column, r int) num {
	switch c.Kind {
	case tscodec.KindInt32:
		return num{kind: bson.TypeInt32, i: c.Ints[r]}
	case tscodec.KindInt64:
		return num{kind: bson.TypeInt64, i: c.Ints[r]}
	}
	return num{kind: bson.TypeDouble, f: c.Floats[r]}
}

// statValue is a header statistic of an integer-stats column as a BSON
// value of the column's kind.
func statValue(k tscodec.Kind, v int64) bson.RawValue {
	switch k {
	case tscodec.KindInt32:
		return i32(int32(v))
	case tscodec.KindDate:
		return dateV(v)
	}
	return i64(v)
}

// trimRows keeps the rows of b in [from, to] and returns how many it cut
// from the front. Times are sorted, so the kept rows are one run.
func trimRows(b *tscodec.Block, from, to int64) int {
	lo, hi := 0, b.N
	for lo < hi && b.Time[lo] < from {
		lo++
	}
	for hi > lo && b.Time[hi-1] > to {
		hi--
	}
	if lo == 0 && hi == b.N {
		return 0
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
	return lo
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

// rowVals appends the values of row r of b, one per column that has one.
// KindBSON values alias b.
func rowVals(b *tscodec.Block, r int, dst []tscodec.FieldValue) []tscodec.FieldValue {
	for ci := range b.Cols {
		if b.Cols[ci].Has(r) {
			dst = append(dst, tscodec.FieldValue{Field: b.Cols[ci].Field, V: b.Value(ci, r)})
		}
	}
	return dst
}
