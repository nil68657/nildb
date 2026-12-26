package query

import (
	"math"

	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Block accumulators (design sections 5.3 and 5.4). One accState per
// group slot and accumulator holds what sumAcc, avgAcc, minMaxAcc,
// countAcc, firstAcc and lastAcc hold, flat, and gives the same result
// types. Doubles are summed with Neumaier's method, per row inside a block
// and per part from a header's (FSum, FComp), so a block result can differ
// from the row path in the last bits. $first, $last and the tie rule of
// $min and $max follow scan positions (block.go), so partial states from
// several workers merge to the row path's answer.

type accOp uint8

const (
	accSum accOp = iota + 1
	accAvg
	accMin
	accMax
	accCount
	accFirst
	accLast
)

var accOps = map[string]accOp{"$sum": accSum, "$avg": accAvg, "$min": accMin, "$max": accMax,
	"$count": accCount, "$first": accFirst, "$last": accLast}

type accSrc uint8

const (
	srcNone  accSrc = iota // $count
	srcField               // a top-level measurement field
	srcTime                // the time field
	srcConst               // a constant, $sum only
)

// accSpec is one accumulator of a block $group.
type accSpec struct {
	name  string
	op    accOp
	src   accSrc
	field string
	cv    bson.RawValue // srcConst

	// Resolved per run against the collection's field dictionary.
	fid   uint32
	known bool // the collection has the field
	col   int  // the field's column in decoded blocks
}

// accState is one accumulator of one group slot.
type accState struct {
	kind bson.Type // widest numeric kind seen ($sum, $avg)
	isum int64
	fsum float64
	comp float64
	over bool
	n    int64

	v   bson.RawValue // $min, $max, $first, $last
	set bool
	pos gpos
}

// addNum is sumAcc.add for one number.
func (a *accState) addNum(x num) {
	if a.n == 0 {
		a.kind = bson.TypeInt32
	}
	a.n++
	a.kind = widest(a.kind, x.kind)
	switch {
	case !x.isInt():
		a.addFloat(x.f)
	case a.over:
		a.addFloat(float64(x.i))
	default:
		s, over := addInt64(a.isum, x.i)
		if over {
			a.over = true
			a.addFloat(float64(a.isum))
			a.addFloat(float64(x.i))
			a.isum = 0
		} else {
			a.isum = s
		}
	}
}

// addInts adds n integers of kind k whose exact sum is s.
func (a *accState) addInts(k bson.Type, n, s int64) {
	if n == 0 {
		return
	}
	if a.n == 0 {
		a.kind = bson.TypeInt32
	}
	a.n += n
	a.kind = widest(a.kind, k)
	if a.over {
		a.addFloat(float64(s))
		return
	}
	t, over := addInt64(a.isum, s)
	if over {
		a.over = true
		a.addFloat(float64(a.isum))
		a.addFloat(float64(s))
		a.isum = 0
		return
	}
	a.isum = t
}

func (a *accState) addFloat(f float64) {
	t := a.fsum + f
	if math.IsInf(t, 0) || math.IsNaN(t) {
		a.fsum, a.comp = t, 0
		return
	}
	if math.Abs(a.fsum) >= math.Abs(f) {
		a.comp += (a.fsum - t) + f
	} else {
		a.comp += (f - t) + a.fsum
	}
	a.fsum = t
}

// addValue is sumAcc.add for any value: numbers count, Decimal128 fails,
// everything else is ignored.
func (a *accState) addValue(v bson.RawValue) error {
	if v.Type == bson.TypeDecimal128 {
		return errDecimal
	}
	if x, ok := numOf(v); ok {
		a.addNum(x)
	}
	return nil
}

// offer gives $min, $max, $first or $last a candidate at pos and returns
// how many bytes the kept value grew by.
func (a *accState) offer(op accOp, v bson.RawValue, pos gpos) int64 {
	switch op {
	case accMin, accMax:
		if nullArg(v) {
			return 0
		}
		if a.set {
			c := exprCompare(v, a.v)
			if op == accMax {
				c = -c
			}
			if c > 0 || (c == 0 && !pos.less(a.pos)) {
				return 0
			}
		}
	case accFirst:
		if a.set && !pos.less(a.pos) {
			return 0
		}
	case accLast:
		if a.set && !a.pos.less(pos) {
			return 0
		}
	}
	if v.Type == 0 {
		v = nullV
	}
	old := len(a.v.Value)
	a.v, a.set, a.pos = bson.RawValue{Type: v.Type, Value: clone(v.Value)}, true, pos
	return int64(len(v.Value) - old)
}

// merge folds o, another worker's state of the same slot, into a.
func (a *accState) merge(op accOp, o *accState) int64 {
	switch op {
	case accCount:
		a.n += o.n
	case accSum, accAvg:
		if o.n == 0 {
			return 0
		}
		if a.n == 0 {
			a.kind = bson.TypeInt32
		}
		a.n += o.n
		a.kind = widest(a.kind, o.kind)
		if a.over || o.over {
			if !a.over {
				a.addFloat(float64(a.isum))
				a.isum, a.over = 0, true
			}
			a.addFloat(float64(o.isum))
		} else if s, over := addInt64(a.isum, o.isum); over {
			a.over = true
			a.addFloat(float64(a.isum))
			a.addFloat(float64(o.isum))
			a.isum = 0
		} else {
			a.isum = s
		}
		a.addFloat(o.fsum)
		a.addFloat(o.comp)
	default:
		if o.set {
			return a.offer(op, o.v, o.pos)
		}
	}
	return 0
}

// result is the accumulator's output value, typed as the row path types it.
func (a *accState) result(op accOp) bson.RawValue {
	switch op {
	case accCount:
		return intValue(a.n)
	case accSum:
		switch {
		case a.n == 0:
			return i32(0)
		case a.kind == bson.TypeDouble || a.over:
			return f64(float64(a.isum) + (a.fsum + a.comp))
		}
		return fitInt(a.kind, a.isum).value()
	case accAvg:
		if a.n == 0 {
			return nullV
		}
		return f64((float64(a.isum) + (a.fsum + a.comp)) / float64(a.n))
	}
	if !a.set {
		return nullV
	}
	return a.v
}

// cellValue is the value an accumulator reads from row r of b: a Date for
// the time field, the field's value, or zero when the row lacks it.
func (s *accSpec) cellValue(b *tscodec.Block, r int) bson.RawValue {
	switch s.src {
	case srcTime:
		return dateV(b.Time[r])
	case srcField:
		if s.known && s.col >= 0 {
			return b.Value(s.col, r)
		}
	case srcConst:
		return s.cv
	}
	return bson.RawValue{}
}

// addRows folds rows (indexes into b, in scan order) of one group into a.
// base is the window index of b's row 0. It returns the bytes the state
// grew by.
func (s *accSpec) addRows(a *accState, b *tscodec.Block, rows []int32, k ukey, base int64) (int64, error) {
	pos := func(r int32) gpos { return gpos{k: k, idx: base + int64(r)} }
	switch s.op {
	case accCount:
		a.n += int64(len(rows))
		return 0, nil
	case accFirst:
		return a.offer(accFirst, s.cellValue(b, int(rows[0])), pos(rows[0])), nil
	case accLast:
		r := rows[len(rows)-1]
		return a.offer(accLast, s.cellValue(b, int(r)), pos(r)), nil
	case accSum, accAvg:
		return 0, s.sumRows(a, b, rows)
	}
	return s.minMaxRows(a, b, rows, pos), nil
}

func (s *accSpec) sumRows(a *accState, b *tscodec.Block, rows []int32) error {
	switch s.src {
	case srcConst:
		if x, ok := numOf(s.cv); ok {
			for range rows {
				a.addNum(x)
			}
		} else if s.cv.Type == bson.TypeDecimal128 {
			return errDecimal
		}
		return nil
	case srcField:
	default:
		return nil // dates are not numbers
	}
	if !s.known || s.col < 0 {
		return nil
	}
	col := &b.Cols[s.col]
	switch {
	case numericKind(col.Kind):
		for _, r := range rows {
			if col.Has(int(r)) {
				a.addNum(colNum(col, int(r)))
			}
		}
	case col.Kind == tscodec.KindBSON:
		for _, r := range rows {
			if col.Has(int(r)) {
				if err := a.addValue(col.Raw[r]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// minMaxRows finds the run's least (or greatest) value, first occurrence
// first, and offers it once.
func (s *accSpec) minMaxRows(a *accState, b *tscodec.Block, rows []int32, pos func(int32) gpos) int64 {
	sign := 1
	if s.op == accMax {
		sign = -1
	}
	if s.src == srcTime {
		best := rows[0]
		for _, r := range rows[1:] {
			if c := sign * cmpInt(b.Time[r], b.Time[best]); c < 0 {
				best = r
			}
		}
		return a.offer(s.op, dateV(b.Time[best]), pos(best))
	}
	if s.src != srcField || !s.known || s.col < 0 {
		return 0
	}
	col := &b.Cols[s.col]
	best := int32(-1)
	switch {
	case col.Kind == 0:
		return 0
	case numericKind(col.Kind):
		var bv num
		for _, r := range rows {
			if !col.Has(int(r)) {
				continue
			}
			x := colNum(col, int(r))
			if best < 0 || sign*cmpNums(x, bv) < 0 {
				best, bv = r, x
			}
		}
		if best < 0 {
			return 0
		}
		return a.offer(s.op, bv.value(), pos(best))
	case col.Kind == tscodec.KindDate:
		for _, r := range rows {
			if col.Has(int(r)) && (best < 0 || sign*cmpInt(col.Ints[r], col.Ints[best]) < 0) {
				best = r
			}
		}
		if best < 0 {
			return 0
		}
		return a.offer(s.op, dateV(col.Ints[best]), pos(best))
	}
	var bv bson.RawValue
	for _, r := range rows {
		v := b.Value(s.col, int(r))
		if nullArg(v) {
			continue
		}
		if best < 0 || sign*exprCompare(v, bv) < 0 {
			best, bv = r, v
		}
	}
	if best < 0 {
		return 0
	}
	return a.offer(s.op, bv, pos(best))
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// headerOK reports whether the accumulator can take the part h describes
// from its statistics alone (design 5.3): counts always; $sum and $avg of
// a numeric column with an exact sum; $min and $max of a column with
// statistics; $first and $last when every row has a non-NaN value; any
// accumulator over a field the part lacks.
func (s *accSpec) headerOK(h *tscodec.Header) bool {
	switch s.src {
	case srcNone, srcConst, srcTime:
		return true
	}
	if !s.known {
		return true
	}
	ch, ok := h.Col(s.fid)
	if !ok {
		return true
	}
	st := &ch.Stats
	switch s.op {
	case accSum, accAvg:
		switch ch.Kind {
		case tscodec.KindInt32, tscodec.KindInt64:
			return !st.IOverflow
		case tscodec.KindDouble:
			return finite(st.FSum) && finite(st.FComp)
		case tscodec.KindBSON:
			return false
		}
		return true // dates, strings and bools add nothing
	case accMin, accMax:
		return intStatsKind(ch.Kind) || ch.Kind == tscodec.KindDouble
	case accFirst, accLast:
		return st.Present == h.Rows && (intStatsKind(ch.Kind) || ch.Kind == tscodec.KindDouble && st.NaN == 0)
	}
	return true
}

func finite(f float64) bool { return !math.IsNaN(f) && !math.IsInf(f, 0) }

// addHeader folds a part answered from its header into a. num is the
// part's number in its window; it returns the bytes the state grew by.
func (s *accSpec) addHeader(a *accState, h *tscodec.Header, k ukey, num uint16) int64 {
	first := gpos{k: k, idx: int64(num) * partStride}
	last := gpos{k: k, idx: first.idx + int64(h.Rows) - 1}
	switch s.op {
	case accCount:
		a.n += int64(h.Rows)
		return 0
	case accSum, accAvg:
		if s.src == srcConst {
			if x, ok := numOf(s.cv); ok {
				for range h.Rows {
					a.addNum(x)
				}
			}
			return 0
		}
	}
	if s.src == srcTime {
		switch s.op {
		case accMin, accFirst:
			return a.offer(s.op, dateV(h.MinTime), first)
		case accMax, accLast:
			return a.offer(s.op, dateV(h.MaxTime), last)
		}
		return 0
	}
	var ch *tscodec.ColumnHeader
	if s.known {
		ch, _ = h.Col(s.fid)
	}
	if ch == nil {
		if s.op == accFirst || s.op == accLast {
			p := first
			if s.op == accLast {
				p = last
			}
			return a.offer(s.op, nullV, p)
		}
		return 0
	}
	st := &ch.Stats
	switch s.op {
	case accSum, accAvg:
		switch ch.Kind {
		case tscodec.KindInt32:
			a.addInts(bson.TypeInt32, int64(st.Present), st.ISum)
		case tscodec.KindInt64:
			a.addInts(bson.TypeInt64, int64(st.Present), st.ISum)
		case tscodec.KindDouble:
			if st.Present == 0 {
				return 0
			}
			if a.n == 0 {
				a.kind = bson.TypeInt32
			}
			a.n += int64(st.Present)
			a.kind = bson.TypeDouble
			if st.NaN > 0 {
				a.addFloat(math.NaN())
			} else {
				a.addFloat(st.FSum)
				a.addFloat(st.FComp)
			}
		}
		return 0
	case accMin, accMax:
		if st.Present == 0 {
			return 0
		}
		if ch.Kind == tscodec.KindDouble {
			v := st.FMin
			switch {
			case s.op == accMin && st.NaN > 0, st.Present == st.NaN:
				v = math.NaN()
			case s.op == accMax:
				v = st.FMax
			}
			return a.offer(s.op, f64(v), first)
		}
		v := st.IMin
		if s.op == accMax {
			v = st.IMax
		}
		return a.offer(s.op, statValue(ch.Kind, v), first)
	case accFirst:
		if ch.Kind == tscodec.KindDouble {
			return a.offer(s.op, f64(st.FFirst), first)
		}
		return a.offer(s.op, statValue(ch.Kind, st.IFirst), first)
	case accLast:
		if ch.Kind == tscodec.KindDouble {
			return a.offer(s.op, f64(st.FLast), last)
		}
		return a.offer(s.op, statValue(ch.Kind, st.ILast), last)
	}
	return 0
}
