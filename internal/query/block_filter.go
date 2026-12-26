package query

import (
	"bytes"
	"math"

	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The block filter (design section 5.4): measurement comparisons of
// top-level fields with number and string constants, run on a decoded
// block's columns with internal/doc's semantics: a missing field and a
// value of another type class fail every comparison except $ne and $nin,
// numbers compare exactly across int32, int64 and double, NaN equals only
// NaN and is neither above nor below anything, and strings compare
// bytewise. A KindBSON column, whose values may be of any type, runs the
// conjunct's own matcher on {field: value}.
//
// A part's header can settle a comparison for all its rows. pruneHeader
// finds parts where no row passes, from numeric minimums and maximums and,
// when the header has them, string summaries (ts-performance-phase2.md
// 3.5). allPass finds parts where every row passes, which then count as
// unfiltered: header answers apply to them and the block filter skips
// them.

// passOther reports whether a row whose value is missing, or of a class
// that is neither number nor string, passes every op of c.
func (c *blockCmp) passOther() bool {
	for i := range c.ops {
		if !c.ops[i].passMissing() {
			return false
		}
	}
	return true
}

// passMissing reports whether a missing value passes o.
func (o *cmpOp1) passMissing() bool { return o.op == "$ne" || o.op == "$nin" }

func (c *blockCmp) passNum(x num) bool {
	for i := range c.ops {
		if !c.ops[i].holdsNum(x) {
			return false
		}
	}
	return true
}

func (c *blockCmp) passStr(s []byte) bool {
	for i := range c.ops {
		if !c.ops[i].holdsStr(s) {
			return false
		}
	}
	return true
}

func (o *cmpOp1) holdsNum(x num) bool {
	switch o.op {
	case "$in", "$nin":
		for _, n := range o.nums {
			if cmpNums(x, n) == 0 {
				return o.op == "$in"
			}
		}
		return o.op == "$nin"
	case "$ne":
		return len(o.nums) == 0 || cmpNums(x, o.nums[0]) != 0
	}
	if len(o.nums) == 0 {
		return false // a string operand: another type class
	}
	n := o.nums[0]
	if o.op == "$eq" {
		return cmpNums(x, n) == 0
	}
	if x.isNaN() || n.isNaN() {
		return x.isNaN() && n.isNaN() && (o.op == "$gte" || o.op == "$lte")
	}
	return holds(o.op, cmpNums(x, n))
}

func (o *cmpOp1) holdsStr(s []byte) bool {
	switch o.op {
	case "$in", "$nin":
		for _, t := range o.strs {
			if bytes.Equal(s, t) {
				return o.op == "$in"
			}
		}
		return o.op == "$nin"
	case "$ne":
		return len(o.strs) == 0 || !bytes.Equal(s, o.strs[0])
	}
	if len(o.strs) == 0 {
		return false
	}
	if o.op == "$eq" {
		return bytes.Equal(s, o.strs[0])
	}
	return holds(o.op, bytes.Compare(s, o.strs[0]))
}

func holds(op string, c int) bool {
	switch op {
	case "$gt":
		return c > 0
	case "$gte":
		return c >= 0
	case "$lt":
		return c < 0
	}
	return c <= 0
}

// filterRows narrows rows, indexes of b's rows, to those that pass every
// comparison. cols[i] is cmps[i]'s column in b, or -1 when the collection
// has no such field. It reuses rows' memory.
func filterRows(cmps []blockCmp, cols []int, b *tscodec.Block, rows []int32) ([]int32, error) {
	for i := range cmps {
		if len(rows) == 0 {
			return rows, nil
		}
		c := &cmps[i]
		var col *tscodec.Column
		if cols[i] >= 0 {
			col = &b.Cols[cols[i]]
		}
		out := rows[:0]
		switch {
		case col == nil || col.Kind == 0:
			if c.passOther() {
				out = rows
			}
		case numericKind(col.Kind):
			for _, r := range rows {
				if col.Has(int(r)) {
					if c.passNum(colNum(col, int(r))) {
						out = append(out, r)
					}
				} else if c.passOther() {
					out = append(out, r)
				}
			}
		case col.Kind == tscodec.KindString:
			for _, r := range rows {
				if col.Has(int(r)) {
					if c.passStr(col.Strs[r]) {
						out = append(out, r)
					}
				} else if c.passOther() {
					out = append(out, r)
				}
			}
		case col.Kind == tscodec.KindBSON:
			var w builder
			for _, r := range rows {
				w.b = w.b[:0]
				w.begin()
				if col.Has(int(r)) {
					w.elem(c.field, col.Raw[r])
				}
				ok, err := c.m.Match(w.end())
				if err != nil {
					return nil, err
				}
				if ok {
					out = append(out, r)
				}
			}
		default: // Date and Bool values are of another class
			if c.passOther() {
				out = rows
			}
		}
		rows = out
	}
	return rows, nil
}

// pruneHeader reports whether no row of the part h describes can pass
// every comparison, from its column statistics: MongoDB's loose
// predicates (design 5.2). fids[i] is cmps[i]'s field id, known[i] false
// when the collection has no such field. strStats allows string
// summaries.
func pruneHeader(cmps []blockCmp, fids []uint32, known []bool, h *tscodec.Header, strStats bool) bool {
	for i := range cmps {
		c := &cmps[i]
		if !known[i] {
			if !c.passOther() {
				return true
			}
			continue
		}
		ch, ok := h.Col(fids[i])
		if !ok {
			if !c.passOther() {
				return true
			}
			continue
		}
		missing := ch.Stats.Present < h.Rows
		switch {
		case numericKind(ch.Kind):
			for j := range c.ops {
				if !(missing && c.ops[j].passMissing()) && !numPossible(&c.ops[j], ch) {
					return true
				}
			}
		case ch.Kind == tscodec.KindString:
			st := &ch.Stats.Str
			for j := range c.ops {
				o := &c.ops[j]
				switch {
				case missing && o.passMissing():
				case strStats && st.N > 0:
					if !strPossible(o, st) {
						return true
					}
				case !o.passMissing() && len(o.strs) == 0:
					// No summary: only an op that no string passes
					// rules the part out.
					return true
				}
			}
		case ch.Kind == tscodec.KindBSON:
		default:
			if !c.passOther() {
				return true
			}
		}
	}
	return false
}

// numPossible reports whether some value a numeric column's statistics
// allow passes op o.
func numPossible(o *cmpOp1, ch *tscodec.ColumnHeader) bool {
	st := &ch.Stats
	var lo, hi num
	ranged := true
	switch ch.Kind {
	case tscodec.KindDouble:
		ranged = st.Present > st.NaN
		lo, hi = num{kind: bson.TypeDouble, f: st.FMin}, num{kind: bson.TypeDouble, f: st.FMax}
	default:
		k := bson.TypeInt64
		if ch.Kind == tscodec.KindInt32 {
			k = bson.TypeInt32
		}
		lo, hi = num{kind: k, i: st.IMin}, num{kind: k, i: st.IMax}
	}
	if st.NaN > 0 && o.holdsNum(num{kind: bson.TypeDouble, f: math.NaN()}) {
		return true
	}
	if !ranged {
		return false
	}
	inRange := func(n num) bool {
		return !n.isNaN() && cmpNums(lo, n) <= 0 && cmpNums(n, hi) <= 0
	}
	switch o.op {
	case "$ne", "$nin":
		return true
	case "$in":
		for _, n := range o.nums {
			if inRange(n) {
				return true
			}
		}
		return false
	}
	if len(o.nums) == 0 {
		return false
	}
	n := o.nums[0]
	if n.isNaN() {
		return false
	}
	switch o.op {
	case "$eq":
		return inRange(n)
	case "$gt":
		return cmpNums(hi, n) > 0
	case "$gte":
		return cmpNums(hi, n) >= 0
	case "$lt":
		return cmpNums(lo, n) < 0
	}
	return cmpNums(lo, n) <= 0
}

// allPass reports whether every row of the part h describes passes every
// comparison, from its column statistics. A comparison holds for every
// row when the part lacks the field and a missing value passes it, when
// the column's values are dates or booleans and a value of another class
// passes it, or, with strStats, when the column's string summary shows
// that every value passes it (ts-performance-phase2.md 3.5). Numeric and
// KindBSON columns never settle it.
func allPass(cmps []blockCmp, fids []uint32, known []bool, h *tscodec.Header, strStats bool) bool {
	for i := range cmps {
		c := &cmps[i]
		var ch *tscodec.ColumnHeader
		if known[i] {
			ch, _ = h.Col(fids[i])
		}
		switch {
		case ch == nil:
			if !c.passOther() {
				return false
			}
		case ch.Kind == tscodec.KindString:
			st := &ch.Stats.Str
			if !strStats || st.N == 0 || ch.Stats.Present < h.Rows && !c.passOther() {
				return false
			}
			for j := range c.ops {
				if !strAll(&c.ops[j], st) {
					return false
				}
			}
		case ch.Kind == tscodec.KindDate || ch.Kind == tscodec.KindBool:
			if !c.passOther() {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// strPossible reports whether some value a string summary allows passes
// o. An exact summary lists the values; otherwise every value lies at or
// above the minimum, cut or not, and at or below an uncut maximum.
func strPossible(o *cmpOp1, st *tscodec.StrStats) bool {
	if st.Exact() {
		for i := range int(st.N) {
			if o.holdsStr(st.Val(i)) {
				return true
			}
		}
		return false
	}
	if o.op == "$ne" || o.op == "$nin" {
		return true
	}
	lo, _ := st.Min()
	hi, hiCut := st.Max()
	in := func(v []byte) bool { return bytes.Compare(v, lo) >= 0 && (hiCut || bytes.Compare(v, hi) <= 0) }
	switch o.op {
	case "$in":
		for _, v := range o.strs {
			if in(v) {
				return true
			}
		}
		return false
	}
	if len(o.strs) == 0 {
		return false // a number: another type class
	}
	v := o.strs[0]
	switch o.op {
	case "$eq":
		return in(v)
	case "$gt":
		return hiCut || bytes.Compare(hi, v) > 0
	case "$gte":
		return hiCut || bytes.Compare(hi, v) >= 0
	case "$lt":
		return bytes.Compare(lo, v) < 0
	}
	return bytes.Compare(lo, v) <= 0 // $lte
}

// strAll reports whether every value a string summary allows passes o.
func strAll(o *cmpOp1, st *tscodec.StrStats) bool {
	if st.Exact() {
		for i := range int(st.N) {
			if !o.holdsStr(st.Val(i)) {
				return false
			}
		}
		return true
	}
	lo, _ := st.Min()
	hi, hiCut := st.Max()
	out := func(v []byte) bool { return bytes.Compare(v, lo) < 0 || !hiCut && bytes.Compare(v, hi) > 0 }
	switch o.op {
	case "$ne", "$nin":
		for _, v := range o.strs {
			if !out(v) {
				return false
			}
		}
		return true
	case "$eq", "$in":
		return false
	}
	if len(o.strs) == 0 {
		return false
	}
	v := o.strs[0]
	switch o.op {
	case "$gt":
		return bytes.Compare(lo, v) > 0
	case "$gte":
		return bytes.Compare(lo, v) >= 0
	case "$lt":
		return !hiCut && bytes.Compare(hi, v) < 0
	}
	return !hiCut && bytes.Compare(hi, v) <= 0 // $lte
}
