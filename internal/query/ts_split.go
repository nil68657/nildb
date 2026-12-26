package query

import (
	"encoding/binary"
	"strings"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/doc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// tsSplit is a time-series filter split at its top-level $and (design
// section 5.2).
//
//   - Time: Date-valued $eq, $gt, $gte, $lt and $lte on the time field give
//     the read range [from, to]; partitions and windows outside it are
//     never read, and rows inside it pass those predicates. A $in of Dates
//     bounds the range too and stays in the row filter. A predicate with
//     any other operand bounds nothing and stays in the row filter.
//   - Meta: predicates on the meta field or a path under it, and $or or
//     $nor whose every path is one, run once per entity on
//     {<metaField>: meta}.
//   - Measurement: everything else runs per row. Comparisons of top-level
//     fields with number or string constants also run on decoded blocks
//     (block_filter.go) and skip parts whose header rules them out.
type tsSplit struct {
	from, to int64
	meta     *doc.Matcher // nil: every entity
	resid    *doc.Matcher // nil: no per-row filter
	cmps     []blockCmp   // the per-row conjuncts block_filter.go can run
	blockOK  bool         // cmps express all of resid
}

func (s *tsSplit) empty() bool { return s.from > s.to }

// splitTSFilter splits filter, which already compiled, for a collection
// with options o.
func splitTSFilter(filter bson.Raw, o catalog.TimeSeriesOptions) (*tsSplit, error) {
	s := &tsSplit{from: tsMinTime, to: tsMaxTime}
	var metaElems, residElems [][]byte
	var walk func(d []byte)
	walk = func(d []byte) {
		it := iterDoc(d)
		for e, ok := it.next(); ok; e, ok = it.next() {
			name := string(e.name)
			switch {
			case name == "$and" && e.typ == bson.TypeArray:
				for _, m := range arrayValues(e.val) {
					if m.Type == bson.TypeEmbeddedDocument {
						walk(m.Value)
					} else {
						residElems = append(residElems, e.raw)
					}
				}
			case name == o.TimeField:
				if !s.timeConj(e.value()) {
					residElems = append(residElems, e.raw)
				}
			case isMetaPath(name, o.MetaField):
				metaElems = append(metaElems, e.raw)
			case (name == "$or" || name == "$nor") && allMetaPaths(oneElem(e.raw), o.MetaField):
				metaElems = append(metaElems, e.raw)
			default:
				residElems = append(residElems, e.raw)
			}
		}
	}
	walk(filter)
	var err error
	if len(metaElems) > 0 {
		if s.meta, err = doc.Compile(andOf(metaElems), geoHooks{}); err != nil {
			return nil, err
		}
	}
	if len(residElems) > 0 {
		if s.resid, err = doc.Compile(andOf(residElems), geoHooks{}); err != nil {
			return nil, err
		}
		s.blockOK = true
		for _, raw := range residElems {
			c, ok, err := parseBlockCmp(raw, o)
			if err != nil {
				return nil, err
			}
			if ok {
				s.cmps = append(s.cmps, c)
			} else {
				s.blockOK = false
			}
		}
	} else {
		s.blockOK = true
	}
	return s, nil
}

// timeConj narrows the range by one predicate on the time field and
// reports whether the range now expresses it exactly.
func (s *tsSplit) timeConj(v bson.RawValue) bool {
	if v.Type == bson.TypeDateTime {
		d := dateMS(v)
		s.narrow(d, d)
		return true
	}
	if v.Type != bson.TypeEmbeddedDocument || !opDoc(v.Value) {
		return false
	}
	exact := true
	it := iterDoc(v.Value)
	for e, ok := it.next(); ok; e, ok = it.next() {
		x := e.value()
		switch string(e.name) {
		case "$eq", "$gt", "$gte", "$lt", "$lte":
			if x.Type != bson.TypeDateTime {
				exact = false
				continue
			}
			d := dateMS(x)
			switch string(e.name) {
			case "$eq":
				s.narrow(d, d)
			case "$gt":
				if d >= tsMaxTime {
					s.narrow(tsMaxTime, tsMinTime)
				} else {
					s.narrow(d+1, tsMaxTime)
				}
			case "$gte":
				s.narrow(d, tsMaxTime)
			case "$lt":
				if d <= tsMinTime {
					s.narrow(tsMaxTime, tsMinTime)
				} else {
					s.narrow(tsMinTime, d-1)
				}
			case "$lte":
				s.narrow(tsMinTime, d)
			}
		case "$in":
			// Only the Date members can equal a stored time, so they
			// bound the range; the row filter keeps the set itself.
			exact = false
			if x.Type != bson.TypeArray {
				continue
			}
			lo, hi, found := tsMaxTime, tsMinTime, false
			for _, m := range arrayValues(x.Value) {
				if m.Type == bson.TypeDateTime {
					d := dateMS(m)
					lo, hi, found = min(lo, d), max(hi, d), true
				}
			}
			if !found {
				s.narrow(tsMaxTime, tsMinTime)
			} else {
				s.narrow(lo, hi)
			}
		default:
			exact = false
		}
	}
	return exact && !it.bad
}

func (s *tsSplit) narrow(lo, hi int64) {
	s.from = max(s.from, lo, tsMinTime)
	s.to = min(s.to, hi, tsMaxTime)
}

// isMetaPath reports the meta field or a path under it.
func isMetaPath(name, meta string) bool {
	return meta != "" && (name == meta || strings.HasPrefix(name, meta+"."))
}

// allMetaPaths reports a filter whose every path is a meta path; a filter
// with no path is not one.
func allMetaPaths(d []byte, meta string) bool {
	paths := filterPaths(d)
	if len(paths) == 0 || meta == "" {
		return false
	}
	for _, p := range paths {
		if !isMetaPath(p, meta) {
			return false
		}
	}
	return true
}

// opDoc reports a document whose first field is an operator.
func opDoc(d []byte) bool {
	first, ok := lookupFirst(d)
	return ok && strings.HasPrefix(first, "$")
}

// oneElem returns the document holding the one element raw.
func oneElem(raw []byte) []byte {
	out := binary.LittleEndian.AppendUint32(make([]byte, 0, len(raw)+5), uint32(len(raw)+5))
	out = append(out, raw...)
	return append(out, 0)
}

// andOf returns {$and: [{e1}, {e2}, ...]} of the elements elems.
func andOf(elems [][]byte) bson.Raw {
	vals := make([]bson.RawValue, len(elems))
	for i, e := range elems {
		vals[i] = docV(oneElem(e))
	}
	return oneField("$and", arrV(vals))
}

// blockCmp is one measurement conjunct that runs on decoded blocks: every
// op must hold on a top-level field.
type blockCmp struct {
	field string
	ops   []cmpOp1
	m     *doc.Matcher // the conjunct itself, for KindBSON columns
}

type cmpOp1 struct {
	op   string // $eq $ne $gt $gte $lt $lte $in $nin
	vals []bson.RawValue
	nums []num    // numeric operands, in vals order where numeric
	strs [][]byte // string operands
}

// parseBlockCmp reads a conjunct {field: <number|string>} or {field: {op:
// <number|string>, ...}} with ops $eq, $ne, $gt, $gte, $lt and $lte, and
// $in and $nin of an array of numbers and strings.
func parseBlockCmp(raw []byte, o catalog.TimeSeriesOptions) (blockCmp, bool, error) {
	it := iterDoc(oneElem(raw))
	e, _ := it.next()
	name := string(e.name)
	if name == "" || strings.HasPrefix(name, "$") || strings.Contains(name, ".") || name == o.TimeField || isMetaPath(name, o.MetaField) {
		return blockCmp{}, false, nil
	}
	c := blockCmp{field: name}
	v := e.value()
	switch {
	case cmpOperand(v):
		c.ops = []cmpOp1{newCmpOp("$eq", []bson.RawValue{v})}
	case v.Type == bson.TypeEmbeddedDocument && opDoc(v.Value):
		oit := iterDoc(v.Value)
		for oe, ok := oit.next(); ok; oe, ok = oit.next() {
			op, x := string(oe.name), oe.value()
			switch op {
			case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte":
				if !cmpOperand(x) {
					return blockCmp{}, false, nil
				}
				c.ops = append(c.ops, newCmpOp(op, []bson.RawValue{x}))
			case "$in", "$nin":
				if x.Type != bson.TypeArray {
					return blockCmp{}, false, nil
				}
				vals := arrayValues(x.Value)
				for _, m := range vals {
					if !cmpOperand(m) {
						return blockCmp{}, false, nil
					}
				}
				c.ops = append(c.ops, newCmpOp(op, vals))
			default:
				return blockCmp{}, false, nil
			}
		}
		if oit.bad || len(c.ops) == 0 {
			return blockCmp{}, false, nil
		}
	default:
		return blockCmp{}, false, nil
	}
	m, err := doc.Compile(oneElem(raw), geoHooks{})
	if err != nil {
		return blockCmp{}, false, err
	}
	c.m = m
	return c, true, nil
}

// cmpOperand reports an operand the block filter compares natively.
func cmpOperand(v bson.RawValue) bool {
	if _, ok := numOf(v); ok {
		return true
	}
	return v.Type == bson.TypeString && len(v.Value) >= 5
}

func newCmpOp(op string, vals []bson.RawValue) cmpOp1 {
	c := cmpOp1{op: op, vals: vals}
	for _, v := range vals {
		if n, ok := numOf(v); ok {
			c.nums = append(c.nums, n)
		} else if s, ok := strOf(v); ok {
			c.strs = append(c.strs, []byte(s))
		}
	}
	return c
}
