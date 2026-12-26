package query

import (
	"bytes"
	"slices"
	"strings"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/datefn"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/keyenc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Streaming $group (design section 7.2). When the source yields rows
// sorted by (k1, ..., km) and the group key is non-decreasing in a prefix
// of that order, each group's rows arrive together. The operator then
// keeps one group, emits it when the key changes, and charges MAXMEM for
// that group only. Its output is in key order, so a following
// $sort {_id: 1} is dropped and a following $limit stops the scan.
//
// A key streams when every component that varies is, in order:
//
//   - the field k_i itself ("$k"), or
//   - a lossy function of it, only as the last component: $dateTrunc with
//     constant arguments; a run of date parts in falling significance with
//     one constant zone ({y: $year, m: $month}, {y: $isoWeekYear, w:
//     $isoWeek}); $strftime with a fixed-width, most-significant-first
//     format and no modifiers.
//
// Fields fixed to one non-null value by the filter are constant and drop
// out of both the key and the order; $hour or $dayOfWeek alone never
// streams. Three more conditions keep equal keys together on any data:
//
//   - a lossy component needs the filter to fix its field to one of the
//     Date, Timestamp and ObjectId classes, because keyenc orders those
//     classes apart (all ObjectIds before all Dates) while the date
//     functions read all three as instants;
//   - a field component inside an object key needs the filter to exclude
//     null and missing, because the index sorts both as null while the key
//     document leaves a missing field out;
//   - local-time keys must not go back at any zone transition inside the
//     filter's date range. Zones go back across midnight now and then
//     (America/St_Johns on 2007-11-04 from 00:01 to 23:01 of the day
//     before), and there a day key returns to the previous day. $strftime
//     also needs a range inside years 0000 to 9999, outside which it gives
//     null at both ends.
//
// The operator checks that its keys never decrease and fails the run if
// one does; under these rules only a planner bug can cause that.

// streamSeg is one component of a group key that varies with the source
// order.
type streamSeg struct {
	field  string
	lossy  bool // many values of the field share one key component
	object bool // the field itself, inside an object key
	strf   bool // $strftime
	loc    *time.Location
	// key is the component of an instant, for the zone check; nil when the
	// component cannot go back at a transition (UTC, sub-day bins).
	key func(ms int64) ([]int64, bool)
}

// Date-part runs in falling significance; a run streams when it is a
// prefix of one of them.
var partRuns = [][]datefn.Part{
	{datefn.PartYear, datefn.PartMonth, datefn.PartDayOfMonth, datefn.PartHour, datefn.PartMinute, datefn.PartSecond, datefn.PartMillisecond},
	{datefn.PartYear, datefn.PartDayOfYear, datefn.PartHour, datefn.PartMinute, datefn.PartSecond, datefn.PartMillisecond},
	{datefn.PartYear, datefn.PartWeek, datefn.PartDayOfWeek, datefn.PartHour, datefn.PartMinute, datefn.PartSecond, datefn.PartMillisecond},
	{datefn.PartISOWeekYear, datefn.PartISOWeek, datefn.PartISODayOfWeek, datefn.PartHour, datefn.PartMinute, datefn.PartSecond, datefn.PartMillisecond},
}

// strftimeFormats are the $strftime formats whose text sorts as time does.
var strftimeFormats = map[string]bool{"%Y": true, "%Y-%m": true, "%Y-%m-%d": true, "%Y-%m-%d %H": true, "%Y-%m-%dT%H:%M": true}

// streamSegs splits a $group _id into the components that vary with the
// input; ok is false for a key of no streamable shape, a constant key
// included.
func streamSegs(id Expr) (segs []streamSeg, ok bool) {
	switch e := id.(type) {
	case pathExpr:
		if len(e.parts) == 0 {
			return nil, false
		}
		return []streamSeg{{field: strings.Join(e.parts, ".")}}, true
	case datePartExpr:
		seg, ok := partsSeg([]datePartExpr{e})
		return []streamSeg{seg}, ok
	case objectExpr:
		for i := 0; i < len(e.exprs); i++ {
			switch c := e.exprs[i].(type) {
			case constExpr, removeExpr:
			case pathExpr:
				if len(c.parts) == 0 {
					return nil, false
				}
				segs = append(segs, streamSeg{field: strings.Join(c.parts, "."), object: true})
			case datePartExpr:
				run := []datePartExpr{c}
				for i+1 < len(e.exprs) {
					next, isPart := e.exprs[i+1].(datePartExpr)
					if !isPart || !samePartArgs(c, next) {
						break
					}
					run = append(run, next)
					i++
				}
				seg, ok := partsSeg(run)
				if !ok {
					return nil, false
				}
				segs = append(segs, seg)
			default:
				seg, ok := dateFnSeg(c)
				if !ok {
					return nil, false
				}
				segs = append(segs, seg)
			}
		}
		return segs, len(segs) > 0
	}
	seg, ok := dateFnSeg(id)
	if !ok {
		return nil, false
	}
	return []streamSeg{seg}, true
}

func datePath(e Expr) (string, bool) {
	p, ok := e.(pathExpr)
	if !ok || len(p.parts) == 0 {
		return "", false
	}
	return strings.Join(p.parts, "."), true
}

func samePartArgs(a, b datePartExpr) bool {
	pa, okA := datePath(a.date)
	pb, okB := datePath(b.date)
	la, constA := a.tz.constValue()
	lb, constB := b.tz.constValue()
	return okA && okB && pa == pb && constA && constB && la == lb
}

// partsSeg is a run of date parts of one field in one constant zone.
func partsSeg(run []datePartExpr) (streamSeg, bool) {
	field, ok := datePath(run[0].date)
	if !ok {
		return streamSeg{}, false
	}
	loc, ok := run[0].tz.constValue()
	if !ok {
		return streamSeg{}, false
	}
	parts := make([]datefn.Part, len(run))
	for i, p := range run {
		parts[i] = p.part
	}
	if !slices.ContainsFunc(partRuns, func(seq []datefn.Part) bool {
		return len(parts) <= len(seq) && slices.Equal(seq[:len(parts)], parts)
	}) {
		return streamSeg{}, false
	}
	seg := streamSeg{field: field, lossy: true, loc: loc}
	if loc != time.UTC {
		seg.key = func(ms int64) ([]int64, bool) {
			out := make([]int64, len(parts))
			for i, p := range parts {
				out[i] = int64(datefn.DatePart(ms, p, loc))
			}
			return out, true
		}
	}
	return seg, true
}

// dateFnSeg is $dateTrunc or $strftime of a field with constant arguments.
func dateFnSeg(e Expr) (streamSeg, bool) {
	switch e := e.(type) {
	case dateTruncExpr:
		field, ok := datePath(e.date)
		if !ok {
			return streamSeg{}, false
		}
		u, okU := e.unit.constValue()
		size, okS := e.binSize.constValue()
		loc, okL := e.tz.constValue()
		sow := time.Sunday
		okW := true
		if u == datefn.Week {
			sow, okW = e.sow.constValue()
		}
		if !okU || !okS || !okL || !okW {
			return streamSeg{}, false
		}
		seg := streamSeg{field: field, lossy: true, loc: loc}
		if loc != time.UTC && u != datefn.Hour && u != datefn.Minute && u != datefn.Second {
			seg.key = func(ms int64) ([]int64, bool) {
				lo, err := datefn.Trunc(ms, u, size, loc, sow)
				return []int64{lo}, err == nil
			}
		}
		return seg, true
	case strftimeExpr:
		field, ok := datePath(e.date)
		c, isConst := e.format.(constExpr)
		format, isStr := strOf(c.v)
		if !ok || !isConst || !isStr || !strftimeFormats[format] || e.mods != nil || e.as != "text" {
			return streamSeg{}, false
		}
		return streamSeg{field: field, lossy: true, strf: true}, true
	}
	return streamSeg{}, false
}

// streamOrder is the order a streaming $group over segs asks the source
// for: the segment fields not fixed by the filter, ascending.
func streamOrder(segs []streamSeg, preds []doc.Predicate) doc.SortSpec {
	fixed := fixedFields(preds)
	var out doc.SortSpec
	for _, s := range segs {
		if !fixed[s.field] {
			out = append(out, struct {
				Field string
				Desc  bool
			}{s.field, false})
		}
	}
	return out
}

// fixedFields lists the fields the filter fixes to one value that is not
// null: such a field is constant across every row the source yields.
func fixedFields(preds []doc.Predicate) map[string]bool {
	out := map[string]bool{}
	for _, p := range preds {
		if (p.Op == doc.OpEq || (p.Op == doc.OpIn && len(p.Values) == 1)) && !nullish(p.Values[0]) && p.Values[0].Type != bson.TypeUndefined {
			out[p.Field] = true
		}
	}
	return out
}

// Instants the zone check walks when the filter leaves a side open. Rules
// after 2100 repeat yearly, and weekday rules repeat every 400 years.
const (
	streamCheckLo = -5364662400000 // 1800-01-01
	streamCheckHi = 16725225600000 // 2500-01-01
	year0MS       = -62167219200000
	year10000MS   = 253402300800000
)

// canStream reports whether a $group keyed by segs streams over sp as sp
// reads now: the varying components follow sp's order field by field, the
// fields they use all run ascending in sp's direction, and the type, null
// and zone conditions above hold.
func canStream(sp *srcPlan, segs []streamSeg, preds []doc.Predicate) bool {
	if sp.order == nil || (sp.cand != nil && sp.cand.multikey()) {
		return false
	}
	fixed := fixedFields(preds)
	if sp.cand != nil {
		for f := range sp.cand.fixed {
			if fixed[f] {
				continue
			}
			// A field the bounds fix to one encoding that may be null:
			// constant for the order, not for an object key.
			fixed[f] = !slices.ContainsFunc(segs, func(s streamSeg) bool { return s.field == f })
		}
	}
	var order []catalog.Key
	for _, k := range sp.order {
		if !fixed[k.Field] {
			order = append(order, k)
		}
	}
	var vary []streamSeg
	for _, s := range segs {
		if !fixed[s.field] {
			vary = append(vary, s)
		}
	}
	if len(vary) == 0 || len(vary) > len(order) {
		return false
	}
	for i, s := range vary {
		if s.field != order[i].Field || order[i].Desc != sp.rev || (s.lossy && i < len(vary)-1) {
			return false
		}
		if !segHolds(s, preds) {
			return false
		}
	}
	return true
}

// segHolds checks the type, null and zone conditions of one component.
func segHolds(s streamSeg, preds []doc.Predicate) bool {
	classes, known := provenClasses(preds, s.field)
	switch {
	case s.object && !known:
		return false
	case !s.lossy:
		return true
	case !known || len(classes) != 1:
		return false
	}
	lo, hi := int64(streamCheckLo), int64(streamCheckHi)
	switch classes[0] {
	case keyenc.TDate:
		l, h, hasLo, hasHi := dateRange(preds, s.field)
		if s.strf && (!hasLo || !hasHi || l < year0MS || h >= year10000MS) {
			return false
		}
		if hasLo {
			lo = l
		}
		if hasHi {
			hi = h
		}
	case keyenc.TTimestamp, keyenc.TOID:
		lo, hi = 0, 1<<32*1000
	default:
		return false
	}
	return s.key == nil || zoneMonotone(s.loc, lo, hi, s.key)
}

// dateRange returns the instants the Date predicates on field allow, as
// [lo, hi] in Unix ms, with each side set when some predicate bounds it.
func dateRange(preds []doc.Predicate, field string) (lo, hi int64, hasLo, hasHi bool) {
	raise := func(v int64) {
		if !hasLo || v > lo {
			lo, hasLo = v, true
		}
	}
	lower := func(v int64) {
		if !hasHi || v < hi {
			hi, hasHi = v, true
		}
	}
	for _, p := range preds {
		if p.Field != field {
			continue
		}
		var ms []int64
		for _, v := range p.Values {
			if v.Type != bson.TypeDateTime {
				ms = nil
				break
			}
			ms = append(ms, dateMS(v))
		}
		if len(ms) == 0 {
			continue
		}
		switch p.Op {
		case doc.OpEq, doc.OpIn:
			raise(slices.Min(ms))
			lower(slices.Max(ms))
		case doc.OpGt:
			raise(ms[0] + 1)
		case doc.OpGte:
			raise(ms[0])
		case doc.OpLt:
			lower(ms[0] - 1)
		case doc.OpLte:
			lower(ms[0])
		}
	}
	return lo, hi, hasLo, hasHi
}

// zoneMonotone reports whether key never decreases at a zone transition
// of loc inside [lo, hi]. Between two transitions the offset is fixed, so
// local time, and every key read from it, only grows.
func zoneMonotone(loc *time.Location, lo, hi int64, key func(ms int64) ([]int64, bool)) bool {
	if loc == nil || loc == time.UTC {
		return true
	}
	for t, steps := lo, 0; t < hi; steps++ {
		if steps > 1<<20 {
			return false
		}
		_, end := time.UnixMilli(t).In(loc).ZoneBounds()
		if end.IsZero() {
			return true
		}
		e := end.UnixMilli()
		if e <= t {
			// Outside a zone's table ZoneBounds can repeat a boundary
			// without advancing.
			t += 86_400_000
			continue
		}
		if e > hi {
			return true
		}
		before, ok1 := key(e - 1)
		after, ok2 := key(e)
		if !ok1 || !ok2 || slices.Compare(before, after) > 0 {
			return false
		}
		t = e
	}
	return true
}

// streamGroupOp is the streaming $group: rows arrive grouped by key, in
// ascending key order.
type streamGroupOp struct {
	x    *Exec
	in   Operator
	spec *groupSpec

	cur     *group
	charged int64
	n       int
	done    bool
}

func (o *streamGroupOp) grow(n int64) error {
	o.cur.cost += n
	o.charged += n
	return o.x.mem.Grow("$group", n)
}

func (o *streamGroupOp) Next() (Row, bool, error) {
	for !o.done {
		r, ok, err := o.in.Next()
		if err != nil {
			return Row{}, false, err
		}
		if !ok {
			o.done = true
			o.in.Close()
			break
		}
		if o.n++; o.n&1023 == 0 {
			if err := o.x.checkDeadline(); err != nil {
				return Row{}, false, err
			}
		}
		key, idv, err := o.spec.key(r.Doc)
		if err != nil {
			return Row{}, false, err
		}
		var out Row
		emit := false
		if o.cur != nil {
			switch c := bytes.Compare(key, o.cur.key); {
			case c < 0:
				return Row{}, false, exprErr(doc.CodeBadValue, "$group (streaming): input arrived out of key order")
			case c > 0:
				out, emit = o.spec.result(o.cur), true
				o.release()
			}
		}
		if o.cur == nil {
			g, cost := o.spec.open(key, idv)
			o.cur = g
			if err := o.grow(cost); err != nil {
				return Row{}, false, err
			}
		}
		if err := o.spec.add(o.cur, r.Doc, o.grow); err != nil {
			return Row{}, false, err
		}
		if emit {
			return out, true, nil
		}
	}
	if o.cur == nil {
		return Row{}, false, nil
	}
	out := o.spec.result(o.cur)
	o.release()
	return out, true, nil
}

// release returns the open group's charge.
func (o *streamGroupOp) release() {
	o.x.mem.Shrink(o.charged)
	o.charged = 0
	o.cur = nil
}

func (o *streamGroupOp) Suspend() {
	if !o.done {
		o.in.Suspend()
	}
}

func (o *streamGroupOp) Close() {
	o.in.Close()
	o.release()
	o.done = true
}
