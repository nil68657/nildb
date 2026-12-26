package sqlfront

import (
	"strconv"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// groupState is what the $group stage computes, and how expressions over
// its output read it (design section 8.8). Group keys sit in _id as k1,
// k2, ...; an aggregate that is a whole result column i is named _i, any
// other aggregate _h1, _h2, ...; a bare column, which SQLite reads from
// some row of the group, is _b1, _b2, ... through $first.
type groupState struct {
	src      *ctx // accumulator arguments read source documents
	keys     []node
	keyExprs []any
	// trunc holds, for a key that is a calendar strftime of a date column,
	// the format; the key itself is the $dateTrunc of the column, and the
	// format turns it back into SQLite's text at the end (design section
	// 8.10).
	trunc  []string
	aggs   []*aggOut
	bare   []*bareOut
	names  map[*callNode]string
	hidden int
}

type aggOut struct {
	call  *callNode
	name  string
	acc   bson.D // the $group fields
	final any    // the SQL value, over the $group output
	path  string // the field holding the final value, "" when computed
}

type bareOut struct {
	col  *colRef
	name string
}

func newGroupState(src *ctx, results []*boundResult) *groupState {
	g := &groupState{src: src, names: map[*callNode]string{}}
	for i, r := range results {
		if call, ok := r.expr.(*callNode); ok && call.agg {
			dup := false
			for c := range g.names {
				dup = dup || sameNode(c, call)
			}
			if !dup {
				g.names[call] = "_" + strconv.Itoa(i+1)
			}
		}
	}
	return g
}

func (g *groupState) keyIndex(n node) int {
	for i, k := range g.keys {
		if sameNode(n, k) {
			return i
		}
	}
	return -1
}

func (g *groupState) isKey(n node) bool { return g.keyIndex(n) >= 0 }

func keyField(i int) string { return "_id.k" + strconv.Itoa(i+1) }

// addKey adds one GROUP BY term. A column key goes through $ifNull, so a
// missing field and null fall in one group as SQL's NULL does; a calendar
// strftime of a date column becomes a $dateTrunc, whose keys are monotone
// in time.
func (g *groupState) addKey(n node) {
	if g.isKey(n) {
		return
	}
	g.keys = append(g.keys, n)
	if format, col, unit, ok := truncKey(g.src, n); ok {
		g.trunc = append(g.trunc, format)
		g.keyExprs = append(g.keyExprs, bson.D{{Key: "$dateTrunc", Value: bson.D{
			{Key: "date", Value: "$" + col.path()},
			{Key: "unit", Value: unit},
		}}})
		return
	}
	g.trunc = append(g.trunc, "")
	if col, ok := n.(*colRef); ok {
		if dateColumn(col.col) {
			// The SQLite copy keeps whole seconds, so instants of one
			// second are one group there.
			g.keyExprs = append(g.keyExprs, secondOf("$"+col.path()))
			return
		}
		g.keyExprs = append(g.keyExprs, bson.D{{Key: "$ifNull", Value: bson.A{"$" + col.path(), nil}}})
		return
	}
	g.keyExprs = append(g.keyExprs, g.src.val(n))
}

// secondOf truncates a date to its second, which is all nlq.DateText
// keeps.
func secondOf(v any) bson.D {
	return bson.D{{Key: "$dateTrunc", Value: bson.D{{Key: "date", Value: v}, {Key: "unit", Value: "second"}}}}
}

// truncKey recognises strftime(F, c), date(c) and datetime(c) of a date
// column with F a calendar format and no modifiers.
func truncKey(c *ctx, n node) (format string, col *colRef, unit string, ok bool) {
	call, isCall := n.(*callNode)
	if !isCall || call.agg {
		return "", nil, "", false
	}
	var arg node
	switch call.name {
	case "STRFTIME":
		if len(call.args) != 2 || !isConst(call.args[0]) {
			return "", nil, "", false
		}
		if format, ok = c.fold(call.args[0]).(string); !ok {
			return "", nil, "", false
		}
		arg = call.args[1]
	case "DATE", "DATETIME":
		if len(call.args) != 1 {
			return "", nil, "", false
		}
		format, _ = fixedFormat(call)
		arg = call.args[0]
	default:
		return "", nil, "", false
	}
	col, isCol := arg.(*colRef)
	if !isCol || !dateColumn(col.col) {
		return "", nil, "", false
	}
	unit, ok = calendarUnit(format)
	return format, col, unit, ok
}

// lookup translates n over the $group output when it is a key, an
// aggregate or a bare column.
func (g *groupState) lookup(c *ctx, n node) (any, bool) {
	if i := g.keyIndex(n); i >= 0 {
		if g.trunc[i] != "" {
			return strftimeExpr(g.trunc[i], "$"+keyField(i)), true
		}
		return "$" + keyField(i), true
	}
	switch x := n.(type) {
	case *callNode:
		if x.agg {
			return g.agg(x).final, true
		}
	case *colRef:
		return "$" + g.bareCol(x).name, true
	}
	return nil, false
}

// operand is lookup for a comparison operand: keys, plain aggregates and
// bare columns are fields of the $group output a $match can test.
func (g *groupState) operand(c *ctx, n node) (operand, bool) {
	if i := g.keyIndex(n); i >= 0 {
		if g.trunc[i] != "" {
			return operand{expr: strftimeExpr(g.trunc[i], "$"+keyField(i)), typ: tText}, true
		}
		o := operand{path: keyField(i), expr: "$" + keyField(i), typ: typeOf(n)}
		o.col, _ = n.(*colRef)
		return o, true
	}
	switch x := n.(type) {
	case *callNode:
		if x.agg {
			a := g.agg(x)
			return operand{path: a.path, expr: a.final, typ: typeOf(n)}, true
		}
	case *colRef:
		b := g.bareCol(x)
		return operand{path: b.name, expr: "$" + b.name, col: x, typ: typeOf(n)}, true
	}
	return operand{}, false
}

func (g *groupState) bareCol(col *colRef) *bareOut {
	for _, b := range g.bare {
		if sameNode(b.col, col) {
			return b
		}
	}
	b := &bareOut{col: col, name: "_b" + strconv.Itoa(len(g.bare)+1)}
	g.bare = append(g.bare, b)
	return b
}

// agg registers an aggregate call and returns its accumulators and final
// value (design section 8.8).
func (g *groupState) agg(call *callNode) *aggOut {
	for _, a := range g.aggs {
		if sameNode(a.call, call) {
			return a
		}
	}
	name, ok := g.names[call]
	if !ok {
		for c, n := range g.names {
			if sameNode(c, call) {
				name, ok = n, true
			}
		}
	}
	if !ok {
		g.hidden++
		name = "_h" + strconv.Itoa(g.hidden)
	}
	a := &aggOut{call: call, name: name, path: name}
	acc := func(op string, v any) bson.E { return bson.E{Key: name, Value: bson.D{{Key: op, Value: v}}} }
	var x any
	hasArg := len(call.args) == 1
	switch {
	case !hasArg:
	case call.name == "SUM" || call.name == "TOTAL" || call.name == "AVG":
		// SQLite adds what the argument reads as a number.
		x = g.src.num(call.args[0])
	default:
		x = g.src.val(call.args[0])
	}
	switch call.name {
	case "COUNT":
		switch {
		case !hasArg:
			a.acc = bson.D{acc("$sum", 1)}
		case call.distinct:
			if col, ok := call.args[0].(*colRef); ok && dateColumn(col.col) {
				x = secondOf(x)
			}
			a.acc = bson.D{acc("$addToSet", cond(notNull(x), x, "$$REMOVE"))}
			a.path = ""
			a.final = op1("$size", "$"+name)
		default:
			a.acc = bson.D{acc("$sum", cond(notNull(x), 1, 0))}
		}
	case "SUM", "TOTAL", "AVG":
		if call.distinct {
			panic(errDistinctAggregate(call.written, call.pos))
		}
		switch call.name {
		case "SUM":
			// $sum of no values is 0, SQL's SUM is NULL, so the count of
			// non-null values decides.
			count := name + "n"
			a.acc = bson.D{acc("$sum", x), {Key: count, Value: bson.D{{Key: "$sum", Value: cond(notNull(x), 1, 0)}}}}
			a.path = ""
			a.final = cond(op2("$eq", "$"+count, 0), nil, "$"+name)
		case "TOTAL":
			a.acc = bson.D{acc("$sum", x)}
			a.path = ""
			a.final = bson.D{{Key: "$multiply", Value: bson.A{"$" + name, 1.0}}}
		default:
			a.acc = bson.D{acc("$avg", x)}
		}
	case "MIN":
		a.acc = bson.D{acc("$min", x)}
	case "MAX":
		a.acc = bson.D{acc("$max", x)}
	}
	if a.path != "" {
		a.final = "$" + a.path
	}
	g.aggs = append(g.aggs, a)
	return a
}

// groupStage is the $group document, built after every expression over
// its output registered its aggregates and bare columns.
func (g *groupState) groupStage() bson.D {
	var id any
	if len(g.keys) > 0 {
		var d bson.D
		for i, e := range g.keyExprs {
			d = append(d, bson.E{Key: "k" + strconv.Itoa(i+1), Value: e})
		}
		id = d
	}
	spec := bson.D{{Key: "_id", Value: id}}
	for _, a := range g.aggs {
		spec = append(spec, a.acc...)
	}
	for _, b := range g.bare {
		spec = append(spec, bson.E{Key: b.name, Value: bson.D{{Key: "$first", Value: "$" + b.col.path()}}})
	}
	return bson.D{{Key: "$group", Value: spec}}
}

// bareSort is SQLite's rule for bare columns next to exactly one MIN or
// MAX: they read the row that holds the minimum or maximum. Sorting by
// that argument before the $group lets $first pick that row; MIN sorts
// NULLs last, since MIN skips them.
func (g *groupState) bareSort() []any {
	if len(g.bare) == 0 {
		return nil
	}
	var mm *aggOut
	for _, a := range g.aggs {
		if a.call.name == "MIN" || a.call.name == "MAX" {
			if mm != nil {
				return nil
			}
			mm = a
		}
	}
	if mm == nil {
		return nil
	}
	arg := mm.call.args[0]
	v := g.src.val(arg)
	if mm.call.name == "MAX" {
		if col, ok := arg.(*colRef); ok {
			return []any{bson.D{{Key: "$sort", Value: bson.D{{Key: col.path(), Value: -1}}}}}
		}
		return []any{
			bson.D{{Key: "$addFields", Value: bson.D{{Key: "__m", Value: topLit(v)}}}},
			bson.D{{Key: "$sort", Value: bson.D{{Key: "__m", Value: -1}}}},
		}
	}
	return []any{
		bson.D{{Key: "$addFields", Value: bson.D{
			{Key: "__mnull", Value: cond(notNull(v), 0, 1)},
			{Key: "__m", Value: topLit(v)},
		}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "__mnull", Value: 1}, {Key: "__m", Value: 1}}}},
	}
}

// emptyRow is the row SQLite returns for an aggregate query without GROUP
// BY over no input (design section 8.8): COUNT is 0, TOTAL 0.0, every
// other aggregate and every bare column NULL, and each result evaluated
// over those values.
func (tr *translator) emptyRow() []any {
	env := func(n node) (any, bool) {
		switch x := n.(type) {
		case *callNode:
			if !x.agg {
				return nil, false
			}
			switch x.name {
			case "COUNT":
				return int64(0), true
			case "TOTAL":
				return float64(0), true
			}
			return nil, true
		case *colRef:
			return nil, true
		}
		return nil, false
	}
	row := make([]any, len(tr.b.results))
	for i, r := range tr.b.results {
		v, err := evalConst(r.expr, env, tr.b.now.UnixMilli())
		if err == nil {
			row[i] = v
		}
	}
	return row
}
