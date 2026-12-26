package sqlfront

import (
	"strconv"
	"strings"

	"github.com/nil68657/nildb/internal/nlq"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Kind is the command family a translation runs as.
type Kind uint8

const (
	KindFind      Kind = iota + 1 // DOC.FIND
	KindCount                     // DOC.COUNT or NIL.COUNT
	KindAggregate                 // NIL.AGGREGATE or DOC.AGGREGATE
)

// Route picks the connection class a translation runs on (doc 10 section
// 4).
type Route uint8

const (
	RouteOLTP     Route = iota // DOC.FIND, DOC.COUNT, DOC.AGGREGATE
	RouteAnalytic              // NIL.COUNT, NIL.AGGREGATE
)

// Warning is a lint line about a rewrite the translation made: dq-literal,
// date-text-compare, like-no-index or int-division.
type Warning struct {
	Code string
	Msg  string
}

// Translation is one SQL statement as NilDB command arguments.
type Translation struct {
	NS         string
	Kind       Kind
	Filter     bson.Raw // KindFind, KindCount
	Projection bson.Raw // KindFind
	Sort       bson.Raw // KindFind; nil when unsorted
	Skip       int64
	Limit      int64    // 0: none
	Pipeline   bson.Raw // KindAggregate: a BSON array
	Columns    []string // SQL result labels, in order
	Fields     []string // BSON field holding each column: "_1", "_2", ... or a path for KindFind
	EmptyRow   []any    // the row SQLite returns over empty input; nil when none
	Warnings   []Warning
}

// Compile is Parse, Bind and Translate.
func Compile(sql string, s *nlq.Schema, o Options) (*Translation, error) {
	sel, err := Parse(sql)
	if err != nil {
		return nil, err
	}
	b, err := Bind(sel, s, o)
	if err != nil {
		return nil, err
	}
	return Translate(b)
}

type translator struct {
	b   *Bound
	t   *Translation
	src *ctx
}

func (tr *translator) warn(code, msg string) {
	for _, w := range tr.t.Warnings {
		if w.Code == code && w.Msg == msg {
			return
		}
	}
	tr.t.Warnings = append(tr.t.Warnings, Warning{Code: code, Msg: msg})
}

// Translate turns a bound statement into command arguments, in the order
// of design section 8.13: the collection and unwind of FROM, WHERE as a
// $match on source paths before any $unwind, $group or $project (the
// child-table part after the $unwind), GROUP BY and aggregates as a
// $group with HAVING after it, the result columns in a final $project,
// and ORDER BY next to LIMIT and OFFSET so the planner sees a top-k.
func Translate(b *Bound) (t *Translation, err error) {
	defer catch(&err)
	tr := &translator{b: b, t: &Translation{NS: b.from.ns, Warnings: append([]Warning(nil), b.warnings...)}}
	tr.src = &ctx{tr: tr}
	for _, r := range b.results {
		tr.t.Columns = append(tr.t.Columns, r.label)
	}
	tr.run()
	return tr.t, nil
}

// conjuncts splits a WHERE clause at its top-level ANDs.
func conjuncts(n node) []node {
	if b, ok := n.(*binaryNode); ok && b.op == "AND" {
		return append(conjuncts(b.x), conjuncts(b.y)...)
	}
	if n == nil {
		return nil
	}
	return []node{n}
}

func (tr *translator) run() {
	b, f := tr.b, tr.b.from
	var pre, post pAnd
	for _, n := range conjuncts(b.where) {
		p := tr.src.pred(n, true)
		if f.beforeUnwind(n) {
			pre = append(pre, p)
		} else {
			post = append(post, p)
		}
	}
	preFilter, preRest := lowerMatch(simplifyAnd(pre))
	postFilter, postRest := lowerMatch(simplifyAnd(post))
	var rest pred
	switch {
	case preRest != nil && postRest != nil:
		rest = simplifyAnd(pAnd{preRest, postRest})
	case preRest != nil:
		rest = preRest
	default:
		rest = postRest
	}
	empty := b.limit == 0
	if empty {
		preFilter = bson.D{{Key: "$alwaysFalse", Value: 1}}
	}
	switch {
	case tr.isCount(rest, empty):
		tr.t.Kind = KindCount
		tr.t.Filter = marshalDoc(preFilter)
		tr.t.Fields = []string{"_1"}
		return
	case tr.isFind(rest):
		tr.find(preFilter)
		return
	}
	tr.t.Kind = KindAggregate
	var stages []any
	if f.array != "" && !f.left {
		preFilter = append(preFilter, f.arrayTest())
	}
	if len(preFilter) > 0 {
		stages = append(stages, bson.D{{Key: "$match", Value: preFilter}})
	}
	if f.array != "" {
		stages = append(stages, f.unwindStages()...)
		if !f.left {
			postFilter = append(bson.D{f.elementTest()}, postFilter...)
		}
		if len(postFilter) > 0 {
			stages = append(stages, bson.D{{Key: "$match", Value: postFilter}})
		}
	}
	if rest != nil {
		stages = append(stages,
			bson.D{{Key: "$addFields", Value: bson.D{{Key: "__w1", Value: tr.src.lowerExpr(rest)}}}},
			bson.D{{Key: "$match", Value: bson.D{{Key: "__w1", Value: true}}}},
			bson.D{{Key: "$unset", Value: "__w1"}},
		)
	}
	if b.aggregate || b.distinct {
		stages = tr.grouped(stages)
	} else {
		stages = tr.rows(stages)
	}
	tr.t.Pipeline = marshalArray(stages)
	if b.aggregate && len(b.groupBy) == 0 && !empty && b.offset == 0 {
		tr.t.EmptyRow = tr.emptyRow()
	}
}

// isCount reports a bare SELECT COUNT(*) over a collection whose WHERE is
// a plain filter, which DOC.COUNT answers, 0 included (design section
// 8.11).
func (tr *translator) isCount(rest pred, empty bool) bool {
	b := tr.b
	if len(b.results) != 1 || len(b.groupBy) > 0 || b.from.array != "" || rest != nil || empty || b.offset > 0 {
		return false
	}
	c, ok := b.results[0].expr.(*callNode)
	return ok && c.name == "COUNT" && len(c.args) == 0 && !c.distinct
}

// isFind reports a statement DOC.FIND answers: every result a column, no
// aggregate, DISTINCT, join or computed predicate, and ORDER BY on columns
// in their default NULL order.
func (tr *translator) isFind(rest pred) bool {
	b := tr.b
	if b.aggregate || b.distinct || b.from.array != "" || rest != nil {
		return false
	}
	var paths []string
	for _, r := range b.results {
		c, ok := r.expr.(*colRef)
		if !ok {
			return false
		}
		paths = append(paths, c.path())
	}
	for _, t := range b.orderBy {
		if _, ok := t.expr.(*colRef); !ok || t.nocase || !defaultNulls(t) {
			return false
		}
	}
	// A projection naming both a and a.b is a path collision.
	for i, p := range paths {
		for j, q := range paths {
			if i != j && strings.HasPrefix(q, p+".") {
				return false
			}
		}
	}
	return true
}

func defaultNulls(t *sortTerm) bool {
	return t.nulls == NullsDefault || t.nulls == NullsFirst && !t.desc || t.nulls == NullsLast && t.desc
}

func (tr *translator) find(filter bson.D) {
	b, t := tr.b, tr.t
	t.Kind = KindFind
	t.Filter = marshalDoc(filter)
	var proj bson.D
	hasID := false
	seen := map[string]bool{}
	for _, r := range b.results {
		p := r.expr.(*colRef).path()
		t.Fields = append(t.Fields, p)
		if seen[p] {
			continue
		}
		seen[p] = true
		hasID = hasID || p == "_id"
		proj = append(proj, bson.E{Key: p, Value: 1})
	}
	if !hasID {
		proj = append(bson.D{{Key: "_id", Value: 0}}, proj...)
	}
	t.Projection = marshalDoc(proj)
	var sort bson.D
	for _, o := range b.orderBy {
		p := o.expr.(*colRef).path()
		if indexOf(sort, p) < 0 {
			sort = append(sort, bson.E{Key: p, Value: dir(o.desc)})
		}
	}
	if len(sort) > 0 {
		t.Sort = marshalDoc(sort)
	}
	t.Skip = b.offset
	if b.limit > 0 {
		t.Limit = b.limit
	}
}

func dir(desc bool) int {
	if desc {
		return -1
	}
	return 1
}

func resultField(i int) string { return "_" + strconv.Itoa(i+1) }

// sortKey is one key of the $sort: an existing field, or a value computed
// into a hidden field first.
type sortKey struct {
	field string
	dir   int
	expr  any // nil when field already holds the value
}

// sortKeys lays out the ORDER BY terms. base gives a term's value and,
// when it is already a field, its name. A NULLS FIRST or LAST that is not
// SQLite's default for the direction adds a 0/1 key before the value, and
// COLLATE NOCASE sorts text by its lower-case form.
func (tr *translator) sortKeys(c *ctx, base func(t *sortTerm) (field string, v any)) []sortKey {
	var keys []sortKey
	hidden := 0
	next := func() string {
		hidden++
		return "__s" + strconv.Itoa(hidden)
	}
	seen := map[string]bool{}
	for _, t := range tr.b.orderBy {
		field, v := base(t)
		if !defaultNulls(t) {
			last := t.nulls == NullsLast
			flag := cond(notNull(v), 0, 1)
			if !last {
				flag = cond(notNull(v), 1, 0)
			}
			keys = append(keys, sortKey{field: next(), dir: 1, expr: flag})
		}
		if t.nocase && typeOf(t.expr) == tText {
			field, v = "", cond(notNull(v), op1("$toLower", v), nil)
		}
		if field == "" {
			field = next()
			keys = append(keys, sortKey{field: field, dir: dir(t.desc), expr: v})
			continue
		}
		if !seen[field] {
			seen[field] = true
			keys = append(keys, sortKey{field: field, dir: dir(t.desc)})
		}
	}
	return keys
}

func sortStage(keys []sortKey) []any {
	if len(keys) == 0 {
		return nil
	}
	var d bson.D
	for _, k := range keys {
		d = append(d, bson.E{Key: k.field, Value: k.dir})
	}
	return []any{bson.D{{Key: "$sort", Value: d}}}
}

func (tr *translator) pageStages() []any {
	var out []any
	if tr.b.offset > 0 {
		out = append(out, bson.D{{Key: "$skip", Value: tr.b.offset}})
	}
	if tr.b.limit > 0 {
		out = append(out, bson.D{{Key: "$limit", Value: tr.b.limit}})
	}
	return out
}

// rows finishes a pipeline without grouping: $sort on source paths, or on
// values computed in the stage before it, then $skip and $limit, then the final
// $project of the result columns.
func (tr *translator) rows(stages []any) []any {
	c := tr.src
	keys := tr.sortKeys(c, func(t *sortTerm) (string, any) {
		if col, ok := t.expr.(*colRef); ok {
			return col.path(), "$" + col.path()
		}
		return "", c.val(t.expr)
	})
	var computed bson.D
	for _, k := range keys {
		if k.expr != nil {
			computed = append(computed, bson.E{Key: k.field, Value: topLit(k.expr)})
		}
	}
	if len(computed) > 0 {
		stages = append(stages, bson.D{{Key: "$addFields", Value: computed}})
	}
	stages = append(stages, sortStage(keys)...)
	stages = append(stages, tr.pageStages()...)
	proj := bson.D{{Key: "_id", Value: 0}}
	for i, r := range tr.b.results {
		proj = append(proj, bson.E{Key: resultField(i), Value: topLit(c.val(r.expr))})
		tr.t.Fields = append(tr.t.Fields, resultField(i))
	}
	return append(stages, bson.D{{Key: "$project", Value: proj}})
}

// grouped finishes a pipeline with a $group: the keys of GROUP BY (or of
// the result columns for a DISTINCT without aggregates), HAVING on the
// $group output, a $project of the result columns and of any computed
// sort key, a second $group for DISTINCT over aggregates, then $sort,
// $skip, $limit and a last $project that drops the sort keys.
func (tr *translator) grouped(stages []any) []any {
	b := tr.b
	g := newGroupState(tr.src, b.results)
	gc := &ctx{tr: tr, g: g}
	keys := b.groupBy
	postDistinct := b.distinct && b.aggregate
	if b.distinct && !b.aggregate {
		keys = nil
		for _, r := range b.results {
			keys = append(keys, r.expr)
		}
	}
	for _, k := range keys {
		g.addKey(k)
	}
	vals := make([]any, len(b.results))
	for i, r := range b.results {
		vals[i] = gc.val(r.expr)
	}
	var having []any
	if b.having != nil {
		f, rest := lowerMatch(gc.pred(b.having, true))
		if len(f) > 0 {
			having = append(having, bson.D{{Key: "$match", Value: f}})
		}
		if rest != nil {
			having = append(having,
				bson.D{{Key: "$addFields", Value: bson.D{{Key: "__w1", Value: gc.lowerExpr(rest)}}}},
				bson.D{{Key: "$match", Value: bson.D{{Key: "__w1", Value: true}}}},
			)
		}
	}
	sortKeys := tr.sortKeys(gc, func(t *sortTerm) (string, any) {
		if t.result >= 0 {
			return resultField(t.result), vals[t.result]
		}
		return "", gc.val(t.expr)
	})
	stages = append(stages, g.bareSort()...)
	stages = append(stages, g.groupStage())
	stages = append(stages, having...)
	proj := bson.D{{Key: "_id", Value: 0}}
	for i := range b.results {
		v := vals[i]
		if s, ok := v.(string); ok && s == "$"+resultField(i) {
			proj = append(proj, bson.E{Key: resultField(i), Value: 1})
		} else {
			proj = append(proj, bson.E{Key: resultField(i), Value: topLit(v)})
		}
		tr.t.Fields = append(tr.t.Fields, resultField(i))
	}
	var hidden []string
	for _, k := range sortKeys {
		if k.expr != nil {
			proj = append(proj, bson.E{Key: k.field, Value: topLit(k.expr)})
			hidden = append(hidden, k.field)
		}
	}
	stages = append(stages, bson.D{{Key: "$project", Value: proj}})
	if postDistinct {
		var id bson.D
		group := bson.D{}
		again := bson.D{{Key: "_id", Value: 0}}
		for i := range b.results {
			k := "k" + strconv.Itoa(i+1)
			id = append(id, bson.E{Key: k, Value: bson.D{{Key: "$ifNull", Value: bson.A{"$" + resultField(i), nil}}}})
			again = append(again, bson.E{Key: resultField(i), Value: "$_id." + k})
		}
		group = append(group, bson.E{Key: "_id", Value: id})
		for _, h := range hidden {
			group = append(group, bson.E{Key: h, Value: bson.D{{Key: "$first", Value: "$" + h}}})
			again = append(again, bson.E{Key: h, Value: 1})
		}
		stages = append(stages, bson.D{{Key: "$group", Value: group}}, bson.D{{Key: "$project", Value: again}})
	}
	stages = append(stages, sortStage(sortKeys)...)
	stages = append(stages, tr.pageStages()...)
	if len(hidden) > 0 {
		drop := bson.D{}
		for i := range b.results {
			drop = append(drop, bson.E{Key: resultField(i), Value: 1})
		}
		stages = append(stages, bson.D{{Key: "$project", Value: drop}})
	}
	return stages
}

func marshalDoc(d bson.D) bson.Raw {
	if d == nil {
		d = bson.D{}
	}
	b, err := bson.Marshal(d)
	if err != nil {
		panic(newError("internal error: "+err.Error(), -1))
	}
	return b
}

func marshalArray(a []any) bson.Raw {
	raw := marshalDoc(bson.D{{Key: "a", Value: bson.A(a)}})
	return raw.Lookup("a").Value
}
