package sqlfront

import (
	"math"
	"strconv"
	"time"

	"github.com/nil68657/nildb/internal/nlq"
)

// Options controls Bind.
type Options struct {
	// DoubleQuoteFallback reads a double-quoted name that matches no
	// column as a string literal, as SQLite's library default does
	// (design section 8.5). Off, such a name is "no such column".
	DoubleQuoteFallback bool
	// Now is the time 'now', CURRENT_DATE and the other clock values fold
	// to. Zero means time.Now when Bind runs.
	Now time.Time
	// DefaultLimit is added as LIMIT when the statement has none; 0 adds
	// nothing.
	DefaultLimit int64
}

// DefaultOptions returns the options cmd/nlq-eval and nildb-ui use: the
// double-quote fallback on, the clock read at bind time, no limit.
func DefaultOptions() Options { return Options{DoubleQuoteFallback: true} }

// Bound is a statement whose names resolved against a schema with
// SQLite's rules (design section 8.4). Translate turns it into a command.
type Bound struct {
	from     *fromClause
	results  []*boundResult
	where    node
	groupBy  []node
	having   node
	orderBy  []*sortTerm
	limit    int64 // -1: none
	offset   int64
	distinct bool
	// aggregate is set when a result, HAVING or ORDER BY term holds an
	// aggregate, or the statement has GROUP BY.
	aggregate bool
	now       time.Time
	warnings  []Warning
}

// boundResult is one result column after * expansion.
type boundResult struct {
	label string
	alias string // "" when the result has no alias
	expr  node
	pos   int
}

// sortTerm is one ORDER BY term: a result column, or an expression.
type sortTerm struct {
	result int  // index into results, -1 for an expression
	expr   node // the term's expression; the result's when result >= 0
	desc   bool
	nulls  Nulls
	nocase bool
	pos    int
}

// clause names where an expression is bound, which decides what a name
// may resolve to.
type clause uint8

const (
	inResult clause = iota
	inWhere
	inGroupBy
	inHaving
	inOrderBy
	inJoin
	inLimit
)

// The bound tree. Names are resolved, parentheses dropped, function names
// upper-cased and constants converted to SQL values: nil, int64, float64
// or string.
type node interface{ at() int }

type colRef struct {
	pos int
	ref *tableRef
	col *nlq.Column
}

type constNode struct {
	pos int
	v   any
}

type unaryNode struct {
	pos int
	op  string // NOT, -, +
	x   node
}

type binaryNode struct {
	pos  int
	op   string // as in Binary
	x, y node
}

type inNode struct {
	pos  int
	x    node
	not  bool
	list []node
}

type betweenNode struct {
	pos       int
	x, lo, hi node
	not       bool
}

type likeNode struct {
	pos         int
	glob, not   bool
	x, pat, esc node // esc is nil when absent
}

type nullNode struct {
	pos int
	x   node
	not bool
}

// boolTest is x IS [NOT] TRUE or x IS [NOT] FALSE, which is never NULL.
type boolTest struct {
	pos   int
	x     node
	value bool
	not   bool
}

type callNode struct {
	pos            int
	name           string // upper case
	written        string // as written, for SQLite's argument-count text
	distinct, star bool
	args           []node
	agg            bool
}

type caseNode struct {
	pos   int
	base  node
	whens []whenNode
	els   node
}

type whenNode struct{ cond, then node }

type castNode struct {
	pos int
	x   node
	typ string // upper case
}

func (n *colRef) at() int      { return n.pos }
func (n *constNode) at() int   { return n.pos }
func (n *unaryNode) at() int   { return n.pos }
func (n *binaryNode) at() int  { return n.pos }
func (n *inNode) at() int      { return n.pos }
func (n *betweenNode) at() int { return n.pos }
func (n *likeNode) at() int    { return n.pos }
func (n *nullNode) at() int    { return n.pos }
func (n *boolTest) at() int    { return n.pos }
func (n *callNode) at() int    { return n.pos }
func (n *caseNode) at() int    { return n.pos }
func (n *castNode) at() int    { return n.pos }

// path is the document path a bound column reads.
func (c *colRef) path() string { return c.ref.path(c.col) }

// aggregates and scalar functions the translator knows (design section
// 8.2); every other name is refused with "function <NAME> is not
// supported".
var (
	aggregateNames = map[string]bool{"COUNT": true, "SUM": true, "TOTAL": true, "AVG": true, "MIN": true, "MAX": true}
	scalarNames    = map[string]bool{
		"COALESCE": true, "IFNULL": true, "NULLIF": true, "IIF": true, "IF": true, "LOWER": true, "UPPER": true,
		"STRFTIME": true, "DATE": true, "TIME": true, "DATETIME": true, "JULIANDAY": true, "UNIXEPOCH": true,
		"SUBSTR": true, "SUBSTRING": true,
	}
)

type binder struct {
	*Bound
	schema *nlq.Schema
	opts   Options
	inAgg  string // the aggregate whose arguments are being bound
}

func (b *binder) fail(e *Error) { panic(e) }

// catch turns a panicking *Error into a returned error.
func catch(err *error) {
	if r := recover(); r != nil {
		e, ok := r.(*Error)
		if !ok {
			panic(r)
		}
		*err = e
	}
}

func (b *binder) warn(code, msg string) {
	for _, w := range b.warnings {
		if w.Code == code && w.Msg == msg {
			return
		}
	}
	b.warnings = append(b.warnings, Warning{Code: code, Msg: msg})
}

// Bind resolves the names of sel against s with SQLite's binding order
// (design section 8.4): input columns in the result list and WHERE, then
// in GROUP BY and HAVING an output alias when no input column has the
// name, and in ORDER BY an ordinal, an output alias, a result expression
// and then input columns. A refusal is an *Error with a section 8.14 text.
func Bind(sel *Select, s *nlq.Schema, o Options) (bound *Bound, err error) {
	defer catch(&err)
	b := &binder{Bound: &Bound{limit: -1, now: o.Now}, schema: s, opts: o}
	if b.now.IsZero() {
		b.now = time.Now()
	}
	b.bindFrom(sel.From)
	b.distinct = sel.Distinct
	for _, r := range sel.Results {
		if r.Star {
			if len(sel.GroupBy) > 0 {
				b.fail(newError(msgStarGroupBy, r.Pos))
			}
			b.results = append(b.results, b.starColumns(r)...)
			continue
		}
		br := &boundResult{label: label(r), expr: b.bindExpr(r.Expr, inResult), pos: r.Pos}
		if r.Alias != nil {
			br.alias = r.Alias.Name
		}
		b.results = append(b.results, br)
	}
	if sel.Where != nil {
		b.where = b.bindExpr(sel.Where, inWhere)
	}
	for i, g := range sel.GroupBy {
		b.groupBy = append(b.groupBy, b.bindGroupTerm(g, i))
	}
	if sel.Having != nil {
		if len(sel.GroupBy) == 0 {
			b.fail(newError(msgHavingAlone, exprPos(sel.Having)))
		}
		b.having = b.bindExpr(sel.Having, inHaving)
	}
	for i, o := range sel.OrderBy {
		b.orderBy = append(b.orderBy, b.bindOrderTerm(o, i))
	}
	if sel.Limit != nil {
		b.limit = b.constCount(sel.Limit)
		if sel.Offset != nil {
			b.offset = b.constCount(sel.Offset)
		}
	} else if o.DefaultLimit > 0 {
		b.limit = o.DefaultLimit
	}
	b.aggregate = len(b.groupBy) > 0 || b.having != nil
	for _, r := range b.results {
		b.aggregate = b.aggregate || hasAggregate(r.expr)
	}
	for _, t := range b.orderBy {
		b.aggregate = b.aggregate || hasAggregate(t.expr)
	}
	return b.Bound, nil
}

// ordinalOf reports whether e is an integer constant SQLite reads as a
// result position in GROUP BY and ORDER BY: an integer literal, with any
// number of unary signs.
func ordinalOf(e Expr) (int64, bool) {
	switch x := e.(type) {
	case *Literal:
		return x.Int, x.Kind == LitInt
	case *Unary:
		k, ok := ordinalOf(x.X)
		switch {
		case !ok || x.Op == "NOT":
			return 0, false
		case x.Op == "-":
			return -k, true
		}
		return k, true
	}
	return 0, false
}

func stripParens(e Expr) Expr {
	for {
		p, ok := e.(*Paren)
		if !ok {
			return e
		}
		e = p.X
	}
}

func exprPos(e Expr) int {
	pos, _ := e.Bounds()
	return pos
}

// bindGroupTerm binds GROUP BY term i: an ordinal names a result, an input
// column wins over an output alias of the same name, and an alias's
// expression is substituted (design section 8.4).
func (b *binder) bindGroupTerm(g Expr, i int) node {
	if k, ok := ordinalOf(g); ok {
		if k < 1 || k > int64(len(b.results)) {
			b.fail(errGroupByRange(int64(i+1), len(b.results), exprPos(g)))
		}
		e := b.results[k-1].expr
		if hasAggregate(e) {
			b.fail(newError(msgAggGroupBy, exprPos(g)))
		}
		return e
	}
	return b.bindExpr(g, inGroupBy)
}

// bindOrderTerm binds ORDER BY term i: an ordinal, then a bare name equal
// to an output alias (the alias wins), then an expression equal to a
// result expression, then any expression, inside which an input column
// wins over an alias.
func (b *binder) bindOrderTerm(o *Order, i int) *sortTerm {
	t := &sortTerm{result: -1, desc: o.Desc, nulls: o.Nulls, pos: o.Pos}
	if o.Collate != nil {
		switch asciiUpper(o.Collate.Name) {
		case "BINARY":
		case "NOCASE":
			t.nocase = true
		case "RTRIM":
			b.fail(errCollationUnsupported(o.Collate.Name, o.Collate.Pos))
		default:
			b.fail(errCollation(o.Collate.Name, o.Collate.Pos))
		}
	}
	if k, ok := ordinalOf(o.Expr); ok {
		if k < 1 || k > int64(len(b.results)) {
			b.fail(errOrderByRange(int64(i+1), len(b.results), exprPos(o.Expr)))
		}
		t.result = int(k - 1)
	} else if c, ok := stripParens(o.Expr).(*Column); ok && c.Table == nil {
		for j, r := range b.results {
			if r.alias != "" && equalFold(r.alias, c.Name.Name) {
				t.result = j
				break
			}
		}
	}
	if t.result < 0 {
		e := b.bindExpr(o.Expr, inOrderBy)
		for j, r := range b.results {
			if sameNode(e, r.expr) {
				t.result = j
				break
			}
		}
		t.expr = e
	}
	if t.result >= 0 {
		t.expr = b.results[t.result].expr
	}
	return t
}

// constCount evaluates LIMIT or OFFSET: a constant integer expression that
// is not negative.
func (b *binder) constCount(e Expr) int64 {
	n := b.bindExpr(e, inLimit)
	v, err := evalConst(n, nil, b.now.UnixMilli())
	if err != nil {
		b.fail(newError(msgLimit, exprPos(e)))
	}
	switch x := v.(type) {
	case int64:
		if x >= 0 {
			return x
		}
	case float64:
		if x >= 0 && x == math.Trunc(x) && x < 1<<63 {
			return int64(x)
		}
	case string:
		if i, ok := sqliteInt(x); ok && i >= 0 {
			return i
		}
	}
	b.fail(newError(msgLimit, exprPos(e)))
	return 0
}

// bindExpr binds one expression in clause cl.
func (b *binder) bindExpr(e Expr, cl clause) node {
	switch x := e.(type) {
	case *Paren:
		return b.bindExpr(x.X, cl)
	case *Column:
		return b.bindColumn(x, cl)
	case *Literal:
		return b.literal(x)
	case *Unary:
		inner := b.bindExpr(x.X, cl)
		if x.Op == "-" {
			if l, ok := x.X.(*Literal); ok && l.Kind == LitReal && l.Text == "9223372036854775808" {
				return &constNode{pos: x.Pos, v: int64(math.MinInt64)}
			}
		}
		return &unaryNode{pos: x.Pos, op: x.Op, x: inner}
	case *Binary:
		if l, ok := stripParens(x.Y).(*Literal); ok && l.Kind == LitBool && (x.Op == "IS" || x.Op == "IS NOT") {
			// SQLite reads x IS TRUE and x IS FALSE as truth tests, not
			// as x IS 1 (lang_expr.html, the IS TRUE operators).
			return &boolTest{pos: x.Pos, x: b.bindExpr(x.X, cl), value: l.Bool, not: x.Op == "IS NOT"}
		}
		return &binaryNode{pos: x.Pos, op: x.Op, x: b.bindExpr(x.X, cl), y: b.bindExpr(x.Y, cl)}
	case *In:
		n := &inNode{pos: x.Pos, x: b.bindExpr(x.X, cl), not: x.Not}
		for _, v := range x.List {
			n.list = append(n.list, b.bindExpr(v, cl))
		}
		return n
	case *Between:
		return &betweenNode{pos: x.Pos, x: b.bindExpr(x.X, cl), lo: b.bindExpr(x.Lo, cl), hi: b.bindExpr(x.Hi, cl), not: x.Not}
	case *Like:
		n := &likeNode{pos: x.Pos, glob: x.Op == "GLOB", not: x.Not, x: b.bindExpr(x.X, cl), pat: b.bindExpr(x.Pattern, cl)}
		if x.Escape != nil {
			n.esc = b.bindExpr(x.Escape, cl)
		}
		return n
	case *IsNull:
		return &nullNode{pos: x.Pos, x: b.bindExpr(x.X, cl), not: x.Not}
	case *Call:
		return b.bindCall(x, cl)
	case *Case:
		n := &caseNode{pos: x.Pos}
		if x.Base != nil {
			n.base = b.bindExpr(x.Base, cl)
		}
		for _, w := range x.Whens {
			n.whens = append(n.whens, whenNode{b.bindExpr(w.Cond, cl), b.bindExpr(w.Then, cl)})
		}
		if x.Else != nil {
			n.els = b.bindExpr(x.Else, cl)
		}
		return n
	case *Cast:
		return &castNode{pos: x.Pos, x: b.bindExpr(x.X, cl), typ: asciiUpper(x.Type)}
	}
	b.fail(errSyntax(e.String(), exprPos(e)))
	return nil
}

func (b *binder) literal(l *Literal) node {
	n := &constNode{pos: l.Pos}
	switch l.Kind {
	case LitInt:
		n.v = l.Int
	case LitReal:
		n.v = l.Real
	case LitString:
		n.v = l.Str
	case LitBool:
		n.v = int64(0)
		if l.Bool {
			n.v = int64(1)
		}
	case LitCurrentDate:
		n.v = b.now.UTC().Format("2006-01-02")
	case LitCurrentTime:
		n.v = b.now.UTC().Format("15:04:05")
	case LitCurrentTimestamp:
		n.v = b.now.UTC().Format("2006-01-02 15:04:05")
	}
	return n
}

// bindColumn resolves a name: an input column first; then, by clause, an
// output alias; then the double-quote fallback (design section 8.5).
func (b *binder) bindColumn(c *Column, cl clause) node {
	if cl == inLimit {
		b.fail(newError(msgLimit, c.Pos))
	}
	if ref, ok := b.lookupColumn(c); ok {
		if c.Name.Quote == '"' && c.Table == nil {
			b.warn("dq-literal", `"`+c.Name.Name+`" names column `+ref.col.Name+`, so it reads that column, not the string '`+c.Name.Name+`'`)
		}
		return ref
	}
	name := c.Name.Name
	if r := b.lookupAlias(name); r != nil {
		switch cl {
		case inWhere:
			if a := firstAggregate(r.expr); a != nil {
				b.fail(errMisuseOfAggregate(a.written, c.Pos))
			}
			b.fail(errAliasInWhere(name, c.Pos))
		case inGroupBy:
			if hasAggregate(r.expr) {
				b.fail(newError(msgAggGroupBy, c.Pos))
			}
			return r.expr
		case inHaving, inOrderBy:
			return r.expr
		}
	}
	if c.Name.Quote == '"' && b.opts.DoubleQuoteFallback {
		b.warn("dq-literal", `"`+name+`" names no column, so it reads as the string '`+name+`'`)
		return &constNode{pos: c.Pos, v: name}
	}
	if c.Table != nil {
		name = c.Table.Name + "." + name
	}
	b.fail(errNoSuchColumn(name, c.Pos))
	return nil
}

// bindCall checks a function against the known names and its argument
// count, and refuses aggregates where SQLite does.
func (b *binder) bindCall(x *Call, cl clause) node {
	name := asciiUpper(x.Name.Name)
	n := &callNode{pos: x.Pos, name: name, written: x.Name.Name, distinct: x.Distinct, star: x.Star}
	agg := aggregateNames[name] && (len(x.Args) <= 1 || name == "COUNT")
	if (name == "MIN" || name == "MAX") && len(x.Args) != 1 {
		b.fail(errFunction(name, x.Pos))
	}
	if !agg && !scalarNames[name] {
		b.fail(errFunction(name, x.Pos))
	}
	if agg {
		switch {
		case cl == inWhere || cl == inJoin || cl == inLimit:
			b.fail(errMisuseOfAggregate(x.Name.Name, x.Pos))
		case cl == inGroupBy:
			b.fail(newError(msgAggGroupBy, x.Pos))
		case b.inAgg != "":
			b.fail(errMisuseOfAggregate(x.Name.Name, x.Pos))
		}
		n.agg = true
		b.inAgg = name
		defer func() { b.inAgg = "" }()
	}
	if x.Star && name != "COUNT" || x.Distinct && (!agg || len(x.Args) != 1) {
		b.fail(errArgs(x.Name.Name, x.Pos))
	}
	for _, a := range x.Args {
		n.args = append(n.args, b.bindExpr(a, cl))
	}
	if !arityOK(name, len(n.args), x.Star) {
		b.fail(errArgs(x.Name.Name, x.Pos))
	}
	return n
}

func arityOK(name string, n int, star bool) bool {
	switch name {
	case "COUNT":
		return n <= 1 && !(star && n > 0)
	case "SUM", "TOTAL", "AVG", "MIN", "MAX", "LOWER", "UPPER":
		return n == 1
	case "COALESCE", "IIF", "IF":
		return n >= 2
	case "IFNULL", "NULLIF":
		return n == 2
	case "STRFTIME":
		return n >= 1
	case "SUBSTR", "SUBSTRING":
		return n == 2 || n == 3
	}
	return true // DATE, TIME, DATETIME, JULIANDAY, UNIXEPOCH take 0 or more
}

// walk calls fn on n and every node below it.
func walk(n node, fn func(node)) {
	if n == nil {
		return
	}
	fn(n)
	switch x := n.(type) {
	case *unaryNode:
		walk(x.x, fn)
	case *binaryNode:
		walk(x.x, fn)
		walk(x.y, fn)
	case *inNode:
		walk(x.x, fn)
		for _, v := range x.list {
			walk(v, fn)
		}
	case *betweenNode:
		walk(x.x, fn)
		walk(x.lo, fn)
		walk(x.hi, fn)
	case *likeNode:
		walk(x.x, fn)
		walk(x.pat, fn)
		walk(x.esc, fn)
	case *nullNode:
		walk(x.x, fn)
	case *boolTest:
		walk(x.x, fn)
	case *callNode:
		for _, a := range x.args {
			walk(a, fn)
		}
	case *caseNode:
		walk(x.base, fn)
		for _, w := range x.whens {
			walk(w.cond, fn)
			walk(w.then, fn)
		}
		walk(x.els, fn)
	case *castNode:
		walk(x.x, fn)
	}
}

func firstAggregate(n node) *callNode {
	var found *callNode
	walk(n, func(m node) {
		if c, ok := m.(*callNode); ok && c.agg && found == nil {
			found = c
		}
	})
	return found
}

func hasAggregate(n node) bool { return firstAggregate(n) != nil }

// isConst reports whether n reads no column and no aggregate, so it can be
// evaluated at bind time.
func isConst(n node) bool {
	ok := true
	walk(n, func(m node) {
		switch x := m.(type) {
		case *colRef:
			ok = false
		case *callNode:
			if x.agg {
				ok = false
			}
		}
	})
	return ok
}

// sameNode compares two bound expressions structurally, as SQLite's
// sqlite3ExprCompare matches an ORDER BY term against a result.
func sameNode(a, b node) bool {
	switch x := a.(type) {
	case nil:
		return b == nil
	case *colRef:
		y, ok := b.(*colRef)
		return ok && x.ref == y.ref && x.col == y.col
	case *constNode:
		y, ok := b.(*constNode)
		return ok && sameConst(x.v, y.v)
	case *unaryNode:
		y, ok := b.(*unaryNode)
		return ok && x.op == y.op && sameNode(x.x, y.x)
	case *binaryNode:
		y, ok := b.(*binaryNode)
		return ok && x.op == y.op && sameNode(x.x, y.x) && sameNode(x.y, y.y)
	case *inNode:
		y, ok := b.(*inNode)
		return ok && x.not == y.not && sameNode(x.x, y.x) && sameList(x.list, y.list)
	case *betweenNode:
		y, ok := b.(*betweenNode)
		return ok && x.not == y.not && sameNode(x.x, y.x) && sameNode(x.lo, y.lo) && sameNode(x.hi, y.hi)
	case *likeNode:
		y, ok := b.(*likeNode)
		return ok && x.glob == y.glob && x.not == y.not && sameNode(x.x, y.x) && sameNode(x.pat, y.pat) && sameNode(x.esc, y.esc)
	case *nullNode:
		y, ok := b.(*nullNode)
		return ok && x.not == y.not && sameNode(x.x, y.x)
	case *boolTest:
		y, ok := b.(*boolTest)
		return ok && x.value == y.value && x.not == y.not && sameNode(x.x, y.x)
	case *callNode:
		y, ok := b.(*callNode)
		return ok && x.name == y.name && x.distinct == y.distinct && x.star == y.star && sameList(x.args, y.args)
	case *caseNode:
		y, ok := b.(*caseNode)
		if !ok || len(x.whens) != len(y.whens) || !sameNode(x.base, y.base) || !sameNode(x.els, y.els) {
			return false
		}
		for i := range x.whens {
			if !sameNode(x.whens[i].cond, y.whens[i].cond) || !sameNode(x.whens[i].then, y.whens[i].then) {
				return false
			}
		}
		return true
	case *castNode:
		y, ok := b.(*castNode)
		return ok && x.typ == y.typ && sameNode(x.x, y.x)
	}
	return false
}

func sameList(a, b []node) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameNode(a[i], b[i]) {
			return false
		}
	}
	return true
}

func sameConst(a, b any) bool {
	switch x := a.(type) {
	case nil:
		return b == nil
	case int64:
		y, ok := b.(int64)
		return ok && x == y
	case float64:
		y, ok := b.(float64)
		return ok && (x == y || x != x && y != y)
	case string:
		y, ok := b.(string)
		return ok && x == y
	}
	return false
}

// sqliteInt reads text as SQLite's numeric affinity would when the result
// is an integer: optional spaces, a sign and digits, nothing else.
func sqliteInt(s string) (int64, bool) {
	i, err := strconv.ParseInt(trimSQLSpace(s), 10, 64)
	return i, err == nil
}
