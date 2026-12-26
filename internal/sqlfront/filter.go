package sqlfront

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Predicates go through a small IR before they become a $match filter or a
// boolean aggregation expression. SQL has three truth values and MongoDB
// two, so a predicate is always built for one question: is the SQL value
// TRUE (want true), or is it FALSE (want false)? NOT swaps the question,
// which is how NOT pushes down with its NULL guards (design section 8.6).
type pred interface{}

type (
	pConst bool
	pAnd   []pred
	pOr    []pred
	// pCmp is x op v for a constant, non-NULL v. op is $eq, $ne, $lt,
	// $lte, $gt or $gte; every op also requires x to be present and not
	// null, as SQL's NULL op v is not true.
	pCmp struct {
		x  operand
		op string
		v  any
	}
	// pIn is x IN vals, or with not, x present, not null and not in vals.
	pIn struct {
		x    operand
		vals []any
		not  bool
	}
	// pNull is x IS NULL (missing counts), or with not, x IS NOT NULL.
	pNull struct {
		x   operand
		not bool
	}
	// pRegex is a LIKE or GLOB as a regex; not also requires x present.
	// v1 has no regex expression, so in a computed place it becomes
	// computed when set, and is refused as function fn otherwise.
	pRegex struct {
		x        operand
		re, opts string
		not      bool
		fn       string
		pos      int
		computed pred
	}
	// pExpr is a computed boolean aggregation expression.
	pExpr struct{ e any }
)

var sqlOps = map[string]string{"=": "$eq", "<>": "$ne", "<": "$lt", "<=": "$lte", ">": "$gt", ">=": "$gte"}

// complement is the operator that is TRUE exactly where op is FALSE.
var complement = map[string]string{"=": "<>", "<>": "=", "<": ">=", ">=": "<", ">": "<=", "<=": ">"}

// mirror is the operator with its operands swapped.
var mirror = map[string]string{"=": "=", "<>": "<>", "<": ">", ">": "<", "<=": ">=", ">=": "<="}

// pred builds the predicate that holds where n is TRUE (want) or FALSE
// (!want).
func (c *ctx) pred(n node, want bool) pred {
	if c.g != nil && c.g.isKey(n) {
		return c.truthy(n, want)
	}
	if isConst(n) {
		t, isNull := truthOf(c.fold(n))
		return pConst(!isNull && t == want)
	}
	switch x := n.(type) {
	case *unaryNode:
		if x.op == "NOT" {
			return c.pred(x.x, !want)
		}
	case *binaryNode:
		switch x.op {
		case "AND", "OR":
			l, r := c.pred(x.x, want), c.pred(x.y, want)
			if (x.op == "AND") == want {
				return simplifyAnd(pAnd{l, r})
			}
			return simplifyOr(pOr{l, r})
		case "=", "<>", "<", "<=", ">", ">=":
			return c.cmpPred(x.op, x.x, x.y, want)
		case "IS", "IS NOT":
			return c.isPred(x, want)
		}
	case *inNode:
		// x IN (a, b) is x = a OR x = b, NOT IN its negation, which is
		// SQL's three-valued reading of IN.
		if x.not {
			want = !want
		}
		parts := make([]pred, len(x.list))
		for i, e := range x.list {
			parts[i] = c.cmpPred("=", x.x, e, want)
		}
		if want {
			return simplifyOr(pOr(parts))
		}
		return simplifyAnd(pAnd(parts))
	case *betweenNode:
		if x.not {
			want = !want
		}
		lo, hi := c.cmpPred(">=", x.x, x.lo, want), c.cmpPred("<=", x.x, x.hi, want)
		if want {
			return simplifyAnd(pAnd{lo, hi})
		}
		return simplifyOr(pOr{lo, hi})
	case *likeNode:
		return c.likePred(x, want)
	case *nullNode:
		o := c.opnd(x.x)
		return pNull{x: o, not: x.not == want}
	case *boolTest:
		// x IS TRUE holds where x is TRUE; its negation, x IS NOT TRUE,
		// where x is FALSE or NULL.
		if want != x.not {
			return c.truthy(x.x, x.value)
		}
		return simplifyOr(pOr{c.truthy(x.x, !x.value), pNull{x: c.opnd(x.x)}})
	}
	return c.truthy(n, want)
}

// truthy is a value read as a boolean, as SQLite reads it: TRUE when it is
// a number other than zero (true for a bool field), FALSE when it is zero.
// Text counts as the number it starts with, so 'Austin' is FALSE and
// '2026-03-01' TRUE; a stored text field is tested with a regex for a
// nonzero numeric prefix, and a date column, whose copy starts with its
// year, is TRUE whenever it is present.
func (c *ctx) truthy(n node, want bool) pred {
	o := c.opnd(n)
	switch {
	case o.col != nil && dateColumn(o.col.col):
		if want {
			return pNull{x: o, not: true}
		}
		return pConst(false)
	case o.path != "" && o.typ == tText && (o.col == nil || !o.col.col.ScalarArray):
		return pRegex{x: o, re: nonzeroText, not: !want, computed: mongoTruth(o, want)}
	case o.path != "":
		if want {
			return pIn{x: o, vals: []any{int32(0), false}, not: true}
		}
		return pIn{x: o, vals: []any{int32(0), false}}
	}
	return mongoTruth(o, want)
}

// mongoTruth reads a computed value with MongoDB's truthiness, which
// agrees with SQLite's for numbers and booleans; any text counts as TRUE,
// where SQLite reads the number it starts with.
func mongoTruth(o operand, want bool) pred {
	if want {
		// $and of one value is that value's truth, as a boolean.
		return pExpr{bson.D{{Key: "$and", Value: bson.A{o.expr}}}}
	}
	return pExpr{orAny(op2("$eq", o.expr, 0), op2("$eq", o.expr, false))}
}

// nonzeroText matches text whose numeric prefix, as SQLite reads it, is
// not zero.
const nonzeroText = `^[\t\n\f\r ]*[-+]?(0*[1-9]|0*\.0*[1-9])`

// cmpPred builds x op y, where y is usually a constant. A comparison with
// NULL is never TRUE or FALSE. A constant converts by the other side's
// column kind and SQLite affinity before it is compared (design section
// 8.6); a date column, or a date function of one, compares through the
// instants of section 8.10.
func (c *ctx) cmpPred(op string, x, y node, want bool) pred {
	if !want {
		op = complement[op]
	}
	if isConst(x) && !isConst(y) {
		x, y, op = y, x, mirror[op]
	}
	if !isConst(y) {
		xv, yv := c.cmpValues(x, y)
		e := op2(sqlOps[op], xv, yv)
		return pExpr{andAll(notNull(xv), notNull(yv), e)}
	}
	v := c.fold(y)
	if v == nil {
		return pConst(false)
	}
	if p, ok := c.dateCmp(op, x, v); ok {
		return p
	}
	return c.litCmp(c.opnd(x), op, v)
}

// cmpValues translates the two sides of a comparison between expressions
// with SQLite's affinity rule: a column of TEXT affinity compared with an
// expression that has none compares as text, so a date column reads as
// its DateText; two date columns compare by the second, which is all the
// SQLite copy keeps.
func (c *ctx) cmpValues(x, y node) (xv, yv any) {
	textCol := func(n node) bool {
		col, ok := n.(*colRef)
		return ok && col.col.SQLType() == "TEXT"
	}
	affinity := func(n node) bool { _, ok := n.(*colRef); return ok }
	dx, dy := dateNode(x), dateNode(y)
	switch {
	case dx && dy:
		return secondOf(c.val(x)), secondOf(c.val(y))
	case textCol(x) && !affinity(y), textCol(y) && !affinity(x), dx && textCol(y), dy && textCol(x):
		return c.text(x), c.text(y)
	}
	return c.opnd(x).expr, c.opnd(y).expr
}

func dateNode(n node) bool {
	col, ok := n.(*colRef)
	return ok && dateColumn(col.col)
}

// litCmp compares an operand with a non-NULL SQL constant, converting the
// constant as SQLite's affinity rules would on the SQLite copy.
func (c *ctx) litCmp(o operand, op string, v any) pred {
	if o.col != nil {
		col := o.col.col
		switch {
		case col.ScalarArray:
			// JSON text in the copy, an array in the document: never a
			// $match, whose equality would test the elements.
			o.path = ""
		case col.Kind() == "bool":
			return boolCmp(o, op, v)
		case col.SQLType() == "TEXT":
			// TEXT affinity turns a number into text.
			if _, isText := v.(string); !isText {
				v = textOf(v)
			}
			if col.Kind() == "objectId" {
				return oidCmp(o, op, v.(string))
			}
		default:
			// INTEGER or REAL affinity turns numeric text into a number.
			if s, isText := v.(string); isText {
				n, ok := looksNumeric(s)
				if !ok {
					return classCmp(o, op, true)
				}
				v = n
			}
		}
	} else {
		s, isText := v.(string)
		if n, ok := looksNumeric(s); ok && isText && o.numeric {
			v, isText = n, false
		}
		switch {
		case o.typ == tText && !isText:
			return classCmp(o, op, false)
		case (o.typ == tInt || o.typ == tReal) && isText:
			return classCmp(o, op, true)
		}
	}
	return pCmp{x: o, op: sqlOps[op], v: v}
}

// classCmp decides a comparison between storage classes, where every
// number orders before every text (datatype3.html section 4.1): it holds
// for every non-NULL operand or for none. numberSide tells whether the
// operand is the number.
func classCmp(o operand, op string, numberSide bool) pred {
	c := 1
	if numberSide {
		c = -1
	}
	if cmpHolds(op, c) {
		return pNull{x: o, not: true}
	}
	return pConst(false)
}

// boolCmp compares a bool column, 0 and 1 in the SQLite copy, with a
// constant: it picks which of false and true satisfy the comparison.
func boolCmp(o operand, op string, v any) pred {
	if s, isText := v.(string); isText {
		n, ok := looksNumeric(s)
		if !ok {
			return classCmp(o, op, true)
		}
		v = n
	}
	var vals []any
	for i, b := range []bool{false, true} {
		if c, _ := compare(int64(i), v); cmpHolds(op, c) {
			vals = append(vals, b)
		}
	}
	switch len(vals) {
	case 0:
		return pConst(false)
	case 2:
		return pNull{x: o, not: true}
	}
	return pCmp{x: o, op: "$eq", v: vals[0]}
}

// oidCmp compares an ObjectId column, 24 hex digits in the SQLite copy,
// with text. Lower-case hex orders like the ObjectId's bytes, so it
// converts. Other text cannot equal a stored id; an ordering against it
// compares the ObjectId with the string in BSON order, which differs from
// SQLite's text order.
func oidCmp(o operand, op, s string) pred {
	if id, err := bson.ObjectIDFromHex(s); err == nil && s == strings.ToLower(s) {
		return pCmp{x: o, op: sqlOps[op], v: id}
	}
	switch op {
	case "=":
		return pConst(false)
	case "<>":
		return pNull{x: o, not: true}
	}
	return pCmp{x: operand{expr: o.expr, typ: tText}, op: sqlOps[op], v: s}
}

// isPred builds x IS y and x IS NOT y, which compare NULL as a value.
func (c *ctx) isPred(x *binaryNode, want bool) pred {
	if x.op == "IS NOT" {
		want = !want
	}
	a, b := x.x, x.y
	if isConst(a) && !isConst(b) {
		a, b = b, a
	}
	if isConst(b) {
		if c.fold(b) == nil {
			return pNull{x: c.opnd(a), not: !want}
		}
		if want {
			return c.cmpPred("=", a, b, true)
		}
		return simplifyOr(pOr{pNull{x: c.opnd(a)}, c.cmpPred("<>", a, b, true)})
	}
	av, bv := c.opnd(a).expr, c.opnd(b).expr
	eq := op2("$eq", bson.D{{Key: "$ifNull", Value: bson.A{av, nil}}}, bson.D{{Key: "$ifNull", Value: bson.A{bv, nil}}})
	if want {
		return pExpr{eq}
	}
	return pExpr{op1("$not", eq)}
}

// likePred builds LIKE and GLOB with a constant pattern (design section
// 8.6). LIKE folds ASCII case, so its regex carries the i option and gets
// no index bounds.
func (c *ctx) likePred(x *likeNode, want bool) pred {
	if x.not {
		want = !want
	}
	fn := "LIKE"
	if x.glob {
		fn = "GLOB"
	}
	if !isConst(x.pat) || x.esc != nil && !isConst(x.esc) {
		panic(errFunction(fn, x.pos))
	}
	pv := c.fold(x.pat)
	var ev any
	if x.esc != nil {
		if ev = c.fold(x.esc); ev == nil {
			return pConst(false)
		}
	}
	if pv == nil {
		return pConst(false)
	}
	pattern := textOf(pv)
	if p, ok := c.dateLike(x, pattern, want); ok {
		return p
	}
	re, opts := patternRegex(pattern, escapeOf(ev, x), x.glob)
	if !x.glob {
		c.tr.warn("like-no-index", "LIKE ignores ASCII case as in SQLite, so its regex carries the i option and no index bounds")
	}
	return pRegex{x: c.opnd(x.x), re: re, opts: opts, not: !want, fn: fn, pos: x.pos}
}

// escapeOf reads the ESCAPE character, -1 when there is none.
func escapeOf(esc any, x *likeNode) rune {
	if esc == nil {
		return -1
	}
	s := textOf(esc)
	r, n := utf8.DecodeRuneInString(s)
	if n == 0 || n != len(s) {
		panic(newError(msgEscape, x.pos))
	}
	return r
}

// patternRegex turns a LIKE or GLOB pattern into a Go regex. LIKE: % is
// .*, _ is one character, the escape character quotes the next one, and
// the match ignores case (option i) and crosses newlines (option s). GLOB:
// * and ? likewise, [...] a character class with ^ for negation, case
// kept; a trailing * leaves the end unanchored.
func patternRegex(p string, esc rune, glob bool) (re, opts string) {
	var b strings.Builder
	b.WriteByte('^')
	rs := []rune(p)
	open := false // GLOB: the pattern ends with * and needs no $
	for i := 0; i < len(rs); i++ {
		r := rs[i]
		open = false
		switch {
		case !glob && r == esc:
			if i+1 < len(rs) {
				i++
				b.WriteString(regexp.QuoteMeta(string(rs[i])))
			}
		case !glob && r == '%', glob && r == '*':
			b.WriteString(".*")
			open = glob
		case !glob && r == '_', glob && r == '?':
			b.WriteByte('.')
		case glob && r == '[':
			j := i + 1
			if j < len(rs) && rs[j] == '^' {
				j++
			}
			if j < len(rs) && rs[j] == ']' {
				j++
			}
			for j < len(rs) && rs[j] != ']' {
				j++
			}
			if j >= len(rs) {
				// An unclosed class matches nothing in SQLite.
				return "^\\b\\B$", ""
			}
			class := rs[i+1 : j]
			b.WriteByte('[')
			if len(class) > 0 && class[0] == '^' {
				b.WriteByte('^')
				class = class[1:]
			}
			for k, cr := range class {
				switch {
				case cr == '-' && k > 0 && k < len(class)-1:
					b.WriteByte('-')
				case strings.ContainsRune(`\]^-[`, cr):
					b.WriteByte('\\')
					b.WriteRune(cr)
				default:
					b.WriteString(regexp.QuoteMeta(string(cr)))
				}
			}
			b.WriteByte(']')
			i = j
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	re = b.String()
	switch {
	case !glob:
		return re + "$", "is"
	case open:
		re = strings.TrimSuffix(re, ".*")
		if strings.ContainsAny(re, ".[") {
			return re, "s"
		}
		return re, ""
	}
	return re + "$", "s"
}

// matchRegex evaluates a converted pattern on constant text.
func matchRegex(re, opts, s string) bool {
	flags := ""
	if opts != "" {
		flags = "(?" + opts + ")"
	}
	r, err := regexp.Compile(flags + re)
	return err == nil && r.MatchString(s)
}

func simplifyAnd(p pAnd) pred {
	var out pAnd
	for _, x := range p {
		switch y := x.(type) {
		case pConst:
			if !y {
				return pConst(false)
			}
		case pAnd:
			out = append(out, y...)
		default:
			out = append(out, x)
		}
	}
	out = mergeIn(out, true)
	switch len(out) {
	case 0:
		return pConst(true)
	case 1:
		return out[0]
	}
	return out
}

func simplifyOr(p pOr) pred {
	var out pOr
	for _, x := range p {
		switch y := x.(type) {
		case pConst:
			if y {
				return pConst(true)
			}
		case pOr:
			out = append(out, y...)
		default:
			out = append(out, x)
		}
	}
	out = pOr(mergeIn([]pred(out), false))
	switch len(out) {
	case 0:
		return pConst(false)
	case 1:
		return out[0]
	}
	return out
}

// mergeIn folds x = a OR x = b into x IN (a, b), and x <> a AND x <> b
// into x NOT IN (a, b), for one field.
func mergeIn(ps []pred, and bool) []pred {
	want := "$eq"
	if and {
		want = "$ne"
	}
	var out []pred
	index := map[string]int{}
	for _, p := range ps {
		var vals []any
		var o operand
		switch y := p.(type) {
		case pCmp:
			if y.op != want || y.x.path == "" {
				out = append(out, p)
				continue
			}
			o, vals = y.x, []any{y.v}
		case pIn:
			if y.not != and || y.x.path == "" {
				out = append(out, p)
				continue
			}
			o, vals = y.x, y.vals
		default:
			out = append(out, p)
			continue
		}
		if i, ok := index[o.path]; ok {
			in := out[i].(pIn)
			in.vals = append(in.vals, vals...)
			out[i] = in
			continue
		}
		index[o.path] = len(out)
		out = append(out, pIn{x: o, vals: vals, not: and})
	}
	for i, p := range out {
		if in, ok := p.(pIn); ok && len(in.vals) == 1 {
			out[i] = pCmp{x: in.x, op: want, v: in.vals[0]}
		}
	}
	return out
}

// lowerMatch splits a predicate into the part the $match language can
// express and the rest, which must be computed. Only an AND splits; any
// other predicate goes whole to one side.
func lowerMatch(p pred) (filter bson.D, rest pred) {
	var parts []bson.D
	var left pAnd
	ps := []pred{p}
	if a, ok := p.(pAnd); ok {
		ps = a
	}
	for _, q := range ps {
		if f, ok := matchOf(q); ok {
			parts = append(parts, f)
		} else {
			left = append(left, q)
		}
	}
	filter = mergeFilters(parts)
	switch len(left) {
	case 0:
		return filter, nil
	case 1:
		return filter, left[0]
	}
	return filter, left
}

// matchOf is p as a $match filter, when every part of it tests a stored
// field.
func matchOf(p pred) (bson.D, bool) {
	switch x := p.(type) {
	case pConst:
		if x {
			return bson.D{}, true
		}
		return bson.D{{Key: "$alwaysFalse", Value: 1}}, true
	case pCmp:
		if x.x.path == "" {
			return nil, false
		}
		switch x.op {
		case "$eq":
			return bson.D{{Key: x.x.path, Value: x.v}}, true
		case "$ne":
			return bson.D{{Key: x.x.path, Value: bson.D{{Key: "$nin", Value: bson.A{x.v, nil}}}}}, true
		}
		return bson.D{{Key: x.x.path, Value: bson.D{{Key: x.op, Value: x.v}}}}, true
	case pIn:
		if x.x.path == "" {
			return nil, false
		}
		if x.not {
			return bson.D{{Key: x.x.path, Value: bson.D{{Key: "$nin", Value: append(bson.A(x.vals), nil)}}}}, true
		}
		return bson.D{{Key: x.x.path, Value: bson.D{{Key: "$in", Value: bson.A(x.vals)}}}}, true
	case pNull:
		if x.x.path == "" {
			return nil, false
		}
		if x.not {
			return bson.D{{Key: x.x.path, Value: bson.D{{Key: "$ne", Value: nil}}}}, true
		}
		return bson.D{{Key: x.x.path, Value: nil}}, true
	case pRegex:
		if x.x.path == "" {
			return nil, false
		}
		re := bson.D{{Key: "$regex", Value: x.re}}
		if x.opts != "" {
			re = append(re, bson.E{Key: "$options", Value: x.opts})
		}
		if x.not {
			return bson.D{{Key: "$and", Value: bson.A{
				bson.D{{Key: x.x.path, Value: bson.D{{Key: "$ne", Value: nil}}}},
				bson.D{{Key: x.x.path, Value: bson.D{{Key: "$not", Value: re}}}},
			}}}, true
		}
		return bson.D{{Key: x.x.path, Value: re}}, true
	case pAnd:
		var parts []bson.D
		for _, q := range x {
			f, ok := matchOf(q)
			if !ok {
				return nil, false
			}
			parts = append(parts, f)
		}
		return mergeFilters(parts), true
	case pOr:
		var parts bson.A
		for _, q := range x {
			f, ok := matchOf(q)
			if !ok {
				return nil, false
			}
			parts = append(parts, f)
		}
		return bson.D{{Key: "$or", Value: parts}}, true
	}
	return nil, false
}

// mergeFilters ANDs filters into one document: fields and operators that
// do not repeat merge (created: {$gte, $lt}); anything else goes into an
// $and.
func mergeFilters(parts []bson.D) bson.D {
	var out bson.D
	var and bson.A
	for _, f := range parts {
		for _, e := range f {
			if e.Key == "$alwaysFalse" {
				return bson.D{{Key: "$alwaysFalse", Value: 1}}
			}
			if i := indexOf(out, e.Key); i >= 0 {
				if merged, ok := mergeOps(out[i].Value, e.Value); ok {
					out[i].Value = merged
				} else {
					and = append(and, bson.D{e})
				}
				continue
			}
			out = append(out, e)
		}
	}
	if len(and) > 0 {
		if i := indexOf(out, "$and"); i >= 0 {
			out[i].Value = append(out[i].Value.(bson.A), and...)
		} else {
			out = append(out, bson.E{Key: "$and", Value: and})
		}
	}
	return out
}

func indexOf(d bson.D, key string) int {
	for i, e := range d {
		if e.Key == key {
			return i
		}
	}
	return -1
}

// mergeOps merges two operator documents on one field when they share no
// operator.
func mergeOps(a, b any) (any, bool) {
	da, okA := a.(bson.D)
	db, okB := b.(bson.D)
	if !okA || !okB || !isOpDoc(da) || !isOpDoc(db) {
		return nil, false
	}
	out := append(bson.D{}, da...)
	for _, e := range db {
		if indexOf(out, e.Key) >= 0 || e.Key == "$regex" || e.Key == "$options" || e.Key == "$not" {
			return nil, false
		}
		out = append(out, e)
	}
	if indexOf(da, "$regex") >= 0 {
		return nil, false
	}
	return out, true
}

func isOpDoc(d bson.D) bool {
	return len(d) > 0 && strings.HasPrefix(d[0].Key, "$")
}

// lowerExpr is p as a boolean aggregation expression.
func (c *ctx) lowerExpr(p pred) any {
	switch x := p.(type) {
	case pConst:
		return bool(x)
	case pCmp:
		e := op2(x.op, x.x.expr, lit(x.v))
		switch x.op {
		case "$ne", "$lt", "$lte":
			return andAll(notNull(x.x.expr), e)
		}
		return e
	case pIn:
		parts := make([]any, len(x.vals))
		for i, v := range x.vals {
			if x.not {
				parts[i] = op2("$ne", x.x.expr, lit(v))
			} else {
				parts[i] = op2("$eq", x.x.expr, lit(v))
			}
		}
		if x.not {
			return andAll(append([]any{notNull(x.x.expr)}, parts...)...)
		}
		return orAny(parts...)
	case pNull:
		if x.not {
			return notNull(x.x.expr)
		}
		return op2("$lte", x.x.expr, nil)
	case pRegex:
		if x.computed != nil {
			return c.lowerExpr(x.computed)
		}
		panic(errFunction(x.fn, x.pos))
	case pAnd:
		parts := make([]any, len(x))
		for i, q := range x {
			parts[i] = c.lowerExpr(q)
		}
		return andAll(parts...)
	case pOr:
		parts := make([]any, len(x))
		for i, q := range x {
			parts[i] = c.lowerExpr(q)
		}
		return orAny(parts...)
	case pExpr:
		return x.e
	}
	panic(newError("internal error: unexpected predicate", -1))
}
