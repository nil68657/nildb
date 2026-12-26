package sqlfront

import (
	"math"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// sqlType is the storage class an expression yields in SQLite, as far as
// the translator can tell from the schema.
type sqlType uint8

const (
	tUnknown sqlType = iota
	tNull
	tInt
	tReal
	tText
)

// typeOf infers the SQLite type of n. Columns take their DDL type (a bool
// column is INTEGER 0 or 1); functions and operators follow SQLite's
// result types.
func typeOf(n node) sqlType {
	switch x := n.(type) {
	case *colRef:
		if x.col.ScalarArray {
			return tText
		}
		switch x.col.SQLType() {
		case "INTEGER":
			return tInt
		case "REAL":
			return tReal
		}
		return tText
	case *constNode:
		switch x.v.(type) {
		case nil:
			return tNull
		case int64:
			return tInt
		case float64:
			return tReal
		}
		return tText
	case *unaryNode:
		if x.op == "NOT" {
			return tInt
		}
		return numType(typeOf(x.x), tInt)
	case *binaryNode:
		switch x.op {
		case "+", "-", "*", "%":
			return numType(arithType(x.x), arithType(x.y))
		case "/":
			if realCast(x.x) || realCast(x.y) {
				return tReal
			}
			return numType(arithType(x.x), arithType(x.y))
		case "||":
			return tText
		}
		return tInt
	case *inNode, *betweenNode, *likeNode, *nullNode, *boolTest:
		return tInt
	case *callNode:
		switch x.name {
		case "COUNT":
			return tInt
		case "SUM":
			if t := typeOf(x.args[0]); t == tInt {
				return tInt
			}
			return tReal
		case "TOTAL", "AVG", "JULIANDAY":
			return tReal
		case "MIN", "MAX":
			return typeOf(x.args[0])
		case "COALESCE", "IFNULL", "IIF", "IF":
			t := tNull
			for _, a := range x.args {
				t = commonType(t, typeOf(a))
			}
			return t
		case "NULLIF":
			return typeOf(x.args[0])
		case "UNIXEPOCH":
			if subsec(x.args) {
				return tReal
			}
			return tInt
		}
		return tText
	case *caseNode:
		t := tNull
		for _, w := range x.whens {
			t = commonType(t, typeOf(w.then))
		}
		if x.els != nil {
			t = commonType(t, typeOf(x.els))
		}
		return t
	case *castNode:
		switch affinityOf(x.typ) {
		case affInteger:
			return tInt
		case affReal:
			return tReal
		case affText:
			return tText
		}
	}
	return tUnknown
}

// arithType is the type of n once SQLite's arithmetic has read it as a
// number, which num reproduces: text constants by their numeric prefix,
// a date column as its year, a date function by numericReading.
func arithType(n node) sqlType {
	switch x := n.(type) {
	case *constNode:
		if s, ok := x.v.(string); ok {
			if _, isInt := toNum(s).(int64); isInt {
				return tInt
			}
			return tReal
		}
	case *colRef:
		if dateColumn(x.col) {
			return tInt
		}
	case *callNode:
		if isDateFn(x.name) && typeOf(x) == tText {
			if numericReading(x) == "int" {
				return tInt
			}
			return tReal
		}
	}
	return typeOf(n)
}

func numType(a, b sqlType) sqlType {
	switch {
	case a == tInt && b == tInt:
		return tInt
	case (a == tInt || a == tReal) && (b == tInt || b == tReal):
		return tReal
	}
	return tUnknown
}

func commonType(a, b sqlType) sqlType {
	switch {
	case a == tNull:
		return b
	case b == tNull || a == b:
		return a
	}
	return tUnknown
}

func numeric(n node) bool { t := typeOf(n); return t == tInt || t == tReal }

// realCast reports a CAST(x AS REAL) of a number, which a division drops
// (design section 8.6).
func realCast(n node) bool {
	c, ok := n.(*castNode)
	return ok && affinityOf(c.typ) == affReal && numeric(c.x)
}

// affinity is SQLite's column affinity of a type name (datatype3.html
// section 3.1).
type affinity uint8

const (
	affNumeric affinity = iota
	affInteger
	affText
	affBlob
	affReal
)

func affinityOf(typ string) affinity {
	t := asciiUpper(typ)
	switch {
	case strings.Contains(t, "INT"):
		return affInteger
	case strings.Contains(t, "CHAR"), strings.Contains(t, "CLOB"), strings.Contains(t, "TEXT"):
		return affText
	case strings.Contains(t, "BLOB"), t == "":
		return affBlob
	case strings.Contains(t, "REAL"), strings.Contains(t, "FLOA"), strings.Contains(t, "DOUB"):
		return affReal
	}
	return affNumeric
}

// Constant evaluation follows SQLite's value rules: NULL propagates,
// integer arithmetic overflows to real, division by zero is NULL, text
// converts to the number its longest numeric prefix spells, and numbers
// order before text. Values are nil, int64, float64 and string.

// evalConst evaluates a bound expression with no column. env, when not
// nil, supplies the value of a column or aggregate node; EmptyRow uses it
// to evaluate results over no rows. A refusal (a zone modifier, a bad
// modifier in a folded date) is an *Error.
func evalConst(n node, env func(node) (any, bool), nowMS int64) (v any, err error) {
	defer catch(&err)
	e := &evaluator{env: env, nowMS: nowMS}
	return e.eval(n), nil
}

// evaluator holds what constant evaluation reads besides the tree: the
// values env supplies and the clock 'now' folds to.
type evaluator struct {
	env   func(node) (any, bool)
	nowMS int64
}

// errNotConst is panicked when a node needs a value env cannot supply.
var errNotConst = newError("not a constant", -1)

func (e *evaluator) eval(n node) any {
	if e.env != nil {
		if v, ok := e.env(n); ok {
			return v
		}
	}
	ev := e.eval
	switch x := n.(type) {
	case *constNode:
		return x.v
	case *colRef:
		panic(errNotConst)
	case *unaryNode:
		v := ev(x.x)
		switch {
		case v == nil:
			return nil
		case x.op == "NOT":
			t, _ := truthOf(v)
			return boolInt(!t)
		case x.op == "-":
			return arith("-", int64(0), v)
		}
		return v
	case *binaryNode:
		switch x.op {
		case "AND", "OR":
			return logic(x.op, ev(x.x), ev(x.y))
		case "IS", "IS NOT":
			eq := isSame(ev(x.x), ev(x.y))
			return boolInt(eq == (x.op == "IS"))
		case "||":
			a, b := ev(x.x), ev(x.y)
			if a == nil || b == nil {
				return nil
			}
			return textOf(a) + textOf(b)
		case "+", "-", "*", "/", "%":
			return arith(x.op, ev(x.x), ev(x.y))
		}
		return cmpConst(x.op, ev(x.x), ev(x.y))
	case *inNode:
		v := ev(x.x)
		if v == nil {
			return nil
		}
		var r any = int64(0)
		for _, e := range x.list {
			w := ev(e)
			if w == nil {
				r = nil
				continue
			}
			if c, ok := compare(v, w); ok && c == 0 {
				r = int64(1)
				break
			}
		}
		if x.not {
			return notValue(r)
		}
		return r
	case *betweenNode:
		v := ev(x.x)
		r := logic("AND", cmpConst(">=", v, ev(x.lo)), cmpConst("<=", v, ev(x.hi)))
		if x.not {
			return notValue(r)
		}
		return r
	case *likeNode:
		v, p := ev(x.x), ev(x.pat)
		var esc any
		if x.esc != nil {
			esc = ev(x.esc)
		}
		if v == nil || p == nil || x.esc != nil && esc == nil {
			return nil
		}
		re, opts := patternRegex(textOf(p), escapeOf(esc, x), x.glob)
		m := matchRegex(re, opts, textOf(v))
		return boolInt(m != x.not)
	case *nullNode:
		return boolInt((ev(x.x) == nil) != x.not)
	case *boolTest:
		t, isNull := truthOf(ev(x.x))
		return boolInt((!isNull && t == x.value) != x.not)
	case *callNode:
		if x.agg {
			panic(errNotConst)
		}
		return e.call(x)
	case *caseNode:
		var base any
		if x.base != nil {
			base = ev(x.base)
		}
		for _, w := range x.whens {
			var hit bool
			if x.base != nil {
				c, ok := compare(base, ev(w.cond))
				hit = ok && c == 0
			} else {
				hit, _ = truthOf(ev(w.cond))
			}
			if hit {
				return ev(w.then)
			}
		}
		if x.els != nil {
			return ev(x.els)
		}
		return nil
	case *castNode:
		return castConst(ev(x.x), affinityOf(x.typ))
	}
	panic(errNotConst)
}

func (e *evaluator) call(x *callNode) any {
	ev := e.eval
	switch x.name {
	case "COALESCE", "IFNULL":
		for _, a := range x.args {
			if v := ev(a); v != nil {
				return v
			}
		}
		return nil
	case "NULLIF":
		a, b := ev(x.args[0]), ev(x.args[1])
		if c, ok := compare(a, b); ok && c == 0 {
			return nil
		}
		return a
	case "IIF", "IF":
		args := x.args
		for len(args) >= 2 {
			if t, _ := truthOf(ev(args[0])); t {
				return ev(args[1])
			}
			args = args[2:]
		}
		if len(args) == 1 {
			return ev(args[0])
		}
		return nil
	case "LOWER", "UPPER":
		v := ev(x.args[0])
		if v == nil {
			return nil
		}
		s := []byte(textOf(v))
		for i, c := range s {
			switch {
			case x.name == "UPPER" && 'a' <= c && c <= 'z':
				s[i] = c - 'a' + 'A'
			case x.name == "LOWER" && 'A' <= c && c <= 'Z':
				s[i] = c - 'A' + 'a'
			}
		}
		return string(s)
	case "SUBSTR", "SUBSTRING":
		vals := make([]any, len(x.args))
		for i, a := range x.args {
			if vals[i] = ev(a); vals[i] == nil {
				return nil
			}
		}
		return substr(vals)
	}
	vals := make([]any, len(x.args))
	for i, a := range x.args {
		vals[i] = ev(a)
	}
	return foldDate(x, vals, e.nowMS)
}

func boolInt(b bool) any {
	if b {
		return int64(1)
	}
	return int64(0)
}

func notValue(v any) any {
	if v == nil {
		return nil
	}
	t, _ := truthOf(v)
	return boolInt(!t)
}

// truthOf is SQLite's boolean reading of a value: a number is true when
// not zero, text when the number it starts with is not zero.
func truthOf(v any) (t, isNull bool) {
	switch x := v.(type) {
	case nil:
		return false, true
	case int64:
		return x != 0, false
	case float64:
		return x != 0, false
	case string:
		return truthOf(toNum(x))
	}
	return false, true
}

func logic(op string, a, b any) any {
	ta, na := truthOf(a)
	tb, nb := truthOf(b)
	if op == "AND" {
		switch {
		case !na && !ta || !nb && !tb:
			return int64(0)
		case na || nb:
			return nil
		}
		return int64(1)
	}
	switch {
	case !na && ta || !nb && tb:
		return int64(1)
	case na || nb:
		return nil
	}
	return int64(0)
}

// compare orders two non-NULL values without affinity: numbers before
// text, numbers by value, text by bytes. ok is false when either is NULL.
func compare(a, b any) (int, bool) {
	if a == nil || b == nil {
		return 0, false
	}
	sa, aText := a.(string)
	sb, bText := b.(string)
	switch {
	case aText && bText:
		return strings.Compare(sa, sb), true
	case aText:
		return 1, true
	case bText:
		return -1, true
	}
	ai, aInt := a.(int64)
	bi, bInt := b.(int64)
	if aInt && bInt {
		switch {
		case ai < bi:
			return -1, true
		case ai > bi:
			return 1, true
		}
		return 0, true
	}
	fa, fb := toFloat(a), toFloat(b)
	switch {
	case fa < fb:
		return -1, true
	case fa > fb:
		return 1, true
	}
	return 0, true
}

func isSame(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	c, _ := compare(a, b)
	return c == 0
}

func cmpConst(op string, a, b any) any {
	c, ok := compare(a, b)
	if !ok {
		return nil
	}
	return boolInt(cmpHolds(op, c))
}

func cmpHolds(op string, c int) bool {
	switch op {
	case "=":
		return c == 0
	case "<>":
		return c != 0
	case "<":
		return c < 0
	case "<=":
		return c <= 0
	case ">":
		return c > 0
	}
	return c >= 0
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case int64:
		return float64(x)
	case float64:
		return x
	}
	return 0
}

// numPrefix returns the longest prefix of s, after leading spaces, that
// spells a number, and whether that prefix is an integer.
func numPrefix(s string) (prefix string, isInt bool) {
	s = strings.TrimLeft(s, " \t\n\f\r")
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := 0
	for i < len(s) && isDigit(s[i]) {
		i++
		digits++
	}
	isInt = true
	if i < len(s) && s[i] == '.' {
		j := i + 1
		for j < len(s) && isDigit(s[j]) {
			j++
			digits++
		}
		if digits > 0 {
			i, isInt = j, false
		}
	}
	if digits == 0 {
		return "", true
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		j := i + 1
		if j < len(s) && (s[j] == '+' || s[j] == '-') {
			j++
		}
		if j < len(s) && isDigit(s[j]) {
			for j < len(s) && isDigit(s[j]) {
				j++
			}
			i, isInt = j, false
		}
	}
	return s[:i], isInt
}

// toNum converts a value to a number as SQLite's arithmetic does.
func toNum(v any) any {
	s, ok := v.(string)
	if !ok {
		return v
	}
	p, isInt := numPrefix(s)
	if p == "" {
		return int64(0)
	}
	if isInt {
		if i, err := strconv.ParseInt(p, 10, 64); err == nil {
			return i
		}
	}
	f, _ := strconv.ParseFloat(strings.TrimSuffix(p, "."), 64)
	return f
}

// looksNumeric reports whether text is a well-formed number, which a
// column of INTEGER or REAL affinity converts it to (datatype3.html 3.4).
func looksNumeric(s string) (any, bool) {
	t := trimSQLSpace(s)
	p, _ := numPrefix(t)
	if p == "" || p != t {
		return nil, false
	}
	return toNum(t), true
}

func arith(op string, a, b any) any {
	if a == nil || b == nil {
		return nil
	}
	a, b = toNum(a), toNum(b)
	ai, aInt := a.(int64)
	bi, bInt := b.(int64)
	if op == "%" {
		if !aInt {
			ai = clampInt(toFloat(a))
		}
		if !bInt {
			bi = clampInt(toFloat(b))
		}
		if bi == 0 {
			return nil
		}
		r := ai % bi
		if aInt && bInt {
			return r
		}
		return float64(r)
	}
	if aInt && bInt {
		switch op {
		case "+":
			if r := ai + bi; (r > ai) == (bi > 0) {
				return r
			}
		case "-":
			if r := ai - bi; (r < ai) == (bi > 0) {
				return r
			}
		case "*":
			if ai == 0 || bi == 0 {
				return int64(0)
			}
			if r := ai * bi; r/bi == ai && !(ai == -1 && bi == math.MinInt64) && !(bi == -1 && ai == math.MinInt64) {
				return r
			}
		case "/":
			if bi == 0 {
				return nil
			}
			if !(ai == math.MinInt64 && bi == -1) {
				return ai / bi
			}
		}
	}
	fa, fb := toFloat(a), toFloat(b)
	switch op {
	case "+":
		return fa + fb
	case "-":
		return fa - fb
	case "*":
		return fa * fb
	}
	if fb == 0 {
		return nil
	}
	return fa / fb
}

func clampInt(f float64) int64 {
	switch {
	case f != f:
		return 0
	case f >= 9.223372036854775807e18:
		return math.MaxInt64
	case f <= -9.223372036854775808e18:
		return math.MinInt64
	}
	return int64(f)
}

// textOf is a value's text, as SQLite converts it.
func textOf(v any) string {
	switch x := v.(type) {
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return realText(x)
	case string:
		return x
	}
	return ""
}

// realText formats a double the way SQLite 3.53 does: 15 significant
// digits when they read back as the same double, otherwise 17, always
// with a decimal point.
func realText(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	}
	s := strconv.FormatFloat(f, 'g', 15, 64)
	if g, _ := strconv.ParseFloat(s, 64); g != f {
		s = strconv.FormatFloat(f, 'g', 17, 64)
	}
	mant, exp, hasExp := strings.Cut(s, "e")
	if !strings.Contains(mant, ".") {
		mant += ".0"
	}
	if hasExp {
		return mant + "e" + exp
	}
	return mant
}

func castConst(v any, a affinity) any {
	if v == nil {
		return nil
	}
	switch a {
	case affInteger:
		switch x := v.(type) {
		case float64:
			return clampInt(x)
		case string:
			p, _ := numPrefix(x)
			if p == "" {
				return int64(0)
			}
			if i, err := strconv.ParseInt(intPart(p), 10, 64); err == nil {
				return i
			}
			return clampInt(toFloat(toNum(p)))
		}
		return v
	case affReal:
		return toFloat(toNum(v))
	case affText, affBlob:
		return textOf(v)
	}
	if s, ok := v.(string); ok {
		n := toNum(s)
		if f, isF := n.(float64); isF && f == math.Trunc(f) && math.Abs(f) < 1<<63 {
			return int64(f)
		}
		return n
	}
	return v
}

// intPart is the sign and leading digits of a numeric prefix.
func intPart(p string) string {
	i := 0
	if i < len(p) && (p[i] == '+' || p[i] == '-') {
		i++
	}
	for i < len(p) && isDigit(p[i]) {
		i++
	}
	return p[:i]
}

// substr is SQLite's substr(X, Y[, Z]) on characters.
func substr(vals []any) any {
	r := []rune(textOf(vals[0]))
	p1 := clampInt(toFloat(toNum(vals[1])))
	n := int64(len(r))
	p2, negP2 := n+1, false
	if len(vals) == 3 {
		p2 = clampInt(toFloat(toNum(vals[2])))
		if p2 < 0 {
			p2, negP2 = -p2, true
		}
	}
	switch {
	case p1 < 0:
		p1 += n
		if p1 < 0 {
			if p2 > -p1 {
				p2 += p1
			} else {
				p2 = 0
			}
			p1 = 0
		}
	case p1 > 0:
		p1--
	case p2 > 0:
		p2--
	}
	if negP2 {
		p1 -= p2
		if p1 < 0 {
			p2 += p1
			p1 = 0
		}
	}
	if p1 > n {
		p1 = n
	}
	end := p1 + p2
	if end > n || end < p1 {
		end = n
	}
	return string(r[p1:end])
}

// The translation of expressions to aggregation expressions.

// ctx translates expressions in one place of the pipeline: over source
// documents (g nil), or over the documents $group emits.
type ctx struct {
	tr *translator
	g  *groupState
}

// operand is one side of a comparison: a stored field the $match language
// can test (path set), or a computed value.
type operand struct {
	path string
	expr any
	col  *colRef // the column the value reads, for literal conversion
	typ  sqlType
	// numeric marks a CAST to INTEGER or REAL, whose numeric affinity
	// converts numeric text compared with it.
	numeric bool
}

// opnd translates n as a comparison operand.
func (c *ctx) opnd(n node) operand {
	if c.g != nil {
		if o, ok := c.g.operand(c, n); ok {
			return o
		}
	} else if col, ok := n.(*colRef); ok {
		return operand{path: col.path(), expr: "$" + col.path(), col: col, typ: typeOf(n)}
	}
	o := operand{expr: c.val(n), typ: typeOf(n)}
	if k, ok := n.(*castNode); ok {
		a := affinityOf(k.typ)
		o.numeric = a == affInteger || a == affReal
	}
	return o
}

// lit is a constant inside an aggregation expression; text that starts
// with $ would read as a field path, so it goes through $literal.
func lit(v any) any {
	if s, ok := v.(string); ok && strings.HasPrefix(s, "$") {
		return bson.D{{Key: "$literal", Value: s}}
	}
	return v
}

// topLit is a value of a $project or $addFields field, where a number or
// a boolean would read as an inclusion flag. Strings are field paths or
// constants that lit already escaped.
func topLit(v any) any {
	switch v.(type) {
	case string, bson.D, bson.A:
		return v
	}
	return bson.D{{Key: "$literal", Value: v}}
}

func op1(name string, a any) bson.D    { return bson.D{{Key: name, Value: bson.A{a}}} }
func op2(name string, a, b any) bson.D { return bson.D{{Key: name, Value: bson.A{a, b}}} }
func cond(ifE, thenE, elseE any) bson.D {
	return bson.D{{Key: "$cond", Value: bson.A{ifE, thenE, elseE}}}
}
func notNull(v any) bson.D    { return op2("$gt", v, nil) }
func andAll(parts ...any) any { return junction("$and", parts) }
func orAny(parts ...any) any  { return junction("$or", parts) }
func strftimeExpr(format string, date any) bson.D {
	return bson.D{{Key: "$strftime", Value: bson.D{{Key: "format", Value: format}, {Key: "date", Value: date}}}}
}

func junction(name string, parts []any) any {
	var out bson.A
	for _, p := range parts {
		if d, ok := p.(bson.D); ok && len(d) == 1 && d[0].Key == name {
			out = append(out, d[0].Value.(bson.A)...)
			continue
		}
		out = append(out, p)
	}
	if len(out) == 1 {
		return out[0]
	}
	return bson.D{{Key: name, Value: out}}
}

// fold evaluates a constant node, refusing what SQLite would answer only
// with the server's zone.
func (c *ctx) fold(n node) any {
	v, err := evalConst(n, nil, c.tr.b.now.UnixMilli())
	if err != nil {
		panic(err)
	}
	return v
}

// val translates n to an aggregation expression whose value is what
// SQLite computes, with NULL as null.
func (c *ctx) val(n node) any {
	if c.g != nil {
		if v, ok := c.g.lookup(c, n); ok {
			return v
		}
	}
	if isConst(n) {
		return lit(c.fold(n))
	}
	switch x := n.(type) {
	case *colRef:
		return "$" + x.path()
	case *unaryNode:
		switch x.op {
		case "NOT":
			return c.predVal(n)
		case "-":
			return op2("$subtract", 0, c.num(x.x))
		}
		return c.val(x.x)
	case *binaryNode:
		switch x.op {
		case "+":
			return bson.D{{Key: "$add", Value: bson.A{c.num(x.x), c.num(x.y)}}}
		case "-":
			// julianday(a) - julianday(b) stays the difference of two %J
			// reals: SQLite subtracts doubles near 2.46e6 and keeps about
			// ten digits, which a millisecond difference would not match.
			return op2("$subtract", c.num(x.x), c.num(x.y))
		case "*":
			return bson.D{{Key: "$multiply", Value: bson.A{c.num(x.x), c.num(x.y)}}}
		case "/":
			return c.divide(x)
		case "%":
			return c.mod(x)
		case "||":
			return c.concat(x)
		}
		return c.predVal(n)
	case *inNode, *betweenNode, *likeNode, *nullNode, *boolTest:
		return c.predVal(n)
	case *callNode:
		return c.call(x)
	case *caseNode:
		return c.caseVal(x)
	case *castNode:
		return c.cast(x)
	}
	panic(newError("internal error: unexpected expression", n.at()))
}

// num translates n where SQLite reads it as a number. A bool column holds
// true and false in the documents and 1 and 0 in the SQLite copy. Text
// counts as the number it starts with: a constant folds, a date column
// (whose copy starts with its year) becomes the year, and a date function
// reads its own text as an integer, or as a real when the text has a
// fraction.
func (c *ctx) num(n node) any {
	key := -1
	if c.g != nil {
		key = c.g.keyIndex(n)
	}
	if isConst(n) && key < 0 {
		return lit(toNum(c.fold(n)))
	}
	v := c.val(n)
	switch x := n.(type) {
	case *colRef:
		switch {
		case dateColumn(x.col):
			return bson.D{{Key: "$strftime", Value: bson.D{{Key: "format", Value: "%Y"}, {Key: "date", Value: v}, {Key: "as", Value: "int"}}}}
		case x.col.Kind() == "bool":
			return cond(op2("$eq", v, true), 1, cond(op2("$eq", v, false), 0, v))
		}
	case *callNode:
		if !isDateFn(x.name) || typeOf(x) != tText {
			break
		}
		switch {
		case key < 0:
			return c.dateFn(x, numericReading(x))
		case c.g.trunc[key] != "":
			return bson.D{{Key: "$strftime", Value: bson.D{{Key: "format", Value: c.g.trunc[key]},
				{Key: "date", Value: "$" + keyField(key)}, {Key: "as", Value: numericReading(x)}}}}
		}
	}
	return v
}

// numericReading is how SQLite's arithmetic reads a date function's text:
// a real when the format can print a fraction, an integer otherwise.
func numericReading(x *callNode) string {
	format, _ := fixedFormat(x)
	if x.name == "STRFTIME" {
		if k, ok := x.args[0].(*constNode); ok {
			format, _ = k.v.(string)
		} else {
			return "real"
		}
	}
	if strings.Contains(format, "%f") || strings.Contains(format, "%J") {
		return "real"
	}
	return "int"
}

// text translates n where SQLite reads it as text: dates as nlq.DateText,
// numbers through $toLower, which prints them, and bools as 1 or 0.
func (c *ctx) text(n node) any {
	v := c.val(n)
	if col, ok := n.(*colRef); ok {
		switch {
		case dateColumn(col.col):
			return strftimeExpr("%Y-%m-%dT%H:%M:%SZ", v)
		case col.col.Kind() == "bool":
			return cond(op2("$eq", v, true), "1", cond(op2("$eq", v, false), "0", v))
		}
	}
	switch typeOf(n) {
	case tText:
		return v
	case tInt, tReal:
		if isConst(n) {
			return lit(textOf(c.fold(n)))
		}
		return cond(notNull(v), op1("$toLower", v), nil)
	}
	return v
}

// predVal is a predicate as a value: 1, 0 or NULL.
func (c *ctx) predVal(n node) any {
	yes := c.lowerExpr(c.pred(n, true))
	if !nullable(n) {
		return cond(yes, 1, 0)
	}
	no := c.lowerExpr(c.pred(n, false))
	return cond(yes, 1, cond(no, 0, nil))
}

// nullable reports whether predicate n can be NULL.
func nullable(n node) bool {
	switch x := n.(type) {
	case *nullNode, *boolTest:
		return false
	case *binaryNode:
		return x.op != "IS" && x.op != "IS NOT"
	case *unaryNode:
		return x.op != "NOT" || nullable(x.x)
	}
	return true
}

// divide translates a / b (design section 8.6): NULL when b is zero or
// NULL, since $divide fails on zero; integer division when both operands
// are integers; a CAST(... AS REAL) around an operand is dropped and makes
// the division real.
func (c *ctx) divide(x *binaryNode) any {
	a, b := x.x, x.y
	isReal := false
	if realCast(a) {
		a, isReal = a.(*castNode).x, true
	}
	if realCast(b) {
		b, isReal = b.(*castNode).x, true
	}
	av, bv := c.num(a), c.num(b)
	var div any = op2("$divide", av, bv)
	if !isReal && arithType(a) == tInt && arithType(b) == tInt {
		div = op2("$divide", op2("$subtract", av, op2("$mod", av, bv)), bv)
		c.tr.warn("int-division", "integer operands, so the division truncates toward zero as SQLite's does")
	}
	return c.guardZero(b, bv, div, false)
}

// mod translates a % b: SQLite casts both operands to integers, and a zero
// divisor gives NULL.
func (c *ctx) mod(x *binaryNode) any {
	av, bv := c.num(x.x), c.num(x.y)
	if arithType(x.x) != tInt {
		av = truncExpr(av)
	}
	if arithType(x.y) != tInt {
		bv = truncExpr(bv)
	}
	return c.guardZero(x.y, bv, op2("$mod", av, bv), true)
}

func truncExpr(v any) any { return op2("$subtract", v, op2("$mod", v, 1)) }

// guardZero returns NULL where the divisor dv is zero or NULL and result
// elsewhere; $cond evaluates only the branch it takes. A constant divisor
// needs no guard. For %, the divisor counts as zero when its integer part
// is, since SQLite casts it.
func (c *ctx) guardZero(den node, dv, result any, isMod bool) any {
	if isConst(den) {
		d := toNum(c.fold(den))
		switch {
		case d == nil, toFloat(d) == 0, isMod && clampInt(toFloat(d)) == 0:
			return nil
		}
		return result
	}
	return cond(orAny(op2("$eq", dv, 0), op2("$lte", dv, nil)), nil, result)
}

func (c *ctx) concat(x *binaryNode) any {
	var parts bson.A
	var add func(n node)
	add = func(n node) {
		if b, ok := n.(*binaryNode); ok && b.op == "||" && !(c.g != nil && c.g.isKey(n)) {
			add(b.x)
			add(b.y)
			return
		}
		parts = append(parts, c.text(n))
	}
	add(x)
	return bson.D{{Key: "$concat", Value: parts}}
}

func (c *ctx) call(x *callNode) any {
	switch x.name {
	case "COALESCE", "IFNULL":
		var args bson.A
		for _, a := range x.args {
			args = append(args, c.val(a))
		}
		return bson.D{{Key: "$ifNull", Value: args}}
	case "NULLIF":
		a := c.val(x.args[0])
		return cond(op2("$eq", a, c.val(x.args[1])), nil, a)
	case "IIF", "IF":
		return c.iif(x.args)
	case "LOWER", "UPPER":
		v := c.val(x.args[0])
		name := "$toLower"
		if x.name == "UPPER" {
			name = "$toUpper"
		}
		return cond(notNull(v), op1(name, c.text(x.args[0])), nil)
	case "SUBSTR", "SUBSTRING":
		panic(errFunction(x.written, x.pos))
	}
	return c.dateFn(x, "")
}

// iif is iif(B1, V1, ..., [E]): nested $cond, NULL when no branch is true
// and no else is given (design section 8.7).
func (c *ctx) iif(args []node) any {
	switch len(args) {
	case 0:
		return nil
	case 1:
		return c.val(args[0])
	}
	return cond(c.lowerExpr(c.pred(args[0], true)), c.val(args[1]), c.iif(args[2:]))
}

// caseVal translates CASE to nested $cond with else null (design section
// 8.7). A simple CASE compares the repeated base with = semantics.
func (c *ctx) caseVal(x *caseNode) any {
	var out any
	if x.els != nil {
		out = c.val(x.els)
	}
	for i := len(x.whens) - 1; i >= 0; i-- {
		w := x.whens[i]
		test := w.cond
		if x.base != nil {
			test = &binaryNode{pos: x.pos, op: "=", x: x.base, y: w.cond}
		}
		out = cond(c.lowerExpr(c.pred(test, true)), c.val(w.then), out)
	}
	return out
}

// cast translates CAST (design section 8.6): around a date function it
// sets the $strftime's as, around a number INTEGER truncates and REAL
// multiplies by 1.0. Any other CAST is refused.
func (c *ctx) cast(x *castNode) any {
	a := affinityOf(x.typ)
	if call, ok := x.x.(*callNode); ok && isDateFn(call.name) && (a == affInteger || a == affReal) {
		as := "int"
		if a == affReal {
			as = "real"
		}
		return c.dateFn(call, as)
	}
	if !numeric(x.x) || a != affInteger && a != affReal {
		panic(errCast(x.typ, x.pos))
	}
	v := c.num(x.x)
	if a == affReal {
		return bson.D{{Key: "$multiply", Value: bson.A{v, 1.0}}}
	}
	if typeOf(x.x) == tInt {
		return v
	}
	return truncExpr(v)
}
