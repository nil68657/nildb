package sqlfront

import (
	"strconv"
	"strings"
)

// maxDepth bounds expression nesting, as SQLITE_MAX_EXPR_DEPTH does in
// SQLite, so the parser and every later walk of the tree stay off deep
// stacks. Past it Parse reports a syntax error at the token it reached.
const maxDepth = 1000

// Parse reads exactly one SQLite SELECT statement in the accepted subset
// (design section 8.2). Operators bind as in SQLite. A refusal is an
// *Error with a section 8.14 text and the byte offset of the token that
// caused it: a syntax error, a second statement, WITH, a subquery, a
// compound SELECT, a window function, or a join other than [INNER] JOIN
// and LEFT [OUTER] JOIN with ON.
func Parse(sql string) (sel *Select, err error) {
	p := &parser{src: sql, toks: lex(sql)}
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(*Error)
			if !ok {
				panic(r)
			}
			sel, err = nil, e
		}
	}()
	return p.statement(), nil
}

type parser struct {
	src   string
	toks  []token // ends with tokEOF
	i     int
	depth int
}

func (p *parser) peek() token { return p.toks[p.i] }

func (p *parser) peekAt(n int) token {
	if j := p.i + n; j < len(p.toks) {
		return p.toks[j]
	}
	return p.toks[len(p.toks)-1]
}

func (p *parser) next() token {
	t := p.toks[p.i]
	if t.kind != tokEOF {
		p.i++
	}
	return t
}

// prevEnd is the end offset of the last token consumed.
func (p *parser) prevEnd() int {
	if p.i == 0 {
		return 0
	}
	return p.toks[p.i-1].end
}

func (p *parser) fail(msg string, pos int) { panic(newError(msg, pos)) }

// syntax reports a syntax error at t. UNION, INTERSECT and EXCEPT are
// reserved words that can only start a compound SELECT, so reaching one
// reports that refusal instead.
func (p *parser) syntax(t token) {
	if t.isKw("UNION") || t.isKw("INTERSECT") || t.isKw("EXCEPT") {
		p.fail(msgCompound, t.pos)
	}
	panic(errSyntax(t.text, t.pos))
}

func (p *parser) acceptKw(kw string) bool {
	if p.peek().isKw(kw) {
		p.next()
		return true
	}
	return false
}

func (p *parser) expectKw(kw string) token {
	t := p.peek()
	if !t.isKw(kw) {
		p.syntax(t)
	}
	return p.next()
}

func (p *parser) expectPunct(s string) token {
	t := p.peek()
	if !t.isPunct(s) {
		p.syntax(t)
	}
	return p.next()
}

// subquery refuses the parenthesis at the current token when a SELECT
// opens inside it. Pos points at that SELECT.
func (p *parser) subquery() {
	if n := p.peekAt(1); p.peek().isPunct("(") && n.startsSelect() {
		p.fail(msgSubquery, n.pos)
	}
}

func identOf(t token) Ident {
	id := Ident{Span: Span{t.pos, t.end}, Name: t.text}
	if t.kind == tokQuoted || t.kind == tokString {
		id.Name, id.Quote = t.val, t.quote
	}
	return id
}

func (p *parser) statement() *Select {
	t := p.peek()
	if t.isKw("WITH") {
		p.fail(msgWith, t.pos)
	}
	if !t.isKw("SELECT") {
		p.fail(msgNotSelect, t.pos)
	}
	sel := p.selectStmt()
	if p.peek().isPunct(";") {
		for p.peek().isPunct(";") {
			p.next()
		}
		if t := p.peek(); t.kind != tokEOF {
			p.fail(msgOneStatement, t.pos)
		}
	}
	if t := p.peek(); t.kind != tokEOF {
		p.syntax(t)
	}
	return sel
}

func (p *parser) selectStmt() *Select {
	sel := &Select{}
	sel.Pos = p.next().pos
	if p.acceptKw("DISTINCT") {
		sel.Distinct = true
	} else {
		p.acceptKw("ALL")
	}
	for {
		sel.Results = append(sel.Results, p.result())
		if !p.peek().isPunct(",") {
			break
		}
		p.next()
	}
	p.expectKw("FROM")
	sel.From = p.source()
	if p.acceptKw("WHERE") {
		sel.Where = p.expr(precOr)
	}
	if p.acceptKw("GROUP") {
		p.expectKw("BY")
		sel.GroupBy = p.exprList()
	}
	if p.acceptKw("HAVING") {
		sel.Having = p.expr(precOr)
	}
	if p.windowClause() {
		p.fail(msgWindow, p.peek().pos)
	}
	if p.acceptKw("ORDER") {
		p.expectKw("BY")
		for {
			sel.OrderBy = append(sel.OrderBy, p.order())
			if !p.peek().isPunct(",") {
				break
			}
			p.next()
		}
	}
	if p.acceptKw("LIMIT") {
		n := p.expr(precOr)
		switch {
		case p.acceptKw("OFFSET"):
			sel.Limit, sel.Offset = n, p.expr(precOr)
		case p.peek().isPunct(","):
			p.next()
			sel.Offset, sel.Limit = n, p.expr(precOr)
		default:
			sel.Limit = n
		}
	}
	sel.End = p.prevEnd()
	return sel
}

// windowClause reports whether the current token opens WINDOW name AS,
// the only context in which SQLite reads WINDOW as a keyword.
func (p *parser) windowClause() bool {
	return p.peek().isKw("WINDOW") && p.peekAt(1).isName() && p.peekAt(2).isKw("AS")
}

func (p *parser) result() *Result {
	t := p.peek()
	r := &Result{Span: Span{Pos: t.pos}}
	switch {
	case t.isPunct("*"):
		p.next()
		r.Star = true
	case t.isName() && p.peekAt(1).isPunct(".") && p.peekAt(2).isPunct("*"):
		id := identOf(p.next())
		p.next()
		p.next()
		r.Star, r.Table = true, &id
	default:
		r.Expr = p.expr(precOr)
		r.Text = trimSpan(p.src[t.pos:p.peek().pos])
		r.Alias = p.alias()
	}
	r.End = p.prevEnd()
	return r
}

// trimSpan trims what sqlite3DbSpanDup trims around a result's text.
func trimSpan(s string) string {
	return strings.Trim(s, " \t\n\v\f\r")
}

// alias reads [AS] alias after a result or a table. After AS any name or
// a string will do; without AS only the tokens SQLite reads as an alias.
func (p *parser) alias() *Ident {
	if p.acceptKw("AS") {
		t := p.peek()
		if !t.isName() && t.kind != tokString {
			p.syntax(t)
		}
		id := identOf(p.next())
		return &id
	}
	t := p.peek()
	if !t.isBareAlias() || p.windowClause() {
		return nil
	}
	id := identOf(p.next())
	return &id
}

func (p *parser) tableName() Ident {
	t := p.peek()
	p.subquery()
	if !t.isName() {
		p.syntax(t)
	}
	return identOf(p.next())
}

func (p *parser) source() *Source {
	s := &Source{Span: Span{Pos: p.peek().pos}}
	s.Table = p.tableName()
	s.Alias = p.alias()
	for {
		t := p.peek()
		if t.isPunct(",") {
			p.fail(msgJoin, t.pos)
		}
		if !t.isKw("JOIN") && !t.isJoinWord() {
			break
		}
		s.Joins = append(s.Joins, p.join())
	}
	s.End = p.prevEnd()
	return s
}

func (p *parser) join() *Join {
	start := p.peek()
	var words []string
	for p.peek().isJoinWord() {
		words = append(words, p.next().val)
	}
	p.expectKw("JOIN")
	j := &Join{Span: Span{Pos: start.pos}}
	switch strings.Join(words, " ") {
	case "", "INNER":
		j.Kind = JoinInner
	case "LEFT", "LEFT OUTER":
		j.Kind = JoinLeft
	default:
		p.fail(msgJoin, start.pos)
	}
	j.Table = p.tableName()
	j.Alias = p.alias()
	switch t := p.peek(); {
	case t.isKw("USING"):
		p.fail(msgJoin, t.pos)
	case !t.isKw("ON"):
		// A join without ON is a cross join.
		p.fail(msgJoin, start.pos)
	}
	p.next()
	j.On = p.expr(precOr)
	j.End = p.prevEnd()
	return j
}

func (p *parser) order() *Order {
	o := &Order{Expr: p.expr(precOr)}
	o.Pos, _ = o.Expr.Bounds()
	if p.acceptKw("COLLATE") {
		t := p.peek()
		if !t.isName() && t.kind != tokString {
			p.syntax(t)
		}
		id := identOf(p.next())
		o.Collate = &id
	}
	if !p.acceptKw("ASC") && p.acceptKw("DESC") {
		o.Desc = true
	}
	if p.acceptKw("NULLS") {
		switch t := p.peek(); {
		case t.isKw("FIRST"):
			o.Nulls = NullsFirst
		case t.isKw("LAST"):
			o.Nulls = NullsLast
		default:
			p.syntax(t)
		}
		p.next()
	}
	o.End = p.prevEnd()
	return o
}

func (p *parser) exprList() []Expr {
	list := []Expr{p.expr(precOr)}
	for p.peek().isPunct(",") {
		p.next()
		list = append(list, p.expr(precOr))
	}
	return list
}

// expr parses an expression whose infix operators bind at least as
// tightly as min (precedence climbing). A left-deep chain such as
// a + b + c counts toward maxDepth through n.
func (p *parser) expr(min int) Expr {
	p.depth++
	defer func() { p.depth-- }()
	if p.depth > maxDepth {
		p.syntax(p.peek())
	}
	x := p.prefix()
	for n := 1; ; n++ {
		t := p.peek()
		prec := p.infixPrec(t)
		if prec == 0 || prec < min {
			return x
		}
		if p.depth+n > maxDepth {
			p.syntax(t)
		}
		x = p.infix(x, prec)
	}
}

// infixPrec is the precedence of t as an infix or postfix operator, 0 if
// it is none.
func (p *parser) infixPrec(t token) int {
	switch t.kind {
	case tokPunct:
		switch t.text {
		case "||":
			return precConcat
		case "*", "/", "%":
			return precMul
		case "+", "-":
			return precAdd
		case "<", "<=", ">", ">=":
			return precCmp
		case "=", "==", "<>", "!=":
			return precEq
		}
	case tokWord:
		if t.kw == kwNone {
			return 0
		}
		switch t.val {
		case "OR":
			return precOr
		case "AND":
			return precAnd
		case "IS", "IN", "LIKE", "GLOB", "BETWEEN", "ISNULL", "NOTNULL":
			return precEq
		case "NOT":
			switch n := p.peekAt(1); {
			case n.isKw("IN"), n.isKw("LIKE"), n.isKw("GLOB"), n.isKw("BETWEEN"), n.isKw("NULL"):
				return precEq
			}
		}
	}
	return 0
}

func spanOf(x Expr, end int) Span {
	pos, _ := x.Bounds()
	return Span{pos, end}
}

func (p *parser) infix(x Expr, prec int) Expr {
	t := p.next()
	if t.kind == tokPunct || t.isKw("AND") || t.isKw("OR") {
		op := t.text
		switch {
		case t.kind == tokWord:
			op = t.val
		case op == "==":
			op = "="
		case op == "!=":
			op = "<>"
		}
		y := p.expr(prec + 1)
		_, end := y.Bounds()
		return &Binary{Span: spanOf(x, end), Op: op, X: x, Y: y}
	}
	not := false
	if t.isKw("NOT") {
		not = true
		t = p.next()
	}
	switch t.val {
	case "IS":
		op := "IS"
		if p.acceptKw("NOT") {
			op = "IS NOT"
		}
		y := p.expr(precCmp)
		_, end := y.Bounds()
		if l, ok := y.(*Literal); ok && l.Kind == LitNull {
			return &IsNull{Span: spanOf(x, end), X: x, Not: op == "IS NOT"}
		}
		return &Binary{Span: spanOf(x, end), Op: op, X: x, Y: y}
	case "ISNULL", "NULL":
		// x ISNULL, and x NOT NULL with the NOT read above.
		return &IsNull{Span: spanOf(x, t.end), X: x, Not: not}
	case "NOTNULL":
		return &IsNull{Span: spanOf(x, t.end), X: x, Not: true}
	case "IN":
		p.subquery()
		p.expectPunct("(")
		list := p.exprList()
		end := p.expectPunct(")").end
		return &In{Span: spanOf(x, end), X: x, Not: not, List: list}
	case "LIKE", "GLOB":
		l := &Like{Op: t.val, X: x, Not: not, Pattern: p.expr(precCmp)}
		_, end := l.Pattern.Bounds()
		if p.acceptKw("ESCAPE") {
			l.Escape = p.expr(precCmp)
			_, end = l.Escape.Bounds()
		}
		l.Span = spanOf(x, end)
		return l
	case "BETWEEN":
		lo := p.expr(precCmp)
		p.expectKw("AND")
		hi := p.expr(precCmp)
		_, end := hi.Bounds()
		return &Between{Span: spanOf(x, end), X: x, Lo: lo, Hi: hi, Not: not}
	}
	p.syntax(t) // unreachable: infixPrec accepted t
	return nil
}

func (p *parser) prefix() Expr {
	t := p.peek()
	switch {
	case t.isKw("NOT"):
		p.next()
		x := p.expr(precEq)
		_, end := x.Bounds()
		return &Unary{Span: Span{t.pos, end}, Op: "NOT", X: x}
	case t.isPunct("-"), t.isPunct("+"):
		p.next()
		x := p.expr(precUnary)
		_, end := x.Bounds()
		return &Unary{Span: Span{t.pos, end}, Op: t.text, X: x}
	}
	return p.primary()
}

func (p *parser) primary() Expr {
	t := p.peek()
	sp := Span{t.pos, t.end}
	switch t.kind {
	case tokInt, tokReal:
		p.next()
		return p.number(t)
	case tokString:
		p.next()
		return &Literal{Span: sp, Kind: LitString, Str: t.val, Text: t.text}
	case tokPunct:
		if t.text == "(" {
			p.subquery()
			p.next()
			x := p.expr(precOr)
			end := p.expectPunct(")").end
			return &Paren{Span: Span{t.pos, end}, X: x}
		}
	case tokQuoted:
		return p.name()
	case tokWord:
		switch t.kw {
		case kwReserved:
			switch t.val {
			case "NULL":
				p.next()
				return &Literal{Span: sp, Kind: LitNull, Text: t.text}
			case "CASE":
				return p.caseExpr()
			case "EXISTS":
				if n := p.peekAt(1); n.isPunct("(") && p.peekAt(2).startsSelect() {
					p.fail(msgSubquery, p.peekAt(2).pos)
				}
			}
		case kwSoft:
			switch t.val {
			case "CAST":
				if p.peekAt(1).isPunct("(") {
					return p.castExpr()
				}
				p.syntax(p.peekAt(1))
			case "RAISE":
				p.syntax(t)
			case "CURRENT_DATE":
				p.next()
				return &Literal{Span: sp, Kind: LitCurrentDate, Text: t.text}
			case "CURRENT_TIME":
				p.next()
				return &Literal{Span: sp, Kind: LitCurrentTime, Text: t.text}
			case "CURRENT_TIMESTAMP":
				p.next()
				return &Literal{Span: sp, Kind: LitCurrentTimestamp, Text: t.text}
			}
			return p.name()
		case kwNoAlias:
			return p.name()
		case kwNone:
			if (t.val == "TRUE" || t.val == "FALSE") && !p.peekAt(1).isPunct("(") && !p.peekAt(1).isPunct(".") {
				p.next()
				return &Literal{Span: sp, Kind: LitBool, Bool: t.val == "TRUE", Text: t.text}
			}
			return p.name()
		}
	}
	p.syntax(t)
	return nil
}

// name parses a column reference or a function call that starts with a
// name token.
func (p *parser) name() Expr {
	t := p.next()
	id := identOf(t)
	switch {
	case p.peek().isPunct("("):
		return p.call(id)
	case p.peek().isPunct("."):
		p.next()
		n := p.peek()
		if !n.isName() {
			p.syntax(n)
		}
		p.next()
		return &Column{Span: Span{t.pos, n.end}, Table: &id, Name: identOf(n)}
	}
	return &Column{Span: Span{t.pos, t.end}, Name: id}
}

func (p *parser) call(name Ident) Expr {
	p.next() // (
	c := &Call{Name: name}
	c.Distinct = p.acceptKw("DISTINCT")
	switch {
	case p.peek().isPunct("*") && !c.Distinct:
		p.next()
		c.Star = true
	case p.peek().isPunct(")") && !c.Distinct:
	default:
		c.Args = p.exprList()
	}
	c.Span = Span{name.Pos, p.expectPunct(")").end}
	// SQLite reads OVER as a keyword only right after ")" and before "("
	// or a window name; FILTER only before "(".
	if t, n := p.peek(), p.peekAt(1); t.isKw("OVER") && (n.isPunct("(") || n.isName() || n.kind == tokString) {
		p.fail(msgWindow, t.pos)
	}
	if t := p.peek(); t.isKw("FILTER") && p.peekAt(1).isPunct("(") {
		p.syntax(t)
	}
	return c
}

func (p *parser) caseExpr() Expr {
	start := p.next()
	c := &Case{}
	if !p.peek().isKw("WHEN") {
		c.Base = p.expr(precOr)
	}
	if !p.peek().isKw("WHEN") {
		p.syntax(p.peek())
	}
	for p.acceptKw("WHEN") {
		var w When
		w.Cond = p.expr(precOr)
		p.expectKw("THEN")
		w.Then = p.expr(precOr)
		c.Whens = append(c.Whens, w)
	}
	if p.acceptKw("ELSE") {
		c.Else = p.expr(precOr)
	}
	c.Span = Span{start.pos, p.expectKw("END").end}
	return c
}

// castExpr parses CAST(x AS type). A type name is one or more words, as in
// SQLite (DOUBLE PRECISION, UNSIGNED BIG INT), with up to two signed
// numbers in parentheses (VARCHAR(10), DECIMAL(10, 2)).
func (p *parser) castExpr() Expr {
	start := p.next()
	p.next() // (
	c := &Cast{X: p.expr(precOr)}
	p.expectKw("AS")
	var words []string
	for t := p.peek(); t.isName() || t.kind == tokString; t = p.peek() {
		words = append(words, identOf(p.next()).Name)
	}
	if len(words) == 0 {
		p.syntax(p.peek())
	}
	c.Type = strings.Join(words, " ")
	if p.peek().isPunct("(") {
		p.next()
		for {
			sign := ""
			if t := p.peek(); t.isPunct("+") || t.isPunct("-") {
				sign = p.next().text
			}
			n := p.peek()
			if n.kind != tokInt && n.kind != tokReal {
				p.syntax(n)
			}
			c.Args = append(c.Args, sign+p.next().text)
			if len(c.Args) == 2 || !p.peek().isPunct(",") {
				break
			}
			p.next()
		}
		p.expectPunct(")")
	}
	c.Span = Span{start.pos, p.expectPunct(")").end}
	return c
}

// number converts an integer or real token. An integer that does not fit
// in int64 becomes a real, as in SQLite; a hex integer is read as 64-bit
// two's complement and one wider than 16 digits is a syntax error.
func (p *parser) number(t token) Expr {
	l := &Literal{Span: Span{t.pos, t.end}, Text: t.text}
	digits := strings.ReplaceAll(t.text, "_", "")
	if t.kind == tokInt {
		if len(digits) > 2 && (digits[1] == 'x' || digits[1] == 'X') {
			v, err := strconv.ParseUint(digits[2:], 16, 64)
			if err != nil {
				p.syntax(t)
			}
			l.Kind, l.Int = LitInt, int64(v)
			return l
		}
		if v, err := strconv.ParseInt(digits, 10, 64); err == nil {
			l.Kind, l.Int = LitInt, v
			return l
		}
	}
	// ParseFloat returns ±Inf with a range error for 1e999, which is what
	// SQLite reads too.
	v, _ := strconv.ParseFloat(digits, 64)
	l.Kind, l.Real = LitReal, v
	return l
}
