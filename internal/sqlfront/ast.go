package sqlfront

import (
	"math"
	"strconv"
	"strings"
)

// Span holds the byte offsets of a node in the SQL text: Pos is the first
// byte and End the byte after the last, so sql[Pos:End] is the node as
// written.
type Span struct {
	Pos, End int
}

// Bounds returns Pos and End.
func (s Span) Bounds() (pos, end int) { return s.Pos, s.End }

// Ident is a name as written. Name has the quotes removed and doubled
// quotes folded. Quote is 0 for a bare name, otherwise the opening quote
// character: a double quote, '[', a backtick, or a single quote for an
// alias written as a string. Bare names keep
// their letter case; matching against the schema folds ASCII case for
// every form (design section 8.4).
type Ident struct {
	Span
	Name  string
	Quote byte
}

// Select is one SELECT statement. Where, Having, Limit and Offset are nil
// when absent. LIMIT a, b is stored as Limit b, Offset a, which is what
// SQLite means by it.
type Select struct {
	Span
	Distinct bool
	Results  []*Result
	From     *Source
	Where    Expr
	GroupBy  []Expr
	Having   Expr
	OrderBy  []*Order
	Limit    Expr
	Offset   Expr
}

// Result is one item of the result list: *, t.*, or an expression with an
// optional alias.
type Result struct {
	Span
	Star  bool   // * or t.*
	Table *Ident // the t of t.*
	Expr  Expr   // nil when Star
	Alias *Ident // nil when none
	// Text is the expression as written, from its first byte to the token
	// after it, trimmed of whitespace. SQLite labels an unaliased result
	// that is not a column reference with this text: "COUNT(*)",
	// "strftime('%Y', signup)".
	Text string
}

// Source is the FROM clause: one table and the joins that follow it.
type Source struct {
	Span
	Table Ident
	Alias *Ident
	Joins []*Join
}

// JoinKind is the kind of an accepted join.
type JoinKind uint8

const (
	JoinInner JoinKind = iota + 1 // JOIN, INNER JOIN
	JoinLeft                      // LEFT JOIN, LEFT OUTER JOIN
)

// Join is one JOIN table [AS alias] ON expr.
type Join struct {
	Span
	Kind  JoinKind
	Table Ident
	Alias *Ident
	On    Expr
}

// Nulls is the NULLS FIRST or NULLS LAST of an ORDER BY term.
type Nulls uint8

const (
	NullsDefault Nulls = iota
	NullsFirst
	NullsLast
)

// Order is one ORDER BY term.
type Order struct {
	Span
	Expr    Expr
	Collate *Ident // nil when absent
	Desc    bool
	Nulls   Nulls
}

// Expr is a value expression: *Column, *Literal, *Unary, *Binary, *In,
// *Between, *Like, *IsNull, *Call, *Case, *Cast or *Paren.
type Expr interface {
	// Bounds returns the byte offsets of the expression's first byte and
	// of the byte after its last.
	Bounds() (pos, end int)
	// String returns the expression as canonical SQL.
	String() string
	exprNode()
}

// Column is a column reference, name or table.name.
type Column struct {
	Span
	Table *Ident // nil when unqualified
	Name  Ident
}

// LitKind is the kind of a literal.
type LitKind uint8

const (
	LitNull LitKind = iota + 1
	LitInt
	LitReal
	LitString
	LitBool // TRUE or FALSE
	LitCurrentDate
	LitCurrentTime
	LitCurrentTimestamp
)

// Literal is a constant. An integer too large for int64 is a LitReal, as
// in SQLite. A minus sign is never part of a literal: -5 is a Unary.
type Literal struct {
	Span
	Kind LitKind
	Int  int64   // LitInt; a hex literal is read as 64-bit two's complement
	Real float64 // LitReal
	Str  string  // LitString, with '' folded to '
	Bool bool    // LitBool
	Text string  // the token as written
}

// Unary is NOT x, -x or +x. Op is "NOT", "-" or "+".
type Unary struct {
	Span
	Op string
	X  Expr
}

// Binary is X Op Y. Op is one of OR, AND, =, <>, IS, IS NOT, <, <=, >, >=,
// +, -, *, /, %, ||. The parser writes == as = and != as <>.
type Binary struct {
	Span
	Op   string
	X, Y Expr
}

// In is X [NOT] IN (List...).
type In struct {
	Span
	X    Expr
	Not  bool
	List []Expr
}

// Between is X [NOT] BETWEEN Lo AND Hi.
type Between struct {
	Span
	X, Lo, Hi Expr
	Not       bool
}

// Like is X [NOT] LIKE Pattern [ESCAPE Escape], or the same with GLOB.
type Like struct {
	Span
	Op      string // "LIKE" or "GLOB"
	X       Expr
	Not     bool
	Pattern Expr
	Escape  Expr // nil when absent
}

// IsNull is X IS NULL or X IS NOT NULL; the parser also reads X ISNULL,
// X NOTNULL and X NOT NULL into it.
type IsNull struct {
	Span
	X   Expr
	Not bool
}

// Call is a function call: Name(Args...), Name(*), Name(DISTINCT x). The
// parser accepts any name; the translator refuses the functions it does
// not know, so the refusal names the function the model wrote.
type Call struct {
	Span
	Name     Ident
	Distinct bool
	Star     bool
	Args     []Expr
}

// When is one WHEN Cond THEN Then of a CASE.
type When struct {
	Cond, Then Expr
}

// Case is CASE [Base] WHEN ... THEN ... [ELSE Else] END. Base is nil for a
// searched CASE and Else is nil when there is no ELSE.
type Case struct {
	Span
	Base  Expr
	Whens []When
	Else  Expr
}

// Cast is CAST(X AS Type).
type Cast struct {
	Span
	X Expr
	// Type is the type name as written, without quotes, its words joined
	// by one space: "REAL", "DOUBLE PRECISION".
	Type string
	// Args holds the signed numbers in parentheses after the type name, as
	// written: VARCHAR(10) gives ["10"], DECIMAL(10, 2) gives ["10", "2"].
	Args []string
}

// Paren is a parenthesised expression. The parser keeps it so the printer
// writes the parentheses back.
type Paren struct {
	Span
	X Expr
}

func (*Column) exprNode()  {}
func (*Literal) exprNode() {}
func (*Unary) exprNode()   {}
func (*Binary) exprNode()  {}
func (*In) exprNode()      {}
func (*Between) exprNode() {}
func (*Like) exprNode()    {}
func (*IsNull) exprNode()  {}
func (*Call) exprNode()    {}
func (*Case) exprNode()    {}
func (*Cast) exprNode()    {}
func (*Paren) exprNode()   {}

func (x *Column) String() string  { return exprString(x) }
func (x *Literal) String() string { return exprString(x) }
func (x *Unary) String() string   { return exprString(x) }
func (x *Binary) String() string  { return exprString(x) }
func (x *In) String() string      { return exprString(x) }
func (x *Between) String() string { return exprString(x) }
func (x *Like) String() string    { return exprString(x) }
func (x *IsNull) String() string  { return exprString(x) }
func (x *Call) String() string    { return exprString(x) }
func (x *Case) String() string    { return exprString(x) }
func (x *Cast) String() string    { return exprString(x) }
func (x *Paren) String() string   { return exprString(x) }

// Operator precedence, lowest first, as SQLite's lang_expr.html orders it.
// || binds tighter than *, and the < group tighter than the = group.
const (
	precOr = 1 + iota
	precAnd
	precNot
	precEq     // = <> IS IN LIKE GLOB BETWEEN ISNULL NOTNULL
	precCmp    // < <= > >=
	precAdd    // + -
	precMul    // * / %
	precConcat // ||
	precUnary  // prefix - +
	precPrimary
)

var binaryPrec = map[string]int{
	"OR": precOr, "AND": precAnd,
	"=": precEq, "<>": precEq, "IS": precEq, "IS NOT": precEq,
	"<": precCmp, "<=": precCmp, ">": precCmp, ">=": precCmp,
	"+": precAdd, "-": precAdd,
	"*": precMul, "/": precMul, "%": precMul,
	"||": precConcat,
}

func precOf(e Expr) int {
	switch x := e.(type) {
	case *Binary:
		return binaryPrec[x.Op]
	case *Unary:
		if x.Op == "NOT" {
			return precNot
		}
		return precUnary
	case *In, *Between, *Like, *IsNull:
		return precEq
	}
	return precPrimary
}

// String returns the statement as canonical SQL: keywords in upper case,
// one space between tokens, AS before every alias, = and <> for == and !=,
// IS [NOT] NULL, JOIN and LEFT JOIN, LIMIT n OFFSET m, no ASC and no ALL.
// Names, literals and parentheses stay as written. Parsing the result gives
// the same tree, positions and Result.Text aside.
func (s *Select) String() string {
	var w printer
	w.WriteString("SELECT ")
	if s.Distinct {
		w.WriteString("DISTINCT ")
	}
	for i, r := range s.Results {
		if i > 0 {
			w.WriteString(", ")
		}
		switch {
		case r.Star && r.Table != nil:
			w.ident(*r.Table)
			w.WriteString(".*")
		case r.Star:
			w.WriteByte('*')
		default:
			w.expr(r.Expr, top)
			w.alias(r.Alias)
		}
	}
	if f := s.From; f != nil {
		w.WriteString(" FROM ")
		w.ident(f.Table)
		w.alias(f.Alias)
		for _, j := range f.Joins {
			if j.Kind == JoinLeft {
				w.WriteString(" LEFT JOIN ")
			} else {
				w.WriteString(" JOIN ")
			}
			w.ident(j.Table)
			w.alias(j.Alias)
			w.WriteString(" ON ")
			w.expr(j.On, top)
		}
	}
	if s.Where != nil {
		w.WriteString(" WHERE ")
		w.expr(s.Where, top)
	}
	if len(s.GroupBy) > 0 {
		w.WriteString(" GROUP BY ")
		w.list(s.GroupBy)
	}
	if s.Having != nil {
		w.WriteString(" HAVING ")
		w.expr(s.Having, top)
	}
	for i, o := range s.OrderBy {
		if i == 0 {
			w.WriteString(" ORDER BY ")
		} else {
			w.WriteString(", ")
		}
		w.expr(o.Expr, top)
		if o.Collate != nil {
			w.WriteString(" COLLATE ")
			w.ident(*o.Collate)
		}
		if o.Desc {
			w.WriteString(" DESC")
		}
		switch o.Nulls {
		case NullsFirst:
			w.WriteString(" NULLS FIRST")
		case NullsLast:
			w.WriteString(" NULLS LAST")
		}
	}
	if s.Limit != nil {
		w.WriteString(" LIMIT ")
		w.expr(s.Limit, top)
		if s.Offset != nil {
			w.WriteString(" OFFSET ")
			w.expr(s.Offset, top)
		}
	}
	return w.String()
}

func exprString(e Expr) string {
	var w printer
	w.expr(e, top)
	return w.String()
}

type printer struct{ strings.Builder }

// slot describes the place an expression is printed in. min is the lowest
// operator precedence the parser takes there without parentheses. follow
// is the precedence of the operator printed right after the expression, 0
// when a delimiter or keyword follows. left marks the left operand of an
// infix operator. is holds IS or IS NOT in the right operand of one.
type slot struct {
	min, follow int
	left        bool
	is          string
}

var top = slot{min: precOr}

// needParens decides whether e must be parenthesised in s for the parser
// to read the same tree back. For a tree the parser built it is always
// false: the source's own parentheses are Paren nodes, which print as
// parentheses, so the printer adds none.
func needParens(e Expr, s slot) bool {
	switch x := e.(type) {
	case *Unary:
		if x.Op == "NOT" {
			// NOT's operand takes every following operator of the = group
			// or tighter, so NOT a = b means NOT (a = b). Right after IS,
			// NOT would read as IS NOT.
			return s.follow >= precEq || s.is == "IS"
		}
	case *In, *IsNull:
		// Both end in a token that closes them, ")" or NULL (ISNULL and
		// NOTNULL in a left operand), so as a left operand they bind like
		// a primary: x IN (1) + 1 is (x IN (1)) + 1 in SQLite.
		return precEq < s.min && !s.left
	case *Literal:
		// a IS (NULL) must not print as a IS NULL.
		return s.is != "" && x.Kind == LitNull
	}
	return precOf(e) < s.min
}

func (w *printer) expr(e Expr, s slot) {
	if needParens(e, s) {
		w.WriteByte('(')
		w.bare(e, top)
		w.WriteByte(')')
		return
	}
	w.bare(e, s)
}

func (w *printer) list(es []Expr) {
	for i, e := range es {
		if i > 0 {
			w.WriteString(", ")
		}
		w.expr(e, top)
	}
}

func (w *printer) bare(e Expr, s slot) {
	switch x := e.(type) {
	case *Column:
		if x.Table != nil {
			w.ident(*x.Table)
			w.WriteByte('.')
		}
		w.ident(x.Name)
	case *Literal:
		w.WriteString(literalText(x))
	case *Unary:
		if x.Op == "NOT" {
			w.WriteString("NOT ")
			w.expr(x.X, slot{min: precEq, follow: s.follow})
			return
		}
		var sub printer
		sub.expr(x.X, slot{min: precUnary, follow: s.follow})
		w.WriteString(x.Op)
		if x.Op == "-" && strings.HasPrefix(sub.String(), "-") {
			w.WriteByte(' ') // "--" would start a comment
		}
		w.WriteString(sub.String())
	case *Binary:
		p := binaryPrec[x.Op]
		w.expr(x.X, slot{min: p, follow: p, left: true})
		w.WriteByte(' ')
		w.WriteString(x.Op)
		w.WriteByte(' ')
		y := slot{min: p + 1, follow: s.follow}
		if x.Op == "IS" || x.Op == "IS NOT" {
			y.is = x.Op
		}
		w.expr(x.Y, y)
	case *In:
		w.expr(x.X, slot{min: precEq, follow: precEq, left: true})
		if x.Not {
			w.WriteString(" NOT")
		}
		w.WriteString(" IN (")
		w.list(x.List)
		w.WriteByte(')')
	case *Between:
		w.expr(x.X, slot{min: precEq, follow: precEq, left: true})
		if x.Not {
			w.WriteString(" NOT")
		}
		w.WriteString(" BETWEEN ")
		w.expr(x.Lo, slot{min: precCmp, follow: precAnd})
		w.WriteString(" AND ")
		w.expr(x.Hi, slot{min: precCmp, follow: s.follow})
	case *Like:
		w.expr(x.X, slot{min: precEq, follow: precEq, left: true})
		if x.Not {
			w.WriteString(" NOT")
		}
		w.WriteByte(' ')
		w.WriteString(x.Op)
		w.WriteByte(' ')
		if x.Escape == nil {
			w.expr(x.Pattern, slot{min: precCmp, follow: s.follow})
			return
		}
		w.expr(x.Pattern, slot{min: precCmp})
		w.WriteString(" ESCAPE ")
		w.expr(x.Escape, slot{min: precCmp, follow: s.follow})
	case *IsNull:
		w.expr(x.X, slot{min: precEq, follow: precEq, left: true})
		switch {
		case precEq >= s.min && x.Not:
			w.WriteString(" IS NOT NULL")
		case precEq >= s.min:
			w.WriteString(" IS NULL")
		case x.Not:
			// A left operand of a tighter operator: IS NULL would take that
			// operator into its right side, the postfix form does not.
			w.WriteString(" NOTNULL")
		default:
			w.WriteString(" ISNULL")
		}
	case *Call:
		w.ident(x.Name)
		w.WriteByte('(')
		if x.Distinct {
			w.WriteString("DISTINCT ")
		}
		if x.Star {
			w.WriteByte('*')
		} else {
			w.list(x.Args)
		}
		w.WriteByte(')')
	case *Case:
		w.WriteString("CASE")
		if x.Base != nil {
			w.WriteByte(' ')
			w.expr(x.Base, top)
		}
		for _, wh := range x.Whens {
			w.WriteString(" WHEN ")
			w.expr(wh.Cond, top)
			w.WriteString(" THEN ")
			w.expr(wh.Then, top)
		}
		if x.Else != nil {
			w.WriteString(" ELSE ")
			w.expr(x.Else, top)
		}
		w.WriteString(" END")
	case *Cast:
		w.WriteString("CAST(")
		w.expr(x.X, top)
		w.WriteString(" AS ")
		for i, word := range strings.Split(x.Type, " ") {
			if i > 0 {
				w.WriteByte(' ')
			}
			w.typeWord(word)
		}
		if len(x.Args) > 0 {
			w.WriteByte('(')
			w.WriteString(strings.Join(x.Args, ", "))
			w.WriteByte(')')
		}
		w.WriteByte(')')
	case *Paren:
		w.WriteByte('(')
		w.expr(x.X, top)
		w.WriteByte(')')
	}
}

func (w *printer) alias(a *Ident) {
	if a != nil {
		w.WriteString(" AS ")
		w.ident(*a)
	}
}

// ident writes a name in the quote form it was written in. A bare name
// that would not read back as a name (a hand-built "my col", or a reserved
// word) is double-quoted.
func (w *printer) ident(id Ident) {
	switch id.Quote {
	case 0:
		if bareName(id.Name) {
			w.WriteString(id.Name)
			return
		}
		w.quoted(id.Name, '"', '"')
	case '[':
		if !strings.Contains(id.Name, "]") {
			w.WriteByte('[')
			w.WriteString(id.Name)
			w.WriteByte(']')
			return
		}
		w.quoted(id.Name, '"', '"')
	default:
		w.quoted(id.Name, id.Quote, id.Quote)
	}
}

func (w *printer) quoted(s string, open, q byte) {
	w.WriteByte(open)
	w.WriteString(strings.ReplaceAll(s, string(q), string(q)+string(q)))
	w.WriteByte(q)
}

// typeWord writes one word of a CAST type name, quoting it when it would
// not read back as the same bare word.
func (w *printer) typeWord(word string) {
	if bareName(word) {
		w.WriteString(word)
		return
	}
	w.quoted(word, '"', '"')
}

// bareName reports whether s lexes as one word that can stand as a name.
func bareName(s string) bool {
	if s == "" || !isIdentStart(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isIdentChar(s[i]) {
			return false
		}
	}
	return keywords[asciiUpper(s)] != kwReserved
}

func literalText(l *Literal) string {
	if l.Text != "" {
		return l.Text
	}
	switch l.Kind {
	case LitNull:
		return "NULL"
	case LitInt:
		if l.Int < 0 {
			// The lexer reads no sign; write the bits as hex, which the
			// parser reads back as the same int64.
			return "0x" + strconv.FormatUint(uint64(l.Int), 16)
		}
		return strconv.FormatInt(l.Int, 10)
	case LitReal:
		// A negative value prints with its sign and reads back as a minus
		// applied to the literal, which has the same value.
		switch {
		case math.IsNaN(l.Real):
			return "NULL" // SQLite stores NaN as NULL
		case math.IsInf(l.Real, 1):
			return "1e999"
		case math.IsInf(l.Real, -1):
			return "-1e999"
		}
		s := strconv.FormatFloat(l.Real, 'g', -1, 64)
		if !strings.ContainsAny(s, ".e") {
			s += ".0"
		}
		return s
	case LitString:
		var w printer
		w.quoted(l.Str, '\'', '\'')
		return w.String()
	case LitBool:
		if l.Bool {
			return "TRUE"
		}
		return "FALSE"
	case LitCurrentDate:
		return "CURRENT_DATE"
	case LitCurrentTime:
		return "CURRENT_TIME"
	case LitCurrentTimestamp:
		return "CURRENT_TIMESTAMP"
	}
	return "NULL"
}
