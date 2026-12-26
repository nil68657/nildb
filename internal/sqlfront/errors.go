package sqlfront

import (
	"fmt"
	"strconv"
)

// Error is a parse, bind or translation refusal. Msg is one of the texts
// of design section 8.14, word for word, using SQLite's own text where
// SQLite has one.
type Error struct {
	Msg string
	Pos int // byte offset in the SQL, -1 when none
}

// Error returns Msg, so a refusal prints the way SQLite prints its error.
func (e *Error) Error() string { return e.Msg }

func newError(msg string, pos int) *Error { return &Error{Msg: msg, Pos: pos} }

// Fixed refusal texts.
const (
	msgNotSelect    = "only SELECT statements are supported"
	msgOneStatement = "only one SELECT statement is supported"
	msgWith         = "WITH clauses are not supported"
	msgSubquery     = "subqueries are not supported"
	msgCompound     = "UNION, INTERSECT and EXCEPT are not supported"
	msgWindow       = "window functions are not supported"
	// msgJoin keeps <parent> and <child> as written in section 8.14: the
	// parser refuses NATURAL, USING, RIGHT, FULL, CROSS and comma joins
	// before any schema is known.
	msgJoin        = "only a join between a table and its child table on <parent>._id = <child>.<parent>_id is supported"
	msgHavingAlone = "HAVING without GROUP BY is not supported"
	msgZone        = "the localtime and utc modifiers are not supported"
	msgLimit       = "LIMIT and OFFSET must be non-negative integer constants"
	msgStarGroupBy = "SELECT * cannot be combined with GROUP BY"
)

// errSyntax is SQLite's syntax error text with the token as written. At
// the end of the input the token text is empty.
func errSyntax(near string, pos int) *Error {
	return newError(`syntax error near "`+near+`"`, pos)
}

func errNoSuchTable(name string, pos int) *Error {
	return newError("no such table: "+name, pos)
}

func errNoSuchColumn(name string, pos int) *Error {
	return newError("no such column: "+name, pos)
}

func errAmbiguousColumn(name string, pos int) *Error {
	return newError("ambiguous column name: "+name, pos)
}

func errAliasInWhere(alias string, pos int) *Error {
	return newError("aliases in WHERE are not supported: "+alias, pos)
}

// errMisuseOfAggregate names the function in upper case: COUNT().
func errMisuseOfAggregate(name string, pos int) *Error {
	return newError("misuse of aggregate: "+asciiUpper(name)+"()", pos)
}

// errOrderByRange is SQLite's text for ORDER BY K with K outside 1..m.
func errOrderByRange(k int64, m int, pos int) *Error {
	return newError(fmt.Sprintf("%s ORDER BY term out of range - should be between 1 and %d", ordinal(k), m), pos)
}

// errGroupByRange is SQLite's text for GROUP BY K with K outside 1..m.
func errGroupByRange(k int64, m int, pos int) *Error {
	return newError(fmt.Sprintf("%s GROUP BY term out of range - should be between 1 and %d", ordinal(k), m), pos)
}

func errFunction(name string, pos int) *Error {
	return newError("function "+asciiUpper(name)+" is not supported", pos)
}

func errCast(typ string, pos int) *Error {
	return newError("CAST to "+asciiUpper(typ)+" is supported only around numbers and date functions", pos)
}

func errModifier(mod string, pos int) *Error {
	return newError("date modifier not understood: '"+mod+"'", pos)
}

func errLikeDate(column string, pos int) *Error {
	return newError("LIKE on date column "+column+" needs a pattern that is a prefix of YYYY-MM-DDTHH:MM:SSZ", pos)
}

// The binder and translator refuse a few more cases that design section
// 8.14 has no row for. Each uses SQLite's own text where SQLite has one.
const (
	// msgAggGroupBy is SQLite's text for an aggregate in GROUP BY, also
	// reached through an ordinal or an alias.
	msgAggGroupBy = "aggregate functions are not allowed in the GROUP BY clause"
	// msgEscape is SQLite's text for an ESCAPE that is not one character.
	msgEscape = "ESCAPE expression must be a single character"
)

// errArgs is SQLite's text for a call with the wrong number of
// arguments, with the name as written.
func errArgs(name string, pos int) *Error {
	return newError("wrong number of arguments to function "+name+"()", pos)
}

// errCollation is SQLite's text for an unknown collation.
func errCollation(name string, pos int) *Error {
	return newError("no such collation sequence: "+name, pos)
}

// errCollationUnsupported refuses a collation SQLite has and NilDB cannot
// sort by (RTRIM).
func errCollationUnsupported(name string, pos int) *Error {
	return newError("COLLATE "+asciiUpper(name)+" is not supported", pos)
}

// errDistinctAggregate refuses SUM, TOTAL and AVG over DISTINCT values,
// which a single $group cannot compute.
func errDistinctAggregate(name string, pos int) *Error {
	return newError(asciiUpper(name)+"(DISTINCT ...) is not supported", pos)
}

// ordinal writes k the way SQLite's %r format does: 1st, 2nd, 3rd, 4th,
// 11th, 12th, 13th, 21st.
func ordinal(k int64) string {
	suffix := [...]string{"th", "st", "nd", "rd"}
	x := k % 10
	if x < 0 {
		x = -x
	}
	if x >= 4 || (k/10)%10 == 1 || (k/10)%10 == -1 {
		x = 0
	}
	return strconv.FormatInt(k, 10) + suffix[x]
}
