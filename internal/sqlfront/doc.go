// Package sqlfront translates one SQLite SELECT, as a text-to-SQL model
// writes it against the DDL that internal/nlq renders, into the arguments
// of a NilDB DOC.* or NIL.* command (design docs/design/aliasing-and-timeseries.md
// section 8). It is pure Go with no server import, so cmd/nlq-eval and
// nildb-ui can both use it.
//
// Parse turns the text into a *Select. The grammar is the subset of design
// section 8.2 with SQLite's operator precedence and SQLite's lexing: four
// identifier quote forms (", [], `, and ' for an alias), keywords matched
// ignoring ASCII case, and keywords such as year, count, key and replace
// read as names where a name fits. WITH, a second statement, subqueries,
// compound SELECTs, window functions and joins other than [INNER] JOIN and
// LEFT [OUTER] JOIN with ON are refused at parse time. Each refusal is an
// *Error whose Msg is the exact text of section 8.14 and whose Pos is the
// byte offset of the token that caused it.
//
// The parser resolves no names. Bind resolves them against an nlq.Schema
// with SQLite's rules, and Translate emits the command.
package sqlfront
