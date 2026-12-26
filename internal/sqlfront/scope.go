package sqlfront

import (
	"strings"

	"github.com/nil68657/nildb/internal/nlq"
)

// tableRef is one table of the FROM clause, the input scope that column
// names resolve against (design section 8.4).
type tableRef struct {
	table *nlq.Table
	// name is what a qualifier must match, ignoring ASCII case: the alias
	// when one is given, which hides the table's own name, else the table
	// name.
	name string
	// child marks a child table, whose rows come from unwinding array, a
	// field of the parent collection's documents.
	child bool
	array string
}

// path is the document path a column of r reads once the pipeline has
// unwound the child array: a parent column reads its own path, a child's
// parent-key column reads the parent _id, and any other child column reads
// <array>.<path>.
func (r *tableRef) path(c *nlq.Column) string {
	switch {
	case !r.child:
		return c.Path
	case c.ParentKey:
		return "_id"
	}
	return r.array + "." + c.Path
}

// fromClause is the bound FROM clause: the collection the command reads,
// the tables in FROM order, and the array to unwind, if any (design
// section 8.9).
type fromClause struct {
	ns    string
	refs  []*tableRef
	array string // "" when there is no child table
	// left keeps parents without elements, with every child column NULL:
	// a LEFT JOIN with the child table on its right.
	left bool
}

// equalFold compares names ignoring ASCII case, as sqlite3StrICmp does.
func equalFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		x, y := a[i], b[i]
		if 'A' <= x && x <= 'Z' {
			x += 'a' - 'A'
		}
		if 'A' <= y && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

// lookupColumn resolves a column name against the input scope. A
// qualified name must name a FROM table (its alias when it has one) and a
// column of it. An unqualified name present in two tables is ambiguous.
// found is false when an unqualified name matches no column; the caller
// then tries output aliases and the double-quote fallback.
func (b *binder) lookupColumn(c *Column) (ref *colRef, found bool) {
	if c.Table != nil {
		full := c.Table.Name + "." + c.Name.Name
		for _, r := range b.from.refs {
			if !equalFold(r.name, c.Table.Name) {
				continue
			}
			col := r.table.FindColumn(c.Name.Name)
			if col == nil {
				b.fail(errNoSuchColumn(full, c.Pos))
			}
			return &colRef{pos: c.Pos, ref: r, col: col}, true
		}
		b.fail(errNoSuchColumn(full, c.Pos))
	}
	for _, r := range b.from.refs {
		col := r.table.FindColumn(c.Name.Name)
		if col == nil {
			continue
		}
		if ref != nil {
			b.fail(errAmbiguousColumn(c.Name.Name, c.Pos))
		}
		ref = &colRef{pos: c.Pos, ref: r, col: col}
	}
	return ref, ref != nil
}

// lookupAlias returns the first result whose alias equals name, ignoring
// ASCII case, or nil.
func (b *binder) lookupAlias(name string) *boundResult {
	for _, r := range b.results {
		if r.alias != "" && equalFold(r.alias, name) {
			return r
		}
	}
	return nil
}

// starColumns expands * or t.* into column references in DDL order.
func (b *binder) starColumns(r *Result) []*boundResult {
	var refs []*tableRef
	if r.Table == nil {
		refs = b.from.refs
	} else {
		for _, t := range b.from.refs {
			if equalFold(t.name, r.Table.Name) {
				refs = append(refs, t)
				break
			}
		}
		if len(refs) == 0 {
			b.fail(errNoSuchTable(r.Table.Name, r.Table.Pos))
		}
	}
	var out []*boundResult
	for _, t := range refs {
		for _, c := range t.table.Columns {
			out = append(out, &boundResult{label: c.Name, expr: &colRef{pos: r.Pos, ref: t, col: c}, pos: r.Pos})
		}
	}
	return out
}

// label is SQLite's name for an unaliased result: a column reference's
// own name without its qualifier, otherwise the expression as written.
func label(r *Result) string {
	if r.Alias != nil {
		return r.Alias.Name
	}
	e := r.Expr
	for {
		p, ok := e.(*Paren)
		if !ok {
			break
		}
		e = p.X
	}
	if c, ok := e.(*Column); ok {
		return c.Name.Name
	}
	return r.Text
}

// dateColumn reports whether c holds dates in the sample, which the
// SQLite copy stores as nlq.DateText.
func dateColumn(c *nlq.Column) bool {
	return c != nil && !c.ScalarArray && c.Kind() == "date"
}

// trimSQLSpace trims the white space SQLite's number parser skips.
func trimSQLSpace(s string) string { return strings.Trim(s, " \t\n\f\r") }
