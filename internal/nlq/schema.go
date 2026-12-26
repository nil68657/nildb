// Package nlq prepares NilDB document collections for a local text-to-SQL
// model: it samples collections into a relational view, renders the view
// as SQLite DDL, builds the prompt and calls a llama.cpp server. Every
// column keeps the document path it reads, which the SQL-to-NilDB
// translator needs.
package nlq

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	maxDistinct  = 64 // distinct values tracked per column
	maxExamples  = 3
	maxShortList = 12 // a string column with at most this many values in the sample gets a value list
	maxValueList = 30 // longest complete list NIL.DISTINCT may supply
	maxLiteral   = 40 // example strings are cut to this many runes
)

// Alias is a friendly name for a stored path, one entry of DOC.ALIAS LIST
// (server-aliases.md 4.4).
type Alias struct{ Name, Path string }

// Collection is the sample of one namespace that Infer reads.
type Collection struct {
	NS      string
	Count   int64    // DOC.STATS count
	Indexed []string // first key path of each index
	Aliases []Alias  // DOC.ALIAS LIST; Infer sorts them by folded name
	Docs    []bson.Raw
}

// Column is one SQL column and the document path it reads.
type Column struct {
	Name        string   // SQL name: StoredName, or the name an alias gives it (applyAliases)
	StoredName  string   // SQL name without aliases: the path with dots as underscores
	Alias       string   // the alias that named the column; "" when none
	Path        string   // path inside the table's documents or array elements
	ParentKey   bool     // child tables: holds the parent document's _id
	Indexed     bool     // an index starts with this path
	ScalarArray bool     // an array of scalars, stored as JSON text
	Present     int      // sampled rows with a non-null value
	Values      []string // complete value list as SQL literals, when short
	Examples    []string // sample values as SQL literals
	Min, Max    string   // numeric or date range as SQL literals

	kinds           map[string]int
	distinct        map[string]struct{}
	overflow        bool
	minF, maxF      float64
	minD, maxD      int64
	hasNum, hasDate bool
}

// Table is a collection, or an array-of-objects field inside one.
type Table struct {
	Name      string
	NS        string
	ArrayPath string // child tables: the array field in the parent documents
	Parent    *Table // nil for a collection
	Count     int64  // collections: DOC.STATS count
	Sampled   int    // sampled rows: documents, or array elements
	Columns   []*Column
	// Aliases are the collection's aliases, sorted by folded name. A
	// child table holds the same list as its collection's table.
	Aliases []Alias

	cols map[string]*Column
}

// Schema is the relational view of one database.
type Schema struct {
	DB     string
	Tables []*Table
}

// parentKeyPath keys a child table's parent-key column, so an element
// field named _id cannot collide with it.
const parentKeyPath = "\x00parent"

var nonIdent = regexp.MustCompile(`[^A-Za-z0-9_]+`)

func ident(s string) string {
	s = nonIdent.ReplaceAllString(strings.ReplaceAll(s, ".", "_"), "_")
	if s == "" || s[0] >= '0' && s[0] <= '9' {
		s = "t_" + s
	}
	return s
}

// TableName is the SQL name of namespace ns: its collection part when ns
// belongs to db, otherwise the whole namespace.
func TableName(db, ns string) string {
	if db != "" && strings.HasPrefix(ns, db+".") {
		return ident(ns[len(db)+1:])
	}
	return ident(ns)
}

// Infer builds the relational view of sampled collections. Each
// collection becomes a table and nested objects become underscore-joined
// columns. An array of objects becomes a child table named <table>_<path>
// whose <table>_id column holds the parent document's _id.
//
// SQLite compares table and column names ignoring ASCII case, so Infer
// renames any name that folds to one already used: collections Orders and
// orders become tables Orders and orders_2. Collections are named first, in
// namespace order; child tables then take their parent's final name and
// yield to every collection, so a collection orders_items keeps its name
// and the items array of orders becomes orders_items_2.
//
// A collection's aliases rename the columns they apply to, in its own
// table and in its child tables (server-aliases.md 8.2); see
// Table.applyAliases. Table names do not change.
func Infer(db string, colls []Collection) *Schema {
	sorted := append([]Collection(nil), colls...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].NS < sorted[j].NS })
	tables := make([]*Table, len(sorted))
	names := make([]string, len(sorted))
	children := make([][]*Table, len(sorted))
	for i, c := range sorted {
		t := newTable(TableName(db, c.NS), c.NS, "", nil)
		t.Count = c.Count
		t.Aliases = renderableAliases(c.Aliases)
		byPath := map[string]*Table{}
		for _, d := range c.Docs {
			t.Sampled++
			t.walk(byPath, d, "", d.Lookup("_id"))
		}
		for _, p := range c.Indexed {
			if col := t.cols[p]; col != nil {
				col.Indexed = true
			}
		}
		t.finish()
		tables[i], names[i] = t, t.Name
		for _, p := range sortedKeys(byPath) {
			byPath[p].Aliases = t.Aliases
			children[i] = append(children[i], byPath[p])
		}
	}
	taken := map[string]bool{}
	uniqueNames(names, taken)
	var childNames []string
	for i, t := range tables {
		t.Name = names[i]
		for _, ch := range children[i] {
			childNames = append(childNames, t.Name+"_"+ident(ch.ArrayPath))
		}
	}
	uniqueNames(childNames, taken)
	s := &Schema{DB: db}
	for i, t := range tables {
		s.Tables = append(s.Tables, t)
		for _, ch := range children[i] {
			ch.Name, childNames = childNames[0], childNames[1:]
			ch.cols[parentKeyPath].Name = t.Name + "_id"
			ch.finish()
			s.Tables = append(s.Tables, ch)
		}
	}
	return s
}

// uniqueNames renames names in place so that no two fold to the same ASCII
// lowercase spelling and none folds to a key of taken. The first spelling
// keeps its name and each later one becomes <name>_2, <name>_3, ...,
// skipping a candidate that folds to a key of taken or to any name in the
// list, so a field that already holds name_2 keeps it. taken gains the
// folded form of every name in the result.
func uniqueNames(names []string, taken map[string]bool) {
	listed := make(map[string]bool, len(names))
	for _, n := range names {
		listed[foldASCII(n)] = true
	}
	for i, n := range names {
		name := n
		if taken[foldASCII(name)] {
			for k := 2; ; k++ {
				name = n + "_" + strconv.Itoa(k)
				if f := foldASCII(name); !taken[f] && !listed[f] {
					break
				}
			}
		}
		taken[foldASCII(name)] = true
		names[i] = name
	}
}

// foldASCII lowers ASCII letters only, as SQLite's sqlite3StrICmp does.
// ident limits SQL names to ASCII, so on them this equals strings.ToLower.
func foldASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'A' <= c && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// equalFoldASCII reports whether a and b are equal after foldASCII. A
// non-ASCII byte matches only itself, so the Kelvin sign does not match k.
func equalFoldASCII(a, b string) bool {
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

// Table returns the table named exactly name, or nil.
func (s *Schema) Table(name string) *Table {
	for _, t := range s.Tables {
		if t.Name == name {
			return t
		}
	}
	return nil
}

// FindTable returns the table whose name equals name with ASCII case
// ignored, the way SQLite resolves a table name, or nil. Infer keeps table
// names unique under that folding, so at most one table matches.
func (s *Schema) FindTable(name string) *Table {
	for _, t := range s.Tables {
		if equalFoldASCII(t.Name, name) {
			return t
		}
	}
	return nil
}

// FindColumn returns the column name refers to, ASCII case ignored, or nil.
// It tries three steps and returns the match of the first step that has
// one (server-aliases.md 8.3):
//
//  1. the column's SQL name, the way SQLite resolves a column name;
//  2. an alias of the collection whose target equals the column's full
//     path, which reaches the second and later aliases of one path;
//  3. the column's StoredName, so SQL written against the schema without
//     aliases still binds.
//
// finish keeps the names of each step unique under ASCII folding, so at
// most one column matches per step. A table without aliases stops after
// step 1, since its stored names are its SQL names.
func (t *Table) FindColumn(name string) *Column {
	for _, c := range t.Columns {
		if equalFoldASCII(c.Name, name) {
			return c
		}
	}
	if len(t.Aliases) == 0 {
		return nil
	}
	for _, a := range t.Aliases {
		if !equalFoldASCII(a.Name, name) {
			continue
		}
		for _, c := range t.Columns {
			if !c.ParentKey && t.fullPathIs(c, a.Path) {
				return c
			}
		}
		break // renderableAliases keeps one alias per folded name
	}
	for _, c := range t.Columns {
		if c.StoredName != c.Name && equalFoldASCII(c.StoredName, name) {
			return c
		}
	}
	return nil
}

// fullPath is the path of c inside the collection's documents: c.Path for
// a collection table, ArrayPath.Path for a child table.
func (t *Table) fullPath(c *Column) string {
	if t.Parent == nil {
		return c.Path
	}
	return t.ArrayPath + "." + c.Path
}

// fullPathIs reports whether fullPath(c) equals p without building it.
func (t *Table) fullPathIs(c *Column, p string) bool {
	if t.Parent == nil {
		return c.Path == p
	}
	n := len(t.ArrayPath)
	return len(p) == n+1+len(c.Path) && p[:n] == t.ArrayPath && p[n] == '.' && p[n+1:] == c.Path
}

// renderableAliases returns the aliases Infer renders, sorted by folded
// name: those whose names match the server's rule (server-aliases.md 2.1),
// since the DDL writes them unquoted, and one alias per folded name. The
// server keeps folded names unique, so the last filter only matters for
// hand-built input.
func renderableAliases(in []Alias) []Alias {
	out := make([]Alias, 0, len(in))
	for _, a := range in {
		if validAliasName(a.Name) && a.Path != "" {
			out = append(out, a)
		}
	}
	if len(out) == 0 {
		return nil
	}
	sortAliases(out)
	kept := out[:1]
	for _, a := range out[1:] {
		if !equalFoldASCII(a.Name, kept[len(kept)-1].Name) {
			kept = append(kept, a)
		}
	}
	return kept
}

// sortAliases orders aliases by folded name, then by name and path, so the
// order never depends on the reply's protocol or on ADD order.
func sortAliases(as []Alias) {
	sort.Slice(as, func(i, j int) bool {
		if fi, fj := foldASCII(as[i].Name), foldASCII(as[j].Name); fi != fj {
			return fi < fj
		}
		if as[i].Name != as[j].Name {
			return as[i].Name < as[j].Name
		}
		return as[i].Path < as[j].Path
	})
}

// validAliasName reports whether name is 1 to 64 ASCII letters, digits and
// underscores, does not start with a digit, and is not _id in any case.
func validAliasName(name string) bool {
	if len(name) == 0 || len(name) > 64 || equalFoldASCII(name, "_id") {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', c == '_':
		case '0' <= c && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// newTable makes a table. A child table gets its name, and its parent-key
// column's name, from Infer once the parent's name is final.
func newTable(name, ns, arrayPath string, parent *Table) *Table {
	t := &Table{Name: name, NS: ns, ArrayPath: arrayPath, Parent: parent, cols: map[string]*Column{}}
	if parent != nil {
		c := newColumn("", "_id")
		c.ParentKey = true
		t.cols[parentKeyPath] = c
	}
	return t
}

func newColumn(name, path string) *Column {
	return &Column{Name: name, Path: path, kinds: map[string]int{}, distinct: map[string]struct{}{}}
}

func (t *Table) column(path string) *Column {
	c := t.cols[path]
	if c == nil {
		c = newColumn(ident(path), path)
		t.cols[path] = c
	}
	return c
}

// walk records the fields of d under prefix. parentID is the _id of the
// collection document d belongs to.
func (t *Table) walk(children map[string]*Table, d bson.Raw, prefix string, parentID bson.RawValue) {
	elems, err := d.Elements()
	if err != nil {
		return
	}
	for _, e := range elems {
		path := e.Key()
		if prefix != "" {
			path = prefix + "." + path
		}
		v := e.Value()
		switch v.Type {
		case bson.TypeEmbeddedDocument:
			t.walk(children, v.Document(), path, parentID)
		case bson.TypeArray:
			vals, err := v.Array().Values()
			if err != nil {
				continue
			}
			if t.Parent == nil && len(vals) > 0 && allDocuments(vals) {
				ch := children[path]
				if ch == nil {
					ch = newTable("", t.NS, path, t)
					children[path] = ch
				}
				for _, x := range vals {
					ch.Sampled++
					ch.cols[parentKeyPath].observe(parentID)
					ch.walk(nil, x.Document(), "", parentID)
				}
				continue
			}
			col := t.column(path)
			col.ScalarArray = true
			col.Present++
			for _, x := range vals {
				col.kinds[kindOf(x)]++
			}
		default:
			t.column(path).observe(v)
		}
	}
}

func allDocuments(vals []bson.RawValue) bool {
	for _, v := range vals {
		if v.Type != bson.TypeEmbeddedDocument {
			return false
		}
	}
	return true
}

func (c *Column) observe(v bson.RawValue) {
	k := kindOf(v)
	c.kinds[k]++
	if k == "null" || k == "other" {
		return
	}
	c.Present++
	if !c.overflow {
		lit, _ := Literal(v)
		if _, seen := c.distinct[lit]; !seen {
			if len(c.distinct) == maxDistinct {
				c.overflow = true
			} else {
				c.distinct[lit] = struct{}{}
				if len(c.Examples) < maxExamples {
					c.Examples = append(c.Examples, example(v))
				}
			}
		}
	}
	switch k {
	case "int", "double":
		f := number(v)
		if !c.hasNum || f < c.minF {
			c.minF = f
		}
		if !c.hasNum || f > c.maxF {
			c.maxF = f
		}
		c.hasNum = true
	case "date":
		ms := v.DateTime()
		if !c.hasDate || ms < c.minD {
			c.minD = ms
		}
		if !c.hasDate || ms > c.maxD {
			c.maxD = ms
		}
		c.hasDate = true
	}
}

// finish puts the parent key and _id first and the rest in path order,
// renames columns whose names clash under ASCII case folding (Name and
// name become Name and name_2, paths a.b and a_B become a_b and a_B_2),
// fills ranges and short value lists, and then applies the aliases.
func (t *Table) finish() {
	cols := make([]*Column, 0, len(t.cols))
	for _, c := range t.cols {
		cols = append(cols, c)
	}
	rank := func(c *Column) int {
		switch {
		case c.ParentKey:
			return 0
		case c.Path == "_id":
			return 1
		}
		return 2
	}
	sort.Slice(cols, func(i, j int) bool {
		if ri, rj := rank(cols[i]), rank(cols[j]); ri != rj {
			return ri < rj
		}
		return cols[i].Path < cols[j].Path
	})
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	uniqueNames(names, map[string]bool{})
	for i, c := range cols {
		c.Name, c.StoredName, c.Alias = names[i], names[i], ""
		if c.hasNum {
			c.Min, c.Max = formatNumber(c.minF), formatNumber(c.maxF)
		}
		if c.hasDate {
			c.Min, c.Max = quote(DateText(c.minD)), quote(DateText(c.maxD))
		}
		if c.Kind() == "string" && !c.overflow && len(c.distinct) <= maxShortList {
			c.Values = sortedKeys(c.distinct)
		}
	}
	t.Columns = cols
	t.applyAliases()
}

// applyAliases renames the columns an alias applies to (server-aliases.md
// 8.2): those whose full path equals the alias's target or lies below it.
// A column at the target takes the alias name; one below it takes the
// alias name joined to the rest of its path, so addr -> address renames
// address_city to addr_city. When several aliases apply, the longest
// target wins, then the lowest folded name.
//
// Names stay unique under ASCII folding. The parent-key column keeps its
// name, since FOREIGN KEY names it. Then alias names are reserved: every
// alias of a renamed column's path that did not name it, so that
// FindColumn's step 2 reaches a second alias before any other column can
// claim the name, and then the ones that name a column. Alias-derived
// names come next and the stored names of the other columns last, each
// group through uniqueNames in column order. So an alias renders as
// written unless it folds to the parent-key column's name, where it takes
// the first free suffix (t_id_2, or t_id_3 when t_id_2 is another alias),
// and a stored name that folds to an alias name gets a _2 suffix. A table
// that no alias applies to keeps the names finish gave it.
func (t *Table) applyAliases() {
	if len(t.Aliases) == 0 {
		return
	}
	taken := map[string]bool{}
	// Groups, in reservation order: alias names, alias-derived names,
	// stored names.
	var cols [3][]*Column
	var names [3][]string
	for _, c := range t.Columns {
		if c.ParentKey {
			taken[foldASCII(c.Name)] = true
			continue
		}
		full := t.fullPath(c)
		a, ok := t.aliasFor(full)
		g, name := 2, c.StoredName
		if ok {
			c.Alias = a.Name
			g, name = 0, a.Name
			if len(full) > len(a.Path) {
				// The alias name is an identifier and starts with a
				// letter or underscore, so ident adds no t_ prefix.
				g, name = 1, ident(a.Name+full[len(a.Path):])
			}
		}
		cols[g] = append(cols[g], c)
		names[g] = append(names[g], name)
	}
	if len(cols[0])+len(cols[1]) == 0 {
		return
	}
	// The other aliases of each renamed column's path are reserved before
	// the chosen names, so a chosen name pushed to a suffix by the parent
	// key cannot take one. Folded alias names are unique, so no chosen
	// name folds to one of these.
	for _, c := range cols[0] {
		for _, a := range t.Aliases {
			if a.Name != c.Alias && t.fullPathIs(c, a.Path) {
				taken[foldASCII(a.Name)] = true
			}
		}
	}
	assign := func(g int) {
		uniqueNames(names[g], taken)
		for i, c := range cols[g] {
			c.Name = names[g][i]
		}
	}
	assign(0)
	assign(1)
	assign(2)
}

// aliasFor returns the alias that names a column at path full: the one
// whose target is full or a prefix of it ending at a dot, with the longest
// target, then the lowest folded name. t.Aliases is sorted by folded name,
// so the first longest match wins.
func (t *Table) aliasFor(full string) (best Alias, ok bool) {
	for _, a := range t.Aliases {
		n := len(a.Path)
		if len(full) < n || full[:n] != a.Path || len(full) > n && full[n] != '.' {
			continue
		}
		if !ok || n > len(best.Path) {
			best, ok = a, true
		}
	}
	return best, ok
}

// Kind is the most common non-null value kind in the column: string,
// int, double, bool, date, objectId or other. It is null when the sample
// held nothing else.
func (c *Column) Kind() string {
	best, n := "null", 0
	for _, k := range sortedKeys(c.kinds) {
		if k != "null" && c.kinds[k] > n {
			best, n = k, c.kinds[k]
		}
	}
	return best
}

// SQLType is the column's SQLite type. Integers mixed with doubles are
// REAL, and scalar arrays are JSON TEXT.
func (c *Column) SQLType() string {
	if c.ScalarArray {
		return "TEXT"
	}
	if c.kinds["int"] > 0 && c.kinds["double"] > 0 {
		return "REAL"
	}
	switch c.Kind() {
	case "int", "bool":
		return "INTEGER"
	case "double":
		return "REAL"
	}
	return "TEXT"
}

func kindOf(v bson.RawValue) string {
	switch v.Type {
	case bson.TypeString:
		return "string"
	case bson.TypeInt32, bson.TypeInt64:
		return "int"
	case bson.TypeDouble, bson.TypeDecimal128:
		return "double"
	case bson.TypeBoolean:
		return "bool"
	case bson.TypeDateTime:
		return "date"
	case bson.TypeObjectID:
		return "objectId"
	case bson.TypeNull, bson.TypeUndefined, 0:
		return "null"
	}
	return "other"
}

func number(v bson.RawValue) float64 {
	switch v.Type {
	case bson.TypeInt32:
		return float64(v.Int32())
	case bson.TypeInt64:
		return float64(v.Int64())
	case bson.TypeDouble:
		return v.Double()
	case bson.TypeDecimal128:
		f, _ := strconv.ParseFloat(v.Decimal128().String(), 64)
		return f
	}
	return math.NaN()
}

// Literal renders a scalar as the SQLite literal the relational view
// stores: dates as ISO-8601 UTC text, booleans as 0 or 1 and ObjectIds as
// hex text. ok is false for documents, arrays and other kinds.
func Literal(v bson.RawValue) (lit string, ok bool) {
	switch v.Type {
	case bson.TypeString:
		return quote(v.StringValue()), true
	case bson.TypeInt32:
		return strconv.FormatInt(int64(v.Int32()), 10), true
	case bson.TypeInt64:
		return strconv.FormatInt(v.Int64(), 10), true
	case bson.TypeDouble:
		return formatNumber(v.Double()), true
	case bson.TypeDecimal128:
		return v.Decimal128().String(), true
	case bson.TypeBoolean:
		if v.Boolean() {
			return "1", true
		}
		return "0", true
	case bson.TypeDateTime:
		return quote(DateText(v.DateTime())), true
	case bson.TypeObjectID:
		return quote(v.ObjectID().Hex()), true
	case bson.TypeNull, bson.TypeUndefined, 0:
		return "NULL", true
	}
	return "", false
}

func example(v bson.RawValue) string {
	if s, ok := v.StringValueOK(); ok {
		if r := []rune(s); len(r) > maxLiteral {
			s = string(r[:maxLiteral]) + "..."
		}
		return quote(s)
	}
	lit, _ := Literal(v)
	return lit
}

// DateText is the text form dates take in the relational view.
func DateText(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05Z")
}

func formatNumber(f float64) string {
	switch {
	case math.IsNaN(f) || math.IsInf(f, 0):
		return "NULL"
	case f == math.Trunc(f) && math.Abs(f) < 1e15:
		return strconv.FormatFloat(f, 'f', 0, 64)
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// Rows returns the rows document d contributes to t, as SQL literals in
// column order: one row for a collection table, one per array element for
// a child table. Missing values are NULL and scalar arrays are JSON text.
func (t *Table) Rows(d bson.Raw) [][]string {
	if t.Parent == nil {
		return [][]string{t.row(d, bson.RawValue{})}
	}
	arr, ok := d.Lookup(strings.Split(t.ArrayPath, ".")...).ArrayOK()
	if !ok {
		return nil
	}
	vals, err := arr.Values()
	if err != nil {
		return nil
	}
	id := d.Lookup("_id")
	var out [][]string
	for _, v := range vals {
		if el, ok := v.DocumentOK(); ok {
			out = append(out, t.row(el, id))
		}
	}
	return out
}

func (t *Table) row(d bson.Raw, parentID bson.RawValue) []string {
	out := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		v := parentID
		if !c.ParentKey {
			v = d.Lookup(strings.Split(c.Path, ".")...)
		}
		out[i] = Cell(v)
	}
	return out
}

// Cell is the SQL literal the SQLite copy stores for one BSON value: an
// array as quoted JSON text, a scalar through Literal, anything else NULL.
// Array elements become JSON strings, numbers and booleans, with dates as
// DateText and ObjectIds as hex; a document or other kind inside an array
// becomes null. The SQL translator's Translation.Row returns the value this
// literal stores, so NilDB and SQLite rows compare equal.
func Cell(v bson.RawValue) string {
	if v.Type == bson.TypeArray {
		vals, err := v.Array().Values()
		if err != nil {
			return "NULL"
		}
		items := make([]any, 0, len(vals))
		for _, x := range vals {
			items = append(items, jsonScalar(x))
		}
		b, err := json.Marshal(items)
		if err != nil {
			return "NULL"
		}
		return quote(string(b))
	}
	if lit, ok := Literal(v); ok {
		return lit
	}
	return "NULL"
}

func jsonScalar(v bson.RawValue) any {
	switch v.Type {
	case bson.TypeString:
		return v.StringValue()
	case bson.TypeInt32, bson.TypeInt64, bson.TypeDouble, bson.TypeDecimal128:
		return number(v)
	case bson.TypeBoolean:
		return v.Boolean()
	case bson.TypeDateTime:
		return DateText(v.DateTime())
	case bson.TypeObjectID:
		return v.ObjectID().Hex()
	}
	return nil
}

// DDL renders the schema as SQLite CREATE TABLE statements in the form
// OmniSQL documents for its prompt: one column per line, with a comment
// carrying the value list, range or examples. The text depends only on
// the schema, so a model server can cache it as a prompt prefix.
func (s *Schema) DDL() string {
	var b strings.Builder
	for i, t := range s.Tables {
		if i > 0 {
			b.WriteByte('\n')
		}
		t.ddl(&b)
	}
	return b.String()
}

func (t *Table) ddl(b *strings.Builder) {
	type line struct{ text, comment string }
	lines := make([]line, 0, len(t.Columns)+1)
	for _, c := range t.Columns {
		lines = append(lines, line{c.Name + " " + c.SQLType(), c.comment(t)})
	}
	switch {
	case t.Parent != nil:
		lines = append(lines, line{fmt.Sprintf("FOREIGN KEY (%s) REFERENCES %s(%s)", t.cols[parentKeyPath].Name, t.Parent.Name, t.Parent.idName()), ""})
	case t.cols["_id"] != nil:
		lines = append(lines, line{"PRIMARY KEY (" + t.idName() + ")", ""})
	}
	fmt.Fprintf(b, "CREATE TABLE %s (\n", t.Name)
	for i, l := range lines {
		b.WriteString("    ")
		b.WriteString(l.text)
		if i < len(lines)-1 {
			b.WriteByte(',')
		}
		if l.comment != "" {
			b.WriteString(" -- ")
			b.WriteString(l.comment)
		}
		b.WriteByte('\n')
	}
	b.WriteString(");\n")
}

// idName is the SQL name of a collection table's _id column: _id, or the
// alias that renames it. It is _id when the table has no _id column.
func (t *Table) idName() string {
	if c := t.cols["_id"]; c != nil {
		return c.Name
	}
	return "_id"
}

// comment is the DDL comment of c. A column an alias renamed starts with
// "stored as <StoredName>", the form L14 B15 measured; it is left out when
// the alias name equals the stored name, as alias sku -> items.sku gives
// for the sku column of a child table.
func (c *Column) comment(t *Table) string {
	var parts []string
	if c.Alias != "" && c.Name != c.StoredName {
		parts = append(parts, "stored as "+c.StoredName)
	}
	switch {
	case c.ParentKey:
		parts = append(parts, "links to "+t.Parent.Name+"."+t.Parent.idName())
	case c.ScalarArray:
		parts = append(parts, "JSON array of "+c.Kind()+" values")
	}
	switch c.Kind() {
	case "date":
		parts = append(parts, "ISO-8601 UTC timestamp")
	case "bool":
		parts = append(parts, "1 for true, 0 for false")
	case "objectId":
		parts = append(parts, "24-character hex ObjectId")
	}
	switch {
	case c.ParentKey || c.ScalarArray:
	case len(c.Values) > 0:
		parts = append(parts, "values: ["+strings.Join(c.Values, ", ")+"]")
	default:
		if c.Min != "" && c.Min != c.Max {
			parts = append(parts, "range: "+c.Min+" to "+c.Max)
		}
		if len(c.Examples) > 0 {
			parts = append(parts, "example: ["+strings.Join(c.Examples, ", ")+"]")
		}
	}
	if c.Indexed {
		parts = append(parts, "indexed")
	}
	return strings.Join(parts, "; ")
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
