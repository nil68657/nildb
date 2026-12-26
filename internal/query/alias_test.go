package query

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Field aliases on the read path (alias.go; the query row of
// docs/design/server-aliases.md section 11).

// testAliases are the aliases of the fixtures below, in ADD order. No
// target starts with an alias name and no alias name is the first field of
// a target or of an index key, so the catalog accepts all of them.
var testAliases = []catalog.Alias{
	{Name: "city", Path: "address.city"},
	{Name: "qty", Path: "stock.qty"},
	{Name: "price", Path: "stock.price"},
	{Name: "addr", Path: "address.home"},
	{Name: "id", Path: "_id"},
	{Name: "lines", Path: "items"},
	{Name: "loc", Path: "geo.loc"},
	{Name: "at", Path: "ts.at"},
	{Name: "later", Path: "ts.later"},
	{Name: "tags", Path: "meta.tags"},
	{Name: "flag", Path: "meta.flag"},
	{Name: "zone", Path: "meta.zone"},
	{Name: "unit", Path: "meta.unit"},
	{Name: "fmt", Path: "meta.fmt"},
	{Name: "mods", Path: "meta.mods"},
	{Name: "nope", Path: "meta.nope"},
}

// addAlias adds name -> path to c as DOC.ALIAS ADD does once its scan has
// found no stored field in the way: through the catalog, under the
// collection's exclusive lock.
func addAlias(t testing.TB, st *store.Store, cat *catalog.Catalog, c *catalog.Collection, name, path string) {
	t.Helper()
	unlock := st.Lock([]store.LockKey{catalog.CollLock(c.ID, true)})
	defer unlock()
	if added, err := cat.AddAlias(c, name, path); err != nil || !added {
		t.Fatalf("AddAlias(%s, %s): added %v, %v", name, path, added, err)
	}
}

func dropAlias(t testing.TB, st *store.Store, cat *catalog.Catalog, c *catalog.Collection, name string) {
	t.Helper()
	unlock := st.Lock([]store.LockKey{catalog.CollLock(c.ID, true)})
	defer unlock()
	if _, ok, err := cat.DropAlias(c, name); err != nil || !ok {
		t.Fatalf("DropAlias(%s): ok %v, %v", name, ok, err)
	}
}

func aliasNames(list []catalog.Alias) []string {
	var out []string
	for _, a := range list {
		out = append(out, a.Name)
	}
	return out
}

// aliasColl returns a collection holding docs and every alias of
// testAliases.
func aliasColl(t testing.TB, ns string, docs ...bson.Raw) (*tenv, *catalog.Collection) {
	e := newEnv(t)
	c := e.coll(ns)
	if len(docs) > 0 {
		e.insert(c, docs...)
	}
	for _, a := range testAliases {
		addAlias(t, e.st, e.cat, c, a.Name, a.Path)
	}
	return e, c
}

func aliasDate(ms int64) string { return fmt.Sprintf(`{"$date": {"$numberLong": "%d"}}`, ms) }

// pipeText renders a pipeline for a failure message.
func pipeText(p []byte) string {
	return ejsonOf(oneField("p", bson.RawValue{Type: bson.TypeArray, Value: p}))
}

// TestResolvePipelineStages runs one case per row of the stage table in
// section 2.6. Each case ends with a probe stage, {$match: {price: 1}},
// that shows whether resolution is still on after the stages before it.
func TestResolvePipelineStages(t *testing.T) {
	_, c := aliasColl(t, "test.stages")
	const probe = `{"$match": {"price": 1}}`
	const on = `{"$match": {"stock.price": 1}}`
	const point = `{"type": "Point", "coordinates": [0, 0]}`
	for _, tc := range []struct {
		name, in, want string
		used           []string
	}{
		{"$match resolves its filter",
			`[{"$match": {"city": "x", "$or": [{"QTY": 1}, {"addr.zip": 2}], "note": "$city", "lines": {"$elemMatch": {"qty": 1}}}}, ` + probe + `]`,
			`[{"$match": {"address.city": "x", "$or": [{"stock.qty": 1}, {"address.home.zip": 2}], "note": "$city", "items": {"$elemMatch": {"qty": 1}}}}, ` + on + `]`,
			[]string{"city", "qty", "addr", "lines", "price"}},
		{"$sort resolves its keys",
			`[{"$sort": {"City": 1, "qty": -1, "x": 1}}, ` + probe + `]`,
			`[{"$sort": {"address.city": 1, "stock.qty": -1, "x": 1}}, ` + on + `]`,
			[]string{"city", "qty", "price"}},
		{"$limit and $skip resolve nothing",
			`[{"$limit": 5}, {"$skip": 1}, ` + probe + `]`,
			`[{"$limit": 5}, {"$skip": 1}, ` + on + `]`,
			[]string{"price"}},
		{"$unset resolves each path",
			`[{"$unset": "city"}, {"$unset": ["qty", "other", "addr.zip"]}, ` + probe + `]`,
			`[{"$unset": "address.city"}, {"$unset": ["stock.qty", "other", "address.home.zip"]}, ` + on + `]`,
			[]string{"city", "qty", "addr", "price"}},
		{"$unwind short form",
			`[{"$unwind": "$lines"}, {"$match": {"lines.sku": "a"}}, ` + probe + `]`,
			`[{"$unwind": "$items"}, {"$match": {"items.sku": "a"}}, ` + on + `]`,
			[]string{"lines", "price"}},
		{"$unwind includeArrayIndex hides its name",
			`[{"$unwind": {"includeArrayIndex": "Qty", "path": "$lines", "preserveNullAndEmptyArrays": true}}, {"$match": {"qty": 0, "lines.sku": "a"}}, ` + probe + `]`,
			`[{"$unwind": {"includeArrayIndex": "Qty", "path": "$items", "preserveNullAndEmptyArrays": true}}, {"$match": {"qty": 0, "items.sku": "a"}}, ` + on + `]`,
			[]string{"lines", "price"}},
		{"$project of flags resolves its keys",
			`[{"$project": {"city": 1, "addr": {"zip": 1}, "lines.sku": true, "price": 2, "_id": 0}}, {"$match": {"city": "x"}}]`,
			`[{"$project": {"address.city": 1, "address.home": {"zip": 1}, "items.sku": true, "stock.price": 2, "_id": 0}}, {"$match": {"address.city": "x"}}]`,
			[]string{"city", "addr", "lines", "price"}},
		{"$project of flags excluding",
			`[{"$project": {"city": 0, "addr.zip": false}}, ` + probe + `]`,
			`[{"$project": {"address.city": 0, "address.home.zip": false}}, ` + on + `]`,
			[]string{"city", "addr", "price"}},
		{"$project with a computed field stops resolution",
			`[{"$project": {"city": 1, "label": {"$concat": ["$city", "-", "$$ROOT.lines.sku"]}, "mixed": {"a": 1, "b": "$qty"}, "q": "$$CURRENT.qty", "_id": 0}}, ` + probe + `]`,
			`[{"$project": {"address.city": 1, "label": {"$concat": ["$address.city", "-", "$$ROOT.items.sku"]}, "mixed": {"a": 1, "b": "$stock.qty"}, "q": "$$CURRENT.stock.qty", "_id": 0}}, ` + probe + `]`,
			[]string{"city", "lines", "qty"}},
		{"$addFields resolves its values and hides its keys",
			`[{"$addFields": {"city": "$city", "qty.x": "$qty", "nested": {"price": "$price"}}}, {"$match": {"city": 1, "qty": 2, "addr.zip": 4}}, ` + probe + `]`,
			`[{"$addFields": {"city": "$address.city", "qty.x": "$stock.qty", "nested": {"price": "$stock.price"}}}, {"$match": {"city": 1, "qty": 2, "address.home.zip": 4}}, ` + on + `]`,
			[]string{"city", "qty", "price", "addr"}},
		{"$set is $addFields",
			`[{"$set": {"CITY": {"$toUpper": "$city"}}}, {"$sort": {"city": 1, "qty": 1}}, ` + probe + `]`,
			`[{"$set": {"CITY": {"$toUpper": "$address.city"}}}, {"$sort": {"city": 1, "stock.qty": 1}}, ` + on + `]`,
			[]string{"city", "qty", "price"}},
		{"$group resolves its expressions and stops resolution",
			`[{"$group": {"_id": {"c": "$city", "d": {"$dateTrunc": {"date": "$at", "unit": "hour"}}}, "n": {"$sum": "$qty"}, "k": {"$count": {}}, "f": {"$first": "$$ROOT.price"}}}, ` + probe + `]`,
			`[{"$group": {"_id": {"c": "$address.city", "d": {"$dateTrunc": {"date": "$ts.at", "unit": "hour"}}}, "n": {"$sum": "$stock.qty"}, "k": {"$count": {}}, "f": {"$first": "$$ROOT.stock.price"}}}, ` + probe + `]`,
			[]string{"city", "at", "qty", "price"}},
		{"$count stops resolution",
			`[{"$match": {"city": "x"}}, {"$count": "qty"}, ` + probe + `]`,
			`[{"$match": {"address.city": "x"}}, {"$count": "qty"}, ` + probe + `]`,
			[]string{"city"}},
		{"$geoNear resolves key and query and hides distanceField and includeLocs",
			`[{"$geoNear": {"near": ` + point + `, "distanceField": "city", "includeLocs": "Loc", "key": "loc", "query": {"qty": {"$gt": 1}}}}, {"$match": {"city": 1, "loc": 2}}, ` + probe + `]`,
			`[{"$geoNear": {"near": ` + point + `, "distanceField": "city", "includeLocs": "Loc", "key": "geo.loc", "query": {"stock.qty": {"$gt": 1}}}}, {"$match": {"city": 1, "loc": 2}}, ` + on + `]`,
			[]string{"loc", "qty", "price"}},
		{"another stage stops resolution",
			`[{"$lookup": {"from": "x", "localField": "city"}}, ` + probe + `]`,
			`[{"$lookup": {"from": "x", "localField": "city"}}, ` + probe + `]`,
			nil},
		{"a stage that is not a document stops resolution",
			`[5, ` + probe + `]`, `[5, ` + probe + `]`, nil},
		{"a stage of two fields stops resolution",
			`[{"$match": {"city": 1}, "$sort": {"city": 1}}, ` + probe + `]`,
			`[{"$match": {"city": 1}, "$sort": {"city": 1}}, ` + probe + `]`, nil},
		{"literals and variables stay",
			`[{"$addFields": {"l": {"$literal": "$city"}, "s": "city", "n": "$$NOW", "r": "$$ROOT", "rm": "$$REMOVE", "c": "$cityx"}}, ` + probe + `]`,
			`[{"$addFields": {"l": {"$literal": "$city"}, "s": "city", "n": "$$NOW", "r": "$$ROOT", "rm": "$$REMOVE", "c": "$cityx"}}, ` + on + `]`,
			[]string{"price"}},
	} {
		r := c.Aliases().Resolver()
		got := resolvePipeline(pipe(t, tc.in), r)
		if want := pipe(t, tc.want); !bytes.Equal(got, want) {
			t.Errorf("%s:\ngot  %s\nwant %s", tc.name, pipeText(got), pipeText(want))
		}
		if used := aliasNames(r.Used()); !slices.Equal(used, tc.used) {
			t.Errorf("%s: used %q, want %q", tc.name, used, tc.used)
		}
		// A pipeline that parses as written still parses once resolved.
		cc := &compileCtx{now: time.Unix(0, 0)}
		if _, err := parseStages(pipe(t, tc.in), cc); err == nil {
			if _, err := parseStages(got, cc); err != nil {
				t.Errorf("%s: the resolved pipeline does not parse: %v", tc.name, err)
			}
		}
	}
	in := pipe(t, `[{"$match": {"address.city": "x"}}, {"$group": {"_id": "$stock.qty", "n": {"$sum": "$items.n"}}}]`)
	r := c.Aliases().Resolver()
	if got := resolvePipeline(in, r); &got[0] != &in[0] || r.Used() != nil {
		t.Errorf("a pipeline of stored paths came back as a copy (%s) or used %v", pipeText(got), aliasNames(r.Used()))
	}
}

// exprCases lists, for every operator compileOperator accepts, expressions
// that name aliases in each argument position. storedExpr derives the same
// expression with stored paths.
var exprCases = map[string][]string{
	"$literal":      {`{"$literal": "$city"}`},
	"$cond":         {`{"$cond": {"if": "$flag", "then": "$city", "else": "$qty"}}`, `{"$cond": ["$flag", "$$ROOT.qty", "$price"]}`},
	"$switch":       {`{"$switch": {"branches": [{"case": {"$gt": ["$qty", 5]}, "then": "$city"}, {"case": "$flag", "then": "$addr.zip"}], "default": "$price"}}`},
	"$year":         {`{"$year": "$at"}`},
	"$month":        {`{"$month": ["$at"]}`},
	"$dayOfMonth":   {`{"$dayOfMonth": {"date": "$at", "timezone": "$zone"}}`},
	"$hour":         {`{"$hour": {"date": "$at", "timezone": "$zone"}}`},
	"$minute":       {`{"$minute": "$later"}`},
	"$second":       {`{"$second": "$at"}`},
	"$millisecond":  {`{"$millisecond": "$at"}`},
	"$dayOfWeek":    {`{"$dayOfWeek": "$later"}`},
	"$dayOfYear":    {`{"$dayOfYear": "$at"}`},
	"$week":         {`{"$week": {"date": "$at"}}`},
	"$isoWeek":      {`{"$isoWeek": "$at"}`},
	"$isoWeekYear":  {`{"$isoWeekYear": "$later"}`},
	"$isoDayOfWeek": {`{"$isoDayOfWeek": {"date": "$$CURRENT.at", "timezone": "$zone"}}`},
	"$dateTrunc":    {`{"$dateTrunc": {"date": "$at", "unit": "$unit", "binSize": 2, "timezone": "$zone", "startOfWeek": "monday"}}`},
	"$dateAdd":      {`{"$dateAdd": {"startDate": "$at", "unit": "$unit", "amount": "$qty", "timezone": "$zone"}}`},
	"$dateSubtract": {`{"$dateSubtract": {"startDate": "$later", "unit": "day", "amount": "$qty"}}`},
	"$dateDiff":     {`{"$dateDiff": {"startDate": "$at", "endDate": "$later", "unit": "$unit", "timezone": "$zone"}}`},
	"$dateToString": {`{"$dateToString": {"date": "$at", "format": "$fmt", "timezone": "$zone", "onNull": "$city"}}`},
	"$strftime":     {`{"$strftime": {"format": "$fmt", "date": "$at", "modifiers": ["$mods"]}}`},
	"$add":          {`{"$add": ["$qty", "$price", 1]}`, `{"$add": ["$at", "$qty"]}`},
	"$multiply":     {`{"$multiply": ["$qty", "$price"]}`},
	"$subtract":     {`{"$subtract": ["$later", "$at"]}`},
	"$divide":       {`{"$divide": ["$price", "$qty"]}`},
	"$mod":          {`{"$mod": ["$qty", 3]}`},
	"$eq":           {`{"$eq": ["$city", "$$ROOT.city"]}`},
	"$ne":           {`{"$ne": ["$qty", "$price"]}`},
	"$gt":           {`{"$gt": ["$qty", "$price"]}`},
	"$gte":          {`{"$gte": ["$at", "$later"]}`},
	"$lt":           {`{"$lt": ["$qty", 5]}`},
	"$lte":          {`{"$lte": ["$price", "$qty"]}`},
	"$and":          {`{"$and": ["$flag", "$qty"]}`},
	"$or":           {`{"$or": ["$flag", {"$gt": ["$qty", 3]}]}`},
	"$not":          {`{"$not": ["$flag"]}`},
	"$ifNull":       {`{"$ifNull": ["$nope", "$addr.zip", "$city"]}`},
	"$concat":       {`{"$concat": ["$city", "-", "$$CURRENT.addr.zip"]}`},
	"$toLower":      {`{"$toLower": "$city"}`},
	"$toUpper":      {`{"$toUpper": "$$ROOT.city"}`},
	"$size":         {`{"$size": "$tags"}`},
	"$toDate":       {`{"$toDate": "$qty"}`},
}

// moreExprs are expressions outside any one operator.
var moreExprs = []string{
	`"$city"`, `"$CITY"`, `"$addr.zip"`, `"$$ROOT.addr.zip"`, `"$$CURRENT.Qty"`,
	`{"a": "$city", "b": ["$qty", {"$add": ["$qty", 1]}], "c": {"d": "$lines"}}`,
	`["$city", "$price"]`,
}

var aliasRefRE = regexp.MustCompile(`"(\$\$ROOT\.|\$\$CURRENT\.|\$)([A-Za-z_][A-Za-z0-9_]*)([."])`)

// storedExpr rewrites the alias names of an expression written for
// exprCases into stored paths, by text.
func storedExpr(s string) string {
	return aliasRefRE.ReplaceAllStringFunc(s, func(m string) string {
		sub := aliasRefRE.FindStringSubmatch(m)
		for _, a := range testAliases {
			if strings.EqualFold(a.Name, sub[2]) {
				return `"` + sub[1] + a.Path + sub[3]
			}
		}
		return m
	})
}

// compileOperatorNames returns the operator names compileOperator's case
// clauses list, read from expr.go, so a new operator fails this test until
// exprCases covers it.
func compileOperatorNames(t *testing.T) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "expr.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "compileOperator" {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if cc, ok := n.(*ast.CaseClause); ok {
				for _, x := range cc.List {
					if lit, ok := x.(*ast.BasicLit); ok && lit.Kind == token.STRING {
						s, _ := strconv.Unquote(lit.Value)
						names = append(names, s)
					}
				}
			}
			return true
		})
	}
	if len(names) < 30 {
		t.Fatalf("found %d operators in compileOperator", len(names))
	}
	return names
}

// exprDocs are documents with every target of testAliases, with other
// values, and with none.
func exprDocs(t testing.TB) []bson.Raw {
	at := time.Date(2026, 1, 5, 10, 30, 15, 250e6, time.UTC).UnixMilli()
	return []bson.Raw{
		ej(t, `{"_id": 1, "address": {"city": "Austin", "home": {"zip": "78701"}}, "stock": {"qty": 7, "price": 2.5},
			"ts": {"at": `+aliasDate(at)+`, "later": `+aliasDate(at+40*86_400_000+3_723_000)+`},
			"meta": {"tags": ["a", "b", "c"], "flag": true, "zone": "Europe/Paris", "unit": "hour", "fmt": "%Y-%m-%d %H", "mods": "start of month"},
			"items": [{"sku": "a", "n": 2}, {"sku": "b", "n": 3}]}`),
		ej(t, `{"_id": 2, "address": {"city": "boston"}, "stock": {"qty": 4, "price": -1.5},
			"ts": {"at": `+aliasDate(at+86_400_000)+`, "later": `+aliasDate(at-7*86_400_000)+`},
			"meta": {"tags": ["x"], "flag": false, "zone": "UTC", "unit": "day", "fmt": "%H:%M", "mods": "+1 day"},
			"items": []}`),
		ej(t, `{"_id": 3}`),
	}
}

func exprValue(t testing.TB, s string) bson.RawValue {
	t.Helper()
	return ej(t, `{"e": `+s+`}`).Lookup("e")
}

// TestResolveExprOperators checks, for each operator compileOperator
// accepts, that an alias argument resolves to the stored path and the
// expression evaluates as the one written with stored paths, and that
// $literal stays a literal.
func TestResolveExprOperators(t *testing.T) {
	_, c := aliasColl(t, "test.expr")
	ops := compileOperatorNames(t)
	for _, op := range ops {
		if len(exprCases[op]) == 0 {
			t.Errorf("compileOperator accepts %s, which exprCases does not cover", op)
		}
	}
	for op := range exprCases {
		if !slices.Contains(ops, op) {
			t.Errorf("exprCases covers %s, which compileOperator does not list", op)
		}
	}
	cc := &compileCtx{now: time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)}
	docs := exprDocs(t)
	var all []string
	for _, op := range ops {
		all = append(all, exprCases[op]...)
	}
	all = append(all, moreExprs...)
	for _, src := range all {
		literal := strings.HasPrefix(src, `{"$literal"`)
		want := storedExpr(src)
		if literal {
			want = src
		}
		if want == src && !literal {
			t.Fatalf("%s names no alias", src)
		}
		r := c.Aliases().Resolver()
		got, changed := resolveExpr(exprValue(t, src), r)
		wv := exprValue(t, want)
		if changed == literal || got.Type != wv.Type || !bytes.Equal(got.Value, wv.Value) {
			t.Errorf("%s resolved to %s (changed %v), want %s", src, exprText(got), changed, want)
			continue
		}
		ge, err := compileExpr(got, cc)
		if err != nil {
			t.Errorf("%s: compile the resolved form: %v", src, err)
			continue
		}
		we, err := compileExpr(wv, cc)
		if err != nil {
			t.Fatalf("%s: compile: %v", want, err)
		}
		nonNull := false
		for i, d := range docs {
			gv, gerr := ge.eval(d)
			wvv, werr := we.eval(d)
			if fmt.Sprint(gerr) != fmt.Sprint(werr) {
				t.Errorf("%s on doc %d: error %v, want %v", src, i, gerr, werr)
				continue
			}
			if msg := diffValue(gv, wvv); msg != "" {
				t.Errorf("%s on doc %d: %s", src, i, msg)
			}
			nonNull = nonNull || (gerr == nil && gv.Type != 0 && gv.Type != bson.TypeNull)
		}
		if !nonNull {
			t.Errorf("%s evaluates to null or nothing on every document", src)
		}
		if literal {
			if s, _ := strOf(mustEval(t, ge, docs[0])); s != "$city" {
				t.Errorf("$literal gave %q", s)
			}
		}
	}
}

func mustEval(t testing.TB, ex Expr, d bson.Raw) bson.RawValue {
	t.Helper()
	v, err := ex.eval(d)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func exprText(v bson.RawValue) string { return ejsonOf(oneField("e", v)) }

// TestAliasExpressionsInPipelines runs every expression of
// TestResolveExprOperators in one computed $project through PlanPipeline
// and compares the rows with the stored-path pipeline's.
func TestAliasExpressionsInPipelines(t *testing.T) {
	docs := exprDocs(t)[:2]
	e, c := aliasColl(t, "test.exprpipe", docs...)
	var aliased, stored []string
	i := 0
	for _, op := range compileOperatorNames(t) {
		for _, src := range exprCases[op] {
			want := storedExpr(src)
			if op == "$literal" {
				want = src
			}
			aliased = append(aliased, fmt.Sprintf(`"o%d": %s`, i, src))
			stored = append(stored, fmt.Sprintf(`"o%d": %s`, i, want))
			i++
		}
	}
	ap := `[{"$project": {` + strings.Join(aliased, ", ") + `}}, {"$sort": {"_id": 1}}]`
	sp := `[{"$project": {` + strings.Join(stored, ", ") + `}}, {"$sort": {"_id": 1}}]`
	pa, got, err := e.aggregate(c, ap, Options{})
	if err != nil {
		t.Fatalf("aliased pipeline: %v", err)
	}
	ps, want, err := e.aggregate(c, sp, Options{})
	if err != nil {
		t.Fatalf("stored pipeline: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("%d rows", len(got))
	}
	sameDocs(t, "computed $project", got, want)
	if !slices.Equal(pa.Stages, ps.Stages) || len(pa.Aliases) == 0 || ps.Aliases != nil {
		t.Errorf("stages %q and %q, aliases %v and %v", pa.Stages, ps.Stages, aliasNames(pa.Aliases), aliasNames(ps.Aliases))
	}
}

// aliasFixture loads the same documents and indexes into test.al, which
// gets testAliases, and test.plain, which gets none.
func aliasFixture(t *testing.T) (e *tenv, al, plain *catalog.Collection) {
	e = newEnv(t)
	al, plain = e.coll("test.al"), e.coll("test.plain")
	skus := []string{"a", "b", "c"}
	base := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	var docs []bson.Raw
	for i := range 600 {
		docs = append(docs, ej(t, fmt.Sprintf(`{"_id": %d, "address": {"city": "c%02d", "home": {"zip": "z%d"}},
			"stock": {"qty": %d, "price": %s},
			"geo": {"loc": {"type": "Point", "coordinates": [%s, %s]}},
			"items": [{"sku": "%s", "n": %d}, {"sku": "z", "n": 1}], "ts": {"at": %s}}`,
			i, i%20, i%7, i%13, strconv.FormatFloat(float64(i%17)*1.5, 'f', 1, 64),
			strconv.FormatFloat(-10+float64(i%40)*0.5, 'f', 1, 64), strconv.FormatFloat(40+float64(i/40)*0.5, 'f', 1, 64),
			skus[i%3], i%5, aliasDate(base+int64(i)*7_200_000))))
	}
	for _, c := range []*catalog.Collection{al, plain} {
		for _, spec := range []catalog.Index{btree("address.city"), btree("stock.qty"), btree("address.city", "stock.qty"),
			{Kind: catalog.TwoDSphere, Keys: []catalog.Key{{Field: "geo.loc"}}}} {
			e.index(c, spec)
		}
		e.insert(c, docs...)
	}
	for _, a := range testAliases {
		addAlias(t, e.st, e.cat, al, a.Name, a.Path)
	}
	return e, al, plain
}

// withoutAliases returns p's EXPLAIN as if it had resolved no alias.
func withoutAliases(t *testing.T, p *Plan) string {
	t.Helper()
	q := *p
	q.Aliases = nil
	return explainText(t, &q)
}

// sameShape compares two plans field for field, except EstimatedRows and
// Aliases: the shape a query gets over two collections of the same data.
func sameShape(a, b *Plan) bool {
	return a.Source == b.Source && a.Index == b.Index && slices.Equal(a.Bounds, b.Bounds) && slices.Equal(a.Stages, b.Stages) &&
		a.Executor == b.Executor && a.Workers == b.Workers && a.why == b.why
}

// checkAliasPlans compares a plan that resolved aliases (pa) with the
// stored-path plans on the same collection (ps) and on the collection
// without aliases (pp), and their rows.
func checkAliasPlans(t *testing.T, name string, pa, ps, pp *Plan, ra, rs, rp []bson.Raw, used []string) {
	t.Helper()
	if got, want := withoutAliases(t, pa), explainText(t, ps); got != want {
		t.Errorf("%s: plan with aliases\n%q\nwant the stored-path plan\n%q", name, got, want)
	}
	if !sameShape(pa, pp) {
		t.Errorf("%s: plan %s %s %q %q, without aliases %s %s %q %q", name, pa.Source, pa.Index, pa.Bounds, pa.Stages, pp.Source, pp.Index, pp.Bounds, pp.Stages)
	}
	if got := aliasNames(pa.Aliases); !slices.Equal(got, used) {
		t.Errorf("%s: Plan.Aliases %q, want %q", name, got, used)
	}
	if ps.Aliases != nil || pp.Aliases != nil {
		t.Errorf("%s: stored-path plans list aliases %v and %v", name, ps.Aliases, pp.Aliases)
	}
	if !strings.Contains(explainText(t, pa), "$7\r\naliases\r\n") || strings.Contains(explainText(t, ps), "aliases") || strings.Contains(explainText(t, pp), "aliases") {
		t.Errorf("%s: aliases entry in EXPLAIN %q, %q, %q", name, explainText(t, pa), explainText(t, ps), explainText(t, pp))
	}
	if len(rs) == 0 {
		t.Errorf("%s: no rows", name)
	}
	if !slices.Equal(ejsonList(ra), ejsonList(rs)) || !slices.Equal(ejsonList(rp), ejsonList(rs)) {
		t.Errorf("%s: rows differ\naliases %v\nstored  %v\nplain   %v", name, head(ejsonList(ra)), head(ejsonList(rs)), head(ejsonList(rp)))
	}
}

// TestAliasPlansMatchStoredPaths plans a fixed list of finds and pipelines
// with alias names and with stored paths: the plans agree field for field
// except Aliases, the rows agree, and on a collection without aliases the
// stored-path queries plan and run the same with no aliases entry.
func TestAliasPlansMatchStoredPaths(t *testing.T) {
	e, al, plain := aliasFixture(t)
	near := `{"$geometry": {"type": "Point", "coordinates": [-5, 45]}, "$maxDistance": 200000}`
	finds := []struct {
		name    string
		a, s    Find
		used    []string
		covered bool
	}{
		{"equality", Find{Filter: ej(t, `{"city": "c03"}`)}, Find{Filter: ej(t, `{"address.city": "c03"}`)}, []string{"city"}, false},
		{"$in and a range in any case", Find{Filter: ej(t, `{"CITY": {"$in": ["c01", "c02"]}, "qty": {"$gte": 3}}`)},
			Find{Filter: ej(t, `{"address.city": {"$in": ["c01", "c02"]}, "stock.qty": {"$gte": 3}}`)}, []string{"city", "qty"}, false},
		{"$or", Find{Filter: ej(t, `{"$or": [{"City": "c01"}, {"qty": 7}]}`)},
			Find{Filter: ej(t, `{"$or": [{"address.city": "c01"}, {"stock.qty": 7}]}`)}, []string{"city", "qty"}, false},
		{"alias of _id", Find{Filter: ej(t, `{"id": {"$in": [5, 9, 700]}}`)}, Find{Filter: ej(t, `{"_id": {"$in": [5, 9, 700]}}`)}, []string{"id"}, false},
		{"sub-path, sort, limit", Find{Filter: ej(t, `{"addr.zip": "z2"}`), Sort: ej(t, `{"qty": -1, "id": 1}`), Limit: 7},
			Find{Filter: ej(t, `{"address.home.zip": "z2"}`), Sort: ej(t, `{"stock.qty": -1, "_id": 1}`), Limit: 7}, []string{"addr", "qty", "id"}, false},
		{"sort by an index", Find{Filter: ej(t, `{"qty": {"$gt": 2}}`), Sort: ej(t, `{"city": 1}`), Skip: 3, Limit: 10},
			Find{Filter: ej(t, `{"stock.qty": {"$gt": 2}}`), Sort: ej(t, `{"address.city": 1}`), Skip: 3, Limit: 10}, []string{"qty", "city"}, false},
		{"hint key", Find{Filter: ej(t, `{"qty": 3}`), HintKey: ej(t, `{"city": 1}`)},
			Find{Filter: ej(t, `{"stock.qty": 3}`), HintKey: ej(t, `{"address.city": 1}`)}, []string{"qty", "city"}, false},
		{"covered", Find{Filter: ej(t, `{"city": "c01"}`), Project: ej(t, `{"_id": 0, "city": 1}`)},
			Find{Filter: ej(t, `{"address.city": "c01"}`), Project: ej(t, `{"_id": 0, "address.city": 1}`)}, []string{"city"}, true},
		{"$geoWithin", Find{Filter: ej(t, `{"loc": {"$geoWithin": {"$centerSphere": [[-5, 45], 0.02]}}}`)},
			Find{Filter: ej(t, `{"geo.loc": {"$geoWithin": {"$centerSphere": [[-5, 45], 0.02]}}}`)}, []string{"loc"}, false},
		{"$near", Find{Filter: ej(t, `{"loc": {"$near": `+near+`}, "qty": {"$lt": 9}}`), Limit: 5},
			Find{Filter: ej(t, `{"geo.loc": {"$near": `+near+`}, "stock.qty": {"$lt": 9}}`), Limit: 5}, []string{"loc", "qty"}, false},
		{"$elemMatch and an exclusion", Find{Filter: ej(t, `{"lines": {"$elemMatch": {"sku": "a", "n": {"$gte": 2}}}}`), Project: ej(t, `{"lines": 0, "addr": 0}`)},
			Find{Filter: ej(t, `{"items": {"$elemMatch": {"sku": "a", "n": {"$gte": 2}}}}`), Project: ej(t, `{"items": 0, "address.home": 0}`)}, []string{"lines", "addr"}, false},
		{"inclusion keeps stored names", Find{Filter: ej(t, `{"lines.sku": "b"}`), Project: ej(t, `{"lines.sku": 1, "qty": 1}`)},
			Find{Filter: ej(t, `{"items.sku": "b"}`), Project: ej(t, `{"items.sku": 1, "stock.qty": 1}`)}, []string{"lines", "qty"}, false},
	}
	for _, tc := range finds {
		pa, ra := e.find(al, tc.a, Options{})
		ps, rs := e.find(al, tc.s, Options{})
		pp, rp := e.find(plain, tc.s, Options{})
		checkAliasPlans(t, tc.name, pa, ps, pp, ra, rs, rp, tc.used)
		if tc.covered && ps.Executor != "covered" {
			t.Errorf("%s: executor %q, want covered", tc.name, ps.Executor)
		}
	}
	pipelines := []struct {
		name, a, s string
		used       []string
		stage      string // a label the plan must hold
	}{
		{"streaming $group", `[{"$match": {"city": {"$gte": "c05"}}}, {"$group": {"_id": "$city", "n": {"$sum": 1}, "q": {"$max": "$qty"}}}]`,
			`[{"$match": {"address.city": {"$gte": "c05"}}}, {"$group": {"_id": "$address.city", "n": {"$sum": 1}, "q": {"$max": "$stock.qty"}}}]`,
			[]string{"city", "qty"}, "$group (streaming)"},
		{"covered $count", `[{"$match": {"city": "c01"}}, {"$count": "n"}]`, `[{"$match": {"address.city": "c01"}}, {"$count": "n"}]`, []string{"city"}, ""},
		{"$sort then $group", `[{"$sort": {"City": 1}}, {"$group": {"_id": "$city", "n": {"$sum": "$price"}}}]`,
			`[{"$sort": {"address.city": 1}}, {"$group": {"_id": "$address.city", "n": {"$sum": "$stock.price"}}}]`, []string{"city", "price"}, ""},
		{"$geoNear", `[{"$geoNear": {"near": {"type": "Point", "coordinates": [-5, 45]}, "key": "loc", "distanceField": "d", "query": {"qty": {"$gt": 1}}}}, {"$limit": 4}]`,
			`[{"$geoNear": {"near": {"type": "Point", "coordinates": [-5, 45]}, "key": "geo.loc", "distanceField": "d", "query": {"stock.qty": {"$gt": 1}}}}, {"$limit": 4}]`,
			[]string{"loc", "qty"}, ""},
		{"$project of flags then $sort", `[{"$match": {"qty": {"$lt": 4}}}, {"$project": {"_id": 0, "city": 1, "qty": 1}}, {"$sort": {"city": -1, "qty": 1}}]`,
			`[{"$match": {"stock.qty": {"$lt": 4}}}, {"$project": {"_id": 0, "address.city": 1, "stock.qty": 1}}, {"$sort": {"address.city": -1, "stock.qty": 1}}]`,
			[]string{"qty", "city"}, ""},
		{"$unwind", `[{"$unwind": "$lines"}, {"$match": {"lines.sku": "a"}}, {"$group": {"_id": "$lines.n", "t": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`,
			`[{"$unwind": "$items"}, {"$match": {"items.sku": "a"}}, {"$group": {"_id": "$items.n", "t": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`,
			[]string{"lines"}, "$unwind $items"},
		{"$match moved ahead of $addFields", `[{"$addFields": {"total": {"$multiply": ["$qty", "$price"]}}}, {"$match": {"city": "c01"}}, {"$project": {"_id": 1, "total": 1}}]`,
			`[{"$addFields": {"total": {"$multiply": ["$stock.qty", "$stock.price"]}}}, {"$match": {"address.city": "c01"}}, {"$project": {"_id": 1, "total": 1}}]`,
			[]string{"qty", "price", "city"}, ""},
		{"date operator in $group", `[{"$group": {"_id": {"$year": "$at"}, "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`,
			`[{"$group": {"_id": {"$year": "$ts.at"}, "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`, []string{"at"}, ""},
	}
	for _, tc := range pipelines {
		pa, ra, err := e.aggregate(al, tc.a, Options{})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		ps, rs, err := e.aggregate(al, tc.s, Options{})
		if err != nil {
			t.Fatalf("%s stored: %v", tc.name, err)
		}
		pp, rp, err := e.aggregate(plain, tc.s, Options{})
		if err != nil {
			t.Fatalf("%s plain: %v", tc.name, err)
		}
		checkAliasPlans(t, tc.name, pa, ps, pp, ra, rs, rp, tc.used)
		if tc.stage != "" && !hasStage(ps, tc.stage) {
			t.Errorf("%s: stages %q, want %s", tc.name, ps.Stages, tc.stage)
		}
	}
	if p, _, _ := e.aggregate(al, `[{"$match": {"city": "c01"}}, {"$count": "n"}]`, Options{}); p.Executor != "covered" {
		t.Errorf("covered $count: executor %q", p.Executor)
	}
	for _, tc := range []struct{ a, s string }{
		{`{"city": "c01"}`, `{"address.city": "c01"}`},
		{`{"qty": {"$gte": 10}, "addr.zip": "z1"}`, `{"stock.qty": {"$gte": 10}, "address.home.zip": "z1"}`},
		{`{"Loc": {"$geoWithin": {"$centerSphere": [[-5, 45], 0.05]}}}`, `{"geo.loc": {"$geoWithin": {"$centerSphere": [[-5, 45], 0.05]}}}`},
		{`{}`, `{}`},
	} {
		na, err := e.q.Count(al, ej(t, tc.a), Options{})
		if err != nil {
			t.Fatalf("Count(%s): %v", tc.a, err)
		}
		ns, _ := e.q.Count(al, ej(t, tc.s), Options{})
		np, _ := e.q.Count(plain, ej(t, tc.s), Options{})
		if na != ns || np != ns || ns == 0 {
			t.Errorf("Count(%s) = %d, stored %d, plain %d", tc.a, na, ns, np)
		}
	}
	for _, tc := range []struct{ fa, a, fs, s string }{
		{"CITY", `{"qty": {"$lt": 3}}`, "address.city", `{"stock.qty": {"$lt": 3}}`},
		{"addr.zip", ``, "address.home.zip", ``},
		{"id", `{"city": "c01"}`, "_id", `{"address.city": "c01"}`},
		{"lines.sku", ``, "items.sku", ``},
		{"qty", `{"lines.n": 4}`, "stock.qty", `{"items.n": 4}`},
	} {
		va, err := e.q.Distinct(al, tc.fa, ej(t, tc.a), Options{})
		if err != nil {
			t.Fatalf("Distinct(%s): %v", tc.fa, err)
		}
		vs, _ := e.q.Distinct(al, tc.fs, ej(t, tc.s), Options{})
		vp, _ := e.q.Distinct(plain, tc.fs, ej(t, tc.s), Options{})
		if a, s, p := valuesText(va), valuesText(vs), valuesText(vp); a != s || p != s || len(vs) == 0 {
			t.Errorf("Distinct(%s, %s) = %s, stored %s, plain %s", tc.fa, tc.a, a, s, p)
		}
	}
	if _, err := e.q.Distinct(al, "city.$x", nil, Options{}); err == nil || err.Error() != "ERR invalid distinct field 'city.$x'" {
		t.Errorf("Distinct of a bad alias path: %v", err)
	}
}

func valuesText(vs []bson.RawValue) string {
	var out []string
	for _, v := range vs {
		out = append(out, relaxed(v))
	}
	return "[" + strings.Join(out, ", ") + "]"
}

// TestExplainAliasesBytes pins the EXPLAIN reply with and without an
// aliases entry in both protocols.
func TestExplainAliasesBytes(t *testing.T) {
	bulk := func(s string) string { return "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n" }
	p := &Plan{Source: "index", Index: "address.city_1", Bounds: []string{`address.city: ["c1", "c1"]`}, Stages: []string{"$match"}, EstimatedRows: 3}
	body := bulk("plan") + bulk("index") + bulk("index") + bulk("address.city_1") +
		bulk("bounds") + "*1\r\n" + bulk(`address.city: ["c1", "c1"]`) +
		bulk("stages") + "*1\r\n" + bulk("$match") + bulk("estimatedRows") + ":3\r\n"
	aliases := bulk("aliases") + "%2\r\n" + bulk("CITY") + bulk("address.city") + bulk("qty") + bulk("stock.qty")
	aliases2 := bulk("aliases") + "*4\r\n" + bulk("CITY") + bulk("address.city") + bulk("qty") + bulk("stock.qty")
	for _, tc := range []struct {
		aliases []catalog.Alias
		proto   int
		want    string
	}{
		{nil, 3, "%5\r\n" + body},
		{nil, 2, "*10\r\n" + body},
		{[]catalog.Alias{{Name: "CITY", Path: "address.city"}, {Name: "qty", Path: "stock.qty"}}, 3, "%6\r\n" + body + aliases},
		{[]catalog.Alias{{Name: "CITY", Path: "address.city"}, {Name: "qty", Path: "stock.qty"}}, 2, "*12\r\n" + body + aliases2},
	} {
		p.Aliases = tc.aliases
		if got := string(resp.Encode(p.Explain(), tc.proto)); got != tc.want {
			t.Errorf("RESP%d with %d aliases:\ngot  %q\nwant %q", tc.proto, len(tc.aliases), got, tc.want)
		}
	}
	// A real plan lists the aliases as added, in first-use order.
	e, c := aliasColl(t, "test.explain")
	unlock := e.st.Lock([]store.LockKey{catalog.CollLock(c.ID, true)})
	_, err := e.cat.AddAlias(c, "Region", "address.region")
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := e.q.PlanFind(c, Find{Filter: ej(t, `{"QTY": 1, "region": "x", "qty": 2}`), Sort: ej(t, `{"CITY": 1}`)}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	want := bulk("aliases") + "*6\r\n" + bulk("qty") + bulk("stock.qty") + bulk("Region") + bulk("address.region") + bulk("city") + bulk("address.city")
	if got := explainText(t, plan); !strings.HasSuffix(got, want) {
		t.Errorf("EXPLAIN = %q, want it to end with %q", got, want)
	}
}

// TestAliasCursorKeepsResolution opens cursors, drops the alias they
// resolved, then adds it again over another path: each cursor returns
// rows by the resolution it compiled to the end, while new queries use
// the aliases of their own time.
func TestAliasCursorKeepsResolution(t *testing.T) {
	e := newEnv(t)
	c := e.coll("test.alcur")
	var docs []bson.Raw
	for i := range 90 {
		docs = append(docs, ej(t, fmt.Sprintf(`{"_id": %d, "a": {"v": %d}, "b": {"v": %d}}`, i, i%3, i%5)))
	}
	e.insert(c, docs...)
	count := func(f string) int {
		_, rows := e.find(c, Find{Filter: ej(t, f)}, Options{})
		return len(rows)
	}
	for _, readd := range []bool{false, true} {
		addAlias(t, e.st, e.cat, c, "v", "a.v")
		find, first := openCursor(t, e, c, Find{Filter: ej(t, `{"v": 1}`)}, 4)
		p, err := e.q.PlanPipeline(c, pipe(t, `[{"$match": {"v": {"$gte": 1}}}, {"$project": {"x": "$v"}}]`), Options{})
		if err != nil {
			t.Fatal(err)
		}
		run, err := p.Start()
		if err != nil {
			t.Fatal(err)
		}
		aggFirst, done, err := run.Next(5, 0)
		if err != nil || done {
			t.Fatalf("first aggregate batch: done %v, %v", done, err)
		}
		agg, err := e.q.Cursors.Open(run, CursorOptions{NS: c.NS, Kind: "aggregate", Batch: 5})
		if err != nil {
			t.Fatal(err)
		}
		dropAlias(t, e.st, e.cat, c, "v")
		if n := count(`{"v": 1}`); n != 0 {
			t.Fatalf("after DROP a new find matched %d rows, want 0", n)
		}
		want := 18 // b.v == 1 after the second ADD
		if readd {
			addAlias(t, e.st, e.cat, c, "v", "b.v")
		} else {
			want = 0
		}
		if n := count(`{"v": 1}`); n != want {
			t.Fatalf("readd %v: a new find matched %d rows, want %d", readd, n, want)
		}
		rest, _ := readAll(t, e, find.ID)
		all := append(first, rest...)
		if len(all) != 30 {
			t.Errorf("readd %v: find cursor returned %d rows, want the 30 with a.v 1", readd, len(all))
		}
		for _, d := range all {
			if v := d.Lookup("a", "v").Int32(); v != 1 {
				t.Errorf("readd %v: find cursor returned %s", readd, ejsonOf(d))
			}
		}
		aggRest, _ := readAll(t, e, agg.ID)
		aggAll := append(aggFirst, aggRest...)
		if len(aggAll) != 60 {
			t.Errorf("readd %v: aggregate cursor returned %d rows, want 60", readd, len(aggAll))
		}
		for _, d := range aggAll {
			if id, x := d.Lookup("_id").Int32(), d.Lookup("x").Int32(); x != id%3 {
				t.Errorf("readd %v: aggregate cursor row %s, want x = a.v", readd, ejsonOf(d))
			}
		}
		if readd {
			_, rows, err := e.aggregate(c, `[{"$match": {"v": {"$gte": 1}}}, {"$project": {"x": "$v"}}]`, Options{})
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range rows {
				if id, x := d.Lookup("_id").Int32(), d.Lookup("x").Int32(); x != id%5 {
					t.Errorf("new aggregate row %s, want x = b.v", ejsonOf(d))
				}
			}
			dropAlias(t, e.st, e.cat, c, "v")
		}
	}
}

// TestNoAliasesLeavesArguments checks the path a collection without
// aliases takes: no resolver and no aliases entry.
func TestNoAliasesLeavesArguments(t *testing.T) {
	e := newEnv(t)
	c := e.coll("test.none")
	if r := resolverOf(c); r != nil {
		t.Fatalf("resolverOf a collection without aliases = %v", r)
	}
	if r := resolverOf(nil); r != nil {
		t.Fatalf("resolverOf(nil) = %v", r)
	}
	e.insert(c, ej(t, `{"_id": 1, "city": "x"}`))
	p, rows := e.find(c, Find{Filter: ej(t, `{"city": "x"}`), Project: ej(t, `{"city": 1}`)}, Options{})
	if p.Aliases != nil || strings.Contains(explainText(t, p), "aliases") || len(rows) != 1 {
		t.Errorf("find: aliases %v, %d rows, EXPLAIN %q", p.Aliases, len(rows), explainText(t, p))
	}
	p, rows, err := e.aggregate(c, `[{"$match": {"city": "x"}}, {"$project": {"c": "$city"}}]`, Options{})
	if err != nil || p.Aliases != nil || len(rows) != 1 || rows[0].Lookup("c").StringValue() != "x" {
		t.Errorf("aggregate: %v, aliases %v, rows %v", err, p.Aliases, ejsonList(rows))
	}
	// A missing collection plans an empty result with or without aliases.
	if p, err := e.q.PlanFind(nil, Find{Filter: ej(t, `{"city": 1}`)}, Options{}); err != nil || p.Aliases != nil {
		t.Errorf("PlanFind(nil): %v, aliases %v", err, p.Aliases)
	}
	if n, err := e.q.Count(nil, ej(t, `{"city": 1}`), Options{}); err != nil || n != 0 {
		t.Errorf("Count(nil) = %d, %v", n, err)
	}
}

// TestAliasMalformedArgumentsAsWritten checks that resolution adds no
// error: arguments that do not parse reach the compilers unchanged and
// get the refusals a collection without aliases gives.
func TestAliasMalformedArgumentsAsWritten(t *testing.T) {
	e, c := aliasColl(t, "test.bad")
	plain := e.coll("test.badplain")
	bad := bson.Raw{9, 0, 0, 0, 0x10, 'a', 0, 0, 0}
	for _, f := range []Find{{Filter: bad}, {Sort: bad}, {Project: bad}, {Filter: ej(t, `{"city": 1}`), HintKey: bad}} {
		_, errA := e.q.PlanFind(c, f, Options{})
		_, errP := e.q.PlanFind(plain, f, Options{})
		if fmt.Sprint(errA) != fmt.Sprint(errP) {
			t.Errorf("PlanFind(%+v): %v, without aliases %v", f, errA, errP)
		}
	}
	for _, p := range []bson.Raw{bad, pipe(t, `[{"$match": 1}]`), pipe(t, `[{"$unwind": "city"}]`), pipe(t, `[{"$group": {"n": {"$sum": "$qty"}}}]`)} {
		_, errA := e.q.PlanPipeline(c, p, Options{})
		_, errP := e.q.PlanPipeline(plain, p, Options{})
		if errA == nil || fmt.Sprint(errA) != fmt.Sprint(errP) {
			t.Errorf("PlanPipeline(%x): %v, without aliases %v", p, errA, errP)
		}
	}
}

// BenchmarkResolve times the rewrites per command: a find with three
// aliases and a four-stage pipeline with five, against the same arguments
// written with stored paths, which resolve nothing.
func BenchmarkResolve(b *testing.B) {
	_, c := aliasColl(b, "test.bench")
	a := c.Aliases()
	pa := pipe(b, `[{"$match": {"city": "x", "qty": {"$gt": 1}}}, {"$addFields": {"t": {"$multiply": ["$qty", "$price"]}}}, {"$group": {"_id": "$city", "s": {"$sum": "$t"}, "m": {"$max": "$at"}}}, {"$sort": {"s": -1}}]`)
	ps := pipe(b, `[{"$match": {"address.city": "x", "stock.qty": {"$gt": 1}}}, {"$addFields": {"t": {"$multiply": ["$stock.qty", "$stock.price"]}}}, {"$group": {"_id": "$address.city", "s": {"$sum": "$t"}, "m": {"$max": "$ts.at"}}}, {"$sort": {"s": -1}}]`)
	fa := Find{Filter: ej(b, `{"city": "x", "qty": {"$gt": 1}}`), Sort: ej(b, `{"price": -1}`), Project: ej(b, `{"_id": 0, "city": 1}`)}
	fs := Find{Filter: ej(b, `{"address.city": "x", "stock.qty": {"$gt": 1}}`), Sort: ej(b, `{"stock.price": -1}`), Project: ej(b, `{"_id": 0, "address.city": 1}`)}
	for _, bc := range []struct {
		name string
		run  func()
	}{
		{"pipeline/aliases", func() { resolvePipeline(pa, a.Resolver()) }},
		{"pipeline/stored", func() { resolvePipeline(ps, a.Resolver()) }},
		{"find/aliases", func() { f := fa; resolveFind(&f, a.Resolver()) }},
		{"find/stored", func() { f := fs; resolveFind(&f, a.Resolver()) }},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bc.run()
			}
		})
	}
}
