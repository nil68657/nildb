package nlq

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/analytics"
	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/cmddoc"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/docstore"
	"github.com/nil68657/nildb/internal/query"
	"github.com/nil68657/nildb/internal/testutil"
	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func ejson(t *testing.T, s string) bson.Raw {
	t.Helper()
	d, err := doc.ParseEJSON([]byte(s))
	if err != nil {
		t.Fatalf("ParseEJSON(%s): %v", s, err)
	}
	return d
}

func orderDocs(t *testing.T) []bson.Raw {
	return []bson.Raw{
		ejson(t, `{"_id": 1, "status": "paid", "total": 12.5, "created": {"$date": "2026-01-02T03:04:05Z"}, "ship": {"city": "Austin"}, "tags": ["a", "b"], "items": [{"sku": "S-1", "qty": 2}, {"sku": "S-2", "qty": 1}]}`),
		ejson(t, `{"_id": 2, "status": "new", "total": 40, "created": {"$date": "2026-02-01T00:00:00Z"}, "ship": {"city": "Boston"}, "tags": [], "items": [{"sku": "S-1", "qty": 5}]}`),
	}
}

func TestInferDDL(t *testing.T) {
	s := Infer("shop", []Collection{{NS: "shop.orders", Count: 2, Indexed: []string{"status"}, Docs: orderDocs(t)}})
	want := `CREATE TABLE orders (
    _id INTEGER, -- range: 1 to 2; example: [1, 2]
    created TEXT, -- ISO-8601 UTC timestamp; range: '2026-01-02T03:04:05Z' to '2026-02-01T00:00:00Z'; example: ['2026-01-02T03:04:05Z', '2026-02-01T00:00:00Z']
    ship_city TEXT, -- values: ['Austin', 'Boston']
    status TEXT, -- values: ['new', 'paid']; indexed
    tags TEXT, -- JSON array of string values
    total REAL, -- range: 12.5 to 40; example: [12.5, 40]
    PRIMARY KEY (_id)
);

CREATE TABLE orders_items (
    orders_id INTEGER, -- links to orders._id
    qty INTEGER, -- range: 1 to 5; example: [2, 1, 5]
    sku TEXT, -- values: ['S-1', 'S-2']
    FOREIGN KEY (orders_id) REFERENCES orders(_id)
);
`
	if got := s.DDL(); got != want {
		t.Fatalf("DDL:\n%s\nwant:\n%s", got, want)
	}
	if again := Infer("shop", []Collection{{NS: "shop.orders", Count: 2, Indexed: []string{"status"}, Docs: orderDocs(t)}}); again.DDL() != want {
		t.Fatal("DDL is not stable across calls")
	}
	items := s.Table("orders_items")
	if items == nil || items.ArrayPath != "items" || items.Parent != s.Table("orders") || items.Sampled != 3 {
		t.Fatalf("child table: %+v", items)
	}
	for name, path := range map[string]string{"ship_city": "ship.city", "status": "status"} {
		var found bool
		for _, c := range s.Table("orders").Columns {
			if c.Name == name {
				found = c.Path == path
			}
		}
		if !found {
			t.Errorf("column %s does not map to path %s", name, path)
		}
	}
}

func TestRows(t *testing.T) {
	docs := orderDocs(t)
	s := Infer("shop", []Collection{{NS: "shop.orders", Docs: docs}})
	orders, items := s.Table("orders"), s.Table("orders_items")
	for _, tc := range []struct {
		t    *Table
		d    bson.Raw
		want []string
	}{
		{orders, docs[0], []string{`1,'2026-01-02T03:04:05Z','Austin','paid','["a","b"]',12.5`}},
		{orders, docs[1], []string{`2,'2026-02-01T00:00:00Z','Boston','new','[]',40`}},
		{items, docs[0], []string{`1,2,'S-1'`, `1,1,'S-2'`}},
		{items, ejson(t, `{"_id": 3, "items": "none"}`), nil},
		{orders, ejson(t, `{"_id": 4, "ship": {"city": "O'Hare"}}`), []string{`4,NULL,'O''Hare',NULL,NULL,NULL`}},
	} {
		var got []string
		for _, r := range tc.t.Rows(tc.d) {
			got = append(got, strings.Join(r, ","))
		}
		if strings.Join(got, "\n") != strings.Join(tc.want, "\n") {
			t.Errorf("%s rows of %s:\n%v\nwant\n%v", tc.t.Name, tc.d, got, tc.want)
		}
	}
}

// columnPaths lists t's columns as name=path in column order.
func columnPaths(t *Table) string {
	var out []string
	for _, c := range t.Columns {
		out = append(out, c.Name+"="+c.Path)
	}
	return strings.Join(out, " ")
}

// tableSources lists s's tables in DDL order as name=ns, with /arrayPath
// added for a child table.
func tableSources(s *Schema) string {
	var out []string
	for _, tb := range s.Tables {
		src := tb.NS
		if tb.Parent != nil {
			src += "/" + tb.ArrayPath
		}
		out = append(out, tb.Name+"="+src)
	}
	return strings.Join(out, " ")
}

// checkFolded fails unless no two names of s fold to one ASCII lowercase
// spelling and FindTable and FindColumn find every table and column under
// an upper-cased name.
func checkFolded(t *testing.T, s *Schema) {
	t.Helper()
	tables := map[string]bool{}
	for _, tb := range s.Tables {
		if f := strings.ToLower(tb.Name); tables[f] {
			t.Errorf("table names fold to %s twice", f)
		} else {
			tables[f] = true
		}
		if got := s.FindTable(strings.ToUpper(tb.Name)); got != tb {
			t.Errorf("FindTable(%q) = %v, want table %s", strings.ToUpper(tb.Name), got, tb.Name)
		}
		cols := map[string]bool{}
		for _, c := range tb.Columns {
			if f := strings.ToLower(c.Name); cols[f] {
				t.Errorf("table %s: column names fold to %s twice", tb.Name, f)
			} else {
				cols[f] = true
			}
			if got := tb.FindColumn(strings.ToUpper(c.Name)); got != c {
				t.Errorf("table %s: FindColumn(%q) = %v, want column %s", tb.Name, strings.ToUpper(c.Name), got, c.Name)
			}
		}
	}
}

func TestCaseUniqueColumns(t *testing.T) {
	for _, tc := range []struct{ doc, want string }{
		{`{"_id": 1, "Name": "a", "name": "b"}`, "_id=_id Name=Name name_2=name"},
		{`{"_id": 1, "a": {"b": 1}, "a_B": 2}`, "_id=_id a_b=a.b a_B_2=a_B"},
		// A field already called name_2 keeps that name, so name takes name_3.
		{`{"_id": 1, "Name": "a", "name": "b", "name_2": "c"}`, "_id=_id Name=Name name_3=name name_2=name_2"},
		{`{"_id": 1, "NAME_2": "c", "Name": "a", "name": "b"}`, "_id=_id NAME_2=NAME_2 Name=Name name_3=name"},
		// _id sorts first, so a field that folds to it is the one renamed.
		{`{"_ID": 0, "_id": 1}`, "_id=_id _ID_2=_ID"},
		// ident maps both paths to a_b.
		{`{"a b": 1, "a-b": 2}`, "a_b=a b a_b_2=a-b"},
	} {
		s := Infer("shop", []Collection{{NS: "shop.t", Docs: []bson.Raw{ejson(t, tc.doc)}}})
		if got := columnPaths(s.Tables[0]); got != tc.want {
			t.Errorf("columns of %s = %s, want %s", tc.doc, got, tc.want)
		}
		checkFolded(t, s)
	}
}

func TestCaseUniqueTables(t *testing.T) {
	one := func(s string) []bson.Raw { return []bson.Raw{ejson(t, s)} }
	withItems := one(`{"_id": 1, "items": [{"sku": "S-1"}]}`)
	for _, tc := range []struct {
		name  string
		colls []Collection
		want  string
	}{
		{"namespaces that differ in case",
			[]Collection{{NS: "shop.orders", Docs: one(`{"_id": 1}`)}, {NS: "shop.Orders", Docs: one(`{"_id": 2}`)}},
			"Orders=shop.Orders orders_2=shop.orders"},
		{"child table named like a collection",
			[]Collection{{NS: "shop.orders", Docs: withItems}, {NS: "shop.orders_items", Docs: one(`{"_id": 2}`)}},
			"orders=shop.orders orders_items_2=shop.orders/items orders_items=shop.orders_items"},
		{"child table named like a collection under folding",
			[]Collection{{NS: "shop.orders", Docs: withItems}, {NS: "shop.Orders_Items", Docs: one(`{"_id": 2}`)}},
			"Orders_Items=shop.Orders_Items orders=shop.orders orders_items_2=shop.orders/items"},
		{"child tables of renamed parents",
			[]Collection{{NS: "shop.orders", Docs: withItems}, {NS: "shop.Orders", Docs: withItems}},
			"Orders=shop.Orders Orders_items=shop.Orders/items orders_2=shop.orders orders_2_items=shop.orders/items"},
		{"namespace of another database",
			[]Collection{{NS: "shop.other_x", Docs: one(`{"_id": 1}`)}, {NS: "other.x", Docs: one(`{"_id": 2}`)}},
			"other_x=other.x other_x_2=shop.other_x"},
	} {
		s := Infer("shop", tc.colls)
		if got := tableSources(s); got != tc.want {
			t.Errorf("%s: tables = %s, want %s", tc.name, got, tc.want)
		}
		checkFolded(t, s)
		ddl := s.DDL()
		for _, tb := range s.Tables {
			if tb.Parent == nil {
				continue
			}
			if pk := tb.Columns[0]; !pk.ParentKey || pk.Name != tb.Parent.Name+"_id" {
				t.Errorf("%s: first column of %s is %s, want parent key %s_id", tc.name, tb.Name, pk.Name, tb.Parent.Name)
			}
			if fk := fmt.Sprintf("FOREIGN KEY (%s_id) REFERENCES %s(_id)", tb.Parent.Name, tb.Parent.Name); !strings.Contains(ddl, fk) {
				t.Errorf("%s: DDL lacks %q:\n%s", tc.name, fk, ddl)
			}
		}
	}
}

func TestFindTableAndColumn(t *testing.T) {
	s := Infer("shop", []Collection{
		{NS: "shop.Orders", Docs: []bson.Raw{ejson(t, `{"_id": 1, "Name": "a", "name": "b", "kind": "c"}`)}},
		{NS: "shop.orders", Docs: []bson.Raw{ejson(t, `{"_id": 2}`)}},
	})
	orders := s.FindTable("ORDERS")
	if orders == nil || orders.NS != "shop.Orders" {
		t.Fatalf("FindTable(ORDERS) = %+v, want the table of shop.Orders", orders)
	}
	if tb := s.FindTable("Orders_2"); tb == nil || tb.NS != "shop.orders" {
		t.Errorf("FindTable(Orders_2) = %+v, want the table of shop.orders", tb)
	}
	if c := orders.FindColumn("NAME"); c == nil || c.Name != "Name" || c.Path != "Name" {
		t.Errorf("FindColumn(NAME) = %+v, want column Name", c)
	}
	if c := orders.FindColumn("NAME_2"); c == nil || c.Name != "name_2" || c.Path != "name" {
		t.Errorf("FindColumn(NAME_2) = %+v, want column name_2 of path name", c)
	}
	// U+212A KELVIN SIGN folds to k under Unicode rules but not under
	// SQLite's ASCII rule.
	if c := orders.FindColumn("\u212Aind"); c != nil {
		t.Errorf("FindColumn(Kelvin sign + ind) = %s, want nil", c.Name)
	}
	if s.FindTable("missing") != nil || orders.FindColumn("missing") != nil {
		t.Error("lookup of a missing name returned a match")
	}
}

// collidingColls holds every kind of name collision Infer resolves:
// columns Name and name, paths a.b and a_B, an element field named like
// the parent-key column, namespaces Orders and orders, and a child table
// named like a collection under folding.
func collidingColls(t *testing.T) []Collection {
	return []Collection{
		{NS: "shop.Orders", Docs: []bson.Raw{ejson(t, `{"_id": 1, "Name": "Ann", "name": "ann", "a": {"b": 1}, "a_B": 2, "items": [{"sku": "S-1", "Orders_id": 9}]}`)}},
		{NS: "shop.orders", Docs: []bson.Raw{ejson(t, `{"_id": 2, "total": 5}`)}},
		{NS: "shop.orders_items", Docs: []bson.Raw{ejson(t, `{"_id": 3, "note": "x"}`)}},
	}
}

const collidingDDL = `CREATE TABLE Orders (
    _id INTEGER, -- example: [1]
    Name TEXT, -- values: ['Ann']
    a_b INTEGER, -- example: [1]
    a_B_2 INTEGER, -- example: [2]
    name_2 TEXT, -- values: ['ann']
    PRIMARY KEY (_id)
);

CREATE TABLE Orders_items_2 (
    Orders_id INTEGER, -- links to Orders._id
    Orders_id_2 INTEGER, -- example: [9]
    sku TEXT, -- values: ['S-1']
    FOREIGN KEY (Orders_id) REFERENCES Orders(_id)
);

CREATE TABLE orders_2 (
    _id INTEGER, -- example: [2]
    total INTEGER, -- example: [5]
    PRIMARY KEY (_id)
);

CREATE TABLE orders_items (
    _id INTEGER, -- example: [3]
    note TEXT, -- values: ['x']
    PRIMARY KEY (_id)
);
`

func TestCaseUniqueDDL(t *testing.T) {
	colls := collidingColls(t)
	if got := Infer("shop", colls).DDL(); got != collidingDDL {
		t.Fatalf("DDL:\n%s\nwant:\n%s", got, collidingDDL)
	}
	// Infer sorts by namespace, so the order of its input does not matter.
	reversed := []Collection{colls[2], colls[1], colls[0]}
	if got := Infer("shop", reversed).DDL(); got != collidingDDL {
		t.Fatalf("DDL of a second Infer call differs:\n%s", got)
	}
}

// runSQLite feeds script to the sqlite3 on PATH over an in-memory
// database, skipping the test when there is none.
func runSQLite(t *testing.T, script string) (string, error) {
	t.Helper()
	bin, err := exec.LookPath("sqlite3")
	if err != nil {
		t.Skip("no sqlite3 on PATH")
	}
	cmd := exec.Command(bin, "-bail", ":memory:")
	cmd.Stdin = strings.NewReader(script)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestCaseUniqueDDLLoadsInSQLite(t *testing.T) {
	// The controls show this sqlite3 refuses names that differ only in
	// case, so the load below would fail on DDL without the renames.
	for _, ctl := range []struct{ script, want string }{
		{"CREATE TABLE t (Name TEXT, name TEXT);\n", "duplicate column name: name"},
		{"CREATE TABLE Orders (a);\nCREATE TABLE orders (b);\n", "table orders already exists"},
	} {
		if out, err := runSQLite(t, ctl.script); err == nil || !strings.Contains(out, ctl.want) {
			t.Fatalf("control %q: err %v, output %q; want %q", ctl.script, err, out, ctl.want)
		}
	}
	colls := collidingColls(t)
	s := Infer("shop", colls)
	var b strings.Builder
	b.WriteString(s.DDL())
	for _, tb := range s.Tables {
		for _, c := range colls {
			if c.NS != tb.NS {
				continue
			}
			for _, d := range c.Docs {
				for _, r := range tb.Rows(d) {
					fmt.Fprintf(&b, "INSERT INTO %s VALUES (%s);\n", tb.Name, strings.Join(r, ", "))
				}
			}
		}
	}
	// SQLite resolves ORDERS to the table Orders, as FindTable does.
	b.WriteString("SELECT Name, name_2, a_b, a_B_2 FROM ORDERS;\n")
	b.WriteString("SELECT orders_id, orders_id_2, sku FROM orders_items_2;\n")
	b.WriteString("SELECT _id, total FROM orders_2;\n")
	b.WriteString("SELECT _id, note FROM orders_items;\n")
	out, err := runSQLite(t, b.String())
	if err != nil {
		t.Fatalf("sqlite3: %v\n%s\nscript:\n%s", err, out, b.String())
	}
	if want := "Ann|ann|1|2\n1|9|S-1\n2|5\n3|x\n"; out != want {
		t.Fatalf("sqlite3 output %q, want %q", out, want)
	}
}

func TestCell(t *testing.T) {
	d := ejson(t, `{
		"arr": ["a", "O'Hare", 1, 2.5, {"$numberLong": "9007199254740993"}, true,
			{"$date": "2026-01-02T03:04:05.678Z"}, {"$oid": "65f0c1d2e3a4b5c6d7e8f901"}, null, {"x": 1}, [1]],
		"empty": [],
		"date": {"$date": "2026-01-02T03:04:05.678Z"},
		"oid": {"$oid": "65f0c1d2e3a4b5c6d7e8f901"},
		"doc": {"a": 1},
		"str": "O'Hare",
		"int": 7,
		"long": {"$numberLong": "-9007199254740993"},
		"whole": 40.0,
		"frac": 12.5,
		"nan": {"$numberDouble": "NaN"},
		"dec": {"$numberDecimal": "1.10"},
		"yes": true,
		"null": null,
		"bin": {"$binary": {"base64": "AQI=", "subType": "00"}}
	}`)
	for _, tc := range []struct{ field, want string }{
		// Array numbers pass through float64, so 2^53+1 loses its last digit.
		{"arr", `'["a","O''Hare",1,2.5,9007199254740992,true,"2026-01-02T03:04:05Z","65f0c1d2e3a4b5c6d7e8f901",null,null,null]'`},
		{"empty", `'[]'`},
		// DateText drops the milliseconds.
		{"date", `'2026-01-02T03:04:05Z'`},
		{"oid", `'65f0c1d2e3a4b5c6d7e8f901'`},
		{"doc", `NULL`},
		{"str", `'O''Hare'`},
		{"int", `7`},
		{"long", `-9007199254740993`},
		{"whole", `40`},
		{"frac", `12.5`},
		{"nan", `NULL`},
		{"dec", `1.10`},
		{"yes", `1`},
		{"null", `NULL`},
		{"bin", `NULL`},
		{"missing", `NULL`},
	} {
		if got := Cell(d.Lookup(tc.field)); got != tc.want {
			t.Errorf("Cell(%s) = %s, want %s", tc.field, got, tc.want)
		}
	}
}

func TestExtractSQL(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"The question asks for a count.\n```sql\nSELECT COUNT(*) FROM orders;\n```", "SELECT COUNT(*) FROM orders"},
		{"```sql\nSELECT 1\n```\nOn reflection:\n```sql\nSELECT 2;\nSELECT 3;\n```", "SELECT 2"},
		{NoThinkPrefill + "SELECT name FROM t WHERE x = 'a;b'\n```", "SELECT name FROM t WHERE x = 'a;b'"},
		{"```sql\n-- count rows\nSELECT 1", "SELECT 1"},
		{"```\nSELECT a\nFROM t\n```", "SELECT a\nFROM t"},
		{"no code here", ""},
		{"```sql\n```", ""},
		// Bare statements, as XiYanSQL writes them, with no fence at all.
		{"SELECT count(*) FROM customers", "SELECT count(*) FROM customers"},
		{"  with t AS (SELECT 1) SELECT * FROM t; -- done", "with t AS (SELECT 1) SELECT * FROM t"},
		{"Selecting is not possible here.", ""},
		{"DELETE FROM customers", ""},
	} {
		got, ok := ExtractSQL(tc.in)
		if got != tc.want || ok != (tc.want != "") {
			t.Errorf("ExtractSQL(%q) = %q, %v; want %q", tc.in, got, ok, tc.want)
		}
	}
}

func TestPrompt(t *testing.T) {
	p := Prompt(OmniSQLPrompt, "CREATE TABLE t (\n    a INTEGER\n);\n", "How many rows?")
	for _, want := range []string{
		"Database Schema:\nCREATE TABLE t (\n    a INTEGER\n);\nThis schema describes",
		"Question:\nHow many rows?\n\nInstructions:",
		"Take a deep breath and think step by step to find the correct SQL query.",
	} {
		if !strings.Contains(p, want) {
			t.Errorf("prompt lacks %q:\n%s", want, p)
		}
	}
	if strings.ContainsAny(p, "{}") {
		t.Errorf("prompt kept a placeholder:\n%s", p)
	}
	if c := ChatML("", "hi", ""); c != "<|im_start|>user\nhi<|im_end|>\n<|im_start|>assistant\n" {
		t.Errorf("ChatML without a system turn = %q", c)
	}
	if c := ChatML(DefaultSystem, "hi", NoThinkPrefill); !strings.HasSuffix(c, "<|im_end|>\n<|im_start|>assistant\n```sql\n") || !strings.HasPrefix(c, "<|im_start|>system\n") {
		t.Errorf("ChatML = %q", c)
	}
}

func TestClientComplete(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		if r.URL.Path != "/completion" || json.NewDecoder(r.Body).Decode(&req) != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		if req["prompt"] != "P" || req["temperature"] != 0.0 || req["cache_prompt"] != true || req["n_predict"] != 64.0 {
			http.Error(w, fmt.Sprintf("unexpected request %v", req), http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, `{"content": "x\n`+"```sql\\nSELECT 1\\n```"+`", "tokens_predicted": 9, "tokens_cached": 100,
			"timings": {"prompt_n": 12, "prompt_ms": 30.5, "predicted_n": 9, "predicted_ms": 200}}`)
	}))
	defer srv.Close()
	c := &Client{URL: srv.URL + "/", MaxTokens: 64}
	got, err := c.Complete(context.Background(), "P")
	if err != nil {
		t.Fatal(err)
	}
	if sql, _ := ExtractSQL(got.Text); sql != "SELECT 1" || got.PromptTokens != 12 || got.CachedTokens != 100 ||
		got.OutputTokens != 9 || got.PromptMS != 30.5 || got.DecodeMS != 200 || got.WallMS <= 0 {
		t.Fatalf("Complete = %+v", got)
	}
	if _, err := (&Client{URL: srv.URL}).Complete(context.Background(), "other"); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("bad request error = %v", err)
	}
}

func TestCountTokens(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		if r.URL.Path != "/tokenize" || json.NewDecoder(r.Body).Decode(&req) != nil || req["add_special"] != false {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		switch req["content"] {
		case "three word text":
			fmt.Fprint(w, `{"tokens": [101, 202, 303]}`)
		default:
			fmt.Fprint(w, `{"error": "no tokens field"}`)
		}
	}))
	defer srv.Close()
	c := &Client{URL: srv.URL}
	ctx := context.Background()
	if n, err := c.CountTokens(ctx, "three word text"); err != nil || n != 3 {
		t.Fatalf("CountTokens = %d, %v; want 3", n, err)
	}
	if n, err := c.CountTokens(ctx, ""); err != nil || n != 0 {
		t.Fatalf("empty text: %d, %v; want 0 without a request", n, err)
	}
	if _, err := c.CountTokens(ctx, "other"); err == nil {
		t.Fatal("a reply without tokens did not fail")
	}
}

func TestFenceStop(t *testing.T) {
	// llama-server drops the stop string from the reply, so each case is
	// the text up to, not including, the stop string.
	think := FenceStop("")
	opening := "Steps first.\n\n```sql\nSELECT 1"
	for _, s := range think {
		if strings.Contains(opening+"\n", s) {
			t.Fatalf("think stop %q matches the opening fence in %q", s, opening)
		}
	}
	if sql, ok := ExtractSQL(opening); !ok || sql != "SELECT 1" {
		t.Errorf("think reply cut at the closing fence: %q, %v", sql, ok)
	}
	if got := FenceStop(NoThinkPrefill); len(got) != 1 || got[0] != "\n```" {
		t.Errorf("nothink stop = %q", got)
	}
	if sql, ok := ExtractSQL(NoThinkPrefill + "SELECT COUNT(*)\nFROM t;"); !ok || sql != "SELECT COUNT(*)\nFROM t" {
		t.Errorf("nothink reply cut at the closing fence: %q, %v", sql, ok)
	}

	var stops []any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		json.NewDecoder(r.Body).Decode(&req)
		stops, _ = req["stop"].([]any)
		fmt.Fprint(w, `{"content": "SELECT 1", "timings": {"predicted_n": 3, "predicted_ms": 10}}`)
	}))
	defer srv.Close()
	if _, err := (&Client{URL: srv.URL, Stop: think}).Complete(context.Background(), "P"); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(stops) != fmt.Sprint([]any{"<|im_end|>", "<|endoftext|>", "\n```\n"}) {
		t.Errorf("stop strings sent = %q", stops)
	}
}

func TestSampleNilDB(t *testing.T) {
	if testing.Short() {
		t.Skip("opens a storage engine")
	}
	var q *query.Engine
	env := testutil.Spawn(t, nil, func(r *command.Registry, e *testutil.Env) error {
		cat, err := catalog.Open(e.Store)
		if err != nil {
			return err
		}
		q = query.New(e.Store, e.Cfg)
		cmddoc.Register(r, cat, docstore.New(e.Store, cat), q)
		analytics.Register(r, e.Server, e.Cfg, cat, q)
		return nil
	})
	t.Cleanup(q.Close)
	rdb := goredis.NewClient(&goredis.Options{Addr: env.Addr, Protocol: 2})
	t.Cleanup(func() { rdb.Close() })
	do := func(ctx context.Context, args ...any) (any, error) { return rdb.Do(ctx, args...).Result() }
	ctx := context.Background()

	insert := []any{"DOC.INSERT", "shop.orders"}
	for i := 1; i <= 30; i++ {
		city := []string{"Austin", "Boston", "Chicago"}[i%3]
		insert = append(insert, fmt.Sprintf(`{"_id": %d, "city": %q, "total": %d.5, "items": [{"sku": "S-%d", "qty": %d}]}`, i, city, i, i%4, i%5+1))
	}
	for _, cmd := range [][]any{insert, {"DOC.CREATEINDEX", "shop.orders", `{"city": 1}`}, {"DOC.INSERT", "other.x", `{"_id": 1}`}} {
		if _, err := do(ctx, cmd...); err != nil {
			t.Fatalf("%v: %v", cmd[0], err)
		}
	}

	s, err := Sample(ctx, do, "shop", SampleOptions{PerEnd: 10, Distinct: true})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tb := range s.Tables {
		names = append(names, tb.Name)
	}
	if strings.Join(names, ",") != "orders,orders_items" {
		t.Fatalf("tables = %v", names)
	}
	orders := s.Table("orders")
	if orders.Count != 30 || orders.Sampled != 20 {
		t.Fatalf("orders: count %d, sampled %d; want 30 and 20", orders.Count, orders.Sampled)
	}
	ddl := s.DDL()
	for _, want := range []string{
		"city TEXT, -- values: ['Austin', 'Boston', 'Chicago']; indexed",
		"total REAL, -- range: 1.5 to 30.5",
		"FOREIGN KEY (orders_id) REFERENCES orders(_id)",
	} {
		if !strings.Contains(ddl, want) {
			t.Errorf("DDL lacks %q:\n%s", want, ddl)
		}
	}
}
