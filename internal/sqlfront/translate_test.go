package sqlfront

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/nlq"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func mustRaw(t testing.TB, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func isoDate(s string) bson.DateTime {
	tm, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return bson.NewDateTimeFromTime(tm)
}

// shopSchema is the schema nlq.Infer gives for cmd/nlq-eval's dataset:
// customers with a nested address and a signup date, orders with a
// created date and an items array of documents.
func shopSchema(t testing.TB) *nlq.Schema {
	t.Helper()
	customers := []bson.Raw{
		mustRaw(t, bson.D{{Key: "_id", Value: int32(1)}, {Key: "name", Value: "Ava Adams"},
			{Key: "address", Value: bson.D{{Key: "city", Value: "Austin"}, {Key: "country", Value: "USA"}}},
			{Key: "tier", Value: "free"}, {Key: "signup", Value: isoDate("2023-04-05T06:07:08Z")}}),
		mustRaw(t, bson.D{{Key: "_id", Value: int32(2)}, {Key: "name", Value: "Ben Brown"},
			{Key: "address", Value: bson.D{{Key: "city", Value: "Berlin"}, {Key: "country", Value: "Germany"}}},
			{Key: "tier", Value: "pro"}, {Key: "signup", Value: isoDate("2025-11-30T23:59:59Z")}}),
	}
	item := func(sku string, qty int32, price float64) bson.D {
		return bson.D{{Key: "sku", Value: sku}, {Key: "qty", Value: qty}, {Key: "price", Value: price}}
	}
	orders := []bson.Raw{
		mustRaw(t, bson.D{{Key: "_id", Value: int32(1)}, {Key: "customer_id", Value: int32(1)}, {Key: "status", Value: "paid"},
			{Key: "created", Value: isoDate("2026-03-01T10:00:00Z")}, {Key: "city", Value: "Austin"}, {Key: "total", Value: 42.5},
			{Key: "qty", Value: int32(3)}, {Key: "items", Value: bson.A{item("SKU-001", 2, 5), item("SKU-007", 1, 50)}}}),
		mustRaw(t, bson.D{{Key: "_id", Value: int32(2)}, {Key: "customer_id", Value: int32(2)}, {Key: "status", Value: "shipped"},
			{Key: "created", Value: isoDate("2025-12-31T23:00:00Z")}, {Key: "city", Value: "Berlin"}, {Key: "total", Value: 12.25},
			{Key: "qty", Value: int32(1)}, {Key: "items", Value: bson.A{item("SKU-012", 3, 87.5)}}}),
	}
	return nlq.Infer("shop", []nlq.Collection{
		{NS: "shop.customers", Count: 2, Docs: customers},
		{NS: "shop.orders", Count: 2, Docs: orders},
	})
}

// kindsSchema has one column of each kind literal conversion depends on:
// bool, ObjectId, a scalar array, and int and double fields.
func kindsSchema(t testing.TB) *nlq.Schema {
	t.Helper()
	a, _ := bson.ObjectIDFromHex("65a1b2c3d4e5f60718293a4b")
	b, _ := bson.ObjectIDFromHex("65a1b2c3d4e5f60718293a4c")
	return nlq.Infer("kinds", []nlq.Collection{{NS: "kinds.k", Docs: raws(t,
		bson.D{{Key: "_id", Value: a}, {Key: "flag", Value: true}, {Key: "tags", Value: bson.A{"a", "b"}},
			{Key: "n", Value: int32(4)}, {Key: "f", Value: 2.5}, {Key: "s", Value: "x"}},
		bson.D{{Key: "_id", Value: b}, {Key: "flag", Value: false}, {Key: "tags", Value: bson.A{}},
			{Key: "n", Value: int32(5)}, {Key: "f", Value: 1.5}, {Key: "s", Value: "y"}},
	)}})
}

var goldenNow = time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)

// goldenView is the JSON form of a Translation in testdata/translate.
type goldenView struct {
	Kind       string          `json:"kind,omitempty"`
	NS         string          `json:"ns,omitempty"`
	Filter     json.RawMessage `json:"filter,omitempty"`
	Projection json.RawMessage `json:"projection,omitempty"`
	Sort       json.RawMessage `json:"sort,omitempty"`
	Skip       int64           `json:"skip,omitempty"`
	Limit      int64           `json:"limit,omitempty"`
	Pipeline   json.RawMessage `json:"pipeline,omitempty"`
	Columns    []string        `json:"columns,omitempty"`
	Fields     []string        `json:"fields,omitempty"`
	EmptyRow   []any           `json:"emptyRow,omitempty"`
	Warnings   []string        `json:"warnings,omitempty"`
	Error      string          `json:"error,omitempty"`
}

type goldenCase struct {
	SQL  string      `json:"sql"`
	Want *goldenView `json:"want,omitempty"`
}

type goldenFile struct {
	About        string       `json:"about"`
	Schema       string       `json:"schema"`
	DefaultLimit int64        `json:"defaultLimit,omitempty"`
	Cases        []goldenCase `json:"cases"`
}

func viewOf(tr *Translation, err error) *goldenView {
	if err != nil {
		return &goldenView{Error: err.Error()}
	}
	v := &goldenView{NS: tr.NS, Columns: tr.Columns, Fields: tr.Fields, EmptyRow: tr.EmptyRow, Skip: tr.Skip, Limit: tr.Limit}
	v.Kind = map[Kind]string{KindFind: "find", KindCount: "count", KindAggregate: "aggregate"}[tr.Kind]
	raw := func(d bson.Raw) json.RawMessage {
		if d == nil {
			return nil
		}
		return json.RawMessage(docJSON(d))
	}
	v.Filter, v.Projection, v.Sort = raw(tr.Filter), raw(tr.Projection), raw(tr.Sort)
	if tr.Pipeline != nil {
		v.Pipeline = json.RawMessage(arrayJSON(tr.Pipeline))
	}
	for _, w := range tr.Warnings {
		v.Warnings = append(v.Warnings, w.Code)
	}
	return v
}

func schemaNamed(t *testing.T, name string) *nlq.Schema {
	switch name {
	case "shop":
		return shopSchema(t)
	case "res":
		return resSchema(t)
	case "kinds":
		return kindsSchema(t)
	}
	t.Fatalf("unknown schema %q", name)
	return nil
}

// TestTranslateGolden compiles every case of testdata/translate/*.json and
// compares the Translation with the file. go test ./internal/sqlfront/ -run
// TestTranslateGolden -update rewrites the want sections. Every golden is
// also checked never to compare a date column with a string.
func TestTranslateGolden(t *testing.T) {
	files, err := filepath.Glob("testdata/translate/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no golden files: %v", err)
	}
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var f goldenFile
		if err := json.Unmarshal(b, &f); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		s := schemaNamed(t, f.Schema)
		o := DefaultOptions()
		o.Now, o.DefaultLimit = goldenNow, f.DefaultLimit
		for i := range f.Cases {
			c := &f.Cases[i]
			tr, err := Compile(c.SQL, s, o)
			got := viewOf(tr, err)
			if tr != nil {
				checkNoDateStrings(t, s, c.SQL, tr)
			}
			if *update {
				c.Want = got
				continue
			}
			gotJSON, _ := json.Marshal(got)
			wantJSON, _ := json.Marshal(c.Want)
			if !bytes.Equal(gotJSON, wantJSON) {
				t.Errorf("%s: %s\n  got  %s\n  want %s", filepath.Base(path), c.SQL, gotJSON, wantJSON)
			}
		}
		if *update {
			var out bytes.Buffer
			enc := json.NewEncoder(&out)
			enc.SetEscapeHTML(false)
			enc.SetIndent("", "  ")
			if err := enc.Encode(f); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestGoldTranslations compiles the 60 gold queries of cmd/nlq-eval. Seven
// cannot translate under the design: four use a subquery (section 8.2) and
// three join orders to customers (section 8.9).
func TestGoldTranslations(t *testing.T) {
	s := shopSchema(t)
	refused := map[string]string{
		"q35": msgSubquery, "q45": msgSubquery, "q59": msgSubquery, "q60": msgSubquery,
		"q42": msgJoin, "q43": msgJoin, "q44": msgJoin,
	}
	for _, q := range readQuestions(t) {
		_, err := Compile(q.Gold, s, DefaultOptions())
		switch want, ok := refused[q.ID]; {
		case ok && (err == nil || err.Error() != want):
			t.Errorf("%s: %v, want %q", q.ID, err, want)
		case !ok && err != nil:
			t.Errorf("%s: %v", q.ID, err)
		}
	}
}

// TestRow checks Translation.Row against what the SQLite copy stores: the
// value of the literal nlq.Cell renders, with dates as nlq.DateText.
func TestRow(t *testing.T) {
	oid := bson.NewObjectID()
	dt := isoDate("2026-03-01T10:00:00.789Z")
	d := mustRaw(t, bson.D{
		{Key: "s", Value: "O'Hare"}, {Key: "i", Value: int32(7)}, {Key: "l", Value: int64(1) << 40},
		{Key: "f", Value: 40.0}, {Key: "g", Value: 2.5}, {Key: "nan", Value: math.NaN()},
		{Key: "b", Value: true}, {Key: "c", Value: false}, {Key: "d", Value: dt}, {Key: "o", Value: oid},
		{Key: "n", Value: nil}, {Key: "a", Value: bson.A{"x", int32(1), 2.5, true, dt, oid, bson.D{}}},
		{Key: "e", Value: bson.A{}}, {Key: "q", Value: bson.A{"it's"}},
		{Key: "doc", Value: bson.D{{Key: "k", Value: int32(1)}}},
		{Key: "dec", Value: mustDecimal(t, "1.10")},
	})
	fields := []string{"s", "i", "l", "f", "g", "nan", "b", "c", "d", "o", "n", "a", "e", "q", "doc", "dec", "missing", "doc.k"}
	tr := &Translation{Fields: fields}
	got := tr.Row(d)
	for i, f := range fields {
		v := d.Lookup(strings.Split(f, ".")...)
		want := literalValue(nlq.Cell(v))
		if canonValue(got[i]) != canonValue(want) {
			t.Errorf("%s: Row gives %#v, the SQLite copy holds %#v (literal %s)", f, got[i], want, nlq.Cell(v))
		}
	}
	if got[8] != nlq.DateText(int64(dt)) {
		t.Errorf("date: %v", got[8])
	}
	if _, ok := got[1].(int64); !ok {
		t.Errorf("int32 converts to %T, want int64", got[1])
	}
}

func mustDecimal(t testing.TB, s string) bson.Decimal128 {
	d, err := bson.ParseDecimal128(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// literalValue is the value SQLite stores for one literal Cell renders.
func literalValue(lit string) any {
	switch {
	case lit == "NULL":
		return nil
	case strings.HasPrefix(lit, "'"):
		return strings.ReplaceAll(lit[1:len(lit)-1], "''", "'")
	}
	if i, err := strconv.ParseInt(lit, 10, 64); err == nil {
		return i
	}
	f, _ := strconv.ParseFloat(lit, 64)
	return f
}

// TestCommands checks the argument vectors of both routes and the dry run.
func TestCommands(t *testing.T) {
	s := shopSchema(t)
	o := DefaultOptions()
	o.Now = goldenNow
	for _, tc := range []struct {
		sql             string
		oltp, analytic  string
		explainAnalytic string
	}{
		{"SELECT COUNT(*) FROM orders", "DOC.COUNT shop.orders", "NIL.COUNT shop.orders",
			`NIL.EXPLAIN shop.orders [{"$match":{}},{"$count":"_1"}]`},
		{"SELECT COUNT(*) FROM orders WHERE status = 'paid'", `DOC.COUNT shop.orders {"status":"paid"}`, `NIL.COUNT shop.orders {"status":"paid"}`,
			`NIL.EXPLAIN shop.orders [{"$match":{"status":"paid"}},{"$count":"_1"}]`},
		{"SELECT _id, status FROM orders WHERE total > 10 ORDER BY created DESC LIMIT 2 OFFSET 1",
			`DOC.FIND shop.orders {"total":{"$gt":10}} PROJECT {"_id":1,"status":1} SORT {"created":-1} SKIP 1 LIMIT 2`,
			`NIL.AGGREGATE shop.orders [{"$match":{"total":{"$gt":10}}},{"$sort":{"created":-1}},{"$skip":1},{"$limit":2},{"$project":{"_id":1,"status":1}}]`,
			`NIL.AGGREGATE shop.orders [{"$match":{"total":{"$gt":10}}},{"$sort":{"created":-1}},{"$skip":1},{"$limit":2},{"$project":{"_id":1,"status":1}}] EXPLAIN`},
		{"SELECT status, COUNT(*) FROM orders GROUP BY status",
			`DOC.AGGREGATE shop.orders [{"$group":{"_id":{"k1":{"$ifNull":["$status",null]}},"_2":{"$sum":1}}},{"$project":{"_id":0,"_1":"$_id.k1","_2":1}}]`,
			`NIL.AGGREGATE shop.orders [{"$group":{"_id":{"k1":{"$ifNull":["$status",null]}},"_2":{"$sum":1}}},{"$project":{"_id":0,"_1":"$_id.k1","_2":1}}]`,
			`NIL.AGGREGATE shop.orders [{"$group":{"_id":{"k1":{"$ifNull":["$status",null]}},"_2":{"$sum":1}}},{"$project":{"_id":0,"_1":"$_id.k1","_2":1}}] EXPLAIN`},
	} {
		tr, err := Compile(tc.sql, s, o)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(tr.Command(RouteOLTP), " "); got != tc.oltp {
			t.Errorf("%s OLTP:\n  got  %s\n  want %s", tc.sql, got, tc.oltp)
		}
		if got := strings.Join(tr.Command(RouteAnalytic), " "); got != tc.analytic {
			t.Errorf("%s analytic:\n  got  %s\n  want %s", tc.sql, got, tc.analytic)
		}
		if got := strings.Join(tr.Explain(RouteAnalytic), " "); got != tc.explainAnalytic {
			t.Errorf("%s explain:\n  got  %s\n  want %s", tc.sql, got, tc.explainAnalytic)
		}
	}
	o.DefaultLimit = 50
	if tr, err := Compile("SELECT name FROM customers", s, o); err != nil || tr.Limit != 50 {
		t.Errorf("DefaultLimit: %+v %v", tr, err)
	}
}

// TestMongoSQLSpecQueries runs the queries of MongoSQL's Apache-2.0 spec
// tests (testdata/mongosql, L3 implication 12) through Compile. MongoSQL
// is SQL-92 with SELECT VALUE, array literals in FROM and :: casts, so its
// expected results are not SQLite's; the queries serve as a corpus that
// must translate or be refused with an *Error, never panic.
func TestMongoSQLSpecQueries(t *testing.T) {
	files, err := filepath.Glob("testdata/mongosql/*.yml")
	if err != nil || len(files) != 6 {
		t.Fatalf("spec files: %v %v", files, err)
	}
	s := shopSchema(t)
	n := 0
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(string(b), "# Copied from https://github.com/mongodb/mongosql") {
			t.Errorf("%s: no source header", path)
		}
		for _, line := range strings.Split(string(b), "\n") {
			q, ok := strings.CutPrefix(strings.TrimSpace(line), "query: ")
			if !ok {
				continue
			}
			switch {
			case strings.HasPrefix(q, `"`):
				if q, err = strconv.Unquote(q); err != nil {
					t.Fatalf("%s: %s: %v", path, line, err)
				}
			case strings.HasPrefix(q, "'"):
				q = strings.ReplaceAll(q[1:len(q)-1], "''", "'")
			}
			n++
			compileErr(t, s, q, DefaultOptions())
		}
	}
	if n < 100 {
		t.Errorf("read %d queries", n)
	}
}
