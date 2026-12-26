package sqlfront

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/analytics"
	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/cmddoc"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/docstore"
	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/query"
	"github.com/nil68657/nildb/internal/testutil"
	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// These tests run each statement twice: translated and executed on an
// in-process NilDB, and as written on sqlite3 over a copy of the same
// documents that nlq renders, as cmd/nlq-eval's load writes it. The
// results must be equal. They need sqlite3 3.46 or later and skip without
// it, and they open a storage engine, so -short skips them too.

// modernSQLite returns a sqlite3 of 3.46.0 or later, or "".
func modernSQLite() string {
	bin := sqliteBin()
	if bin == "" {
		return ""
	}
	out, err := exec.Command(bin, "--version").Output()
	if err != nil {
		return ""
	}
	var major, minor int
	if _, err := fmt.Sscanf(string(out), "%d.%d", &major, &minor); err != nil {
		return ""
	}
	if major < 3 || major == 3 && minor < 46 {
		return ""
	}
	return bin
}

// evalDB is one database loaded into NilDB and into a SQLite copy.
type evalDB struct {
	rdb    *goredis.Client
	bin    string
	path   string
	schema *nlq.Schema
}

// spawnNilDB starts a NilDB with the document and analytics commands.
func spawnNilDB(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("opens a storage engine")
	}
	if modernSQLite() == "" {
		t.Skip("needs sqlite3 3.46.0 or later")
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
	return env.Addr
}

// loadDB replaces database db with colls in NilDB, samples it back the way
// cmd/nlq-eval does, and writes the SQLite copy from the sampled schema.
func loadDB(t *testing.T, db string, colls map[string][]bson.Raw) *evalDB {
	t.Helper()
	addr := spawnNilDB(t)
	ctx := context.Background()
	rdb := goredis.NewClient(&goredis.Options{Addr: addr, Protocol: 2, MaxRetries: -1})
	t.Cleanup(func() { rdb.Close() })
	docs := map[string][]bson.Raw{}
	names := make([]string, 0, len(colls))
	for name := range colls {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		ns := db + "." + name
		docs[ns] = colls[name]
		if err := rdb.Do(ctx, "DOC.DROP", ns).Err(); err != nil {
			t.Fatal(err)
		}
		args := []any{"DOC.INSERT", ns}
		for _, d := range colls[name] {
			args = append(args, string(doc.FormatEJSON(d)))
		}
		if err := rdb.Do(ctx, args...).Err(); err != nil {
			t.Fatal(err)
		}
	}
	do := func(ctx context.Context, args ...any) (any, error) { return rdb.Do(ctx, args...).Result() }
	schema, err := nlq.Sample(ctx, do, db, nlq.SampleOptions{PerEnd: 10000})
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	b.WriteString("BEGIN;\n")
	b.WriteString(schema.DDL())
	for _, tab := range schema.Tables {
		for _, d := range docs[tab.NS] {
			for _, r := range tab.Rows(d) {
				fmt.Fprintf(&b, "INSERT INTO %s VALUES (%s);\n", tab.Name, strings.Join(r, ", "))
			}
		}
	}
	b.WriteString("COMMIT;\n")
	e := &evalDB{rdb: rdb, bin: modernSQLite(), path: filepath.Join(t.TempDir(), db+".db"), schema: schema}
	cmd := exec.Command(e.bin, "-bail", e.path)
	cmd.Stdin = &b
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("sqlite3: %v: %s", err, out)
	}
	return e
}

// sqlite runs one statement on the copy; err holds sqlite3's message.
func (e *evalDB) sqlite(sql string) ([][]any, error) {
	cmd := exec.Command(e.bin, "-readonly", "-bail", "-json", e.path)
	cmd.Stdin = strings.NewReader(sql + ";\n")
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	if msg := strings.TrimSpace(errb.String()); msg != "" {
		return nil, fmt.Errorf("%s", msg)
	}
	if err != nil {
		return nil, err
	}
	if len(bytes.TrimSpace(out.Bytes())) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(&out)
	dec.UseNumber()
	var rows [][]any
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	for dec.More() {
		var row []any
		dec.Token()
		for dec.More() {
			dec.Token()
			var v any
			if err := dec.Decode(&v); err != nil {
				return nil, err
			}
			row = append(row, v)
		}
		dec.Token()
		rows = append(rows, row)
	}
	return rows, nil
}

// run executes a translation on NilDB over route r and converts the reply
// with Row, adding EmptyRow when no document came back.
func (e *evalDB) run(tr *Translation, r Route) ([][]any, error) {
	ctx := context.Background()
	args := tr.Command(r)
	vals := make([]any, len(args))
	for i, a := range args {
		vals[i] = a
	}
	reply, err := e.rdb.Do(ctx, vals...).Result()
	if err != nil {
		return nil, err
	}
	if tr.Kind == KindCount {
		return [][]any{{reply}}, nil
	}
	var rows [][]any
	for {
		arr, ok := reply.([]any)
		if !ok || len(arr) != 3 {
			return nil, fmt.Errorf("unexpected reply %v", reply)
		}
		docs, _ := arr[2].([]any)
		for _, d := range docs {
			var raw bson.Raw
			if err := bson.UnmarshalExtJSON([]byte(d.(string)), true, &raw); err != nil {
				return nil, err
			}
			rows = append(rows, tr.Row(raw))
		}
		id, _ := arr[0].(int64)
		if id == 0 {
			break
		}
		if reply, err = e.rdb.Do(ctx, "DOC.CURSOR", "READ", id).Result(); err != nil {
			return nil, err
		}
	}
	if len(rows) == 0 && tr.EmptyRow != nil {
		rows = [][]any{tr.EmptyRow}
	}
	return rows, nil
}

// canonValue makes values of both systems comparable: numbers, and text
// that reads as a number, by value to 10 digits; other text as itself.
func canonValue(v any) string {
	num := func(f float64) string {
		if f == math.Trunc(f) && math.Abs(f) < 1e15 {
			return strconv.FormatFloat(f, 'f', 0, 64)
		}
		return strconv.FormatFloat(f, 'g', 10, 64)
	}
	switch x := v.(type) {
	case nil:
		return "NULL"
	case json.Number:
		f, _ := x.Float64()
		return num(f)
	case int64:
		return num(float64(x))
	case float64:
		return num(x)
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(x), 64); err == nil {
			return num(f)
		}
		return "'" + x + "'"
	}
	return fmt.Sprint(v)
}

func canonRows(rows [][]any, ordered bool) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		parts := make([]string, len(r))
		for j, v := range r {
			parts[j] = canonValue(v)
		}
		out[i] = strings.Join(parts, "|")
	}
	if !ordered {
		sort.Strings(out)
	}
	return out
}

// check runs sql on both systems and compares. Rows compare in order when
// the statement has ORDER BY, as a multiset otherwise. A statement SQLite
// refuses must be refused by Compile with the same message.
func (e *evalDB) check(t *testing.T, sql string) *Translation {
	t.Helper()
	want, sqlErr := e.sqlite(sql)
	tr, err := Compile(sql, e.schema, DefaultOptions())
	switch {
	case sqlErr != nil && err != nil:
		if !strings.Contains(sqlErr.Error(), err.Error()) {
			t.Errorf("%s\n  sqlite3: %v\n  sqlfront: %v", sql, sqlErr, err)
		}
		return nil
	case sqlErr != nil:
		t.Errorf("%s: sqlite3 fails with %v; sqlfront translated it", sql, sqlErr)
		return nil
	case err != nil:
		t.Errorf("%s: %v", sql, err)
		return nil
	}
	ordered := strings.Contains(strings.ToUpper(sql), "ORDER BY")
	for _, r := range []Route{RouteOLTP, RouteAnalytic} {
		got, err := e.run(tr, r)
		if err != nil {
			t.Errorf("%s: NilDB: %v\n  command: %q", sql, err, tr.Command(r))
			continue
		}
		g, w := canonRows(got, ordered), canonRows(want, ordered)
		if strings.Join(g, "\n") != strings.Join(w, "\n") {
			t.Errorf("%s\n  NilDB:   %v\n  sqlite3: %v\n  command: %q", sql, trim(g), trim(w), tr.Command(r))
		}
	}
	return tr
}

func trim(rows []string) []string {
	if len(rows) > 12 {
		return append(rows[:12:12], fmt.Sprintf("... %d rows", len(rows)))
	}
	return rows
}

func raws(t testing.TB, ds ...bson.D) []bson.Raw {
	out := make([]bson.Raw, len(ds))
	for i, d := range ds {
		out[i] = mustRaw(t, d)
	}
	return out
}

// TestResolutionMatchesSQLite runs the resolution table of L3 F1.4 on
// t(a, b, x) holding (1, 10, 300), (2, 20, 100), (3, 30, 200), plus the
// case-folding, table-alias and ambiguity rules of design section 8.4.
func TestResolutionMatchesSQLite(t *testing.T) {
	row := func(id, a, b, x int32) bson.D {
		return bson.D{{Key: "_id", Value: id}, {Key: "a", Value: a}, {Key: "b", Value: b}, {Key: "x", Value: x}}
	}
	item := func(sku string, qty int32) bson.D { return bson.D{{Key: "sku", Value: sku}, {Key: "qty", Value: qty}} }
	e := loadDB(t, "res", map[string][]bson.Raw{
		"t": raws(t, row(1, 1, 10, 300), row(2, 2, 20, 100), row(3, 3, 30, 200)),
		"orders": raws(t,
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "qty", Value: int32(7)}, {Key: "items", Value: bson.A{item("A", 1), item("B", 2)}}},
			bson.D{{Key: "_id", Value: int32(2)}, {Key: "qty", Value: int32(8)}, {Key: "items", Value: bson.A{item("C", 3)}}},
		),
	})
	for _, sql := range []string{
		"SELECT a AS x FROM t WHERE x > 2",            // the input column x wins
		"SELECT a AS x FROM t ORDER BY x",             // the alias wins
		"SELECT a AS x FROM t ORDER BY x+0",           // inside an expression the column wins
		"SELECT a AS x FROM t ORDER BY x DESC",        //
		"SELECT a%2 AS x, COUNT(*) FROM t GROUP BY x", // the input column wins in GROUP BY
		"SELECT a%2 AS par, SUM(b) AS s FROM t GROUP BY par HAVING s > 15",
		"SELECT a+1 AS z, z*2 FROM t",                  // no lateral alias
		"SELECT a AS MyCol FROM t ORDER BY mycol DESC", // alias match ignores case
		"SELECT a, COUNT(*) FROM t GROUP BY 1 ORDER BY 2 DESC, 1",
		"SELECT a FROM t ORDER BY 2",       // out of range
		"SELECT a, b FROM t ORDER BY a, 5", // the 2nd term
		"SELECT a FROM t GROUP BY 3",
		`SELECT "A", [B], ` + "`X`" + `, A FROM t`, // every quote form folds case
		"SELECT T.a FROM T ORDER BY T.A",
		"SELECT t.a FROM t AS o", // the alias hides the table name
		"SELECT o.a FROM t AS o WHERE o.b > 10 ORDER BY o.x",
		"SELECT qty FROM orders o JOIN orders_items i ON o._id = i.orders_id",
		"SELECT o.qty, i.qty FROM orders o JOIN orders_items i ON o._id = i.orders_id ORDER BY i.qty",
		"SELECT nope FROM t",
		"SELECT a FROM nope",
		"SELECT b, a FROM t ORDER BY b - a DESC",
		"SELECT a * 2 AS b FROM t ORDER BY b",  // alias over the input column of the same name
		"SELECT a * 2 AS b FROM t ORDER BY -b", // inside an expression, the column
		"SELECT x % 7 AS m, COUNT(*) FROM t GROUP BY m ORDER BY m",
		"SELECT a FROM t ORDER BY 'my alias', a", // a string is a constant
		"SELECT a AS 'my alias' FROM t ORDER BY 1",
	} {
		e.check(t, sql)
	}
}

// shopData is a small dataset shaped like cmd/nlq-eval's: customers with a
// signup date and nested address, orders with created and shipped dates,
// a total that is sometimes null, a qty, and an items array of documents.
// Dates fall on the instants the comparison tests probe: exact seconds,
// midnights, 23:59:59.999 and times with milliseconds.
func shopData(t testing.TB) map[string][]bson.Raw {
	r := rand.New(rand.NewPCG(11, 12))
	probes := []string{
		"2025-06-15T00:00:00Z", "2025-06-15T12:00:00Z", "2025-06-15T23:59:59.999Z", "2025-06-16T00:00:00Z",
		"2026-03-01T10:00:00Z", "2026-03-01T10:00:00.500Z", "2026-03-01T10:00:01Z", "2026-03-31T00:00:00Z",
		"2026-03-31T10:00:00Z", "2026-04-01T00:00:00Z", "2026-03-02T10:00:00Z", "2024-01-01T00:00:00Z",
	}
	from := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
	span := int64(time.Date(2026, 9, 30, 0, 0, 0, 0, time.UTC).Sub(from) / time.Millisecond)
	when := func(i int) bson.DateTime {
		if i < len(probes) {
			return isoDate(probes[i])
		}
		return bson.DateTime(from.UnixMilli() + 1000*r.Int64N(span/1000))
	}
	tiers := []string{"free", "pro", "enterprise"}
	cities := []string{"Austin", "Berlin", "Lyon", "Paris", "Toronto"}
	var customers, orders []bson.D
	for i := 0; i < 40; i++ {
		customers = append(customers, bson.D{
			{Key: "_id", Value: int32(i + 1)},
			{Key: "name", Value: fmt.Sprintf("%c%s %d", "AaBbC"[i%5], "nne", i)},
			{Key: "address", Value: bson.D{{Key: "city", Value: cities[i%len(cities)]}}},
			{Key: "tier", Value: tiers[i%3]},
			{Key: "signup", Value: when((i + 3) % 50)},
		})
	}
	for i := 0; i < 150; i++ {
		created := when(i)
		d := bson.D{
			{Key: "_id", Value: int32(i + 1)},
			{Key: "customer_id", Value: int32(1 + r.IntN(40))},
			{Key: "status", Value: []string{"new", "paid", "shipped", "refunded"}[r.IntN(4)]},
			{Key: "created", Value: created},
			{Key: "shipped", Value: bson.DateTime(int64(created) + 1000*r.Int64N(5*86400))},
			{Key: "city", Value: cities[r.IntN(len(cities))]},
			{Key: "qty", Value: int32(r.IntN(6))},
		}
		if i%13 != 5 {
			d = append(d, bson.E{Key: "total", Value: float64(r.IntN(100000)) / 100})
		} else {
			d = append(d, bson.E{Key: "total", Value: nil})
		}
		var items bson.A
		for k := r.IntN(4); k > 0; k-- {
			items = append(items, bson.D{{Key: "sku", Value: fmt.Sprintf("SKU-%03d", 1+r.IntN(12))},
				{Key: "qty", Value: int32(1 + r.IntN(5))}, {Key: "price", Value: 5 + 7.5*float64(r.IntN(10))}})
		}
		if items != nil {
			d = append(d, bson.E{Key: "items", Value: items})
		}
		orders = append(orders, d)
	}
	return map[string][]bson.Raw{"customers": raws(t, customers...), "orders": raws(t, orders...)}
}

// TestDatesMatchSQLite runs the rows of design section 8.10 and the =,
// <>, !=, IN, NOT IN, BETWEEN and NOT BETWEEN forms on orders.created and
// customers.signup, with literals that carry a time, a date only and a
// space instead of T. No translation may compare a date column with a
// string.
func TestDatesMatchSQLite(t *testing.T) {
	e := loadDB(t, "dates", shopData(t))
	cols := []struct{ table, col string }{{"orders", "created"}, {"customers", "signup"}}
	lits := []string{"2026-03-01T10:00:00Z", "2025-06-15", "2025-06-15 12:00:00", "2026-03-31", "2026-03-01 12:00:00"}
	var sqls []string
	for _, c := range cols {
		for _, l := range lits {
			for _, op := range []string{"=", "<>", "!=", "<", "<=", ">", ">="} {
				sqls = append(sqls, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s %s '%s'", c.table, c.col, op, l))
			}
		}
		sqls = append(sqls,
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s IN ('2026-03-01T10:00:00Z', '2025-06-15T12:00:00Z', '2025-06-15')", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s NOT IN ('2026-03-01T10:00:00Z', '2025-06-15 12:00:00')", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s BETWEEN '2025-06-15' AND '2026-03-31'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s BETWEEN '2025-06-15 00:00:00' AND '2026-03-01T10:00:00Z'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s NOT BETWEEN '2025-06-15' AND '2026-03-31'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE NOT %s BETWEEN '2025-06-15T12:00:00Z' AND '2026-03-31 23:00'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE strftime('%%Y', %s) = '2025'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE strftime('%%Y', %s) = 2025", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE strftime('%%Y', %s) = '25'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE strftime('%%Y', %s) >= '2025'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE strftime('%%Y-%%m', %s) = '2026-03'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s LIKE '2026-03%%'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s NOT LIKE '2026-03%%'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE substr(%s, 1, 7) = '2026-03'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE strftime('%%m', %s) = '03'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE strftime('%%m', %s) = '3'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE date(%s) BETWEEN '2025-06-15' AND '2026-03-31'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE date(%s) = '2025-06-15'", c.table, c.col),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s >= date('2026-03-08', '-7 days')", c.table, c.col),
			fmt.Sprintf("SELECT date(%s, '+1 month'), date(%s, 'start of month', '-1 day') FROM %s", c.col, c.col, c.table),
			fmt.Sprintf("SELECT CAST(strftime('%%H', %s) AS INTEGER), strftime('%%w', %s), strftime('%%j %%W %%U %%V %%G', %s) FROM %s", c.col, c.col, c.col, c.table),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE CAST(strftime('%%H', %s) AS INTEGER) BETWEEN 9 AND 16", c.table, c.col),
			fmt.Sprintf("SELECT strftime('%%Y-%%m', %s) AS m, COUNT(*) FROM %s GROUP BY strftime('%%Y-%%m', %s)", c.col, c.table, c.col),
			fmt.Sprintf("SELECT strftime('%%Y', %s) AS %s, COUNT(*) FROM %s GROUP BY %s", c.col, c.col, c.table, c.col),
			fmt.Sprintf("SELECT date(%s), COUNT(*) FROM %s GROUP BY 1 ORDER BY 1 DESC LIMIT 5", c.col, c.table),
			fmt.Sprintf("SELECT strftime('%%w', %s) FROM %s GROUP BY strftime('%%w', %s) ORDER BY COUNT(*) DESC, 1 LIMIT 1", c.col, c.table, c.col),
			fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s", c.col, c.col, c.table),
			fmt.Sprintf("SELECT julianday(%s), unixepoch(%s), datetime(%s), time(%s) FROM %s", c.col, c.col, c.col, c.col, c.table),
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s IS NOT NULL AND %s > '2026'", c.table, c.col, c.col),
		)
	}
	// The difference keeps milliseconds, which the SQLite copy drops, so
	// the probes with milliseconds stay out.
	sqls = append(sqls, "SELECT julianday(shipped) - julianday(created) FROM orders WHERE _id > 12",
		"SELECT COUNT(DISTINCT created), COUNT(DISTINCT date(created)) FROM orders",
		"SELECT DISTINCT created FROM orders WHERE created < '2025-06-16T00:00:01'")
	for _, sql := range sqls {
		tr := e.check(t, sql)
		if tr != nil {
			checkNoDateStrings(t, e.schema, sql, tr)
		}
	}
	for _, sql := range []string{
		"SELECT COUNT(*) FROM orders WHERE created LIKE '%03%'",
		"SELECT COUNT(*) FROM orders WHERE created LIKE '2026-03-0_%'",
	} {
		_, err := Compile(sql, e.schema, DefaultOptions())
		if err == nil || err.Error() != "LIKE on date column created needs a pattern that is a prefix of YYYY-MM-DDTHH:MM:SSZ" {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

// TestNullsAndDivisionMatchSQLite covers the NULL rules of section 8.6,
// the guarded division, CASE and IIF without ELSE, and EmptyRow.
func TestNullsAndDivisionMatchSQLite(t *testing.T) {
	e := loadDB(t, "nulls", shopData(t))
	for _, sql := range []string{
		"SELECT total / 0, qty % 0 FROM orders",
		"SELECT total / qty, qty / 2, qty % 4, -qty, total % 3 FROM orders",
		"SELECT CAST(qty AS REAL) / 4, CAST(SUM(qty) AS REAL) / COUNT(*) FROM orders",
		"SELECT CAST(total AS INTEGER), CAST(qty AS REAL) FROM orders",
		"SELECT COUNT(*) FROM orders WHERE total <> 100",
		"SELECT COUNT(*) FROM orders WHERE NOT total > 500",
		"SELECT COUNT(*) FROM orders WHERE NOT (total > 500 OR qty = 2)",
		"SELECT COUNT(*) FROM orders WHERE total IS NULL",
		"SELECT COUNT(*) FROM orders WHERE total IS NOT NULL AND qty IN (1, 2)",
		"SELECT COUNT(*) FROM orders WHERE qty NOT IN (1, NULL)",
		"SELECT COUNT(*) FROM orders WHERE qty NOT IN (1, 2)",
		"SELECT COUNT(*) FROM orders WHERE total BETWEEN 100 AND 200",
		"SELECT COUNT(*) FROM orders WHERE total NOT BETWEEN 100 AND 200",
		"SELECT COUNT(*) FROM orders WHERE total > qty * 100",
		"SELECT COUNT(*) FROM orders WHERE qty = '3'",
		"SELECT COUNT(*) FROM orders WHERE status = 3",
		"SELECT COUNT(*) FROM orders WHERE total IS 12.5 OR total IS NOT NULL AND qty IS 2",
		"SELECT CASE WHEN total > 500 THEN 'big' END, IIF(qty > 2, 'many', 'few'), CASE qty WHEN 1 THEN 'one' WHEN 2 THEN 'two' END FROM orders",
		"SELECT COALESCE(total, -1), IFNULL(total, 0), NULLIF(qty, 3) FROM orders",
		"SELECT SUM(total), TOTAL(total), AVG(total), COUNT(total), COUNT(*), MIN(total), MAX(total) FROM orders",
		"SELECT SUM(total), TOTAL(total), COUNT(total), COUNT(*) FROM orders WHERE total IS NULL",
		"SELECT COUNT(*), SUM(total) FROM orders WHERE 1 = 0",
		"SELECT COUNT(*), SUM(total) FROM orders WHERE 1 = 0 LIMIT 0",
		"SELECT COUNT(*), SUM(total) FROM orders WHERE 1 = 0 LIMIT 1 OFFSET 1",
		"SELECT COUNT(*) FROM orders LIMIT 0",
		"SELECT COUNT(*) + 1, COALESCE(SUM(total), 0) FROM orders WHERE status = 'none'",
		"SELECT status, COUNT(*), SUM(qty) FROM orders GROUP BY status HAVING COUNT(*) > 30 ORDER BY 2 DESC",
		"SELECT status, SUM(total) AS s FROM orders GROUP BY status HAVING s > 100 ORDER BY s",
		"SELECT city, MAX(total), status FROM orders WHERE total IS NOT NULL GROUP BY city",
		"SELECT DISTINCT status, city FROM orders ORDER BY status, city LIMIT 7 OFFSET 2",
		"SELECT DISTINCT qty FROM orders ORDER BY qty DESC",
		"SELECT COUNT(DISTINCT status), COUNT(DISTINCT total) FROM orders",
		"SELECT name FROM customers WHERE name LIKE 'a%' ORDER BY name",
		"SELECT name FROM customers WHERE name LIKE '_nne 1%' ORDER BY name",
		"SELECT name FROM customers WHERE name GLOB 'A*' ORDER BY name",
		"SELECT name FROM customers WHERE name NOT LIKE 'b%' ORDER BY name",
		"SELECT name, tier FROM customers ORDER BY tier DESC, name LIMIT 5",
		"SELECT name || ' (' || tier || ')', LOWER(name), UPPER(tier) FROM customers",
		"SELECT qty || '', total || '' FROM orders WHERE total IS NOT NULL AND total = CAST(total AS INTEGER)",
		"SELECT SUM(qty * price), COUNT(*) FROM orders_items",
		"SELECT o.status, SUM(i.qty) FROM orders o JOIN orders_items i ON o._id = i.orders_id GROUP BY o.status",
		"SELECT o._id, i.sku FROM orders o LEFT JOIN orders_items i ON i.orders_id = o._id WHERE o._id < 6",
		"SELECT COUNT(*) FROM orders o LEFT JOIN orders_items i ON i.orders_id = o._id WHERE i.sku IS NULL",
		"SELECT sku, COUNT(DISTINCT orders_id) FROM orders_items GROUP BY sku ORDER BY 2 DESC, 1 LIMIT 3",
		"SELECT * FROM orders_items WHERE orders_id < 4",
		"SELECT total FROM orders ORDER BY total NULLS LAST LIMIT 3",
		"SELECT total FROM orders ORDER BY total DESC NULLS FIRST LIMIT 3",
		"SELECT tier FROM customers ORDER BY tier COLLATE NOCASE DESC LIMIT 2",
		// Values read as booleans and as numbers, as SQLite reads them.
		"SELECT COUNT(*) FROM orders WHERE city",
		"SELECT COUNT(*) FROM orders WHERE NOT city",
		"SELECT COUNT(*) FROM orders WHERE strftime('%Y', created)",
		"SELECT COUNT(*) FROM orders WHERE strftime('%w', created) = '0' OR qty",
		"SELECT COUNT(*) FROM orders WHERE total IS TRUE",
		"SELECT COUNT(*) FROM orders WHERE total IS NOT FALSE",
		"SELECT qty IS FALSE, total IS NOT TRUE FROM orders",
		"SELECT strftime('%Y', created) - 2020, strftime('%Y', created) / 4, created - 0, qty / '2' FROM orders",
		"SELECT status, strftime('%Y', created) + 1 FROM orders GROUP BY status, strftime('%Y', created)",
		"SELECT COUNT(*) FROM orders WHERE created > shipped OR created = shipped",
		"SELECT COUNT(*) FROM orders WHERE status > qty * 2",
	} {
		e.check(t, sql)
	}
}

// checkNoDateStrings fails when a translation compares a date column with
// a string literal, in a filter or in an aggregation expression.
func checkNoDateStrings(t *testing.T, s *nlq.Schema, sql string, tr *Translation) {
	t.Helper()
	paths := map[string]bool{}
	for _, tab := range s.Tables {
		for _, c := range tab.Columns {
			if !dateColumn(c) {
				continue
			}
			if tab.Parent != nil {
				paths[tab.ArrayPath+"."+c.Path] = true
			} else {
				paths[c.Path] = true
			}
		}
	}
	var bad []string
	var walk func(v bson.RawValue, inFilter bool, key string)
	walk = func(v bson.RawValue, inFilter bool, key string) {
		switch v.Type {
		case bson.TypeString:
			if inFilter && paths[key] {
				bad = append(bad, key+": "+v.StringValue())
			}
		case bson.TypeEmbeddedDocument, bson.TypeArray:
			elems, _ := bson.Raw(v.Value).Elements()
			if v.Type == bson.TypeArray && len(elems) == 2 && !inFilter {
				a, b := elems[0].Value(), elems[1].Value()
				for _, p := range [][2]bson.RawValue{{a, b}, {b, a}} {
					if f, ok := p[0].StringValueOK(); ok && paths[strings.TrimPrefix(f, "$")] {
						if s, ok := p[1].StringValueOK(); ok && !strings.HasPrefix(s, "$") {
							bad = append(bad, f+" vs "+s)
						}
					}
				}
			}
			for _, el := range elems {
				k, child := el.Key(), inFilter
				if v.Type == bson.TypeEmbeddedDocument {
					switch {
					case k == "$match":
						child = true
					case k == "$addFields" || k == "$project" || k == "$group":
						child = false
					}
					if child && !strings.HasPrefix(k, "$") {
						key = k
					}
				}
				walk(el.Value(), child, key)
			}
		}
	}
	walk(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: tr.Filter}, true, "")
	if tr.Pipeline != nil {
		walk(bson.RawValue{Type: bson.TypeArray, Value: tr.Pipeline}, false, "")
	}
	if len(bad) > 0 {
		t.Errorf("%s compares a date column with a string: %v", sql, bad)
	}
}
