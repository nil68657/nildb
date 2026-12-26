package sqlfront

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/nlq"
	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// aliasData is a shop database whose aliases follow the server's rules
// (server-aliases.md 2.1 to 2.3): no alias folds to a stored top-level
// field, and none names the first field of another alias's target.
// customers has two aliases of address.city and a prefix alias; orders has
// an alias of _id, two aliases of ship.code, and aliases of two element
// fields of items.
func aliasData(t testing.TB) (map[string][]bson.Raw, map[string][]nlq.Alias) {
	t.Helper()
	cust := func(id int32, name, city, zip, tier string) bson.D {
		return bson.D{{Key: "_id", Value: id}, {Key: "name", Value: name},
			{Key: "address", Value: bson.D{{Key: "city", Value: city}, {Key: "zip", Value: zip}}}, {Key: "tier", Value: tier}}
	}
	item := func(sku string, qty int32, code, ref string) bson.D {
		return bson.D{{Key: "sku", Value: sku}, {Key: "qty", Value: qty}, {Key: "code", Value: code}, {Key: "ref", Value: ref}}
	}
	order := func(id, customer int32, status, code string, items ...bson.D) bson.D {
		arr := bson.A{}
		for _, it := range items {
			arr = append(arr, it)
		}
		return bson.D{{Key: "_id", Value: id}, {Key: "customer_id", Value: customer}, {Key: "status", Value: status},
			{Key: "ship", Value: bson.D{{Key: "code", Value: code}}}, {Key: "items", Value: arr}}
	}
	colls := map[string][]bson.Raw{
		"customers": raws(t,
			cust(1, "Ava", "Austin", "78701", "free"),
			cust(2, "Ben", "Berlin", "10115", "pro"),
			cust(3, "Cy", "Austin", "78702", "pro")),
		"orders": raws(t,
			order(1, 1, "paid", "A1", item("S-1", 2, "x", "r1"), item("S-2", 1, "y", "r2")),
			order(2, 2, "new", "B2", item("S-1", 5, "x", "r3")),
			order(3, 1, "paid", "A1", item("S-3", 4, "z", "r4"))),
	}
	aliases := map[string][]nlq.Alias{
		"shop.customers": {{Name: "city", Path: "address.city"}, {Name: "town", Path: "address.city"}, {Name: "addr", Path: "address"}},
		"shop.orders": {{Name: "id", Path: "_id"}, {Name: "cust", Path: "customer_id"}, {Name: "code", Path: "ship.code"},
			{Name: "ref", Path: "ship.code"}, {Name: "sku", Path: "items.sku"}, {Name: "item_qty", Path: "items.qty"}},
	}
	return colls, aliases
}

// aliasSchema is what nlq.Infer renders for aliasData:
//
//	customers (_id, city, addr_zip, name, tier)
//	orders (id, cust, code, status)
//	orders_items (orders_id, code, item_qty, ref, sku)
func aliasSchema(t testing.TB) *nlq.Schema {
	t.Helper()
	colls, aliases := aliasData(t)
	var in []nlq.Collection
	for name, docs := range colls {
		ns := "shop." + name
		in = append(in, nlq.Collection{NS: ns, Count: int64(len(docs)), Aliases: aliases[ns], Docs: docs})
	}
	return nlq.Infer("shop", in)
}

// shape is everything a translation sends to NilDB, without the result
// labels, which SQLite takes from the name as written.
func shape(tr *Translation) string {
	raw := func(r bson.Raw) string {
		if r == nil {
			return "-"
		}
		return r.String()
	}
	pipe := "-"
	if tr.Pipeline != nil {
		pipe = bson.RawValue{Type: bson.TypeArray, Value: tr.Pipeline}.String()
	}
	return fmt.Sprintf("ns=%s kind=%d filter=%s proj=%s sort=%s skip=%d limit=%d pipeline=%s fields=%q empty=%v warnings=%v",
		tr.NS, tr.Kind, raw(tr.Filter), raw(tr.Projection), raw(tr.Sort), tr.Skip, tr.Limit, pipe, tr.Fields, tr.EmptyRow, tr.Warnings)
}

// fieldNames appends every key and every "$path" string in v: each place
// a translation can name a document field.
func fieldNames(v bson.RawValue, out []string) []string {
	switch v.Type {
	case bson.TypeEmbeddedDocument, bson.TypeArray:
		elems, _ := bson.Raw(v.Value).Elements()
		for _, e := range elems {
			if v.Type == bson.TypeEmbeddedDocument {
				out = append(out, e.Key())
			}
			out = fieldNames(e.Value(), out)
		}
	case bson.TypeString:
		if s := v.StringValue(); strings.HasPrefix(s, "$") && !strings.HasPrefix(s, "$$") {
			out = append(out, s[1:])
		}
	}
	return out
}

// checkStoredPaths fails when a field name in tr starts with an alias of
// s. aliasData's aliases fold to no stored top-level field, so a first
// component that matches one can only be an alias that leaked through.
func checkStoredPaths(t *testing.T, s *nlq.Schema, sql string, tr *Translation) {
	t.Helper()
	names := tr.Fields
	for _, r := range []bson.Raw{tr.Filter, tr.Projection, tr.Sort} {
		if r != nil {
			names = fieldNames(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: r}, names)
		}
	}
	if tr.Pipeline != nil {
		names = fieldNames(bson.RawValue{Type: bson.TypeArray, Value: tr.Pipeline}, names)
	}
	for _, n := range names {
		first, _, _ := strings.Cut(n, ".")
		for _, tb := range s.Tables {
			for _, a := range tb.Aliases {
				if equalFold(first, a.Name) {
					t.Errorf("%s: translation names %q, which starts with alias %s of %s\n  %s", sql, n, a.Name, tb.NS, shape(tr))
				}
			}
		}
	}
}

// TestAliasBinding: the rendered alias, a second alias of the same path
// and the stored name bind to one path, in any letter case, and the
// translation holds stored paths only.
func TestAliasBinding(t *testing.T) {
	s := aliasSchema(t)
	o := DefaultOptions()
	for _, tc := range []struct {
		sql   string   // {c} stands for the column
		names []string // spellings of that column; the first is the rendered name
	}{
		{"SELECT name FROM customers WHERE {c} = 'Austin'", []string{"city", "CITY", "town", "Town", "address_city", "ADDRESS_City"}},
		{"SELECT {c}, COUNT(*) FROM customers GROUP BY {c} ORDER BY {c}", []string{"city", "town", "address_city"}},
		{"SELECT COUNT(*) FROM customers WHERE {c} LIKE 'B%'", []string{"city", "Town", "Address_City"}},
		{"SELECT c.{c} FROM customers AS c ORDER BY c.{c} DESC LIMIT 1", []string{"city", "town", "address_city"}},
		{"SELECT name FROM customers ORDER BY {c}", []string{"addr_zip", "ADDR_ZIP", "address_zip"}},
		{"SELECT {c}, status FROM orders WHERE {c} > 1", []string{"id", "ID", "_id"}},
		{"SELECT COUNT(*) FROM orders WHERE {c} = 'A1'", []string{"code", "ref", "REF", "ship_code"}},
		{"SELECT status, COUNT(*) FROM orders GROUP BY {c}, status", []string{"cust", "CUST", "customer_id"}},
		{"SELECT COUNT(*) FROM orders JOIN orders_items ON orders.{c} = orders_items.orders_id", []string{"id", "_id"}},
		{"SELECT i.{c} FROM orders AS o JOIN orders_items AS i ON o._id = i.orders_id WHERE o.status = 'paid'", []string{"item_qty", "qty", "QTY"}},
		{"SELECT SUM({c}) FROM orders_items", []string{"item_qty", "Item_Qty", "qty"}},
	} {
		var first *Translation
		for _, name := range tc.names {
			sql := strings.ReplaceAll(tc.sql, "{c}", name)
			tr, err := Compile(sql, s, o)
			if err != nil {
				t.Errorf("%s: %v", sql, err)
				continue
			}
			checkStoredPaths(t, s, sql, tr)
			if first == nil {
				first = tr
			} else if got, want := shape(tr), shape(first); got != want {
				t.Errorf("%s:\n  got  %s\n  want %s (the translation for %s)", sql, got, want, tc.names[0])
			}
		}
	}

	// One statement naming address.city three ways reads one path.
	mixed, err := Compile("SELECT city FROM customers WHERE town = 'Austin' ORDER BY ADDRESS_CITY", s, o)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := Compile("SELECT city FROM customers WHERE city = 'Austin' ORDER BY city", s, o)
	if err != nil {
		t.Fatal(err)
	}
	if shape(mixed) != shape(plain) || !strings.Contains(shape(plain), `"address.city"`) {
		t.Errorf("mixed spellings:\n  %s\nwant\n  %s", shape(mixed), shape(plain))
	}
}

// TestAliasPrefixInChildTable: an alias of the array renames every child
// column, and the child columns still read <array>.<field>.
func TestAliasPrefixInChildTable(t *testing.T) {
	colls, aliases := aliasData(t)
	s := nlq.Infer("shop", []nlq.Collection{{NS: "shop.orders", Docs: colls["orders"],
		Aliases: append(aliases["shop.orders"], nlq.Alias{Name: "lines", Path: "items"})}})
	var names []string
	for _, c := range s.Table("orders_items").Columns {
		names = append(names, c.Name)
	}
	if got := strings.Join(names, " "); got != "orders_id lines_code item_qty lines_ref sku" {
		t.Fatalf("orders_items columns: %s", got)
	}
	o := DefaultOptions()
	want := ""
	for _, name := range []string{"lines_code", "LINES_CODE", "code"} {
		sql := "SELECT i." + name + " FROM orders AS o JOIN orders_items AS i ON o.id = i.orders_id"
		tr, err := Compile(sql, s, o)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if !strings.Contains(shape(tr), `"$items.code"`) {
			t.Errorf("%s does not read items.code: %s", sql, shape(tr))
		}
		if want == "" {
			want = shape(tr)
		} else if shape(tr) != want {
			t.Errorf("%s:\n  got  %s\n  want %s", sql, shape(tr), want)
		}
		checkStoredPaths(t, s, sql, tr)
	}
	// lines names the array, which is no column.
	if msg := compileErr(t, s, "SELECT lines FROM orders", o); msg != "no such column: lines" {
		t.Errorf("SELECT lines: %q", msg)
	}
}

// TestAliasAmbiguity: lookupColumn runs FindColumn on each FROM table, so
// a name that any of its three steps resolves in both the parent and the
// child table is ambiguous.
func TestAliasAmbiguity(t *testing.T) {
	s := aliasSchema(t)
	o := DefaultOptions()
	const join = " FROM orders JOIN orders_items ON orders.id = orders_items.orders_id"
	for _, tc := range []struct{ sql, msg string }{
		// The alias code renames ship_code; the elements store code.
		{"SELECT code" + join, "ambiguous column name: code"},
		// ref is the second alias of ship.code (step 2) and an element
		// field (step 1).
		{"SELECT ref" + join, "ambiguous column name: ref"},
		{"SELECT COUNT(*)" + join + " WHERE REF = 'r1'", "ambiguous column name: REF"},
		// _id is the parent's stored name (step 3) and nothing in the
		// child, which names its parent key orders_id.
		{"SELECT _id" + join, ""},
		{"SELECT qty" + join, ""},
		{"SELECT cust" + join, ""},
		{"SELECT nope" + join, "no such column: nope"},
		{"SELECT orders.qty" + join, "no such column: orders.qty"},
		{"SELECT orders_items.cust" + join, "no such column: orders_items.cust"},
	} {
		if msg := compileErr(t, s, tc.sql, o); msg != tc.msg {
			t.Errorf("%s: error %q, want %q", tc.sql, msg, tc.msg)
		}
	}
	// Qualified, each table reads its own path.
	for sql, path := range map[string]string{
		"SELECT orders.code" + join:       `"$ship.code"`,
		"SELECT orders.ref" + join:        `"$ship.code"`,
		"SELECT orders_items.code" + join: `"$items.code"`,
		"SELECT orders_items.ref" + join:  `"$items.ref"`,
	} {
		tr, err := Compile(sql, s, o)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		if !strings.Contains(shape(tr), path) {
			t.Errorf("%s does not read %s: %s", sql, path, shape(tr))
		}
		checkStoredPaths(t, s, sql, tr)
	}
}

// loadAliasDB is loadDB for a database with aliases: it samples NilDB
// through a Doer that answers DOC.ALIAS LIST from aliases and sends every
// other command to the server. The server never hears of the aliases, so
// a translation returns SQLite's rows only when it names stored paths.
func loadAliasDB(t *testing.T, db string, colls map[string][]bson.Raw, aliases map[string][]nlq.Alias) *evalDB {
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
		args := []any{"DOC.INSERT", ns}
		for _, d := range colls[name] {
			args = append(args, string(doc.FormatEJSON(d)))
		}
		if err := rdb.Do(ctx, args...).Err(); err != nil {
			t.Fatal(err)
		}
	}
	listed := 0
	do := func(ctx context.Context, args ...any) (any, error) {
		if len(args) == 3 && args[0] == "DOC.ALIAS" && args[1] == "LIST" {
			listed++
			reply := []any{}
			for _, a := range aliases[fmt.Sprint(args[2])] {
				reply = append(reply, a.Name, a.Path)
			}
			return reply, nil
		}
		return rdb.Do(ctx, args...).Result()
	}
	schema, err := nlq.Sample(ctx, do, db, nlq.SampleOptions{PerEnd: 10000})
	if err != nil {
		t.Fatal(err)
	}
	if listed != len(colls) {
		t.Fatalf("Sample sent DOC.ALIAS LIST %d times for %d collections", listed, len(colls))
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
		t.Fatalf("sqlite3: %v: %s\n%s", err, out, schema.DDL())
	}
	return e
}

// TestAliasesMatchSQLite runs statements written with the rendered alias
// names on NilDB, which holds no aliases, and on the SQLite copy, whose
// columns carry those names.
func TestAliasesMatchSQLite(t *testing.T) {
	colls, aliases := aliasData(t)
	e := loadAliasDB(t, "shop", colls, aliases)
	if got := e.schema.DDL(); got != aliasSchema(t).DDL() {
		t.Fatalf("sampled DDL differs from Infer's:\n%s", got)
	}
	for _, sql := range []string{
		"SELECT name FROM customers WHERE city = 'Austin' ORDER BY name",
		"SELECT city, COUNT(*) FROM customers GROUP BY city ORDER BY city",
		"SELECT addr_zip, CITY FROM customers ORDER BY addr_zip DESC LIMIT 2",
		"SELECT * FROM customers ORDER BY _id",
		"SELECT id, cust, code, status FROM orders ORDER BY id",
		"SELECT * FROM orders ORDER BY id DESC",
		"SELECT COUNT(*) FROM orders WHERE cust = 1 AND code = 'A1'",
		"SELECT cust, COUNT(*) FROM orders GROUP BY cust HAVING COUNT(*) > 1",
		"SELECT o.id, i.sku, i.item_qty FROM orders AS o JOIN orders_items AS i ON i.orders_id = o.id ORDER BY o.id, i.sku",
		"SELECT i.sku, SUM(i.item_qty) FROM orders JOIN orders_items AS i ON orders.id = i.orders_id WHERE orders.cust = 1 GROUP BY i.sku ORDER BY i.sku",
		"SELECT sku, COUNT(*) FROM orders_items GROUP BY sku ORDER BY sku",
		"SELECT orders.code, orders_items.code FROM orders JOIN orders_items ON orders.id = orders_items.orders_id ORDER BY orders_items.ref",
		"SELECT code FROM orders JOIN orders_items ON orders.id = orders_items.orders_id", // ambiguous in both
	} {
		if tr := e.check(t, sql); tr != nil {
			checkStoredPaths(t, e.schema, sql, tr)
		}
	}
}
