package nlq

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/doc"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// aliasShop is a shop database with aliases of every kind section 8.2 of
// server-aliases.md renders: two aliases of one path (city and Town), a
// prefix alias (addr), an alias of _id that the child table's FOREIGN KEY
// follows, aliases of child-table columns (item_qty, and sku, which equals
// its stored name), and a prefix alias of the array itself (lines).
func aliasShop(t *testing.T) []Collection {
	return []Collection{
		{NS: "shop.customers", Count: 2,
			Aliases: []Alias{{"city", "address.city"}, {"Town", "address.city"}, {"addr", "address"}},
			Docs: []bson.Raw{
				ejson(t, `{"_id": 1, "name": "Ava", "address": {"city": "Austin", "zip": "78701"}, "tier": "free"}`),
				ejson(t, `{"_id": 2, "name": "Ben", "address": {"city": "Berlin", "zip": "10115"}, "tier": "pro"}`),
			}},
		{NS: "shop.orders", Count: 2, Indexed: []string{"customer_id"},
			Aliases: []Alias{{"id", "_id"}, {"cust", "customer_id"}, {"sku", "items.sku"}, {"item_qty", "items.qty"}, {"lines", "items"}},
			Docs: []bson.Raw{
				ejson(t, `{"_id": 1, "customer_id": 1, "status": "paid", "items": [{"sku": "S-1", "qty": 2, "price": 2.5}, {"sku": "S-2", "qty": 1, "price": 1.25}]}`),
				ejson(t, `{"_id": 2, "customer_id": 2, "status": "new", "items": [{"sku": "S-1", "qty": 5, "price": 4.5}]}`),
			}},
	}
}

const aliasShopDDL = `CREATE TABLE customers (
    _id INTEGER, -- range: 1 to 2; example: [1, 2]
    city TEXT, -- stored as address_city; values: ['Austin', 'Berlin']
    addr_zip TEXT, -- stored as address_zip; values: ['10115', '78701']
    name TEXT, -- values: ['Ava', 'Ben']
    tier TEXT, -- values: ['free', 'pro']
    PRIMARY KEY (_id)
);

CREATE TABLE orders (
    id INTEGER, -- stored as _id; range: 1 to 2; example: [1, 2]
    cust INTEGER, -- stored as customer_id; range: 1 to 2; example: [1, 2]; indexed
    status TEXT, -- values: ['new', 'paid']
    PRIMARY KEY (id)
);

CREATE TABLE orders_items (
    orders_id INTEGER, -- links to orders.id
    lines_price REAL, -- stored as price; range: 1.25 to 4.5; example: [2.5, 1.25, 4.5]
    item_qty INTEGER, -- stored as qty; range: 1 to 5; example: [2, 1, 5]
    sku TEXT, -- values: ['S-1', 'S-2']
    FOREIGN KEY (orders_id) REFERENCES orders(id)
);
`

func TestAliasDDL(t *testing.T) {
	colls := aliasShop(t)
	s := Infer("shop", colls)
	if got := s.DDL(); got != aliasShopDDL {
		t.Fatalf("DDL:\n%s\nwant:\n%s", got, aliasShopDDL)
	}
	checkFolded(t, s)
	// Aliases in another order, and in another collection order, render
	// the same text.
	for _, c := range colls {
		slices.Reverse(c.Aliases)
	}
	slices.Reverse(colls)
	if got := Infer("shop", colls).DDL(); got != aliasShopDDL {
		t.Fatalf("DDL with aliases reversed:\n%s", got)
	}

	for _, tc := range []struct {
		table, name, stored, alias, path string
	}{
		{"customers", "_id", "_id", "", "_id"},
		{"customers", "city", "address_city", "city", "address.city"},
		{"customers", "addr_zip", "address_zip", "addr", "address.zip"},
		{"customers", "name", "name", "", "name"},
		{"orders", "id", "_id", "id", "_id"},
		{"orders", "cust", "customer_id", "cust", "customer_id"},
		{"orders_items", "orders_id", "orders_id", "", "_id"},
		{"orders_items", "lines_price", "price", "lines", "price"},
		{"orders_items", "item_qty", "qty", "item_qty", "qty"},
		{"orders_items", "sku", "sku", "sku", "sku"},
	} {
		tb := s.Table(tc.table)
		var c *Column
		for _, x := range tb.Columns {
			if x.Name == tc.name {
				c = x
			}
		}
		if c == nil || c.StoredName != tc.stored || c.Alias != tc.alias || c.Path != tc.path {
			t.Errorf("%s.%s = %+v, want stored name %s, alias %q, path %s", tc.table, tc.name, c, tc.stored, tc.alias, tc.path)
		}
	}
	// A child table holds its collection's aliases, sorted by folded name.
	want := []Alias{{"cust", "customer_id"}, {"id", "_id"}, {"item_qty", "items.qty"}, {"lines", "items"}, {"sku", "items.sku"}}
	if items := s.Table("orders_items"); !slices.Equal(items.Aliases, want) || !slices.Equal(s.Table("orders").Aliases, want) {
		t.Errorf("aliases: orders %v, orders_items %v; want %v", s.Table("orders").Aliases, items.Aliases, want)
	}
}

// TestAliasNames covers the rename rules and the reservation order of
// section 8.2: parent key, alias names, alias-derived names, stored names.
func TestAliasNames(t *testing.T) {
	for _, tc := range []struct {
		name    string
		doc     string
		aliases []Alias
		want    string // columnPaths of each table, joined by " | "
	}{
		{"alias of _id", `{"_id": 1, "n": 2}`, []Alias{{"id", "_id"}}, "id=_id n=n"},
		{"prefix rename", `{"_id": 1, "address": {"city": "x", "zip": 1}}`, []Alias{{"addr", "address"}},
			"_id=_id addr_city=address.city addr_zip=address.zip"},
		{"longest target wins", `{"_id": 1, "address": {"city": "x", "zip": 1}}`, []Alias{{"addr", "address"}, {"Zip", "address.zip"}},
			"_id=_id addr_city=address.city Zip=address.zip"},
		{"lowest folded name on a tie", `{"_id": 1, "address": {"zip": 1}}`, []Alias{{"Zip", "address.zip"}, {"postcode", "address.zip"}},
			"_id=_id postcode=address.zip"},
		{"prefix ends at a dot", `{"_id": 1, "address": {"zip": 1}, "addressee": "x"}`, []Alias{{"ad", "address"}},
			"_id=_id ad_zip=address.zip addressee=addressee"},
		{"rest starting with a digit", `{"_id": 1, "address": {"2": 1}}`, []Alias{{"addr", "address"}}, "_id=_id addr_2=address.2"},
		// The alias renders as written; the stored ship_city yields.
		{"stored name folds to an alias", `{"_id": 1, "addr": {"city": "x"}, "ship": {"city": "y"}}`, []Alias{{"Ship_City", "addr.city"}},
			"_id=_id Ship_City=addr.city ship_city_2=ship.city"},
		{"stored name folds to a derived name", `{"_id": 1, "address": {"zip": 1}, "addr_zip": 2}`, []Alias{{"addr", "address"}},
			"_id=_id addr_zip_2=addr_zip addr_zip=address.zip"},
		{"alias name before a derived name", `{"_id": 1, "x": 1, "y": {"b": 2}}`, []Alias{{"a_b", "x"}, {"a", "y"}},
			"_id=_id a_b=x a_b_2=y.b"},
		// ship_city is the second alias of addr.city: it stays reserved,
		// so the stored ship_city yields and FindColumn's step 2 reaches
		// addr.city.
		{"second alias of a path is reserved", `{"_id": 1, "addr": {"city": "x"}, "ship": {"city": "y"}}`, []Alias{{"loc", "addr.city"}, {"ship_city", "addr.city"}},
			"_id=_id loc=addr.city ship_city_2=ship.city"},
		{"alias that names no column", `{"_id": 1, "n": 2}`, []Alias{{"foo", "nowhere"}, {"m", "n.x"}}, "_id=_id n=n"},
		{"names the DDL cannot hold unquoted are dropped", `{"_id": 1, "n": 2}`, []Alias{{"9lives", "n"}, {"bad-name", "n"}, {"_ID", "n"}, {"", "n"}, {strings.Repeat("a", 65), "n"}, {"ok", ""}},
			"_id=_id n=n"},
		{"one alias per folded name", `{"_id": 1, "n": 2, "x": 3}`, []Alias{{"n2", "x"}, {"N2", "n"}}, "_id=_id N2=n x=x"},
		// The parent key keeps its name; the alias that folds to it yields.
		{"alias folds to the parent key", `{"_id": 1, "items": [{"ref": 5}]}`, []Alias{{"t_id", "items.ref"}},
			"_id=_id | t_id=_id t_id_2=ref"},
		// t_id_2 is the second alias of items.code, so the alias t_id of
		// items.ref skips it and renders t_id_3.
		{"suffix skips a second alias", `{"_id": 1, "items": [{"code": 6, "ref": 5}]}`, []Alias{{"t_id", "items.ref"}, {"a", "items.code"}, {"t_id_2", "items.code"}},
			"_id=_id | t_id=_id a=code t_id_3=ref"},
		{"child table and parent", `{"_id": 1, "status": "x", "items": [{"sku": "a", "qty": 1}]}`, []Alias{{"state", "status"}, {"lines", "items"}, {"code", "items.sku"}},
			"_id=_id state=status | t_id=_id lines_qty=qty code=sku"},
	} {
		s := Infer("shop", []Collection{{NS: "shop.t", Aliases: tc.aliases, Docs: []bson.Raw{ejson(t, tc.doc)}}})
		var got []string
		for _, tb := range s.Tables {
			got = append(got, columnPaths(tb))
		}
		if g := strings.Join(got, " | "); g != tc.want {
			t.Errorf("%s: columns = %s, want %s", tc.name, g, tc.want)
		}
		checkFolded(t, s)
	}
}

func TestAliasFindColumn(t *testing.T) {
	s := Infer("shop", aliasShop(t))
	customers, orders, items := s.Table("customers"), s.Table("orders"), s.Table("orders_items")
	for _, tc := range []struct {
		t          *Table
		name, want string // want is the found column's path; "" for nil
	}{
		// Step 1: the SQL name, any case.
		{customers, "CITY", "address.city"},
		{customers, "Addr_Zip", "address.zip"},
		{orders, "ID", "_id"},
		{items, "item_qty", "qty"},
		{items, "Orders_ID", "_id"},
		// Step 2: another alias of the column's path.
		{customers, "town", "address.city"},
		{customers, "TOWN", "address.city"},
		// Step 3: the stored name.
		{customers, "address_city", "address.city"},
		{customers, "ADDRESS_ZIP", "address.zip"},
		{orders, "_id", "_id"},
		{orders, "customer_id", "customer_id"},
		{items, "QTY", "qty"},
		{items, "price", "price"},
		// No column: a prefix alias names no column, an alias of another
		// table's path, an alias with no rendered derivation.
		{customers, "addr", ""},
		{customers, "zip", ""},
		{items, "lines", ""},
		{items, "cust", ""},
		{orders, "sku", ""},
		{orders, "missing", ""},
	} {
		c := tc.t.FindColumn(tc.name)
		switch {
		case tc.want == "" && c != nil:
			t.Errorf("%s: FindColumn(%q) = %s, want nil", tc.t.Name, tc.name, c.Name)
		case tc.want != "" && (c == nil || c.Path != tc.want):
			t.Errorf("%s: FindColumn(%q) = %+v, want the column of path %s", tc.t.Name, tc.name, c, tc.want)
		}
	}

	// Each step returns its own match before a later step is tried.
	one := func(doc string, aliases ...Alias) *Table {
		return Infer("shop", []Collection{{NS: "shop.t", Aliases: aliases, Docs: []bson.Raw{ejson(t, doc)}}}).Tables[0]
	}
	tb := one(`{"_id": 1, "address": {"zip": 1}, "addr_zip": 2}`, Alias{"addr", "address"})
	for name, path := range map[string]string{"addr_zip": "address.zip", "addr_zip_2": "addr_zip", "address_zip": "address.zip"} {
		if c := tb.FindColumn(name); c == nil || c.Path != path {
			t.Errorf("FindColumn(%q) = %+v, want path %s", name, c, path)
		}
	}
	tb = one(`{"_id": 1, "addr": {"city": "x"}, "ship": {"city": "y"}}`, Alias{"loc", "addr.city"}, Alias{"ship_city", "addr.city"})
	for name, path := range map[string]string{"ship_city": "addr.city", "ship_city_2": "ship.city", "LOC": "addr.city", "addr_city": "addr.city"} {
		if c := tb.FindColumn(name); c == nil || c.Path != path {
			t.Errorf("FindColumn(%q) = %+v, want path %s", name, c, path)
		}
	}
	// The server resolves t_id_2 to items.code; the alias t_id of items.ref
	// yields to it when the parent key t_id pushes it to a suffix.
	items = Infer("shop", []Collection{{NS: "shop.t", Docs: []bson.Raw{ejson(t, `{"_id": 1, "items": [{"code": 6, "ref": 5}]}`)},
		Aliases: []Alias{{"t_id", "items.ref"}, {"a", "items.code"}, {"t_id_2", "items.code"}}}}).Table("t_items")
	for name, path := range map[string]string{"t_id_2": "code", "T_ID_3": "ref", "a": "code", "ref": "ref", "t_id": "_id"} {
		if c := items.FindColumn(name); c == nil || c.Path != path {
			t.Errorf("t_items: FindColumn(%q) = %+v, want path %s", name, c, path)
		}
	}
	// U+212A KELVIN SIGN does not fold to k under SQLite's ASCII rule, in
	// any step.
	tb = one(`{"_id": 1, "k": {"x": 1}}`, Alias{"kx", "k.x"}, Alias{"kx2", "k.x"})
	for _, name := range []string{"Kx", "Kx2", "K_x"} {
		if c := tb.FindColumn(name); c != nil {
			t.Errorf("FindColumn(%q) = %s, want nil", name, c.Name)
		}
	}
}

// TestNoAliasDDLUnchanged: without aliases, or with aliases that name no
// column, the DDL is byte for byte what it was before aliases.
func TestNoAliasDDLUnchanged(t *testing.T) {
	colls := collidingColls(t)
	if got := Infer("shop", colls).DDL(); got != collidingDDL {
		t.Fatalf("DDL without aliases:\n%s\nwant:\n%s", got, collidingDDL)
	}
	for i := range colls {
		colls[i].Aliases = []Alias{{"nowhere", "no.such.path"}, {"bad name", "Name"}}
	}
	if got := Infer("shop", colls).DDL(); got != collidingDDL {
		t.Fatalf("DDL with aliases that name no column:\n%s\nwant:\n%s", got, collidingDDL)
	}
	s := Infer("shop", colls)
	for _, tb := range s.Tables {
		for _, c := range tb.Columns {
			if c.StoredName != c.Name || c.Alias != "" {
				t.Errorf("%s.%s: stored name %q, alias %q", tb.Name, c.Name, c.StoredName, c.Alias)
			}
		}
	}
}

func TestAliasDDLLoadsInSQLite(t *testing.T) {
	colls := aliasShop(t)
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
	b.WriteString("SELECT _id, city, addr_zip FROM customers ORDER BY _id;\n")
	b.WriteString("SELECT o.id, o.cust, i.sku, i.item_qty, i.lines_price FROM orders AS o JOIN orders_items AS i ON i.orders_id = o.id ORDER BY o.id, i.sku;\n")
	out, err := runSQLite(t, b.String())
	if err != nil {
		t.Fatalf("sqlite3: %v\n%s\nscript:\n%s", err, out, b.String())
	}
	if want := "1|Austin|78701\n2|Berlin|10115\n1|1|S-1|2|2.5\n1|1|S-2|1|1.25\n2|2|S-1|5|4.5\n"; out != want {
		t.Fatalf("sqlite3 output %q, want %q", out, want)
	}
}

// aliasDoer answers Sample's commands for aliasShop, with DOC.ALIAS LIST
// replies in RESP2 or RESP3 shapes as go-redis decodes them. aliasErr,
// when set, is DOC.ALIAS's reply instead.
type aliasDoer struct {
	resp3    bool
	colls    []Collection
	aliasErr error
	sent     [][]string
}

func (f *aliasDoer) coll(ns string) Collection {
	for _, c := range f.colls {
		if c.NS == ns {
			return c
		}
	}
	return Collection{}
}

func (f *aliasDoer) do(_ context.Context, args ...any) (any, error) {
	strs := make([]string, len(args))
	for i, a := range args {
		strs[i] = fmt.Sprint(a)
	}
	f.sent = append(f.sent, strs)
	switch strs[0] {
	case "DOC.COLLECTIONS":
		var nss []any
		for _, c := range f.colls {
			nss = append(nss, c.NS)
		}
		return nss, nil
	case "DOC.STATS":
		return []any{"ns", strs[1], "count", f.coll(strs[1]).Count}, nil
	case "DOC.INDEXES":
		var ixs []any
		for _, p := range f.coll(strs[1]).Indexed {
			ixs = append(ixs, []any{"name", p + "_1", "key", fmt.Sprintf(`{"%s": 1}`, p)})
		}
		return ixs, nil
	case "DOC.ALIAS":
		if f.aliasErr != nil {
			return nil, f.aliasErr
		}
		// LIST replies in ADD order, which aliasShop does not sort.
		as := f.coll(strs[2]).Aliases
		if f.resp3 {
			m := map[any]any{}
			for _, a := range as {
				m[a.Name] = a.Path
			}
			return m, nil
		}
		arr := []any{}
		for _, a := range as {
			arr = append(arr, a.Name, a.Path)
		}
		return arr, nil
	case "DOC.FIND":
		var rows []any
		if strs[4] == `{"_id": 1}` {
			for _, d := range f.coll(strs[1]).Docs {
				rows = append(rows, string(doc.FormatEJSON(d)))
			}
		}
		return []any{int64(0), strs[1], rows}, nil
	}
	return nil, fmt.Errorf("unexpected command %v", strs)
}

func TestSampleAliases(t *testing.T) {
	ctx := context.Background()
	for _, resp3 := range []bool{false, true} {
		f := &aliasDoer{resp3: resp3, colls: aliasShop(t)}
		s, err := Sample(ctx, f.do, "shop", SampleOptions{PerEnd: 5})
		if err != nil {
			t.Fatalf("resp3=%v: %v", resp3, err)
		}
		if got := s.DDL(); got != aliasShopDDL {
			t.Errorf("resp3=%v: DDL:\n%s\nwant:\n%s", resp3, got, aliasShopDDL)
		}
		// DOC.ALIAS LIST follows DOC.INDEXES for each namespace.
		var order []string
		for _, c := range f.sent {
			if c[0] != "DOC.FIND" {
				order = append(order, strings.Join(c, " "))
			}
		}
		want := []string{"DOC.COLLECTIONS shop", "DOC.STATS shop.customers", "DOC.INDEXES shop.customers", "DOC.ALIAS LIST shop.customers",
			"DOC.STATS shop.orders", "DOC.INDEXES shop.orders", "DOC.ALIAS LIST shop.orders"}
		if !slices.Equal(order, want) {
			t.Errorf("resp3=%v: commands %q, want %q", resp3, order, want)
		}
	}
}

func TestSampleAliasErrors(t *testing.T) {
	ctx := context.Background()
	noAliases := aliasShop(t)
	for i := range noAliases {
		noAliases[i].Aliases = nil
	}
	plain := Infer("shop", noAliases).DDL()

	// A server without DOC.ALIAS replies as the command registry does;
	// that means no aliases.
	f := &aliasDoer{colls: aliasShop(t), aliasErr: errors.New("ERR unknown command 'DOC.ALIAS', with args beginning with: 'LIST' 'shop.customers' ")}
	s, err := Sample(ctx, f.do, "shop", SampleOptions{PerEnd: 5})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.DDL(); got != plain {
		t.Errorf("DDL without DOC.ALIAS:\n%s\nwant:\n%s", got, plain)
	}

	for _, tc := range []struct {
		err  error
		want string
	}{
		{errors.New("ERR unknown subcommand 'LIST'. Try DOC.ALIAS HELP."), "DOC.ALIAS LIST shop.customers: ERR unknown subcommand 'LIST'. Try DOC.ALIAS HELP."},
		{errors.New("ERR ns does not exist: shop.customers"), "DOC.ALIAS LIST shop.customers: ERR ns does not exist: shop.customers"},
		{context.DeadlineExceeded, "DOC.ALIAS LIST shop.customers: context deadline exceeded"},
	} {
		f := &aliasDoer{colls: aliasShop(t), aliasErr: tc.err}
		if _, err := Sample(ctx, f.do, "shop", SampleOptions{PerEnd: 5}); err == nil || err.Error() != tc.want || !errors.Is(err, tc.err) {
			t.Errorf("DOC.ALIAS replying %v: Sample error %v, want %q", tc.err, err, tc.want)
		}
	}

	for _, tc := range []struct {
		reply any
		want  string
	}{
		{[]any{"city"}, "odd-length map reply"},
		{[]any{"city", int64(1)}, "alias city: unexpected path int64"},
		{"OK", "unexpected reply string"},
	} {
		if _, err := aliasList(tc.reply); err == nil || err.Error() != tc.want {
			t.Errorf("aliasList(%v) error %v, want %q", tc.reply, err, tc.want)
		}
	}
	for _, empty := range []any{[]any{}, map[any]any{}} {
		if as, err := aliasList(empty); err != nil || as != nil {
			t.Errorf("aliasList(%#v) = %v, %v; want nil, nil", empty, as, err)
		}
	}
}
