package sqlfront

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/nlq"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// resSchema is t(_id, a, b, x), as in L3 F1.4, plus a collection Mixed
// whose fields Tier and tier render as Tier and tier_2.
func resSchema(t testing.TB) *nlq.Schema {
	t.Helper()
	row := func(id, a, b, x int32) bson.D {
		return bson.D{{Key: "_id", Value: id}, {Key: "a", Value: a}, {Key: "b", Value: b}, {Key: "x", Value: x}}
	}
	return nlq.Infer("res", []nlq.Collection{
		{NS: "res.t", Docs: raws(t, row(1, 1, 10, 300), row(2, 2, 20, 100), row(3, 3, 30, 200))},
		{NS: "res.Mixed", Docs: raws(t, bson.D{{Key: "_id", Value: int32(1)}, {Key: "Tier", Value: "a"}, {Key: "tier", Value: "b"}})},
	})
}

func compileErr(t *testing.T, s *nlq.Schema, sql string, o Options) string {
	t.Helper()
	_, err := Compile(sql, s, o)
	if err == nil {
		return ""
	}
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("%s: %T is not an *Error", sql, err)
	}
	if e.Pos < -1 || e.Pos > len(sql) {
		t.Errorf("%s: position %d outside the statement", sql, e.Pos)
	}
	return e.Msg
}

// TestBindRefusals checks each binder and translator refusal against its
// design section 8.14 text, or SQLite's own text where 8.14 has none.
func TestBindRefusals(t *testing.T) {
	res, shop := resSchema(t), shopSchema(t)
	o := DefaultOptions()
	for _, tc := range []struct {
		s        *nlq.Schema
		sql, msg string
	}{
		{res, "SELECT a+b AS y FROM t WHERE y > 20", "aliases in WHERE are not supported: y"},
		{res, "SELECT SUM(b) AS s FROM t WHERE s > 1", "misuse of aggregate: SUM()"},
		{res, "SELECT a FROM t WHERE COUNT(*) > 1", "misuse of aggregate: COUNT()"},
		{res, "SELECT SUM(MAX(a)) FROM t", "misuse of aggregate: MAX()"},
		{res, "SELECT a, COUNT(*) FROM t GROUP BY 2", "aggregate functions are not allowed in the GROUP BY clause"},
		{res, "SELECT a+1 AS z, z*2 FROM t", "no such column: z"},
		{res, "SELECT a FROM t ORDER BY 2", "1st ORDER BY term out of range - should be between 1 and 1"},
		{res, "SELECT a FROM t ORDER BY -1", "1st ORDER BY term out of range - should be between 1 and 1"},
		{res, "SELECT a, b FROM t ORDER BY a, 5", "2nd ORDER BY term out of range - should be between 1 and 2"},
		{res, "SELECT a, b FROM t GROUP BY a, 0", "2nd GROUP BY term out of range - should be between 1 and 2"},
		{res, "SELECT t.a FROM t AS o", "no such column: t.a"},
		{res, "SELECT o.nope FROM t AS o", "no such column: o.nope"},
		{res, "SELECT a FROM nope", "no such table: nope"},
		{res, "SELECT nope.* FROM t", "no such table: nope"},
		{res, "SELECT * FROM t GROUP BY a", "SELECT * cannot be combined with GROUP BY"},
		{res, "SELECT a FROM t HAVING a > 1", "HAVING without GROUP BY is not supported"},
		{res, "SELECT a FROM t LIMIT -1", "LIMIT and OFFSET must be non-negative integer constants"},
		{res, "SELECT a FROM t LIMIT 1.5", "LIMIT and OFFSET must be non-negative integer constants"},
		{res, "SELECT a FROM t LIMIT a", "LIMIT and OFFSET must be non-negative integer constants"},
		{res, "SELECT a FROM t LIMIT 2 OFFSET -1", "LIMIT and OFFSET must be non-negative integer constants"},
		{res, "SELECT length(a) FROM t", "function LENGTH is not supported"},
		{res, "SELECT a FROM t WHERE substr(a, 2) = '1'", "function SUBSTR is not supported"},
		{res, "SELECT max(a, b) FROM t", "function MAX is not supported"},
		{res, "SELECT coalesce(a) FROM t", "wrong number of arguments to function coalesce()"},
		{res, "SELECT sum(*) FROM t", "wrong number of arguments to function sum()"},
		{res, "SELECT CAST(a AS TEXT) FROM t", "CAST to TEXT is supported only around numbers and date functions"},
		{res, "SELECT a FROM t ORDER BY a COLLATE nocasex", "no such collation sequence: nocasex"},
		{res, "SELECT SUM(DISTINCT a) FROM t", "SUM(DISTINCT ...) is not supported"},
		{res, "SELECT a FROM t WHERE a LIKE b", "function LIKE is not supported"},
		{res, "SELECT a FROM t WHERE a LIKE 'x' ESCAPE 'ab'", "ESCAPE expression must be a single character"},
		{res, `SELECT "nope" FROM t`, ""}, // the fallback reads it as a string
		{shop, "SELECT date(created, 'localtime') FROM orders", "the localtime and utc modifiers are not supported"},
		{shop, "SELECT COUNT(*) FROM orders WHERE created > date('now', 'utc')", "the localtime and utc modifiers are not supported"},
		{shop, "SELECT COUNT(*) FROM orders WHERE created > date('now', '+1 fortnight')", "date modifier not understood: '+1 fortnight'"},
		{shop, "SELECT COUNT(*) FROM orders WHERE created LIKE '%03%'", "LIKE on date column created needs a pattern that is a prefix of YYYY-MM-DDTHH:MM:SSZ"},
		{shop, "SELECT COUNT(*) FROM orders WHERE created LIKE '2026/03%'", "LIKE on date column created needs a pattern that is a prefix of YYYY-MM-DDTHH:MM:SSZ"},
		{shop, "SELECT o.total FROM orders o JOIN customers c ON c._id = o.customer_id", msgJoin},
		{shop, "SELECT 1 FROM orders o JOIN orders_items i ON o.customer_id = i.orders_id", msgJoin},
		{shop, "SELECT 1 FROM orders_items i JOIN orders_items j ON i.orders_id = j.orders_id", msgJoin},
		{shop, "SELECT 1 FROM orders o JOIN orders_items i ON o._id = i.orders_id JOIN orders_items j ON o._id = j.orders_id", msgJoin},
		{shop, "SELECT sku FROM orders o JOIN orders_items i ON o._id = i.orders_id AND i.qty > 1", msgJoin},
	} {
		if got := compileErr(t, tc.s, tc.sql, o); got != tc.msg {
			t.Errorf("%s:\n  got  %q\n  want %q", tc.sql, got, tc.msg)
		}
	}
}

// TestCaseFolding checks that table, column, alias and qualifier names
// match ignoring ASCII case in every quote form (design section 8.4),
// and that the case-unique DDL keeps Tier and tier apart.
func TestCaseFolding(t *testing.T) {
	s := resSchema(t)
	o := DefaultOptions()
	for _, sql := range []string{
		`SELECT "A", [B], ` + "`X`" + `, A FROM T`,
		"SELECT T1.A FROM t AS t1 ORDER BY T1.x",
		"SELECT a AS MyCol FROM t ORDER BY mycol",
		"SELECT tier, TIER_2 FROM mixed",
	} {
		if _, err := Compile(sql, s, o); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
	tr, err := Compile("SELECT TIER, Tier_2 FROM MIXED", s, o)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(tr.Fields, ","); got != "Tier,tier" {
		t.Errorf("Tier and tier_2 read paths %s", got)
	}
	if got := strings.Join(tr.Columns, ","); got != "TIER,Tier_2" {
		t.Errorf("labels %s, want the names as written", got)
	}
}

// TestDoubleQuoteFallback runs XiYan-7B's three double-quoted queries
// (L3 F3.10: q08, q24, q37) and status = "status".
func TestDoubleQuoteFallback(t *testing.T) {
	s := shopSchema(t)
	o := DefaultOptions()
	for _, tc := range []struct{ dq, sq string }{
		{`SELECT COUNT(*) FROM customers WHERE STRFTIME('%Y', signup) = "2025"`, `SELECT COUNT(*) FROM customers WHERE STRFTIME('%Y', signup) = '2025'`},
		{`SELECT COUNT(*) FROM orders WHERE STRFTIME('%Y', created) = "2026"`, `SELECT COUNT(*) FROM orders WHERE STRFTIME('%Y', created) = '2026'`},
		{`SELECT SUM(qty * price) FROM orders_items WHERE sku = "SKU-012"`, `SELECT SUM(qty * price) FROM orders_items WHERE sku = 'SKU-012'`},
	} {
		dq, err := Compile(tc.dq, s, o)
		if err != nil {
			t.Fatalf("%s: %v", tc.dq, err)
		}
		sq, err := Compile(tc.sq, s, o)
		if err != nil {
			t.Fatal(err)
		}
		if a, b := strings.Join(dq.Command(RouteAnalytic), " "), strings.Join(sq.Command(RouteAnalytic), " "); a != b {
			t.Errorf("%s\n  translates to %s\n  not to       %s", tc.dq, a, b)
		}
		if len(dq.Warnings) != 1 || dq.Warnings[0].Code != "dq-literal" || !strings.Contains(dq.Warnings[0].Msg, "names no column") {
			t.Errorf("%s: warnings %v", tc.dq, dq.Warnings)
		}
		off := o
		off.DoubleQuoteFallback = false
		if _, err := Compile(tc.dq, s, off); err == nil || !strings.HasPrefix(err.Error(), "no such column: ") {
			t.Errorf("%s with the fallback off: %v", tc.dq, err)
		}
	}
	tr, err := Compile(`SELECT COUNT(*) FROM orders WHERE status = "status"`, s, o)
	if err != nil {
		t.Fatal(err)
	}
	if tr.Kind != KindAggregate || !strings.Contains(arrayJSON(tr.Pipeline), `{"$eq":["$status","$status"]}`) {
		t.Errorf(`status = "status" should compare the column with itself: %q`, tr.Command(RouteOLTP))
	}
	if len(tr.Warnings) != 1 || !strings.Contains(tr.Warnings[0].Msg, "names column status") {
		t.Errorf("warnings %v", tr.Warnings)
	}
}

// TestResolutionOrder checks the resolution table of design section 8.4 on
// the bound tree, without running anything.
func TestResolutionOrder(t *testing.T) {
	s := resSchema(t)
	bind := func(sql string) *Bound {
		t.Helper()
		sel, err := Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		b, err := Bind(sel, s, DefaultOptions())
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return b
	}
	col := func(n node) string {
		c, ok := n.(*colRef)
		if !ok {
			return "expr"
		}
		return c.col.Name
	}
	if b := bind("SELECT a AS x FROM t WHERE x > 2"); col(b.where.(*binaryNode).x) != "x" {
		t.Error("WHERE x did not bind the input column x")
	}
	if b := bind("SELECT a AS x FROM t ORDER BY x"); b.orderBy[0].result != 0 {
		t.Error("ORDER BY x did not pick the alias")
	}
	if b := bind("SELECT a AS x FROM t ORDER BY x+0"); b.orderBy[0].result != -1 || col(b.orderBy[0].expr.(*binaryNode).x) != "x" {
		t.Error("ORDER BY x+0 did not bind the input column x")
	}
	if b := bind("SELECT a*2 AS y FROM t ORDER BY y+0"); col(b.orderBy[0].expr.(*binaryNode).x) != "expr" {
		t.Error("ORDER BY y+0 did not substitute the alias")
	}
	if b := bind("SELECT a%2 AS x, COUNT(*) FROM t GROUP BY x"); col(b.groupBy[0]) != "x" {
		t.Error("GROUP BY x did not bind the input column x")
	}
	if b := bind("SELECT a%2 AS par FROM t GROUP BY par"); col(b.groupBy[0]) != "expr" {
		t.Error("GROUP BY par did not substitute the alias")
	}
	if b := bind("SELECT a, b FROM t GROUP BY 2"); col(b.groupBy[0]) != "b" {
		t.Error("GROUP BY 2 did not pick the second result")
	}
	if b := bind("SELECT a+1, b FROM t ORDER BY a+1"); b.orderBy[0].result != 0 {
		t.Error("ORDER BY a+1 did not match the result expression")
	}
	if b := bind("SELECT a, SUM(b) AS s FROM t GROUP BY a HAVING s > 15"); !hasAggregate(b.having) {
		t.Error("HAVING s did not substitute the aggregate")
	}
}

// TestCompileGenerated sends random expressions over the shop schema
// through every clause. Each statement must translate or be refused with
// an *Error; a panic of any other kind, an internal error, or a
// translation whose command is not valid Extended JSON fails.
func TestCompileGenerated(t *testing.T) {
	s := shopSchema(t)
	r := rand.New(rand.NewPCG(5, 8))
	atoms := []string{"total", "qty", "status", "created", "o.city", "1", "0", "2.5", "'2026-03-01'", "'paid'", "NULL",
		"TRUE", "COUNT(*)", "SUM(total)", "strftime('%Y', created)", "date(created)", `"paid"`, "_id"}
	shapes := []string{
		"SELECT %s FROM orders o WHERE %s",
		"SELECT status, %s FROM orders o GROUP BY status HAVING %s",
		"SELECT %s FROM orders o ORDER BY %s LIMIT 3",
		"SELECT DISTINCT %s FROM orders o WHERE %s",
		"SELECT %s, COUNT(*) FROM orders o GROUP BY 1 ORDER BY %s",
		"SELECT %s FROM orders o JOIN orders_items i ON o._id = i.orders_id WHERE %s",
	}
	translated := 0
	for i := 0; i < 20000; i++ {
		sql := fmt.Sprintf(shapes[i%len(shapes)], genExpr(r, 3, atoms), genExpr(r, 3, atoms))
		tr, err := Compile(sql, s, DefaultOptions())
		if err != nil {
			var e *Error
			if !errors.As(err, &e) || strings.HasPrefix(e.Msg, "internal error") {
				t.Fatalf("%s: %v", sql, err)
			}
			continue
		}
		translated++
		for _, route := range []Route{RouteOLTP, RouteAnalytic} {
			for _, arg := range tr.Command(route)[2:] {
				if strings.HasPrefix(arg, "{") || strings.HasPrefix(arg, "[") {
					var raw bson.Raw
					if err := bson.UnmarshalExtJSON([]byte(`{"a":`+arg+`}`), false, &raw); err != nil {
						t.Fatalf("%s: argument %s is not Extended JSON: %v", sql, arg, err)
					}
				}
			}
		}
	}
	if translated < 2000 {
		t.Errorf("only %d of 20000 generated statements translated", translated)
	}
}
