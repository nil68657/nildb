package sqlfront

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite the want sections of testdata/parse/*.sql and the gold-*.sql files")

// --- tree dumps -----------------------------------------------------------

// dump writes a statement one clause per line, with expressions as
// S-expressions. With text set, results show their Result.Text.
func dump(s *Select, text bool) string {
	var b strings.Builder
	line := func(parts ...string) {
		b.WriteString(strings.Join(parts, " "))
		b.WriteByte('\n')
	}
	if s.Distinct {
		line("select distinct")
	} else {
		line("select")
	}
	for _, r := range s.Results {
		switch {
		case r.Star && r.Table != nil:
			line("result", showIdent(*r.Table)+".*")
		case r.Star:
			line("result *")
		default:
			parts := []string{"result", sexpr(r.Expr)}
			if r.Alias != nil {
				parts = append(parts, "as", showIdent(*r.Alias))
			}
			if text {
				parts = append(parts, "text="+strconv.Quote(r.Text))
			}
			line(parts...)
		}
	}
	from := []string{"from", showIdent(s.From.Table)}
	if s.From.Alias != nil {
		from = append(from, "as", showIdent(*s.From.Alias))
	}
	line(from...)
	for _, j := range s.From.Joins {
		parts := []string{"join", map[JoinKind]string{JoinInner: "inner", JoinLeft: "left"}[j.Kind], showIdent(j.Table)}
		if j.Alias != nil {
			parts = append(parts, "as", showIdent(*j.Alias))
		}
		line(append(parts, "on", sexpr(j.On))...)
	}
	if s.Where != nil {
		line("where", sexpr(s.Where))
	}
	for _, g := range s.GroupBy {
		line("group by", sexpr(g))
	}
	if s.Having != nil {
		line("having", sexpr(s.Having))
	}
	for _, o := range s.OrderBy {
		parts := []string{"order by", sexpr(o.Expr)}
		if o.Collate != nil {
			parts = append(parts, "collate", showIdent(*o.Collate))
		}
		if o.Desc {
			parts = append(parts, "desc")
		}
		parts = append(parts, map[Nulls]string{NullsFirst: "nulls first", NullsLast: "nulls last"}[o.Nulls])
		line(strings.TrimSpace(strings.Join(parts, " ")))
	}
	if s.Limit != nil {
		line("limit", sexpr(s.Limit))
	}
	if s.Offset != nil {
		line("offset", sexpr(s.Offset))
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// showIdent writes a name in its quote form, independently of the printer.
func showIdent(id Ident) string {
	switch id.Quote {
	case 0:
		return id.Name
	case '[':
		return "[" + id.Name + "]"
	}
	q := string(id.Quote)
	return q + strings.ReplaceAll(id.Name, q, q+q) + q
}

func sexpr(e Expr) string {
	list := func(head string, es ...Expr) string {
		parts := []string{head}
		for _, x := range es {
			if x != nil {
				parts = append(parts, sexpr(x))
			}
		}
		return "(" + strings.Join(parts, " ") + ")"
	}
	not := func(n bool, op string) string {
		if n {
			return "NOT " + op
		}
		return op
	}
	switch x := e.(type) {
	case *Column:
		if x.Table != nil {
			return showIdent(*x.Table) + "." + showIdent(x.Name)
		}
		return showIdent(x.Name)
	case *Literal:
		switch x.Kind {
		case LitInt:
			if v := strconv.FormatInt(x.Int, 10); v != x.Text {
				return x.Text + "=" + v
			}
			return x.Text
		case LitReal:
			if v := strconv.FormatFloat(x.Real, 'g', -1, 64); v != x.Text {
				return "real:" + x.Text + "=" + v
			}
			return "real:" + x.Text
		case LitString:
			return "'" + strings.ReplaceAll(x.Str, "'", "''") + "'"
		case LitNull:
			return "NULL"
		case LitBool:
			return strings.ToUpper(strconv.FormatBool(x.Bool))
		case LitCurrentDate:
			return "CURRENT_DATE"
		case LitCurrentTime:
			return "CURRENT_TIME"
		case LitCurrentTimestamp:
			return "CURRENT_TIMESTAMP"
		}
	case *Unary:
		return list(x.Op, x.X)
	case *Binary:
		return list(x.Op, x.X, x.Y)
	case *In:
		return list(not(x.Not, "IN"), append([]Expr{x.X}, x.List...)...)
	case *Between:
		return list(not(x.Not, "BETWEEN"), x.X, x.Lo, x.Hi)
	case *Like:
		s := list(not(x.Not, x.Op), x.X, x.Pattern)
		if x.Escape != nil {
			s = strings.TrimSuffix(s, ")") + " ESCAPE " + sexpr(x.Escape) + ")"
		}
		return s
	case *IsNull:
		if x.Not {
			return list("IS NOT NULL", x.X)
		}
		return list("IS NULL", x.X)
	case *Call:
		head := "call " + showIdent(x.Name)
		if x.Distinct {
			head += " distinct"
		}
		if x.Star {
			head += " *"
		}
		return list(head, x.Args...)
	case *Case:
		parts := []string{"CASE"}
		if x.Base != nil {
			parts = append(parts, sexpr(x.Base))
		}
		for _, w := range x.Whens {
			parts = append(parts, list("WHEN", w.Cond, w.Then))
		}
		if x.Else != nil {
			parts = append(parts, list("ELSE", x.Else))
		}
		return "(" + strings.Join(parts, " ") + ")"
	case *Cast:
		typ := strconv.Quote(x.Type)
		if len(x.Args) > 0 {
			typ += "(" + strings.Join(x.Args, ",") + ")"
		}
		return list("CAST "+typ, x.X)
	case *Paren:
		return list("paren", x.X)
	}
	return fmt.Sprintf("?%T", e)
}

// describe is what a golden file records for sql: the dump, or the
// refusal with its byte offset.
func describe(sql string) string {
	sel, err := Parse(sql)
	if err != nil {
		e := err.(*Error)
		return fmt.Sprintf("error: %s @%d", e.Msg, e.Pos)
	}
	return dump(sel, true)
}

// --- golden files -----------------------------------------------------------

// A golden file is a description comment on line 1, the SQL, a line
// "-- want:", then the expected describe output with "-- " before each
// line.
type golden struct{ desc, sql, want string }

func readGolden(t *testing.T, path string) golden {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	w := -1
	for i, l := range lines {
		if l == "-- want:" {
			w = i
			break
		}
	}
	if w < 2 || !strings.HasPrefix(lines[0], "-- ") {
		t.Fatalf("%s: want a description line, SQL and a -- want: line", path)
	}
	var want []string
	for _, l := range lines[w+1:] {
		want = append(want, strings.TrimPrefix(l, "-- "))
	}
	return golden{desc: lines[0], sql: strings.Join(lines[1:w], "\n"), want: strings.Join(want, "\n")}
}

func writeGolden(t *testing.T, path string, g golden) {
	t.Helper()
	var b strings.Builder
	b.WriteString(g.desc + "\n" + g.sql + "\n-- want:\n")
	for _, l := range strings.Split(g.want, "\n") {
		b.WriteString("-- " + l + "\n")
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func goldenFiles(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("testdata/parse/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("no testdata/parse/*.sql: %v", err)
	}
	return files
}

func TestParseGolden(t *testing.T) {
	for _, path := range goldenFiles(t) {
		g := readGolden(t, path)
		got := describe(g.sql)
		if *update {
			g.want = got
			writeGolden(t, path, g)
			continue
		}
		if got != g.want {
			t.Errorf("%s\n%s\n got:\n%s\nwant:\n%s", path, g.sql, got, g.want)
		}
	}
}

type question struct {
	ID       string `json:"id"`
	Question string `json:"question"`
	Gold     string `json:"gold"`
}

func readQuestions(t *testing.T) []question {
	t.Helper()
	f, err := os.Open("../../cmd/nlq-eval/questions.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var qs []question
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var q question
		if err := json.Unmarshal(sc.Bytes(), &q); err != nil {
			t.Fatal(err)
		}
		qs = append(qs, q)
	}
	return qs
}

// TestGoldQueries parses every gold query of cmd/nlq-eval. Each has a
// golden file gold-<id>.sql holding the same SQL. Four golds use a
// subquery, which design section 8.2 refuses at parse time.
func TestGoldQueries(t *testing.T) {
	refused := map[string]bool{"q35": true, "q45": true, "q59": true, "q60": true}
	qs := readQuestions(t)
	if len(qs) != 60 {
		t.Fatalf("got %d questions, want 60", len(qs))
	}
	for _, q := range qs {
		path := filepath.Join("testdata", "parse", "gold-"+q.ID+".sql")
		if *update {
			writeGolden(t, path, golden{desc: "-- " + q.ID + ": " + q.Question, sql: q.Gold, want: describe(q.Gold)})
		}
		if g := readGolden(t, path); g.sql != q.Gold {
			t.Errorf("%s holds %q, questions.jsonl has %q", path, g.sql, q.Gold)
		}
		_, err := Parse(q.Gold)
		switch {
		case refused[q.ID]:
			e, ok := err.(*Error)
			if !ok || e.Msg != msgSubquery {
				t.Errorf("%s: got %v, want %q", q.ID, err, msgSubquery)
				continue
			}
			if !strings.HasPrefix(strings.ToUpper(q.Gold[e.Pos:]), "SELECT") || e.Pos == 0 {
				t.Errorf("%s: Pos %d does not point at the inner SELECT", q.ID, e.Pos)
			}
		case err != nil:
			t.Errorf("%s: %v", q.ID, err)
		}
	}
}

// --- refusals ---------------------------------------------------------------

func TestRefusals(t *testing.T) {
	deep := strings.Repeat("(", maxDepth) + "1" + strings.Repeat(")", maxDepth)
	long := "1" + strings.Repeat(" + 1", maxDepth)
	for _, c := range []struct {
		sql string
		msg string
		pos int
	}{
		// Not one SELECT.
		{"", msgNotSelect, 0},
		{"  -- nothing", msgNotSelect, 12},
		{";", msgNotSelect, 0},
		{"INSERT INTO t VALUES (1)", msgNotSelect, 0},
		{"VALUES (1)", msgNotSelect, 0},
		{"EXPLAIN SELECT a FROM t", msgNotSelect, 0},
		{"(SELECT a FROM t)", msgNotSelect, 0},
		{"WITH x AS (SELECT 1) SELECT * FROM x", msgWith, 0},
		{"  with x as (select 1) select * from x", msgWith, 2},
		{"SELECT a FROM t; SELECT b FROM t", msgOneStatement, 17},
		{"SELECT a FROM t;; DROP TABLE t", msgOneStatement, 18},
		{"SELECT a FROM t; garbage", msgOneStatement, 17},
		// Compound SELECTs.
		{"SELECT a FROM t UNION SELECT a FROM u", msgCompound, 16},
		{"SELECT a FROM t UNION ALL SELECT a FROM u", msgCompound, 16},
		{"SELECT a FROM t WHERE a > 1 INTERSECT SELECT a FROM u", msgCompound, 28},
		{"SELECT a FROM t EXCEPT SELECT a FROM u", msgCompound, 16},
		{"SELECT a FROM t ORDER BY a UNION SELECT a FROM u", msgCompound, 27},
		{"SELECT 1 UNION SELECT 2", msgCompound, 9},
		// Subqueries, pointing at the inner SELECT.
		{"SELECT COUNT(*) FROM (SELECT city FROM orders) AS x", msgSubquery, 22},
		{"SELECT * FROM t JOIN (SELECT a FROM u) AS x ON 1", msgSubquery, 22},
		{"SELECT a FROM t WHERE a IN (SELECT b FROM u)", msgSubquery, 28},
		{"SELECT a FROM t WHERE a NOT IN (SELECT b FROM u)", msgSubquery, 32},
		{"SELECT a FROM t WHERE a IN (VALUES (1))", msgSubquery, 28},
		{"SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u)", msgSubquery, 30},
		{"SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u)", msgSubquery, 34},
		{"SELECT (SELECT 1 FROM u) FROM t", msgSubquery, 8},
		{"SELECT a FROM t WHERE a = (WITH x AS (SELECT 1) SELECT * FROM x)", msgSubquery, 27},
		{"SELECT COALESCE((SELECT 1 FROM u), 0) FROM t", msgSubquery, 17},
		{"SELECT a FROM t WHERE a IN ((SELECT 1 FROM u))", msgSubquery, 29},
		// Window functions.
		{"SELECT ROW_NUMBER() OVER (ORDER BY a) FROM t", msgWindow, 20},
		{"SELECT SUM(a) over w FROM t WINDOW w AS (ORDER BY a)", msgWindow, 14},
		{"SELECT a FROM t GROUP BY a WINDOW w AS (ORDER BY a)", msgWindow, 27},
		{"SELECT a FROM t WINDOW w AS (ORDER BY a)", msgWindow, 16},
		// Joins.
		{"SELECT * FROM a NATURAL JOIN b", msgJoin, 16},
		{"SELECT * FROM a RIGHT JOIN b ON a.x = b.x", msgJoin, 16},
		{"SELECT * FROM a FULL OUTER JOIN b ON a.x = b.x", msgJoin, 16},
		{"SELECT * FROM a CROSS JOIN b", msgJoin, 16},
		{"SELECT * FROM a OUTER JOIN b ON 1", msgJoin, 16},
		{"SELECT * FROM a INNER LEFT JOIN b ON 1", msgJoin, 16},
		{"SELECT * FROM a JOIN b USING (id)", msgJoin, 23},
		{"SELECT * FROM a, b WHERE a.x = b.x", msgJoin, 15},
		{"SELECT * FROM a AS x, (SELECT 1)", msgJoin, 20},
		{"SELECT * FROM a JOIN b", msgJoin, 16},
		{"SELECT * FROM a LEFT JOIN b WHERE a.x = 1", msgJoin, 16},
		// Syntax errors quote the token as written.
		{"SELECT FROM t", `syntax error near "FROM"`, 7},
		{"SELECT a FROM", `syntax error near ""`, 13},
		{"SELECT a FROM t WHERE", `syntax error near ""`, 21},
		{"SELECT a, FROM t", `syntax error near "FROM"`, 10},
		{"SELECT a", `syntax error near ""`, 8},
		{"SELECT a FROM t WHERE a = 'open", `syntax error near "'open"`, 26},
		{`SELECT "a FROM t`, `syntax error near ""a FROM t"`, 7},
		{"SELECT [a FROM t", `syntax error near "[a FROM t"`, 7},
		{"SELECT a FROM t WHERE a = ?", `syntax error near "?"`, 26},
		{"SELECT a FROM t WHERE a = :x", `syntax error near ":x"`, 26},
		{"SELECT a FROM t WHERE a = $1", `syntax error near "$1"`, 26},
		{"SELECT a FROM t WHERE a ! = 1", `syntax error near "!"`, 24},
		{"SELECT a FROM t WHERE a << 1", `syntax error near "<<"`, 24},
		{"SELECT a -> 'x' FROM t", `syntax error near "->"`, 9},
		{"SELECT ~a FROM t", `syntax error near "~"`, 7},
		{"SELECT a FROM t WHERE a REGEXP 'x'", `syntax error near "REGEXP"`, 24},
		{"SELECT a FROM t WHERE a MATCH 'x'", `syntax error near "MATCH"`, 24},
		{"SELECT a AS order FROM t", `syntax error near "order"`, 12},
		{"SELECT a left FROM t", `syntax error near "left"`, 9},
		{"SELECT a FROM t LEFT", `syntax error near ""`, 20},
		{"SELECT x'0a' FROM t", `syntax error near "x'0a'"`, 7},
		{"SELECT 12abc FROM t", `syntax error near "12abc"`, 7},
		{"SELECT 1__0 FROM t", `syntax error near "1__0"`, 7},
		{"SELECT 0x10000000000000000 FROM t", `syntax error near "0x10000000000000000"`, 7},
		{"SELECT a FROM main.t", `syntax error near "."`, 18},
		{"SELECT a.b.c FROM t", `syntax error near "."`, 10},
		{"SELECT a.* + 1 FROM t", `syntax error near "+"`, 11},
		{"SELECT a + t.* FROM t", `syntax error near "*"`, 13},
		{"SELECT * x FROM t", `syntax error near "x"`, 9},
		{"SELECT a FROM t t2 t3", `syntax error near "t3"`, 19},
		{"SELECT a FROM t WHERE a = 1 a", `syntax error near "a"`, 28},
		{"SELECT a FROM t WHERE a NOT b", `syntax error near "NOT"`, 24},
		{"SELECT COUNT(DISTINCT *) FROM t", `syntax error near "*"`, 22},
		{"SELECT COUNT(DISTINCT) FROM t", `syntax error near ")"`, 21},
		{"SELECT COUNT(*) FILTER (WHERE a) FROM t", `syntax error near "FILTER"`, 16},
		{"SELECT group_concat(a ORDER BY a) FROM t", `syntax error near "ORDER"`, 22},
		{"SELECT a FROM t WHERE a IN ()", `syntax error near ")"`, 28},
		{"SELECT a FROM t WHERE a IN t", `syntax error near "t"`, 27},
		{"SELECT a FROM t WHERE (a, b) = (1, 2)", `syntax error near ","`, 24},
		{"SELECT a COLLATE NOCASE FROM t", `syntax error near "COLLATE"`, 9},
		{"SELECT a FROM t WHERE a IS DISTINCT FROM 1", `syntax error near "DISTINCT"`, 27},
		{"SELECT a FROM t WHERE a BETWEEN 1 OR 2", `syntax error near "OR"`, 34},
		{"SELECT a FROM t WHERE EXISTS (1)", `syntax error near "EXISTS"`, 22},
		{"SELECT CAST(a) FROM t", `syntax error near ")"`, 13},
		{"SELECT CAST(a AS) FROM t", `syntax error near ")"`, 16},
		{"SELECT CAST(a AS VARCHAR(x)) FROM t", `syntax error near "x"`, 25},
		{"SELECT CAST(a AS DECIMAL(1, 2, 3)) FROM t", `syntax error near ","`, 29},
		{"SELECT cast FROM t", `syntax error near "FROM"`, 12},
		{"SELECT raise(IGNORE) FROM t", `syntax error near "raise"`, 7},
		{"SELECT CASE END FROM t", `syntax error near "FROM"`, 16}, // END is a soft keyword, read as a column
		{"SELECT CASE a END FROM t", `syntax error near "END"`, 14},
		{"SELECT CASE WHEN a THEN b FROM t", `syntax error near "FROM"`, 26},
		{"SELECT a FROM t ORDER BY a NULLS", `syntax error near ""`, 32},
		{"SELECT a FROM t ORDER BY a first", `syntax error near "first"`, 27},
		{"SELECT a FROM t GROUP a", `syntax error near "a"`, 22},
		{"SELECT a FROM t LIMIT", `syntax error near ""`, 21},
		{"SELECT a FROM t LIMIT 1 OFFSET", `syntax error near ""`, 30},
		{"SELECT a FROM t AS", `syntax error near ""`, 18},
		{"SELECT a FROM t AS WHERE", `syntax error near "WHERE"`, 19},
		{"SELECT a FROM (t)", `syntax error near "("`, 14},
		{"SELECT a FROM json_each(x)", `syntax error near "("`, 23},
		{"SELECT a FROM t SELECT b FROM t", `syntax error near "SELECT"`, 16},
		{"SELECT " + deep + " FROM t", `syntax error near "1"`, 7 + maxDepth},
		{"SELECT " + long + " FROM t", `syntax error near "+"`, 7 + 2 + 4*(maxDepth-1)},
	} {
		sel, err := Parse(c.sql)
		e, ok := err.(*Error)
		if !ok {
			t.Errorf("Parse(%.60q) = %v, %v; want error %q", c.sql, sel, err, c.msg)
			continue
		}
		if e.Msg != c.msg || e.Pos != c.pos {
			t.Errorf("Parse(%.60q)\n got %q @%d\nwant %q @%d", c.sql, e.Msg, e.Pos, c.msg, c.pos)
		}
		if e.Error() != e.Msg {
			t.Errorf("Error() = %q, want Msg", e.Error())
		}
	}
	// Just inside the depth limit.
	for _, sql := range []string{
		"SELECT " + strings.Repeat("(", maxDepth-2) + "1" + strings.Repeat(")", maxDepth-2) + " FROM t",
		"SELECT 1" + strings.Repeat(" + 1", maxDepth-2) + " FROM t",
	} {
		if _, err := Parse(sql); err != nil {
			t.Errorf("Parse(%.40q...) = %v", sql, err)
		}
	}
}

// TestErrorTexts checks the binder's refusal texts of design section 8.14.
func TestErrorTexts(t *testing.T) {
	for _, c := range []struct {
		e    *Error
		want string
	}{
		{errNoSuchTable("ordrs", 3), "no such table: ordrs"},
		{errNoSuchColumn("o.totl", 3), "no such column: o.totl"},
		{errAmbiguousColumn("_id", 3), "ambiguous column name: _id"},
		{errAliasInWhere("total_revenue", 3), "aliases in WHERE are not supported: total_revenue"},
		{errMisuseOfAggregate("count", 3), "misuse of aggregate: COUNT()"},
		{errOrderByRange(2, 1, 3), "2nd ORDER BY term out of range - should be between 1 and 1"},
		{errGroupByRange(13, 2, 3), "13th GROUP BY term out of range - should be between 1 and 2"},
		{errFunction("group_concat", 3), "function GROUP_CONCAT is not supported"},
		{errCast("text", 3), "CAST to TEXT is supported only around numbers and date functions"},
		{newError(msgHavingAlone, 3), "HAVING without GROUP BY is not supported"},
		{newError(msgZone, 3), "the localtime and utc modifiers are not supported"},
		{errModifier("+1 fortnight", 3), "date modifier not understood: '+1 fortnight'"},
		{newError(msgLimit, 3), "LIMIT and OFFSET must be non-negative integer constants"},
		{newError(msgStarGroupBy, 3), "SELECT * cannot be combined with GROUP BY"},
		{errLikeDate("created", 3), "LIKE on date column created needs a pattern that is a prefix of YYYY-MM-DDTHH:MM:SSZ"},
	} {
		if c.e.Msg != c.want || c.e.Error() != c.want || c.e.Pos != 3 {
			t.Errorf("got %q @%d, want %q @3", c.e.Msg, c.e.Pos, c.want)
		}
	}
	for k, want := range map[int64]string{0: "0th", 1: "1st", 2: "2nd", 3: "3rd", 4: "4th", 10: "10th", 11: "11th", 12: "12th",
		13: "13th", 21: "21st", 22: "22nd", 23: "23rd", 101: "101st", 111: "111th", 112: "112th", -1: "-1st"} {
		if got := ordinal(k); got != want {
			t.Errorf("ordinal(%d) = %q, want %q", k, got, want)
		}
	}
}

// --- precedence -------------------------------------------------------------

func firstExpr(t *testing.T, expr string) Expr {
	t.Helper()
	sel, err := Parse("SELECT " + expr + " FROM t")
	if err != nil {
		t.Fatalf("Parse(%q): %v", expr, err)
	}
	return sel.Results[0].Expr
}

func TestPrecedence(t *testing.T) {
	for _, c := range []struct{ expr, want string }{
		{"a || b * c", "(* (|| a b) c)"},
		{"a * b || c", "(* a (|| b c))"},
		{"a + b || c", "(+ a (|| b c))"},
		{"a - b - c", "(- (- a b) c)"},
		{"a - (b - c)", "(- a (paren (- b c)))"},
		{"5 % 3 * 2", "(* (% 5 3) 2)"},
		{"a + b * c", "(+ a (* b c))"},
		{"a = b < c", "(= a (< b c))"},
		{"a < b = c", "(= (< a b) c)"},
		{"a = b = c", "(= (= a b) c)"},
		{"a < b < c", "(< (< a b) c)"},
		{"a == b", "(= a b)"},
		{"a != b", "(<> a b)"},
		{"a <> b", "(<> a b)"},
		{"a OR b AND c", "(OR a (AND b c))"},
		{"a AND b OR c", "(OR (AND a b) c)"},
		{"NOT a = b", "(NOT (= a b))"},
		{"NOT a AND b", "(AND (NOT a) b)"},
		{"NOT NOT a", "(NOT (NOT a))"},
		{"a = NOT b", "(= a (NOT b))"},
		{"a = NOT b = c", "(= a (NOT (= b c)))"},
		{"a < NOT b AND c", "(AND (< a (NOT b)) c)"},
		{"1 + NOT 0", "(+ 1 (NOT 0))"},
		{"- - a", "(- (- a))"},
		{"+a", "(+ a)"},
		{"- a || b", "(|| (- a) b)"},
		{"-a * b", "(* (- a) b)"},
		{"- NOT 0 = 1", "(- (NOT (= 0 1)))"},
		{"a IN (1) + 1", "(+ (IN a 1) 1)"},
		{"a = 1 IN (1, 2)", "(IN (= a 1) 1 2)"},
		{"a NOT IN (1)", "(NOT IN a 1)"},
		{"a ISNULL + 1", "(+ (IS NULL a) 1)"},
		{"a NOTNULL < 1", "(< (IS NOT NULL a) 1)"},
		{"a NOT NULL", "(IS NOT NULL a)"},
		{"a IS NULL", "(IS NULL a)"},
		{"a IS NOT NULL", "(IS NOT NULL a)"},
		{"a IS NULL + 1", "(IS a (+ NULL 1))"},
		{"a IS (NULL)", "(IS a (paren NULL))"},
		{"a IS NOT b", "(IS NOT a b)"},
		{"a IS b < c", "(IS a (< b c))"},
		{"a IS NOT b = c", "(= (IS NOT a b) c)"},
		{"a BETWEEN 1 < 2 AND 3", "(BETWEEN a (< 1 2) 3)"},
		{"a BETWEEN 1 AND 2 + 3", "(BETWEEN a 1 (+ 2 3))"},
		{"a BETWEEN 1 AND 2 = 3", "(= (BETWEEN a 1 2) 3)"},
		{"a BETWEEN 1 AND 2 AND b", "(AND (BETWEEN a 1 2) b)"},
		{"a NOT BETWEEN 1 AND 2", "(NOT BETWEEN a 1 2)"},
		{"a BETWEEN NOT b AND c", "(BETWEEN a (NOT b) c)"},
		{"a LIKE 'x' || 'y'", "(LIKE a (|| 'x' 'y'))"},
		{"a LIKE b = c", "(= (LIKE a b) c)"},
		{"a NOT LIKE 'x%' ESCAPE '!'", "(NOT LIKE a 'x%' ESCAPE '!')"},
		{"a GLOB 'x*' = 1", "(= (GLOB a 'x*') 1)"},
		{"a NOT GLOB 'x*'", "(NOT GLOB a 'x*')"},
		{"CASE WHEN a THEN 1 END + 1", "(+ (CASE (WHEN a 1)) 1)"},
		{"CAST(a AS TEXT) || 'x'", `(|| (CAST "TEXT" a) 'x')`},
	} {
		if got := sexpr(firstExpr(t, c.expr)); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.expr, got, c.want)
		}
	}
}

// fullParen writes e with every operator application parenthesised, so
// SQLite evaluates exactly the tree the parser built.
func fullParen(e Expr) string {
	ps := func(es []Expr) string {
		var s []string
		for _, x := range es {
			s = append(s, fullParen(x))
		}
		return strings.Join(s, ", ")
	}
	not := func(n bool) string {
		if n {
			return " NOT"
		}
		return ""
	}
	switch x := e.(type) {
	case *Unary:
		return "(" + x.Op + " " + fullParen(x.X) + ")"
	case *Binary:
		return "(" + fullParen(x.X) + " " + x.Op + " " + fullParen(x.Y) + ")"
	case *In:
		return "(" + fullParen(x.X) + not(x.Not) + " IN (" + ps(x.List) + "))"
	case *Between:
		return "(" + fullParen(x.X) + not(x.Not) + " BETWEEN " + fullParen(x.Lo) + " AND " + fullParen(x.Hi) + ")"
	case *Like:
		s := "(" + fullParen(x.X) + not(x.Not) + " " + x.Op + " " + fullParen(x.Pattern)
		if x.Escape != nil {
			s += " ESCAPE " + fullParen(x.Escape)
		}
		return s + ")"
	case *IsNull:
		if x.Not {
			return "(" + fullParen(x.X) + " IS NOT NULL)"
		}
		return "(" + fullParen(x.X) + " IS NULL)"
	case *Paren:
		return "(" + fullParen(x.X) + ")"
	case *Call:
		return x.Name.Name + "(" + ps(x.Args) + ")"
	case *Case:
		s := "(CASE"
		if x.Base != nil {
			s += " " + fullParen(x.Base)
		}
		for _, w := range x.Whens {
			s += " WHEN " + fullParen(w.Cond) + " THEN " + fullParen(w.Then)
		}
		if x.Else != nil {
			s += " ELSE " + fullParen(x.Else)
		}
		return s + " END)"
	case *Cast:
		return "CAST(" + fullParen(x.X) + " AS " + x.Type + ")"
	}
	return e.String()
}

// sqliteBin returns the sqlite3 binary design section 8.16 prefers, or "".
func sqliteBin() string {
	if _, err := os.Stat("/opt/homebrew/opt/sqlite/bin/sqlite3"); err == nil {
		return "/opt/homebrew/opt/sqlite/bin/sqlite3"
	}
	if p, err := exec.LookPath("sqlite3"); err == nil {
		return p
	}
	return ""
}

// TestPrecedenceMatchesSQLite evaluates each expression in sqlite3 as
// written and as the parser grouped it. Each case is chosen so that a
// different grouping gives a different value.
func TestPrecedenceMatchesSQLite(t *testing.T) {
	bin := sqliteBin()
	if bin == "" {
		t.Skip("no sqlite3")
	}
	exprs := []string{
		"'a' || 1 * 2", "2 + 3 || 4", "2 * 3 || 4", "7 % 4 * 2", "10 - 4 - 3", "2 - 3 * 4",
		"2 < 1 = 0", "1 = 1 < 0", "2 = 1 = 0", "1 < 2 < 3",
		"NOT 1 = 2", "NOT 0 AND 0", "1 = NOT 0", "1 + NOT 0", "- - 5", "- NOT 0 = 1", "NOT 0 = NOT 1",
		"1 OR 1 AND 0", "0 AND 0 OR 1",
		"1 IN (1) + 1", "1 = 2 IN (0)", "2 IN (2) < 3",
		"1 ISNULL + 1", "NULL NOTNULL < 1", "3 IS NULL + 1", "1 IS NOT 2 = 0", "NULL IS NOT NULL",
		"5 BETWEEN 1 < 2 AND 9", "5 BETWEEN 1 AND 2 + 3", "3 BETWEEN 0 AND 2 = 0", "3 NOT BETWEEN 1 AND 2 AND 0",
		"'a' LIKE 'A' || ''", "1 LIKE 2 = 0", "'ab' GLOB 'a' || '*'", "'a%' LIKE 'a!%' ESCAPE '!' = 1",
		"CASE 1 WHEN 1 THEN 2 END + 1", "CAST(1 AS TEXT) || 2", "- '3' * 2",
	}
	var script strings.Builder
	for _, e := range exprs {
		x := firstExpr(t, e)
		fmt.Fprintf(&script, "SELECT quote(%s), quote(%s);\n", e, fullParen(x))
	}
	out, err := exec.Command(bin, ":memory:", script.String()).CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v\n%s", bin, err, out)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != len(exprs) {
		t.Fatalf("got %d lines from sqlite3, want %d:\n%s", len(lines), len(exprs), out)
	}
	for i, l := range lines {
		if v := strings.SplitN(l, "|", 2); len(v) != 2 || v[0] != v[1] {
			t.Errorf("%s: sqlite3 gives %s as written and as parsed (%s)", exprs[i], l, fullParen(firstExpr(t, exprs[i])))
		}
	}
}

// --- shapes and spans -------------------------------------------------------

func walkExpr(e Expr, fn func(Expr)) {
	if e == nil {
		return
	}
	fn(e)
	each := func(es ...Expr) {
		for _, x := range es {
			walkExpr(x, fn)
		}
	}
	switch x := e.(type) {
	case *Unary:
		each(x.X)
	case *Binary:
		each(x.X, x.Y)
	case *In:
		each(append([]Expr{x.X}, x.List...)...)
	case *Between:
		each(x.X, x.Lo, x.Hi)
	case *Like:
		each(x.X, x.Pattern, x.Escape)
	case *IsNull:
		each(x.X)
	case *Call:
		each(x.Args...)
	case *Case:
		each(x.Base, x.Else)
		for _, w := range x.Whens {
			each(w.Cond, w.Then)
		}
	case *Cast:
		each(x.X)
	case *Paren:
		each(x.X)
	}
}

// topExprs lists the expressions a statement holds directly.
func topExprs(s *Select) []Expr {
	var es []Expr
	for _, r := range s.Results {
		if r.Expr != nil {
			es = append(es, r.Expr)
		}
	}
	for _, j := range s.From.Joins {
		es = append(es, j.On)
	}
	es = append(es, s.Where, s.Having, s.Limit, s.Offset)
	es = append(es, s.GroupBy...)
	for _, o := range s.OrderBy {
		es = append(es, o.Expr)
	}
	return es
}

func idents(s *Select) []Ident {
	var ids []Ident
	add := func(p *Ident) {
		if p != nil {
			ids = append(ids, *p)
		}
	}
	for _, r := range s.Results {
		add(r.Table)
		add(r.Alias)
	}
	ids = append(ids, s.From.Table)
	add(s.From.Alias)
	for _, j := range s.From.Joins {
		ids = append(ids, j.Table)
		add(j.Alias)
	}
	for _, o := range s.OrderBy {
		add(o.Collate)
	}
	for _, e := range topExprs(s) {
		walkExpr(e, func(e Expr) {
			switch x := e.(type) {
			case *Column:
				add(x.Table)
				ids = append(ids, x.Name)
			case *Call:
				ids = append(ids, x.Name)
			}
		})
	}
	return ids
}

// checkSpans checks that every node's span holds exactly that node: an
// expression's text parses back to the same expression, an identifier's
// text lexes to one token with the same name, and each result's Text is
// its expression text plus what SQLite keeps up to the next token.
func checkSpans(t *testing.T, sql string, s *Select) {
	t.Helper()
	if !strings.EqualFold(sql[s.Pos:s.Pos+6], "SELECT") {
		t.Errorf("%q: Select.Pos %d does not point at SELECT", sql, s.Pos)
	}
	if again, err := Parse(sql[s.Pos:s.End]); err != nil || dump(again, false) != dump(s, false) {
		t.Errorf("%q: Select span %q does not parse to the same tree: %v", sql, sql[s.Pos:s.End], err)
	}
	for _, e := range topExprs(s) {
		walkExpr(e, func(e Expr) {
			pos, end := e.Bounds()
			text := sql[pos:end]
			x, err := Parse("SELECT " + text + " FROM t")
			if err != nil || len(x.Results) != 1 || sexpr(x.Results[0].Expr) != sexpr(e) {
				t.Errorf("%q: span %q of %s does not parse back to it (%v)", sql, text, sexpr(e), err)
			}
		})
	}
	for _, id := range idents(s) {
		toks := lex(sql[id.Pos:id.End])
		if len(toks) != 2 {
			t.Errorf("%q: ident span %q is not one token", sql, sql[id.Pos:id.End])
			continue
		}
		if got := identOf(toks[0]); got.Name != id.Name || got.Quote != id.Quote {
			t.Errorf("%q: ident span %q gives %q/%q, want %q/%q", sql, sql[id.Pos:id.End], got.Name, got.Quote, id.Name, id.Quote)
		}
	}
	for _, r := range s.Results {
		if r.Expr == nil {
			continue
		}
		pos, end := r.Expr.Bounds()
		if r.Pos != pos || !strings.HasPrefix(r.Text, sql[pos:end]) {
			t.Errorf("%q: result text %q does not start with its expression %q", sql, r.Text, sql[pos:end])
		}
	}
}

// corpus returns every SQL text of the golden files that parses.
func corpus(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, path := range goldenFiles(t) {
		g := readGolden(t, path)
		if _, err := Parse(g.sql); err == nil {
			out = append(out, g.sql)
		}
	}
	return out
}

func TestSpans(t *testing.T) {
	for _, sql := range corpus(t) {
		sel, _ := Parse(sql)
		checkSpans(t, sql, sel)
	}
}

func TestResultText(t *testing.T) {
	sel, err := Parse("SELECT  COUNT( * )  /* n */ , o.total -- t\n , total*2 x, a AS b FROM orders o")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range sel.Results {
		got = append(got, r.Text)
	}
	// SQLite labels the first column "COUNT( * )  /* n */": the text runs
	// to the next token. Checked with Python's sqlite3 cursor.description.
	want := []string{"COUNT( * )  /* n */", "o.total -- t", "total*2", "a"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("got %q, want %q", got, want)
	}
}

// --- round trip -------------------------------------------------------------

// roundTrip checks that the printed form of sql parses to the same tree
// and prints the same text again.
func roundTrip(t *testing.T, sql string) {
	t.Helper()
	sel, err := Parse(sql)
	if err != nil {
		return
	}
	out := sel.String()
	again, err := Parse(out)
	if err != nil {
		t.Errorf("%q printed as %q, which does not parse: %v", sql, out, err)
		return
	}
	if a, b := dump(sel, false), dump(again, false); a != b {
		t.Errorf("%q printed as %q, which parses to another tree:\n%s\n---\n%s", sql, out, a, b)
	}
	if out2 := again.String(); out2 != out {
		t.Errorf("printing is not stable: %q then %q", out, out2)
	}
}

func TestRoundTrip(t *testing.T) {
	for _, sql := range corpus(t) {
		roundTrip(t, sql)
	}
}

func TestCanonical(t *testing.T) {
	for _, c := range []struct{ sql, want string }{
		{"select all a from t", "SELECT a FROM t"},
		{"select distinct a year, count(*) count from t o group by year order by count asc", "SELECT DISTINCT a AS year, count(*) AS count FROM t AS o GROUP BY year ORDER BY count"},
		{"SELECT a 'x y' FROM t 'z'", "SELECT a AS 'x y' FROM t AS 'z'"},
		{"SELECT a FROM t LIMIT 5, 10", "SELECT a FROM t LIMIT 10 OFFSET 5"},
		{"SELECT a FROM t INNER JOIN u ON 1 LEFT OUTER JOIN v ON 1", "SELECT a FROM t JOIN u ON 1 LEFT JOIN v ON 1"},
		{"SELECT a FROM t WHERE a == 1 AND b != 2 AND c ISNULL AND d NOTNULL AND e NOT NULL", "SELECT a FROM t WHERE a = 1 AND b <> 2 AND c IS NULL AND d IS NOT NULL AND e IS NOT NULL"},
		{"SELECT a ISNULL + 1, a NOTNULL < 1, a IN (1) + 1 FROM t", "SELECT a ISNULL + 1, a NOTNULL < 1, a IN (1) + 1 FROM t"},
		{"SELECT a = NOT b, - -a, -(-a), NOT NOT a, - NOT a = b FROM t", "SELECT a = NOT b, - -a, -(-a), NOT NOT a, -NOT a = b FROM t"},
		{"SELECT \"a\"\"b\", [c d], `e``f` FROM t", "SELECT \"a\"\"b\", [c d], `e``f` FROM t"},
		{"SELECT CAST(a AS  double   precision), CAST(b AS decimal( 10 , -2 )) FROM t", "SELECT CAST(a AS double precision), CAST(b AS decimal(10, -2)) FROM t"},
		{"SELECT a FROM t ORDER BY a COLLATE nocase DESC NULLS LAST, b NULLS FIRST", "SELECT a FROM t ORDER BY a COLLATE nocase DESC NULLS LAST, b NULLS FIRST"},
		{"select a from t where x between 1 and 2 and y not like 'a!%' escape '!';;", "SELECT a FROM t WHERE x BETWEEN 1 AND 2 AND y NOT LIKE 'a!%' ESCAPE '!'"},
	} {
		sel, err := Parse(c.sql)
		if err != nil {
			t.Errorf("Parse(%q): %v", c.sql, err)
			continue
		}
		if got := sel.String(); got != c.want {
			t.Errorf("%q\n got %q\nwant %q", c.sql, got, c.want)
		}
		roundTrip(t, c.sql)
	}
}

// TestPrinterHandBuilt prints trees the parser never builds and checks
// that the output reads back with the same meaning.
func TestPrinterHandBuilt(t *testing.T) {
	col := func(n string) Expr { return &Column{Name: Ident{Name: n}} }
	num := func(v int64) Expr { return &Literal{Kind: LitInt, Int: v} }
	for _, c := range []struct {
		e    Expr
		want string
	}{
		{&Binary{Op: "*", X: &Binary{Op: "+", X: col("a"), Y: col("b")}, Y: col("c")}, "(a + b) * c"},
		{&Binary{Op: "=", X: &Unary{Op: "NOT", X: col("a")}, Y: col("b")}, "(NOT a) = b"},
		{&Binary{Op: "IS", X: col("a"), Y: &Literal{Kind: LitNull}}, "a IS (NULL)"},
		{&Binary{Op: "IS", X: col("a"), Y: &Unary{Op: "NOT", X: col("b")}}, "a IS (NOT b)"},
		{&Binary{Op: "+", X: col("a"), Y: &In{X: col("b"), List: []Expr{num(1)}}}, "a + (b IN (1))"},
		{&Binary{Op: "<", X: &Between{X: col("a"), Lo: num(1), Hi: num(2)}, Y: num(3)}, "(a BETWEEN 1 AND 2) < 3"},
		{&Binary{Op: "+", X: &IsNull{X: col("a")}, Y: &IsNull{X: col("b"), Not: true}}, "a ISNULL + (b IS NOT NULL)"},
		{&Unary{Op: "-", X: num(-5)}, "-0xfffffffffffffffb"},
		{&Unary{Op: "-", X: &Unary{Op: "-", X: col("a")}}, "- -a"},
		{&Column{Name: Ident{Name: "my col"}}, `"my col"`},
		{&Column{Name: Ident{Name: "select"}}, `"select"`},
		{&Column{Name: Ident{Name: "a]b", Quote: '['}}, `"a]b"`},
		{&Literal{Kind: LitString, Str: "it's"}, "'it''s'"},
		{&Literal{Kind: LitReal, Real: 2}, "2.0"},
		{&Literal{Kind: LitReal, Real: -1.5}, "-1.5"},
		{&Cast{X: col("a"), Type: "my type"}, "CAST(a AS my type)"},
		{&Cast{X: col("a"), Type: "x(y"}, `CAST(a AS "x(y")`},
	} {
		got := c.e.String()
		if got != c.want {
			t.Errorf("got %q, want %q", got, c.want)
		}
		if _, err := Parse("SELECT " + got + " FROM t"); err != nil {
			t.Errorf("%q does not parse: %v", got, err)
		}
	}
}

// --- generated expressions --------------------------------------------------

// genExpr writes a random expression from the grammar of design section
// 8.2. atoms holds the operands to use. Some outputs do not parse (an AND
// inside a BETWEEN bound ends the bound); callers skip those.
func genExpr(r *rand.Rand, depth int, atoms []string) string {
	if depth <= 0 || r.IntN(4) == 0 {
		return atoms[r.IntN(len(atoms))]
	}
	g := func() string { return genExpr(r, depth-1, atoms) }
	not := func() string {
		if r.IntN(2) == 0 {
			return " NOT"
		}
		return ""
	}
	ops := []string{"OR", "AND", "=", "==", "<>", "!=", "IS", "IS NOT", "<", "<=", ">", ">=", "+", "-", "*", "/", "%", "||"}
	switch r.IntN(12) {
	case 0:
		return []string{"NOT ", "-", "- ", "+"}[r.IntN(4)] + g()
	case 1, 2, 3:
		return g() + " " + ops[r.IntN(len(ops))] + " " + g()
	case 4:
		return g() + []string{" ISNULL", " NOTNULL", " NOT NULL", " IS NULL", " IS NOT NULL"}[r.IntN(5)]
	case 5:
		return g() + not() + " IN (" + g() + ", " + g() + ")"
	case 6:
		return g() + not() + " BETWEEN " + g() + " AND " + g()
	case 7:
		s := g() + not() + []string{" LIKE ", " GLOB "}[r.IntN(2)] + g()
		if r.IntN(3) == 0 {
			s += " ESCAPE " + g()
		}
		return s
	case 8:
		return "(" + g() + ")"
	case 9:
		return []string{"coalesce(" + g() + ", " + g() + ")", "abs(" + g() + ")", "max(" + g() + ", " + g() + ")"}[r.IntN(3)]
	case 10:
		s := "CASE"
		if r.IntN(2) == 0 {
			s += " " + g()
		}
		s += " WHEN " + g() + " THEN " + g()
		if r.IntN(2) == 0 {
			s += " ELSE " + g()
		}
		return s + " END"
	}
	return "CAST(" + g() + " AS " + []string{"INTEGER", "REAL", "TEXT"}[r.IntN(3)] + ")"
}

func TestGeneratedRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 3))
	atoms := []string{"a", "t.b", `"c d"`, "[e]", "1", "2.5", "'s'", "NULL", "TRUE", "key"}
	parsed := 0
	for i := 0; i < 20000; i++ {
		sql := "SELECT " + genExpr(r, 5, atoms) + " FROM t WHERE " + genExpr(r, 3, atoms)
		sel, err := Parse(sql)
		if err != nil {
			continue
		}
		parsed++
		roundTrip(t, sql)
		checkSpans(t, sql, sel)
		if t.Failed() {
			return
		}
	}
	if parsed < 10000 {
		t.Errorf("only %d of 20000 generated statements parsed", parsed)
	}
}

// TestGeneratedMatchesSQLite evaluates random constant expressions in
// sqlite3 as written and as the parser grouped them. A statement SQLite
// refuses prints no row and is skipped.
func TestGeneratedMatchesSQLite(t *testing.T) {
	bin := sqliteBin()
	if bin == "" {
		t.Skip("no sqlite3")
	}
	r := rand.New(rand.NewPCG(5, 8))
	atoms := []string{"0", "1", "2", "3", "-1", "2.5", "'a'", "'1'", "NULL"}
	var script strings.Builder
	exprs := map[string]string{}
	for i := 0; len(exprs) < 3000; i++ {
		e := genExpr(r, 4, atoms)
		sel, err := Parse("SELECT " + e + " FROM t")
		if err != nil {
			continue
		}
		id := strconv.Itoa(i)
		exprs[id] = e
		fmt.Fprintf(&script, "SELECT %s, quote(%s), quote(%s);\n", id, e, fullParen(sel.Results[0].Expr))
	}
	// Through stdin, sqlite3 reports a failing statement and goes on; as an
	// argument it would stop at the first.
	cmd := exec.Command(bin, ":memory:")
	cmd.Stdin = strings.NewReader(script.String())
	out, _ := cmd.Output()
	compared := 0
	for _, l := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		v := strings.SplitN(l, "|", 3)
		if len(v) != 3 {
			continue
		}
		compared++
		if v[1] != v[2] {
			t.Errorf("%s: sqlite3 gives %s as written and %s as parsed", exprs[v[0]], v[1], v[2])
		}
	}
	if compared < 2000 {
		t.Errorf("sqlite3 evaluated only %d of %d expressions", compared, len(exprs))
	}
}

// --- fuzzing ----------------------------------------------------------------

// FuzzParse checks that Parse never panics, that a refusal points inside
// the input, and that whatever parses survives the round trip.
func FuzzParse(f *testing.F) {
	files, _ := filepath.Glob("testdata/parse/*.sql")
	sort.Strings(files)
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			f.Fatal(err)
		}
		lines := strings.Split(string(b), "\n")
		for i, l := range lines {
			if l == "-- want:" {
				f.Add(strings.Join(lines[1:i], "\n"))
				break
			}
		}
	}
	f.Add("SELECT a = NOT b ISNULL + - -1 || x'' FROM t")
	f.Fuzz(func(t *testing.T, sql string) {
		sel, err := Parse(sql)
		if err != nil {
			e, ok := err.(*Error)
			if !ok || e.Msg == "" || e.Pos < 0 || e.Pos > len(sql) {
				t.Fatalf("Parse(%q): bad error %#v", sql, err)
			}
			return
		}
		roundTrip(t, sql)
		checkSpans(t, sql, sel)
	})
}
