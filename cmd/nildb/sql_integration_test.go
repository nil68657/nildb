package main

// SQL over time-series collections (design sections 8 and 10.2): the
// relational view nlq.Sample infers from a running server, and SQL that
// sqlfront compiles against it and NilDB runs.

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/sqlfront"
)

func sampleDB(t testing.TB, rdb *goredis.Client, db string) *nlq.Schema {
	t.Helper()
	do := func(ctx context.Context, args ...any) (any, error) { return rdb.Do(ctx, args...).Result() }
	s, err := nlq.Sample(context.Background(), do, db, nlq.SampleOptions{})
	if err != nil {
		t.Fatalf("nlq.Sample %s: %v", db, err)
	}
	return s
}

// hasColumns fails the test unless table tbl of s exists for ns and has a
// column for every path, named as the SQL names give.
func hasColumns(t testing.TB, s *nlq.Schema, tbl, ns string, cols map[string]string) *nlq.Table {
	t.Helper()
	tb := s.FindTable(tbl)
	if tb == nil || tb.NS != ns {
		t.Fatalf("the sampled schema has no table %s for %s:\n%s", tbl, ns, s.DDL())
	}
	for path, name := range cols {
		c := tb.FindColumn(name)
		if c == nil || c.Path != path {
			t.Errorf("table %s has no column %s for %s:\n%s", tbl, name, path, s.DDL())
		}
	}
	return tb
}

// sampleCPU samples the tsbs database and checks that tsbs.cpu becomes a
// table cpu with time, the ten tags_* columns and the ten fields.
func sampleCPU(t testing.TB, rdb *goredis.Client) *nlq.Schema {
	t.Helper()
	s := sampleDB(t, rdb, "tsbs")
	cols := map[string]string{"time": "time", "measurement": "measurement"}
	for _, k := range tsbsTagKeys {
		cols["tags."+k] = "tags_" + k
	}
	for _, f := range tsbsFieldNames {
		cols[f] = f
	}
	tb := hasColumns(t, s, "cpu", tsbsNS, cols)
	if len(tb.Columns) != len(cols) {
		t.Errorf("table cpu has %d columns, want %d:\n%s", len(tb.Columns), len(cols), s.DDL())
	}
	return s
}

// sqlRows compiles sql against s, runs it on the route nlq-eval uses
// (aggregates on NIL.AGGREGATE, finds and counts on DOC.*), and returns
// the rows Translation.Row gives.
func sqlRows(t testing.TB, rdb *goredis.Client, s *nlq.Schema, sql string) (*sqlfront.Translation, [][]any) {
	t.Helper()
	tr, err := sqlfront.Compile(sql, s, sqlfront.DefaultOptions())
	if err != nil {
		t.Fatalf("compile %s: %v", sql, err)
	}
	route := sqlfront.RouteOLTP
	if tr.Kind == sqlfront.KindAggregate {
		route = sqlfront.RouteAnalytic
	}
	cmd := tr.Command(route)
	args := make([]any, len(cmd))
	for i, a := range cmd {
		args[i] = a
	}
	if tr.Kind == sqlfront.KindCount {
		return tr, [][]any{{asInt(t, doTS(t, rdb, args...))}}
	}
	var rows [][]any
	for _, d := range cursorDocs(t, rdb, args...) {
		rows = append(rows, tr.Row(d))
	}
	if len(rows) == 0 && tr.EmptyRow != nil {
		rows = [][]any{tr.EmptyRow}
	}
	return tr, rows
}

func sqlLit(ms int64) string {
	return "'" + time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05Z") + "'"
}

func textMS(t testing.TB, v any) int64 {
	t.Helper()
	s, _ := v.(string)
	tm, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("%v is not a date text", v)
	}
	return tm.UnixMilli()
}

// tsbsSQL is q in SQLite's dialect, after TSBS's TimescaleDB queries:
// time buckets as strftime calendar formats, and lastpoint as a GROUP BY
// with one MAX whose bare columns come from the row holding it.
func tsbsSQL(q tsbsQuery) string {
	window := "time >= " + sqlLit(q.from) + " AND time < " + sqlLit(q.to)
	host := "tags_hostname IN ('" + hostName(q.host) + "')"
	minute := "strftime('%Y-%m-%dT%H:%M:00Z', time)"
	hour := "strftime('%Y-%m-%dT%H:00:00Z', time)"
	aggs := func(fn, prefix string) string {
		parts := make([]string, tsbsFields)
		for i, f := range tsbsFieldNames {
			parts[i] = fn + "(" + f + ") AS " + prefix + f
		}
		return strings.Join(parts, ", ")
	}
	switch q.name {
	case "single-groupby-1-1-1":
		return "SELECT " + minute + " AS minute, MAX(usage_user) AS max_usage_user FROM cpu WHERE " + host +
			" AND " + window + " GROUP BY minute ORDER BY minute"
	case "cpu-max-all-1":
		return "SELECT " + hour + " AS hour, " + aggs("MAX", "max_") + " FROM cpu WHERE " + host + " AND " + window +
			" GROUP BY hour ORDER BY hour"
	case "double-groupby-all":
		return "SELECT " + hour + " AS hour, tags_hostname, " + aggs("AVG", "mean_") + " FROM cpu WHERE " + window +
			" GROUP BY hour, tags_hostname ORDER BY hour, tags_hostname"
	case "high-cpu-1":
		return "SELECT * FROM cpu WHERE usage_user > 90.0 AND " + window + " AND " + host
	case "lastpoint":
		return "SELECT tags_hostname, MAX(time) AS last_time, " + strings.Join(tsbsFieldNames[:], ", ") +
			" FROM cpu GROUP BY tags_hostname ORDER BY tags_hostname"
	case "groupby-orderby-limit":
		return "SELECT " + minute + " AS minute, MAX(usage_user) AS max_usage_user FROM cpu WHERE time < " + sqlLit(q.to) +
			" GROUP BY minute ORDER BY minute DESC LIMIT 5"
	}
	return ""
}

// sqlAnswer runs q's SQL against the sampled schema and reduces the rows
// to the keys docWant uses.
func (e *tsbsEnv) sqlAnswer(t testing.TB, q tsbsQuery) canon {
	t.Helper()
	sql := tsbsSQL(q)
	tr, rows := sqlRows(t, e.rdb, e.schema, sql)
	c := canon{}
	num := func(v any) float64 {
		t.Helper()
		switch x := v.(type) {
		case int64:
			return float64(x)
		case float64:
			return x
		}
		t.Fatalf("%s: %v (%T) is not a number", sql, v, v)
		return 0
	}
	var order []int64
	for _, r := range rows {
		switch q.name {
		case "single-groupby-1-1-1":
			ms := textMS(t, r[0])
			order = append(order, ms)
			c[ckey(ms)] = num(r[1])
		case "groupby-orderby-limit":
			ms := textMS(t, r[0])
			order = append(order, -ms)
			c[ckey(ms)] = num(r[1])
		case "cpu-max-all-1":
			ms := textMS(t, r[0])
			order = append(order, ms)
			for i, f := range tsbsFieldNames {
				c[ckey(ms, f)] = num(r[1+i])
			}
		case "double-groupby-all":
			ms := textMS(t, r[0])
			for i, f := range tsbsFieldNames {
				c[ckey(ms, r[1], f)] = num(r[2+i])
			}
		case "high-cpu-1":
			ti, ui, hi := slices.Index(tr.Columns, "time"), slices.Index(tr.Columns, "usage_user"), slices.Index(tr.Columns, "tags_hostname")
			if ti < 0 || ui < 0 || hi < 0 {
				t.Fatalf("%s: columns %v lack time, usage_user or tags_hostname", sql, tr.Columns)
			}
			if r[hi] != hostName(q.host) {
				t.Errorf("%s: a row of %v", sql, r[hi])
			}
			c[ckey(textMS(t, r[ti]))] = num(r[ui])
		case "lastpoint":
			h := fmt.Sprint(r[0])
			c[ckey(h, "time")] = float64(textMS(t, r[1]))
			for i, f := range tsbsFieldNames {
				c[ckey(h, f)] = num(r[2+i])
			}
		}
	}
	if !slices.IsSorted(order) {
		t.Errorf("%s: rows out of ORDER BY order: %v", sql, order)
	}
	return c
}

// TestSQLSampleSpreadFields samples a small time-series collection whose
// fields are spread across rows, one of them only in the newest rows of
// the entity the scan reads last, and runs SQL against the inferred table.
func TestSQLSampleSpreadFields(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the nildb binary")
	}
	bin := nildbBinary(t)
	addr := freeAddr(t)
	p := start(t, bin, addr, "--dir", filepath.Join(t.TempDir(), "data"))
	c := tsClient(addr, 0)

	// 120 rows over two hours alternate between sensors s0 and s1 and hold
	// one of f0 to f4 each; 30 rows of s1 an hour later hold only recent.
	// nlq.Sample's first read takes 100 rows in scan order (s0's rows,
	// then s1's oldest), so only its second read, over the newest bucket
	// span, finds recent.
	const ns = "spread.m"
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	type row struct {
		ts     int64
		sensor string
		field  string
		v      int
	}
	var rows []row
	for i := range 120 {
		rows = append(rows, row{base + int64(i)*60_000, fmt.Sprintf("s%d", i%2), fmt.Sprintf("f%d", i%5), i})
	}
	for i := 120; i < 150; i++ {
		rows = append(rows, row{base + 3*hourMS + int64(i-120)*60_000, "s1", "recent", i})
	}
	eqReply(t, "DOC.CREATE", doTS(t, c, "DOC.CREATE", ns, "TIMESERIES", "TIMEFIELD", "ts", "METAFIELD", "sensor"), "OK")
	args := []any{"DOC.INSERT", ns}
	for _, r := range rows {
		args = append(args, fmt.Sprintf(`{"ts":%s,"sensor":%q,%q:%d}`, ejsonDate(r.ts), r.sensor, r.field, r.v))
	}
	if n := doTS(t, c, args...).([]any)[0]; n != int64(len(rows)) {
		t.Fatalf("DOC.INSERT n = %v", n)
	}

	s := sampleDB(t, c, "spread")
	cols := map[string]string{"ts": "ts", "sensor": "sensor", "recent": "recent"}
	for f := range 5 {
		cols[fmt.Sprintf("f%d", f)] = fmt.Sprintf("f%d", f)
	}
	tb := hasColumns(t, s, "m", ns, cols)
	if tb.Count != int64(len(rows)) {
		t.Errorf("table m counts %d rows, want %d", tb.Count, len(rows))
	}

	// Brute force over the rows for each statement.
	type agg struct {
		n, f0     int64
		recent    int
		hasRecent bool
	}
	bySensor := map[string]*agg{}
	byHour := map[int64]int64{}
	var f3Window int64
	lo, hi := base+30*minuteMS, base+90*minuteMS
	for _, r := range rows {
		a := bySensor[r.sensor]
		if a == nil {
			a = &agg{}
			bySensor[r.sensor] = a
		}
		a.n++
		switch r.field {
		case "f0":
			a.f0 += int64(r.v)
		case "recent":
			a.recent, a.hasRecent = max(a.recent, r.v), true
		}
		byHour[r.ts-r.ts%hourMS]++
		if r.field == "f3" && r.ts >= lo && r.ts < hi {
			f3Window++
		}
	}

	_, got := sqlRows(t, c, s, "SELECT sensor, COUNT(*) AS n, SUM(f0) AS s0, MAX(recent) AS r FROM m GROUP BY sensor ORDER BY sensor")
	var want [][]any
	for _, name := range []string{"s0", "s1"} {
		a := bySensor[name]
		var r any
		if a.hasRecent {
			r = float64(a.recent)
		}
		want = append(want, []any{name, a.n, float64(a.f0), r})
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("per-sensor SQL = %v, want %v", got, want)
	}

	_, got = sqlRows(t, c, s, "SELECT COUNT(f3) FROM m WHERE ts >= "+sqlLit(lo)+" AND ts < "+sqlLit(hi))
	eqReply(t, "COUNT(f3) in a window", got, [][]any{{f3Window}})

	_, got = sqlRows(t, c, s, "SELECT strftime('%Y-%m-%dT%H:00:00Z', ts) AS hour, COUNT(*) AS n FROM m GROUP BY hour ORDER BY hour")
	want = nil
	hours := make([]int64, 0, len(byHour))
	for h := range byHour {
		hours = append(hours, h)
	}
	slices.Sort(hours)
	for _, h := range hours {
		want = append(want, []any{nlq.DateText(h), byHour[h]})
	}
	eqReply(t, "rows per hour", got, want)

	// The time-series rows carry no _id, so DOC.FIND rows are the stored
	// fields alone.
	for _, d := range cursorDocs(t, c, "DOC.FIND", ns, "{}", "LIMIT", 3) {
		if _, err := d.LookupErr("_id"); err == nil {
			t.Errorf("row %v has an _id", d)
		}
		if d.Lookup("ts").Type != bson.TypeDateTime {
			t.Errorf("row %v has no ts date", d)
		}
	}
	c.Close()
	p.stop(t, syscall.SIGTERM)
}
