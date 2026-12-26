package main

import (
	"fmt"
	"io"
	"math/rand"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/sqlfront"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// queryGen is the dataset the query tests draw over: TSBS's default
// start, scale 100, two days.
var queryGen = genConfig{scale: 100, start: tsbsStart, duration: 48 * time.Hour, interval: 10 * time.Second, seed: 1}

// TestDrawsFollowTSBS replays RandWindow and getRandomHosts by hand for
// seed 1: a window start uniform in [start, end - window) in
// nanoseconds, then one host from rand.Intn(scale).
func TestDrawsFollowTSBS(t *testing.T) {
	startNS, endNS := queryGen.start.UnixNano(), queryGen.start.Add(queryGen.duration).UnixNano()
	window := func(r *rand.Rand, w time.Duration) (int64, int64) {
		s := startNS + r.Int63n(endNS-int64(w)-startNS)
		return s / 1e6, (s + int64(w)) / 1e6
	}
	cases := []struct {
		name  string
		w     time.Duration
		hosts int
		first bool // hosts drawn before the window
	}{
		{"single-groupby-1-1-1", time.Hour, 1, false},
		{"cpu-max-all-1", 8 * time.Hour, 1, false},
		{"double-groupby-all", 12 * time.Hour, 0, false},
		{"high-cpu-1", 12 * time.Hour, 1, true},
		{"groupby-orderby-limit", time.Hour, 0, false},
	}
	for _, c := range cases {
		r := rand.New(rand.NewSource(1))
		q := newQueryCore(queryGen)
		for i := 0; i < 5; i++ {
			var want draw
			if c.first {
				want.hosts = []string{"host_" + strconv.Itoa(r.Intn(100))}
			}
			want.startMS, want.endMS = window(r, c.w)
			if c.hosts > 0 && !c.first {
				want.hosts = []string{"host_" + strconv.Itoa(r.Intn(100))}
			}
			got, err := q.draw(c.name)
			if err != nil {
				t.Fatal(err)
			}
			if got.startMS != want.startMS || got.endMS != want.endMS || !reflect.DeepEqual(got.hosts, want.hosts) {
				t.Fatalf("%s draw %d: %+v, want %+v", c.name, i, got, want)
			}
		}
	}
	if _, err := newQueryCore(genConfig{scale: 1, start: tsbsStart, duration: time.Hour, interval: time.Second}).draw("double-groupby-all"); err == nil {
		t.Fatal("a 12 h window was drawn from one hour of data")
	}
}

// TestTSCommands pins the fork's command for each query (L13 E1) on the
// first draw of seed 1.
func TestTSCommands(t *testing.T) {
	want := map[string]string{
		"single-groupby-1-1-1":  "TS.MRANGE 1451611991947 1451615591947 AGGREGATION MAX 60000 FILTER measurement=cpu fieldname=usage_user hostname=host_87",
		"cpu-max-all-1":         "TS.MRANGE 1451637191947 1451665991947 AGGREGATION MAX 3600000 FILTER measurement=cpu hostname=host_87",
		"double-groupby-all":    "TS.MRANGE 1451665991947 1451709191947 AGGREGATION AVG 3600000 FILTER measurement=cpu GROUPBY hostname REDUCE max",
		"high-cpu-1":            "TS.MRANGE 1451625223082 1451668423082 FILTER_BY_VALUE 90.0 1000 FILTER fieldname=usage_user measurement=cpu hostname=host_81 GROUPBY fieldname REDUCE max",
		"lastpoint":             "TS.MGET SELECTED_LABELS hostname fieldname FILTER measurement=cpu hostname!=",
		"groupby-orderby-limit": "TS.MREVRANGE - 1451615591947 COUNT 5 AGGREGATION MAX 60000 FILTER measurement=cpu fieldname=usage_user",
	}
	for _, name := range queryNames {
		d, err := newQueryCore(queryGen).draw(name)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(tsCommand(d), " "); got != want[name] {
			t.Errorf("%s:\n got %s\nwant %s", name, got, want[name])
		}
	}
	first := tsCommand(draw{name: "high-cpu-1", startMS: 1, endMS: 2, hosts: []string{"host_3"}})
	second := highCPUSecond(first, []series{{samples: []sample{{10, 95}, {20, 99}}}})
	if got := strings.Join(second, " "); got != "TS.MRANGE 1 2 FILTER_BY_TS 10 20 FILTER measurement=cpu hostname=host_3" {
		t.Fatalf("high-cpu second query: %s", got)
	}
	if highCPUSecond(first, []series{{}}) != nil {
		t.Fatal("an empty first reply must skip the second query")
	}
}

func TestPipelinesParse(t *testing.T) {
	stages := map[string][]string{
		"single-groupby-1-1-1":  {"$match", "$group", "$sort"},
		"cpu-max-all-1":         {"$match", "$group", "$sort"},
		"double-groupby-all":    {"$match", "$group", "$sort"},
		"high-cpu-1":            {"$match", "$set"},
		"lastpoint":             {"$sort", "$group", "$sort"},
		"groupby-orderby-limit": {"$match", "$group", "$sort", "$limit"},
	}
	for _, name := range queryNames {
		d, _ := newQueryCore(queryGen).draw(name)
		var doc bson.Raw
		if err := bson.UnmarshalExtJSON([]byte(`{"p":`+pipeline(d, queryGen.startMS())+`}`), false, &doc); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		vals, _ := doc.Lookup("p").Array().Values()
		var got []string
		for _, v := range vals {
			e, _ := v.Document().Elements()
			got = append(got, e[0].Key())
		}
		if !reflect.DeepEqual(got, stages[name]) {
			t.Fatalf("%s stages %v, want %v", name, got, stages[name])
		}
		if name == "single-groupby-1-1-1" {
			m := vals[0].Document()
			gte, lt := m.Lookup("$match", "time", "$gte"), m.Lookup("$match", "time", "$lt")
			if gte.Type != bson.TypeDateTime || gte.DateTime() != d.startMS || lt.Type != bson.TypeDateTime || lt.DateTime() != d.endMS {
				t.Fatalf("time range %v", m.Lookup("$match", "time"))
			}
		}
	}
}

// tsbsSchema infers the schema nlq.Sample would from generated
// documents, which carry no _id (design A17).
func tsbsSchema(t *testing.T) *nlq.Schema {
	t.Helper()
	g := newGenerator(smallGen(5, 2*time.Minute, 1))
	var docs []bson.Raw
	var r row
	for g.Next(&r) {
		var d bson.Raw
		if err := bson.UnmarshalExtJSON(appendDoc(nil, &g.hosts[r.host], &r), false, &d); err != nil {
			t.Fatal(err)
		}
		docs = append(docs, d)
	}
	return nlq.Infer("tsbs", []nlq.Collection{{NS: "tsbs.cpu", Count: int64(len(docs)), Docs: docs}})
}

// TestSQLCompiles: every TSBS query in SQL compiles against the inferred
// schema, the bucketed ones group on $dateTrunc, and lastpoint keeps one
// MAX with bare columns.
func TestSQLCompiles(t *testing.T) {
	s := tsbsSchema(t)
	n, err := namesFor(s, "tsbs.cpu")
	if err != nil {
		t.Fatal(err)
	}
	if n.table != "cpu" || n.time != "time" || n.hostname != "tags_hostname" || n.fields[0] != "usage_user" {
		t.Fatalf("names %+v", n)
	}
	units := map[string]string{"single-groupby-1-1-1": "minute", "cpu-max-all-1": "hour", "double-groupby-all": "hour",
		"groupby-orderby-limit": "minute"}
	for _, name := range queryNames {
		d, _ := newQueryCore(queryGen).draw(name)
		sql := sqlText(d, n)
		tr, err := sqlfront.Compile(sql, s, sqlfront.DefaultOptions())
		if err != nil {
			t.Fatalf("%s: %v\n%s", name, err, sql)
		}
		cmd := strings.Join(tr.Command(sqlRoute(tr)), " ")
		switch name {
		case "high-cpu-1":
			if tr.Kind != sqlfront.KindFind || !strings.HasPrefix(cmd, "DOC.FIND tsbs.cpu ") {
				t.Fatalf("%s: %s", name, cmd)
			}
		default:
			if tr.Kind != sqlfront.KindAggregate || !strings.HasPrefix(cmd, "NIL.AGGREGATE tsbs.cpu ") {
				t.Fatalf("%s: %s", name, cmd)
			}
		}
		if u := units[name]; u != "" && !strings.Contains(cmd, `"$dateTrunc"`) || u != "" && !strings.Contains(cmd, `"`+u+`"`) {
			t.Fatalf("%s does not group on $dateTrunc by %s: %s", name, u, cmd)
		}
		for _, w := range tr.Warnings {
			if w.Code == "date-text-compare" {
				t.Fatalf("%s: window literals must be canonical date text: %s", name, w.Msg)
			}
		}
	}
	if got := sqlTime(1451611991947); got != "'2016-01-01T01:33:12Z'" {
		t.Fatalf("sqlTime rounds to %s, want the next whole second", got)
	}
}

// TestCrossCheckAgrees: one result seen through the three paths reduces
// to the same values, and a changed value is reported.
func TestCrossCheckAgrees(t *testing.T) {
	const minute = int64(1451606400000)
	ts := canonTS("single-groupby-1-1-1", []series{{name: "{host_1}_cpu_usage_user", samples: []sample{{minute, 58}, {minute + 60000, 61}}}})
	mkDoc := func(ms int64, v float64) bson.Raw {
		b, _ := bson.Marshal(bson.D{{Key: "_id", Value: bson.DateTime(ms)}, {Key: "max_usage_user", Value: v}})
		return b
	}
	docs, err := canonDocs("single-groupby-1-1-1", []bson.Raw{mkDoc(minute, 58), mkDoc(minute+60000, 61)})
	if err != nil {
		t.Fatal(err)
	}
	tr := &sqlfront.Translation{Columns: []string{"minute", "max_usage_user"}}
	sqlRows, err := canonRows("single-groupby-1-1-1", tr, [][]any{{"2016-01-01T00:00:00Z", int64(58)}, {"2016-01-01T00:01:00Z", 61.0}}, sqlNames{})
	if err != nil {
		t.Fatal(err)
	}
	if d := diff(ts, docs); d != "" {
		t.Fatalf("ts against doc: %s", d)
	}
	if d := diff(docs, sqlRows); d != "" {
		t.Fatalf("doc against sql: %s", d)
	}
	sqlRows[key(minute)] = 59
	if diff(docs, sqlRows) == "" {
		t.Fatal("a changed value went unreported")
	}
	lp := canonTS("lastpoint", []series{{name: "{host_2}_cpu_usage_idle", labels: map[string]string{"hostname": "host_2", "fieldname": "usage_idle"},
		samples: []sample{{minute, 7}}}})
	if lp[key("host_2", "usage_idle")] != 7 || lp[key("host_2", "time")] != float64(minute) {
		t.Fatalf("lastpoint canon %v", lp)
	}
	if !endOnSample(draw{name: "cpu-max-all-1", endMS: minute + 20_000}, queryGen) || endOnSample(draw{name: "cpu-max-all-1", endMS: minute + 20_001}, queryGen) {
		t.Fatal("endOnSample")
	}
}

func TestParseSeries(t *testing.T) {
	v := []any{[]any{"k", []any{[]any{"hostname", "host_0"}}, []any{[]any{int64(5), "1.5"}, []any{int64(6), "2"}}}}
	ss, err := parseSeries(v, false)
	if err != nil || len(ss) != 1 || len(ss[0].samples) != 2 || ss[0].samples[0].v != 1.5 || ss[0].labels["hostname"] != "host_0" {
		t.Fatalf("%+v %v", ss, err)
	}
	mget := []any{[]any{"k", []any{}, []any{int64(7), "3"}}, []any{"empty", []any{}, []any{}}}
	ss, err = parseSeries(mget, true)
	if err != nil || len(ss) != 2 || len(ss[0].samples) != 1 || ss[0].samples[0].ts != 7 || len(ss[1].samples) != 0 {
		t.Fatalf("TS.MGET: %+v %v", ss, err)
	}
	if _, err := parseSeries([]any{[]any{"k", []any{}, []any{[]any{"5", "1"}}}}, false); err == nil {
		t.Fatal("a bulk-string timestamp was accepted; the fork's runner asserts int64")
	}
}

// TestRunQueriesFakeServer runs every query on every path against the
// fake server: the ts path sends the fork's commands, the sql path
// samples the schema and sends translations, and the cross-checks run.
func TestRunQueriesFakeServer(t *testing.T) {
	s := newFakeServer(t)
	g := newGenerator(smallGen(5, 2*time.Minute, 1))
	var r row
	for g.Next(&r) {
		s.sampleDocs = append(s.sampleDocs, string(appendDoc(nil, &g.hosts[r.host], &r)))
	}
	cfg := queryConfig{addr: s.addr(), paths: []string{"ts", "doc", "sql"}, names: queryNames, n: 3, gen: queryGen,
		ns: "tsbs.cpu", timeout: 5 * time.Second}
	tl := &tally{}
	rs, checks, err := runQueries(t.Context(), cfg, tl, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 18 {
		t.Fatalf("%d results, want 6 queries x 3 paths", len(rs))
	}
	for _, q := range rs {
		if q.Lat.N != 3 {
			t.Fatalf("%s on %s: %d draws timed", q.Name, q.Path, q.Lat.N)
		}
		if q.Errors > 0 {
			t.Fatalf("%s on %s: %s", q.Name, q.Path, q.FirstErr)
		}
	}
	core := newQueryCore(queryGen)
	var want []string
	for i := 0; i < 3; i++ {
		d, _ := core.draw("single-groupby-1-1-1")
		want = append(want, strings.Join(tsCommand(d), " "))
	}
	var got []string
	for _, c := range s.commands("TS.MRANGE") {
		if strings.Contains(strings.Join(c, " "), "fieldname=usage_user hostname=") && strings.Contains(strings.Join(c, " "), "AGGREGATION MAX 60000") {
			got = append(got, strings.Join(c, " "))
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("single-groupby-1-1-1 sent\n%q\nwant\n%q", got, want)
	}
	if len(checks) != 9 {
		t.Fatalf("%d cross-checks, want 3 queries x 2 pairs and 3 x 1", len(checks))
	}
	if len(s.commands("DOC.COLLECTIONS")) == 0 {
		t.Fatal("the sql path did not sample the schema")
	}
	out := renderQueries(rs, checks)
	if !strings.Contains(out, "| single-groupby-1-1-1 | sql |") || !strings.Contains(out, "| lastpoint | ts = doc |") {
		t.Fatalf("render:\n%s", out)
	}
}

// TestReport renders a results file with every section and checks the
// assertions and targets.
func TestReport(t *testing.T) {
	r := &results{Label: "rocksdb", Addr: "127.0.0.1:6380", Date: time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC),
		Server: serverInfo{Engine: "rocksdb 11.8.1", Fsync: "everysec", Knobs: []string{"nildb.ts-cache-mb 256"}}}
	r.Loads = []*loadResult{
		{Path: "ts", Scale: 100, Duration: time.Hour, PerCmd: 1000, Conns: 32, Samples: 3_600_000, Rows: 360_000,
			Elapsed: 2 * time.Second, SSTBytes: 2_880_000, Counted: 3_600_000, StallMicros: -1, WALBytes: -1, CompactBytes: -1},
		{Path: "doc", Scale: 100, Duration: time.Hour, PerCmd: 1000, Conns: 32, Samples: 3_600_000, Rows: 360_000,
			Elapsed: 4 * time.Second, SSTBytes: -1, Counted: 3_599_990, StallMicros: -1, WALBytes: -1, CompactBytes: -1},
	}
	r.Queries = []*queryResult{{Name: "single-groupby-1-1-1", Path: "ts", Lat: latency{N: 100, P50: 0.4}}}
	r.Retention = &retentionResult{Partitions: 8, Drops: []dropResult{{ServerMS: 1.5}}, Ratio: map[string]float64{"TS.MADD": 1.1},
		Before: map[string]latency{"TS.MADD": {N: 9, P99: 1}}, During: map[string]latency{"TS.MADD": {N: 2, P99: 1.1}}}
	r.HTAP = []*htapResult{
		{Phase: "A", Rate: 100000, Achieved: 100000, MADD: latency{P99: 2}},
		{Phase: "B", Rate: 100000, Achieved: 90000, MADD: latency{P99: 3}, FreshChecks: 30},
	}
	r.Alias = &aliasResult{Queries: 60, Identifiers: 400, BindNSPerIdent: 120, Translated: 53, Refused: 7,
		Refusals: map[string]int{"subqueries are not supported": 4},
		Cost:     []costResult{{Name: "costRowscanNS", Current: 405, Measured: 390, Plan: "rowscan"}}}
	r.Seal = []*sealStage{
		{Stage: "W1 ts", Passes: 2, Rows: 3_600_000, Subpasses: 4, Evictions: 0, PeakBytes: 54_525_952, LongestMS: 1180},
		{Stage: "W2", Passes: 0, Rows: 0, Subpasses: 0, Evictions: 0, PeakBytes: -1, LongestMS: -1},
	}
	r.Recovery = &recoveryResult{Acked: 1_200_000, KilledAfter: 12 * time.Second, InFlight: 32_000, ToPing: time.Second,
		ToSealed: 3 * time.Second, Counted: 1_100_000, AllowLoss: true,
		Maint: tsMaint{Passes: 1, Rows: 100, LastMS: 9, PeakBytes: 8192, Subpasses: 0, Evictions: 0}}
	md := r.markdown()
	for _, want := range []string{
		"# tsbench results: rocksdb, 2026-10-20",
		"| every generated sample counted | FAIL | 2 loads checked; doc 3599990 of 3600000 |",
		"| freshness 0 | pass | 0 misses in 30 marker checks |",
		"| Durable ingest, 1,000 samples per command | RocksDB and LSM 2M, B+ tree 0.9M, pgheap 0.35M samples/s | 1800000 samples/s | missed |",
		"| Stored size | ≤ 1 B per sample | 0.800 B per sample (ts CF SST growth) | met |",
		"| single-groupby-1-1-1 (ts, p50) | 0.5 ms | 0.400 ms | met |",
		"| Under T-B at 100000/s |",
		"## W1 ingest", "## W2 queries", "## W3 retention", "## W4 HTAP", "## W5 aliasing",
		"| costRowscanNS | 405 | 390 | rowscan |",
		"## Seal passes",
		"| stage | seal passes | head rows sealed | longest pass ms | peak bytes | subpasses | tail evictions |",
		"| W1 ts | 2 | 3600000 | 1180 | 54525952 | 4 | 0 |",
		"| W2 | 0 | 0 | n/a | n/a | 0 | 0 |",
		"## Recovery",
		"| acknowledged samples lost, at least | 100000 |",
		"| lost seconds at the load rate (from the lower bound) | 1.00 s |",
		"| ts_seal_peak_bytes | 8192 |",
		"nildb.ts-cache-mb 256",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("results file lacks %q", want)
		}
	}
	if t.Failed() {
		t.Log(md)
	}
	r.Seal = []*sealStage{{Stage: "W1 ts", Passes: -1, Rows: -1, Subpasses: -1, Evictions: -1, PeakBytes: -1, LongestMS: -1}}
	if strings.Contains(r.markdown(), "## Seal passes") {
		t.Error("a seal section for a server that reports no seal counters")
	}
}

// sealInfo answers INFO timeseries for the fake server with the seal
// lines of phase 2 (ts-performance-phase2.md 4.4) after the fake's own:
// every read counts one more finished pass of 10 head rows, which held
// peak bytes and took 7 ms, and the subpass and eviction counters grow by
// 2 and 1 per read.
func sealInfo(s *fakeServer) func(db int, cmd []string) any {
	var reads atomic.Int64
	return func(_ int, cmd []string) any {
		if len(cmd) != 2 || !strings.EqualFold(cmd[0], "INFO") || !strings.EqualFold(cmd[1], "timeseries") {
			return nil
		}
		n := reads.Add(1)
		return s.info("timeseries").(string) + fmt.Sprintf("ts_seal_passes:%d\r\nts_seal_rows:%d\r\nts_seal_last_ms:7\r\n"+
			"ts_seal_peak_bytes:4096\r\nts_seal_subpasses:%d\r\nts_tail_evictions:%d\r\n", n, 10*n, 2*n, n)
	}
}

// TestWatchSeal reads the seal counters across a stage: growth for the
// counters, the largest peak bytes and pass length after a pass finished,
// and -1 for every field when the server sends none.
func TestWatchSeal(t *testing.T) {
	s := newFakeServer(t)
	s.override = sealInfo(s)
	c := dial(s.addr(), 0, 2, 5*time.Second, nil)
	defer c.close()
	end := watchSeal(t.Context(), c, "W1 ts", 5*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	st := end()
	if st.Stage != "W1 ts" || st.Passes < 1 || st.Rows != 10*st.Passes || st.Subpasses != 2*st.Passes ||
		st.Evictions != st.Passes || st.PeakBytes != 4096 || st.LongestMS != 7 {
		t.Fatalf("stage %+v", st)
	}
	m, err := c.tsMaint(t.Context())
	if err != nil || m.Passes < st.Passes+1 || m.PeakBytes != 4096 || m.LastMS != 7 {
		t.Fatalf("tsMaint %+v, %v", m, err)
	}

	plain := newFakeServer(t)
	pc := dial(plain.addr(), 0, 2, 5*time.Second, nil)
	defer pc.close()
	st = watchSeal(t.Context(), pc, "W2", time.Hour)()
	want := sealStage{Stage: "W2", Passes: -1, Rows: -1, Subpasses: -1, Evictions: -1, PeakBytes: -1, LongestMS: -1}
	if *st != want {
		t.Fatalf("stage without seal counters %+v, want %+v", *st, want)
	}
	if m := parseTSMaint(parseInfo("ts_seal_passes:3\r\nts_seal_peak_bytes:x\r\n")); m.Passes != 3 || m.PeakBytes != -1 || m.Subpasses != -1 {
		t.Fatalf("parseTSMaint %+v", m)
	}
}

func TestCountIdentsAndBindCost(t *testing.T) {
	sel, err := sqlfront.Parse("SELECT c.city AS town, COUNT(*) FROM customers c WHERE tier = 'pro' GROUP BY town ORDER BY 2 DESC")
	if err != nil {
		t.Fatal(err)
	}
	// customers, c, c.city (2), town (alias), tier, town (GROUP BY)
	if n := countIdents(sel); n != 7 {
		t.Fatalf("%d identifiers, want 7", n)
	}
	s := tsbsSchema(t)
	per, queries, idents := bindCost([]goldQuery{{Gold: "SELECT usage_user, tags_hostname FROM cpu WHERE usage_idle > 5"}}, s, 50)
	if queries != 1 || idents != 4 || per <= 0 {
		t.Fatalf("bind cost %.1f ns over %d queries and %d identifiers", per, queries, idents)
	}
}

func TestHistQuantiles(t *testing.T) {
	h := newHist()
	for i := 1; i <= 1000; i++ {
		h.record(time.Duration(i) * time.Microsecond)
	}
	for _, c := range []struct {
		q    float64
		want time.Duration
	}{{0.5, 500 * time.Microsecond}, {0.99, 990 * time.Microsecond}, {0.999, 999 * time.Microsecond}} {
		got := h.quantile(c.q)
		if d := float64(got-c.want) / float64(c.want); d > 0.016 || d < -0.016 {
			t.Fatalf("q%.3f = %v, want %v within 1.6%%", c.q, got, c.want)
		}
	}
	other := newHist()
	other.record(5 * time.Second)
	h.merge(other)
	if h.quantile(1) != 5*time.Second || h.n != 1001 {
		t.Fatalf("after merge: max quantile %v, n %d", h.quantile(1), h.n)
	}
	for _, v := range []uint64{0, 1, 127, 128, 129, 1 << 20, 1<<63 + 5} {
		if i := histIndex(v); i < 0 || i >= histBuckets {
			t.Fatalf("value %d falls in bucket %d", v, i)
		}
	}
}

// TestAllWritesResults runs "tsbench all" at a tiny size against the fake
// server and checks the results file it writes.
func TestAllWritesResults(t *testing.T) {
	s := newFakeServer(t)
	s.override = sealInfo(s)
	g := newGenerator(smallGen(3, time.Minute, 1))
	var r row
	for g.Next(&r) {
		s.sampleDocs = append(s.sampleDocs, string(appendDoc(nil, &g.hosts[r.host], &r)))
	}
	out := t.TempDir() + "/results.md"
	args := []string{"-addr", s.addr(), "-label", "rocksdb", "-out", out, "-scale", "2", "-duration", "13h",
		"-sweep", "0", "-n", "2", "-partitions", "1", "-retention-scale", "1", "-rate", "10000",
		"-seconds", "300ms", "-htap-scale", "5", "-after-lease", "10ms", "-skip", "w5"}
	if err := cmdAll(t.Context(), args, io.Discard); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	md := string(b)
	for _, want := range []string{"| every generated sample counted | pass |", "| freshness 0 | pass |",
		"## W1 ingest", "## W2 queries", "## W3 retention", "## W4 HTAP", "| T-D |",
		"## Seal passes", "| W1 ts | ", "| W1 doc | ", "| W2 | ", "| W3 | ", "| W4 | ", " | 7 | 4096 | "} {
		if !strings.Contains(md, want) {
			t.Errorf("results file lacks %q", want)
		}
	}
	if strings.Contains(md, "## W5") || strings.Contains(md, "## Notes") {
		t.Errorf("unexpected section or a workload note:\n%s", md)
	}
}
