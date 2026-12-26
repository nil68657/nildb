package main

// Integration tests of the time-series wiring (design section 10.2, build
// plan W5.1). They start the nildb binary, so they run main.go's wiring
// of tsstore, the key hook, the query engine, cmddoc, analytics and
// tscmd, on the engine NILDB_TEST_ENGINE names.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/store"
)

// The TSBS-shaped data set: 40 hosts with ten tags and ten cpu fields
// each, one row every 10 s for six hours from 2016-01-01, every field a
// random walk with N(0, 1) steps clamped to [0, 100] and stored as a whole
// number. The tag and field names follow TSBS's cpu-only use case; the
// tag values are this test's own.
const (
	tsbsHosts  = 40
	tsbsFields = 10
	tsbsTicks  = 6 * 360
	tsbsStepMS = 10_000
	minuteMS   = 60_000
	hourMS     = 3_600_000
	tsbsNS     = "tsbs.cpu"
)

var (
	tsbsStart      = time.Date(2016, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	tsbsFieldNames = [tsbsFields]string{"usage_user", "usage_system", "usage_idle", "usage_nice", "usage_iowait",
		"usage_irq", "usage_softirq", "usage_steal", "usage_guest", "usage_guest_nice"}
	tsbsTagKeys = [10]string{"hostname", "region", "datacenter", "rack", "os", "arch",
		"team", "service", "service_version", "service_environment"}
)

// tsbsRow is one cpu row: ten fields of one host at one time.
type tsbsRow struct {
	ts   int64
	host int
	vals [tsbsFields]float64
}

type tsPoint struct {
	ts int64
	v  float64
}

// genTSBS returns the hosts' tag values and the rows in TSBS order: every
// host at the first time, then every host at the next.
func genTSBS() ([][10]string, []tsbsRow) {
	r := rand.New(rand.NewSource(1))
	var hosts [][10]string
	state := make([][tsbsFields]float64, tsbsHosts)
	for h := range tsbsHosts {
		for f := range tsbsFields {
			state[h][f] = r.Float64() * 100
		}
		region := r.Intn(4)
		hosts = append(hosts, [10]string{
			"host_" + strconv.Itoa(h),
			"region_" + strconv.Itoa(region),
			fmt.Sprintf("region_%d%c", region, 'a'+r.Intn(3)),
			strconv.Itoa(r.Intn(100)),
			[]string{"linux_a", "linux_b", "linux_c"}[r.Intn(3)],
			[]string{"x64", "arm64"}[r.Intn(2)],
			[]string{"team_a", "team_b", "team_c", "team_d"}[r.Intn(4)],
			strconv.Itoa(r.Intn(20)),
			strconv.Itoa(r.Intn(2)),
			[]string{"production", "staging", "test"}[r.Intn(3)],
		})
	}
	rows := make([]tsbsRow, 0, tsbsHosts*tsbsTicks)
	for tick := range tsbsTicks {
		for h := range tsbsHosts {
			if tick > 0 {
				for f := range tsbsFields {
					state[h][f] = min(100, max(0, state[h][f]+r.NormFloat64()))
				}
			}
			row := tsbsRow{ts: tsbsStart + int64(tick)*tsbsStepMS, host: h}
			for f := range tsbsFields {
				row.vals[f] = math.Trunc(state[h][f])
			}
			rows = append(rows, row)
		}
	}
	return hosts, rows
}

func tsKey(h, f int) string { return "{host_" + strconv.Itoa(h) + "}_cpu_" + tsbsFieldNames[f] }

func hostName(h int) string { return "host_" + strconv.Itoa(h) }

// tsModel holds every sample the test wrote to the TS.* keys, per host and
// field, in time order.
type tsModel [tsbsHosts][tsbsFields][]tsPoint

func (m *tsModel) add(h, f int, ts int64, v float64) {
	s := m[h][f]
	i := sort.Search(len(s), func(i int) bool { return s[i].ts >= ts })
	m[h][f] = slices.Insert(s, i, tsPoint{ts, v})
}

func (m *tsModel) samples() int64 {
	var n int64
	for h := range m {
		for f := range m[h] {
			n += int64(len(m[h][f]))
		}
	}
	return n
}

// canon is a query result reduced to key → value, so a server answer and
// a brute-force answer can be compared.
type canon map[string]float64

func ckey(parts ...any) string {
	s := make([]string, len(parts))
	for i, p := range parts {
		s[i] = fmt.Sprint(p)
	}
	return strings.Join(s, "|")
}

// max raises c[k] to v.
func (c canon) max(k string, v float64) {
	if cur, ok := c[k]; !ok || v > cur {
		c[k] = v
	}
}

// diffCanon describes the first difference between got and want, or ""
// when every value agrees within a relative 1e-9.
func diffCanon(got, want canon) string {
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		g, ok := got[k]
		if !ok {
			return fmt.Sprintf("missing %s (want %v); %d values against %d", k, want[k], len(got), len(want))
		}
		w := want[k]
		if g != w && math.Abs(g-w) > 1e-9*math.Max(math.Abs(g), math.Abs(w)) {
			return fmt.Sprintf("%s = %v, want %v", k, g, w)
		}
	}
	if len(got) != len(want) {
		for k := range got {
			if _, ok := want[k]; !ok {
				return fmt.Sprintf("unexpected %s = %v; %d values against %d", k, got[k], len(got), len(want))
			}
		}
	}
	return ""
}

// tsClient is a RESP2 client whose timeouts let a seal pass or a full
// scan finish.
func tsClient(addr string, db int) *goredis.Client {
	return goredis.NewClient(&goredis.Options{Addr: addr, Protocol: 2, DB: db, MaxRetries: -1,
		DialTimeout: 10 * time.Second, ReadTimeout: 3 * time.Minute, WriteTimeout: 3 * time.Minute})
}

func argText(args []any) string {
	s := fmt.Sprint(args...)
	if len(s) > 200 {
		s = s[:200] + "..."
	}
	return s
}

// doTS runs one command and fails the test on any error reply.
func doTS(t testing.TB, c *goredis.Client, args ...any) any {
	t.Helper()
	v, err := c.Do(context.Background(), args...).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		t.Fatalf("%s: %v", argText(args), err)
	}
	return v
}

// errTS runs one command that must fail and returns its error text.
func errTS(t testing.TB, c *goredis.Client, args ...any) string {
	t.Helper()
	v, err := c.Do(context.Background(), args...).Result()
	if err == nil || errors.Is(err, goredis.Nil) {
		t.Fatalf("%s replied %v, want an error", argText(args), v)
	}
	return err.Error()
}

// pairs reads a map reply, flat pairs in RESP2.
func pairs(t testing.TB, v any) map[string]any {
	t.Helper()
	a, ok := v.([]any)
	if !ok || len(a)%2 != 0 {
		t.Fatalf("reply %v is not a flat map", v)
	}
	m := make(map[string]any, len(a)/2)
	for i := 0; i < len(a); i += 2 {
		m[fmt.Sprint(a[i])] = a[i+1]
	}
	return m
}

func asInt(t testing.TB, v any) int64 {
	t.Helper()
	n, ok := v.(int64)
	if !ok {
		t.Fatalf("%v (%T) is not an integer", v, v)
	}
	return n
}

func asFloat(t testing.TB, v any) float64 {
	t.Helper()
	switch x := v.(type) {
	case string:
		f, err := strconv.ParseFloat(x, 64)
		if err != nil {
			t.Fatalf("value %q: %v", x, err)
		}
		return f
	case int64:
		return float64(x)
	case float64:
		return x
	}
	t.Fatalf("%v (%T) is not a number", v, v)
	return 0
}

func ejsonDate(ms int64) string {
	return `{"$date":{"$numberLong":"` + strconv.FormatInt(ms, 10) + `"}}`
}

// cursorBatch reads a RESP2 cursor reply, [id, ns, [documents]].
func cursorBatch(t testing.TB, reply any) ([]bson.Raw, int64) {
	t.Helper()
	a, ok := reply.([]any)
	if !ok || len(a) != 3 {
		t.Fatalf("reply %v is not a cursor", reply)
	}
	docs, _ := a[2].([]any)
	out := make([]bson.Raw, 0, len(docs))
	for _, d := range docs {
		var raw bson.Raw
		if err := bson.UnmarshalExtJSON([]byte(d.(string)), false, &raw); err != nil {
			t.Fatalf("document %v: %v", d, err)
		}
		out = append(out, raw)
	}
	return out, asInt(t, a[0])
}

// cursorDocs runs a command that replies a cursor and reads it to the end.
func cursorDocs(t testing.TB, c *goredis.Client, args ...any) []bson.Raw {
	t.Helper()
	out, id := cursorBatch(t, doTS(t, c, args...))
	for id != 0 {
		var more []bson.Raw
		more, id = cursorBatch(t, doTS(t, c, "DOC.CURSOR", "READ", id))
		out = append(out, more...)
	}
	return out
}

// number reads a BSON number.
func number(t testing.TB, v bson.RawValue) float64 {
	t.Helper()
	switch v.Type {
	case bson.TypeDouble:
		return v.Double()
	case bson.TypeInt32:
		return float64(v.Int32())
	case bson.TypeInt64:
		return float64(v.Int64())
	}
	t.Fatalf("%v is not a number", v)
	return 0
}

func dateOf(t testing.TB, v bson.RawValue) int64 {
	t.Helper()
	if v.Type != bson.TypeDateTime {
		t.Fatalf("%v is not a date", v)
	}
	return v.DateTime()
}

// tsbsQuery is one TSBS query with fixed parameters: a window [from, to),
// which the TS.* path sends as the fork does, end included, and a host.
type tsbsQuery struct {
	name     string
	from, to int64
	host     int
}

// tsbsEnv is one server loaded with the data set, and the brute-force
// models of what the test wrote.
type tsbsEnv struct {
	ctx    context.Context
	rdb    *goredis.Client
	hosts  [][10]string
	ts     tsModel
	docs   []tsbsRow
	schema *nlq.Schema
	high   int // the host high-cpu-1 asks for
	marks  map[string]int
}

func (e *tsbsEnv) queries() []tsbsQuery {
	s := tsbsStart
	return []tsbsQuery{
		// The end falls on a sample, which TS.MRANGE includes and the
		// document paths exclude.
		{"single-groupby-1-1-1", s + 2*hourMS + 800_000, s + 3*hourMS + 800_000, 7},
		{"cpu-max-all-1", s - 2*hourMS, s + 6*hourMS, 3},
		{"double-groupby-all", s - 3*hourMS, s + 9*hourMS, -1},
		{"high-cpu-1", s - 3*hourMS, s + 9*hourMS, e.high},
		{"lastpoint", 0, 0, -1},
		{"groupby-orderby-limit", s, s + 4*hourMS + 30*minuteMS + 5000, -1},
	}
}

// highHost picks the host with the most usage_user samples above 90.
func highHost(rows []tsbsRow) int {
	var n [tsbsHosts]int
	for _, r := range rows {
		if r.vals[0] > 90 {
			n[r.host]++
		}
	}
	best := 0
	for h := range n {
		if n[h] > n[best] {
			best = h
		}
	}
	return best
}

func formatValue(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// pipeline sends cmds in pipelined groups and hands each reply to check.
func (e *tsbsEnv) pipeline(t testing.TB, cmds [][]any, check func(args []any, v any) error) {
	t.Helper()
	const group = 16
	for lo := 0; lo < len(cmds); lo += group {
		batch := cmds[lo:min(lo+group, len(cmds))]
		p := e.rdb.Pipeline()
		res := make([]*goredis.Cmd, len(batch))
		for i, args := range batch {
			res[i] = p.Do(e.ctx, args...)
		}
		_, _ = p.Exec(e.ctx) // each command's error is checked below
		for i, c := range res {
			v, err := c.Result()
			if err != nil {
				t.Fatalf("%s: %v", argText(batch[i]), err)
			}
			if err := check(batch[i], v); err != nil {
				t.Fatalf("%s: %v", argText(batch[i]), err)
			}
		}
	}
}

// loadTS creates the 400 series as the 2022 TSBS loader does and sends
// the rows as TS.MADD commands of 1,000 samples.
func (e *tsbsEnv) loadTS(t testing.TB, rows []tsbsRow) {
	t.Helper()
	var cmds [][]any
	for h := range tsbsHosts {
		for f := range tsbsFields {
			args := []any{"TS.CREATE", tsKey(h, f), "compressed", "LABELS"}
			for i, k := range tsbsTagKeys {
				args = append(args, k, e.hosts[h][i])
			}
			cmds = append(cmds, append(args, "measurement", "cpu", "fieldname", tsbsFieldNames[f]))
		}
	}
	e.pipeline(t, cmds, func(_ []any, v any) error {
		if v != "OK" {
			return fmt.Errorf("replied %v", v)
		}
		return nil
	})
	cmds = cmds[:0]
	const perCmd = 100
	for lo := 0; lo < len(rows); lo += perCmd {
		args := []any{"TS.MADD"}
		for _, r := range rows[lo:min(lo+perCmd, len(rows))] {
			for f := range tsbsFields {
				args = append(args, tsKey(r.host, f), r.ts, formatValue(r.vals[f]))
				e.ts.add(r.host, f, r.ts, r.vals[f])
			}
		}
		cmds = append(cmds, args)
	}
	e.pipeline(t, cmds, func(args []any, v any) error {
		a, ok := v.([]any)
		if !ok || len(a) != (len(args)-1)/3 {
			return fmt.Errorf("replied %v", v)
		}
		for i, x := range a {
			if x != args[2+3*i] {
				return fmt.Errorf("slot %d replied %v, want %v", i, x, args[2+3*i])
			}
		}
		return nil
	})
}

// docJSON is a row in the document shape of TSBS pull request #173.
func (e *tsbsEnv) docJSON(r tsbsRow) string {
	var b strings.Builder
	b.WriteString(`{"measurement":"cpu","time":`)
	b.WriteString(ejsonDate(r.ts))
	for f, v := range r.vals {
		fmt.Fprintf(&b, `,"%s":%s`, tsbsFieldNames[f], strconv.FormatFloat(v, 'f', 1, 64))
	}
	b.WriteString(`,"tags":{`)
	for i, k := range tsbsTagKeys {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"%s":%q`, k, e.hosts[r.host][i])
	}
	b.WriteString("}}")
	return b.String()
}

// insertDocs sends rows to tsbs.cpu as DOC.INSERT commands of 500
// documents and adds them to the document model.
func (e *tsbsEnv) insertDocs(t testing.TB, rows []tsbsRow) {
	t.Helper()
	var cmds [][]any
	const perCmd = 500
	for lo := 0; lo < len(rows); lo += perCmd {
		args := []any{"DOC.INSERT", tsbsNS}
		for _, r := range rows[lo:min(lo+perCmd, len(rows))] {
			args = append(args, e.docJSON(r))
			e.docs = append(e.docs, r)
		}
		cmds = append(cmds, args)
	}
	e.pipeline(t, cmds, func(args []any, v any) error {
		a, ok := v.([]any)
		if !ok || len(a) != 3 {
			return fmt.Errorf("replied %v", v)
		}
		if n, _ := a[0].(int64); n != int64(len(args)-2) {
			return fmt.Errorf("n = %v, want %d", a[0], len(args)-2)
		}
		if we, _ := a[2].([]any); len(we) != 0 {
			return fmt.Errorf("writeErrors %v", we)
		}
		return nil
	})
}

// checkCounts compares the sample and row counts with the models: NIL.COUNT
// over the TS.* keys, DOC.COUNT and DOC.STATS over the collection.
func (e *tsbsEnv) checkCounts(t testing.TB) {
	t.Helper()
	if got, want := asInt(t, doTS(t, e.rdb, "NIL.COUNT", "0.__ts", "{}")), e.ts.samples(); got != want {
		t.Errorf("NIL.COUNT 0.__ts = %d, want %d", got, want)
	}
	if got := asInt(t, doTS(t, e.rdb, "DOC.COUNT", tsbsNS)); got != int64(len(e.docs)) {
		t.Errorf("DOC.COUNT %s = %d, want %d", tsbsNS, got, len(e.docs))
	}
	if got := asInt(t, pairs(t, doTS(t, e.rdb, "DOC.STATS", tsbsNS))["count"]); got != int64(len(e.docs)) {
		t.Errorf("DOC.STATS %s count = %d, want %d", tsbsNS, got, len(e.docs))
	}
}

// mark writes, just before q runs, one sample that q has to count: a
// TS.ADD to one of its series and a DOC.INSERT of a row of the same host
// at the same time, between two ticks. Its value or time is one no other
// sample of the query has, so the answer changes only if the read sees
// the write.
func (e *tsbsEnv) mark(t testing.TB, q tsbsQuery) {
	t.Helper()
	e.marks[q.name]++
	n := int64(e.marks[q.name])
	h, f, v := q.host, 0, 101.0
	var ts int64
	switch q.name {
	case "single-groupby-1-1-1":
		ts = q.from + n*tsbsStepMS + 5000
	case "cpu-max-all-1":
		f, ts = 2, tsbsStart+hourMS+n*tsbsStepMS+5000
	case "double-groupby-all":
		h, f, v, ts = 0, 1, 99, tsbsStart+30*minuteMS+n*tsbsStepMS+5000
	case "high-cpu-1":
		v, ts = 95, tsbsStart+2*hourMS+n*tsbsStepMS+5000
	case "lastpoint":
		h, v, ts = 5, 42, tsbsStart+6*hourMS+n*tsbsStepMS+5000
	case "groupby-orderby-limit":
		// Inside the last minute bucket before the end, between ticks.
		h, ts = 9, q.to-n*1000
	}
	if got := doTS(t, e.rdb, "TS.ADD", tsKey(h, f), ts, formatValue(v)); got != ts {
		t.Fatalf("TS.ADD marker replied %v, want %d", got, ts)
	}
	e.ts.add(h, f, ts, v)
	row := tsbsRow{ts: ts, host: h}
	row.vals[f] = v
	e.insertDocs(t, []tsbsRow{row})
}

// runQueries runs the six queries through TS.MRANGE/TS.MGET,
// NIL.AGGREGATE, DOC.AGGREGATE and SQL, and compares every answer with
// the brute-force answer over the models. With markers, each query first
// writes a sample it has to count. It returns the answers by query and
// path.
func (e *tsbsEnv) runQueries(t *testing.T, markers bool) map[string]canon {
	out := map[string]canon{}
	for _, q := range e.queries() {
		t.Run(q.name, func(t *testing.T) {
			if markers {
				tsBefore, docBefore := e.tsWant(q), e.docWant(q)
				e.mark(t, q)
				if diffCanon(e.tsWant(q), tsBefore) == "" || diffCanon(e.docWant(q), docBefore) == "" {
					t.Fatalf("the marker does not change the expected answer")
				}
			}
			wantTS, wantDoc := e.tsWant(q), e.docWant(q)
			if len(wantTS) == 0 || len(wantDoc) == 0 {
				t.Fatalf("empty expected answer: %d TS values, %d document values", len(wantTS), len(wantDoc))
			}
			for _, path := range []struct {
				name string
				run  func() canon
			}{
				{"ts", func() canon { return e.tsAnswer(t, q) }},
				{"nil.aggregate", func() canon { return e.docAnswer(t, q, "NIL.AGGREGATE") }},
				{"doc.aggregate", func() canon { return e.docAnswer(t, q, "DOC.AGGREGATE") }},
				{"sql", func() canon { return e.sqlAnswer(t, q) }},
			} {
				began := time.Now()
				got := path.run()
				if d := time.Since(began); d > time.Second {
					t.Logf("%s took %v", path.name, d.Round(time.Millisecond))
				}
				want := wantDoc
				if path.name == "ts" {
					want = wantTS
				}
				if d := diffCanon(got, want); d != "" {
					t.Errorf("%s: %s", path.name, d)
				}
				out[q.name+"/"+path.name] = got
			}
		})
	}
	return out
}

// tsSeries is one entry of a TS.MRANGE or TS.MGET reply.
type tsSeries struct {
	name   string
	labels map[string]string
	pts    []tsPoint
}

// mrange runs a TS.MRANGE or TS.MREVRANGE (mget false) or a TS.MGET and
// reads its RESP2 reply: [[name, [[label, value]...], samples]...].
func (e *tsbsEnv) mrange(t testing.TB, mget bool, args ...any) []tsSeries {
	t.Helper()
	v := doTS(t, e.rdb, args...)
	a, ok := v.([]any)
	if !ok {
		t.Fatalf("%s replied %v", argText(args), v)
	}
	out := make([]tsSeries, 0, len(a))
	for _, x := range a {
		ent, ok := x.([]any)
		if !ok || len(ent) != 3 {
			t.Fatalf("%s: entry %v is not [name, labels, samples]", argText(args), x)
		}
		s := tsSeries{name: fmt.Sprint(ent[0]), labels: map[string]string{}}
		labels, _ := ent[1].([]any)
		for _, l := range labels {
			if p, ok := l.([]any); ok && len(p) == 2 {
				s.labels[fmt.Sprint(p[0])] = fmt.Sprint(p[1])
			}
		}
		raw, _ := ent[2].([]any)
		if mget {
			raw = nil
			if smp, _ := ent[2].([]any); len(smp) == 2 {
				raw = []any{smp}
			}
		}
		for _, r := range raw {
			p, ok := r.([]any)
			if !ok || len(p) != 2 {
				t.Fatalf("%s: sample %v is not [ts, value]", argText(args), r)
			}
			s.pts = append(s.pts, tsPoint{asInt(t, p[0]), asFloat(t, p[1])})
		}
		out = append(out, s)
	}
	return out
}

// buckets aggregates the samples of pts in [from, to] into buckets of
// width aligned to 0, as AGGREGATION does, in time order.
func buckets(pts []tsPoint, from, to, width int64, agg func([]float64) float64) []tsPoint {
	var out []tsPoint
	var vals []float64
	cur := int64(-1)
	flush := func() {
		if len(vals) > 0 {
			out = append(out, tsPoint{cur, agg(vals)})
			vals = vals[:0]
		}
	}
	for _, p := range pts {
		if p.ts < from || p.ts > to {
			continue
		}
		if b := p.ts - p.ts%width; b != cur {
			flush()
			cur = b
		}
		vals = append(vals, p.v)
	}
	flush()
	return out
}

func maxOf(v []float64) float64 { return slices.Max(v) }

func avgOf(v []float64) float64 {
	var s float64
	for _, x := range v {
		s += x
	}
	return s / float64(len(v))
}

// tsAnswer runs q's commands from the RedisTimeSeries TSBS fork.
func (e *tsbsEnv) tsAnswer(t testing.TB, q tsbsQuery) canon {
	t.Helper()
	c := canon{}
	host := "hostname=" + hostName(q.host)
	add := func(prefix string, ss []tsSeries) {
		for _, s := range ss {
			for _, p := range s.pts {
				c[ckey(prefix, s.name, p.ts)] = p.v
			}
		}
	}
	switch q.name {
	case "single-groupby-1-1-1":
		add("", e.mrange(t, false, "TS.MRANGE", q.from, q.to, "AGGREGATION", "MAX", minuteMS,
			"FILTER", "measurement=cpu", "fieldname=usage_user", host))
	case "cpu-max-all-1":
		add("", e.mrange(t, false, "TS.MRANGE", q.from, q.to, "AGGREGATION", "MAX", hourMS,
			"FILTER", "measurement=cpu", host))
	case "double-groupby-all":
		add("", e.mrange(t, false, "TS.MRANGE", q.from, q.to, "AGGREGATION", "AVG", hourMS,
			"FILTER", "measurement=cpu", "GROUPBY", "hostname", "REDUCE", "max"))
	case "high-cpu-1":
		first := e.mrange(t, false, "TS.MRANGE", q.from, q.to, "FILTER_BY_VALUE", "90.0", "1000",
			"FILTER", "fieldname=usage_user", "measurement=cpu", host, "GROUPBY", "fieldname", "REDUCE", "max")
		add("1", first)
		if len(first) == 0 || len(first[0].pts) == 0 {
			return c
		}
		args := []any{"TS.MRANGE", q.from, q.to, "FILTER_BY_TS"}
		for _, p := range first[0].pts {
			args = append(args, p.ts)
		}
		add("2", e.mrange(t, false, append(args, "FILTER", "measurement=cpu", host)...))
	case "lastpoint":
		for _, s := range e.mrange(t, true, "TS.MGET", "SELECTED_LABELS", "hostname", "fieldname",
			"FILTER", "measurement=cpu", "hostname!=") {
			h, f := s.labels["hostname"], s.labels["fieldname"]
			if s.name != "{"+h+"}_cpu_"+f {
				t.Errorf("TS.MGET entry %s has labels hostname=%s fieldname=%s", s.name, h, f)
			}
			for _, p := range s.pts {
				c[ckey(h, f)] = p.v
				c[ckey(h, f, "ts")] = float64(p.ts)
			}
		}
	case "groupby-orderby-limit":
		ss := e.mrange(t, false, "TS.MREVRANGE", "-", q.to, "COUNT", 5, "AGGREGATION", "MAX", minuteMS,
			"FILTER", "measurement=cpu", "fieldname=usage_user")
		for _, s := range ss {
			if len(s.pts) > 5 || !slices.IsSortedFunc(s.pts, func(a, b tsPoint) int { return int(b.ts - a.ts) }) {
				t.Errorf("TS.MREVRANGE %s: %v is not at most 5 buckets, newest first", s.name, s.pts)
			}
		}
		add("", ss)
	}
	return c
}

// tsWant is q's TS.* answer computed from the TS model.
func (e *tsbsEnv) tsWant(q tsbsQuery) canon {
	c := canon{}
	m := &e.ts
	switch q.name {
	case "single-groupby-1-1-1":
		for _, b := range buckets(m[q.host][0], q.from, q.to, minuteMS, maxOf) {
			c[ckey("", tsKey(q.host, 0), b.ts)] = b.v
		}
	case "cpu-max-all-1":
		for f := range tsbsFields {
			for _, b := range buckets(m[q.host][f], q.from, q.to, hourMS, maxOf) {
				c[ckey("", tsKey(q.host, f), b.ts)] = b.v
			}
		}
	case "double-groupby-all":
		for h := range tsbsHosts {
			for f := range tsbsFields {
				for _, b := range buckets(m[h][f], q.from, q.to, hourMS, avgOf) {
					c.max(ckey("", "hostname="+hostName(h), b.ts), b.v)
				}
			}
		}
	case "high-cpu-1":
		picked := map[int64]bool{}
		for _, p := range m[q.host][0] {
			if p.ts >= q.from && p.ts <= q.to && p.v >= 90 && p.v <= 1000 {
				c[ckey("1", "fieldname=usage_user", p.ts)] = p.v
				picked[p.ts] = true
			}
		}
		for f := range tsbsFields {
			for _, p := range m[q.host][f] {
				if picked[p.ts] {
					c[ckey("2", tsKey(q.host, f), p.ts)] = p.v
				}
			}
		}
	case "lastpoint":
		for h := range tsbsHosts {
			for f := range tsbsFields {
				if s := m[h][f]; len(s) > 0 {
					last := s[len(s)-1]
					c[ckey(hostName(h), tsbsFieldNames[f])] = last.v
					c[ckey(hostName(h), tsbsFieldNames[f], "ts")] = float64(last.ts)
				}
			}
		}
	case "groupby-orderby-limit":
		for h := range tsbsHosts {
			bs := buckets(m[h][0], 0, q.to, minuteMS, maxOf)
			for _, b := range bs[max(0, len(bs)-5):] {
				c[ckey("", tsKey(h, 0), b.ts)] = b.v
			}
		}
	}
	return c
}

// docPipeline is q's pipeline over tsbs.cpu, after TSBS pull request #173's
// MongoDB queries.
func docPipeline(q tsbsQuery) string {
	window := `"time":{"$gte":` + ejsonDate(q.from) + `,"$lt":` + ejsonDate(q.to) + `}`
	host := `"tags.hostname":{"$in":["` + hostName(q.host) + `"]}`
	accs := func(prefix, op string) string {
		parts := make([]string, tsbsFields)
		for i, f := range tsbsFieldNames {
			parts[i] = `"` + prefix + f + `":{"` + op + `":"$` + f + `"}`
		}
		return strings.Join(parts, ",")
	}
	switch q.name {
	case "single-groupby-1-1-1":
		return `[{"$match":{"measurement":"cpu",` + window + `,` + host + `}},` +
			`{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"minute"}},"max_usage_user":{"$max":"$usage_user"}}},` +
			`{"$sort":{"_id":1}}]`
	case "cpu-max-all-1":
		return `[{"$match":{"measurement":"cpu",` + host + `,` + window + `}},` +
			`{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"hour"}},` + accs("max_", "$max") + `}},` +
			`{"$sort":{"_id":1}}]`
	case "double-groupby-all":
		return `[{"$match":{"measurement":"cpu",` + window + `}},` +
			`{"$group":{"_id":{"time":{"$dateTrunc":{"date":"$time","unit":"hour"}},"hostname":"$tags.hostname"},` +
			accs("avg_", "$avg") + `}},{"$sort":{"_id.time":1,"_id.hostname":1}}]`
	case "high-cpu-1":
		return `[{"$match":{"measurement":"cpu",` + window + `,"usage_user":{"$gt":90.0},` + host + `}},` +
			`{"$set":{"tags":"$tags.hostname"}}]`
	case "lastpoint":
		return `[{"$sort":{"time":-1}},{"$group":{"_id":{"hostname":"$tags.hostname"},"time":{"$first":"$time"},` +
			accs("", "$first") + `,"measurement":{"$first":"$measurement"}}},{"$sort":{"_id.hostname":1}}]`
	case "groupby-orderby-limit":
		return `[{"$match":{"measurement":"cpu","time":{"$gte":` + ejsonDate(tsbsStart) + `,"$lt":` + ejsonDate(q.to) + `}}},` +
			`{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"minute"}},"max_value":{"$max":"$usage_user"}}},` +
			`{"$sort":{"_id":-1}},{"$limit":5}]`
	}
	return ""
}

// docAnswer runs q's pipeline with cmd (NIL.AGGREGATE or DOC.AGGREGATE).
func (e *tsbsEnv) docAnswer(t testing.TB, q tsbsQuery, cmd string) canon {
	t.Helper()
	docs := cursorDocs(t, e.rdb, cmd, tsbsNS, docPipeline(q), "BATCH", 100000)
	c := canon{}
	var order []int64
	for _, d := range docs {
		id := d.Lookup("_id")
		switch q.name {
		case "single-groupby-1-1-1":
			ms := dateOf(t, id)
			order = append(order, ms)
			c[ckey(ms)] = number(t, d.Lookup("max_usage_user"))
		case "groupby-orderby-limit":
			ms := dateOf(t, id)
			order = append(order, -ms)
			c[ckey(ms)] = number(t, d.Lookup("max_value"))
		case "cpu-max-all-1":
			ms := dateOf(t, id)
			order = append(order, ms)
			for _, f := range tsbsFieldNames {
				c[ckey(ms, f)] = number(t, d.Lookup("max_"+f))
			}
		case "double-groupby-all":
			ms := dateOf(t, d.Lookup("_id", "time"))
			h := d.Lookup("_id", "hostname").StringValue()
			for _, f := range tsbsFieldNames {
				c[ckey(ms, h, f)] = number(t, d.Lookup("avg_"+f))
			}
		case "high-cpu-1":
			if got := d.Lookup("tags").StringValue(); got != hostName(q.host) {
				t.Errorf("%s high-cpu-1 row for %s, want %s", cmd, got, hostName(q.host))
			}
			c[ckey(dateOf(t, d.Lookup("time")))] = number(t, d.Lookup("usage_user"))
		case "lastpoint":
			h := d.Lookup("_id", "hostname").StringValue()
			c[ckey(h, "time")] = float64(dateOf(t, d.Lookup("time")))
			for _, f := range tsbsFieldNames {
				c[ckey(h, f)] = number(t, d.Lookup(f))
			}
		}
	}
	if !slices.IsSorted(order) {
		t.Errorf("%s %s: groups out of $sort order: %v", cmd, q.name, order)
	}
	if q.name == "groupby-orderby-limit" && len(docs) > 5 {
		t.Errorf("%s %s: %d groups after $limit 5", cmd, q.name, len(docs))
	}
	return c
}

// docWant is q's answer over the collection computed from the document
// model; the SQL path computes the same thing.
func (e *tsbsEnv) docWant(q tsbsQuery) canon {
	c := canon{}
	in := func(r tsbsRow) bool { return r.ts >= q.from && r.ts < q.to }
	switch q.name {
	case "single-groupby-1-1-1":
		for _, r := range e.docs {
			if r.host == q.host && in(r) {
				c.max(ckey(r.ts-r.ts%minuteMS), r.vals[0])
			}
		}
	case "cpu-max-all-1":
		for _, r := range e.docs {
			if r.host == q.host && in(r) {
				for f, name := range tsbsFieldNames {
					c.max(ckey(r.ts-r.ts%hourMS, name), r.vals[f])
				}
			}
		}
	case "double-groupby-all":
		sums, counts := map[string]float64{}, map[string]float64{}
		for _, r := range e.docs {
			if !in(r) {
				continue
			}
			for f, name := range tsbsFieldNames {
				k := ckey(r.ts-r.ts%hourMS, hostName(r.host), name)
				sums[k] += r.vals[f]
				counts[k]++
			}
		}
		for k, s := range sums {
			c[k] = s / counts[k]
		}
	case "high-cpu-1":
		for _, r := range e.docs {
			if r.host == q.host && in(r) && r.vals[0] > 90 {
				c[ckey(r.ts)] = r.vals[0]
			}
		}
	case "lastpoint":
		last := map[int]tsbsRow{}
		for _, r := range e.docs {
			if cur, ok := last[r.host]; !ok || r.ts > cur.ts {
				last[r.host] = r
			}
		}
		for h, r := range last {
			c[ckey(hostName(h), "time")] = float64(r.ts)
			for f, name := range tsbsFieldNames {
				c[ckey(hostName(h), name)] = r.vals[f]
			}
		}
	case "groupby-orderby-limit":
		mins := canon{}
		for _, r := range e.docs {
			if r.ts >= tsbsStart && r.ts < q.to {
				mins.max(strconv.FormatInt(r.ts-r.ts%minuteMS, 10), r.vals[0])
			}
		}
		keys := make([]int64, 0, len(mins))
		for k := range mins {
			n, _ := strconv.ParseInt(k, 10, 64)
			keys = append(keys, n)
		}
		slices.Sort(keys)
		for _, k := range keys[max(0, len(keys)-5):] {
			c[ckey(k)] = mins[strconv.FormatInt(k, 10)]
		}
	}
	return c
}

// docReads checks DOC.COUNT, DOC.FIND and DOC.DISTINCT on tsbs.cpu.
func (e *tsbsEnv) docReads(t *testing.T) {
	const host = 12
	lo, hi := tsbsStart+hourMS+5*minuteMS, tsbsStart+hourMS+15*minuteMS
	filter := fmt.Sprintf(`{"tags.hostname":%q,"time":{"$gte":%s,"$lt":%s}}`, hostName(host), ejsonDate(lo), ejsonDate(hi))
	var window []tsbsRow
	for _, r := range e.docs {
		if r.host == host && r.ts >= lo && r.ts < hi {
			window = append(window, r)
		}
	}
	slices.SortFunc(window, func(a, b tsbsRow) int { return int(a.ts - b.ts) })
	count := func(pred func(tsbsRow) bool) int64 {
		var n int64
		for _, r := range e.docs {
			if pred(r) {
				n++
			}
		}
		return n
	}
	for _, tc := range []struct {
		filter string
		want   int64
	}{
		{"{}", int64(len(e.docs))},
		{filter, int64(len(window))},
		{`{"usage_user":{"$gte":50}}`, count(func(r tsbsRow) bool { return r.vals[0] >= 50 })},
		{`{"tags.region":"region_1","usage_idle":{"$lt":10}}`, count(func(r tsbsRow) bool {
			return e.hosts[r.host][1] == "region_1" && r.vals[2] < 10
		})},
	} {
		if got := asInt(t, doTS(t, e.rdb, "DOC.COUNT", tsbsNS, tc.filter)); got != tc.want {
			t.Errorf("DOC.COUNT %s = %d, want %d", tc.filter, got, tc.want)
		}
	}

	// Without SORT one host's rows come in time order; SORT time -1 with
	// LIMIT gives the newest first.
	checkRows := func(what string, docs []bson.Raw, want []tsbsRow) {
		t.Helper()
		if len(docs) != len(want) {
			t.Fatalf("%s: %d rows, want %d", what, len(docs), len(want))
		}
		for i, d := range docs {
			r := want[i]
			if ts := dateOf(t, d.Lookup("time")); ts != r.ts {
				t.Fatalf("%s: row %d at %d, want %d", what, i, ts, r.ts)
			}
			if h := d.Lookup("tags", "hostname").StringValue(); h != hostName(r.host) {
				t.Errorf("%s: row %d of %s", what, i, h)
			}
			if m := d.Lookup("measurement").StringValue(); m != "cpu" {
				t.Errorf("%s: row %d measurement %q", what, i, m)
			}
			for f, name := range tsbsFieldNames {
				if v := number(t, d.Lookup(name)); v != r.vals[f] {
					t.Errorf("%s: row %d %s = %v, want %v", what, i, name, v, r.vals[f])
				}
			}
		}
	}
	checkRows("DOC.FIND", cursorDocs(t, e.rdb, "DOC.FIND", tsbsNS, filter), window)
	newest := slices.Clone(window)
	slices.Reverse(newest)
	checkRows("DOC.FIND SORT time -1 LIMIT 7", cursorDocs(t, e.rdb, "DOC.FIND", tsbsNS, filter, "SORT", `{"time":-1}`, "LIMIT", 7), newest[:7])

	// DOC.DISTINCT of two meta paths and of a measurement field.
	distinct := func(args ...any) []bson.RawValue {
		t.Helper()
		a, ok := doTS(t, e.rdb, args...).([]any)
		if !ok {
			t.Fatalf("%s did not reply an array", argText(args))
		}
		out := make([]bson.RawValue, len(a))
		for i, x := range a {
			var d bson.Raw
			if err := bson.UnmarshalExtJSON([]byte(`{"v":`+x.(string)+`}`), false, &d); err != nil {
				t.Fatalf("%s: value %v: %v", argText(args), x, err)
			}
			out[i] = d.Lookup("v")
		}
		return out
	}
	strSet := func(vals []bson.RawValue) []string {
		out := make([]string, len(vals))
		for i, v := range vals {
			out[i] = v.StringValue()
		}
		slices.Sort(out)
		return out
	}
	var wantHosts, wantRegions []string
	for h := range tsbsHosts {
		wantHosts = append(wantHosts, hostName(h))
		if !slices.Contains(wantRegions, e.hosts[h][1]) {
			wantRegions = append(wantRegions, e.hosts[h][1])
		}
	}
	slices.Sort(wantHosts)
	slices.Sort(wantRegions)
	if got := strSet(distinct("DOC.DISTINCT", tsbsNS, "tags.hostname")); !slices.Equal(got, wantHosts) {
		t.Errorf("DOC.DISTINCT tags.hostname = %v, want %v", got, wantHosts)
	}
	if got := strSet(distinct("DOC.DISTINCT", tsbsNS, "tags.region")); !slices.Equal(got, wantRegions) {
		t.Errorf("DOC.DISTINCT tags.region = %v, want %v", got, wantRegions)
	}
	var wantVals []float64
	for _, r := range window {
		if !slices.Contains(wantVals, r.vals[0]) {
			wantVals = append(wantVals, r.vals[0])
		}
	}
	slices.Sort(wantVals)
	var gotVals []float64
	for _, v := range distinct("DOC.DISTINCT", tsbsNS, "usage_user", filter) {
		gotVals = append(gotVals, number(t, v))
	}
	slices.Sort(gotVals)
	if !slices.Equal(gotVals, wantVals) {
		t.Errorf("DOC.DISTINCT usage_user = %v, want %v", gotVals, wantVals)
	}
}

// TestTSIntegration loads the TSBS-shaped data set through TS.MADD and
// DOC.INSERT, seals it, and checks the six TSBS queries on every path
// against brute force: with a fresh sample written before each query,
// after a restart that replays the head, and on --readonly checkpoints
// taken before the first time-series collection and after the load.
func TestTSIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the nildb binary")
	}
	bin := nildbBinary(t)
	dir := filepath.Join(t.TempDir(), "data")
	cpBefore := filepath.Join(t.TempDir(), "cp-before")
	cpAfter := filepath.Join(t.TempDir(), "cp-after")
	addr := freeAddr(t)
	// A short seal interval keeps the background sealer busy during the
	// load, so reads meet sealed parts, re-sealed windows and head rows.
	p := start(t, bin, addr, "--dir", dir, "--ts-seal-interval", "2s")
	e := &tsbsEnv{ctx: context.Background(), rdb: tsClient(addr, 0), marks: map[string]int{}}

	if v := doTS(t, e.rdb, "SET", "plain", "before"); v != "OK" {
		t.Fatalf("SET: %v", v)
	}
	doTS(t, e.rdb, "ROCKS.CHECKPOINT", cpBefore)

	hosts, rows := genTSBS()
	e.hosts, e.high = hosts, highHost(rows)
	began := time.Now()
	e.loadTS(t, rows)
	tsLoad := time.Since(began)
	if v := doTS(t, e.rdb, "DOC.CREATE", tsbsNS, "TIMESERIES", "TIMEFIELD", "time", "METAFIELD", "tags"); v != "OK" {
		t.Fatalf("DOC.CREATE: %v", v)
	}
	began = time.Now()
	e.insertDocs(t, rows)
	docLoad := time.Since(began)
	began = time.Now()
	seal := pairs(t, doTS(t, e.rdb, "NIL.TSADMIN", "SEAL", "*"))
	t.Logf("%s: %d samples through TS.MADD in %v, %d rows through DOC.INSERT in %v; NIL.TSADMIN SEAL * in %v: %v",
		store.TestEngine(), e.ts.samples(), tsLoad.Round(time.Millisecond), len(rows), docLoad.Round(time.Millisecond),
		time.Since(began).Round(time.Millisecond), seal)
	e.checkCounts(t)
	e.schema = sampleCPU(t, e.rdb)

	t.Run("fresh", func(t *testing.T) { e.runQueries(t, true) })
	t.Run("doc-reads", e.docReads)
	t.Run("keystats", func(t *testing.T) {
		m := pairs(t, doTS(t, e.rdb, "NIL.KEYSTATS", 0))
		if m["TSDB-TYPE"] != int64(tsbsHosts*tsbsFields) || m["string"] != int64(1) || m["keys"] != int64(tsbsHosts*tsbsFields+1) {
			t.Errorf("NIL.KEYSTATS 0 = %v, want %d TSDB-TYPE keys and one string", m, tsbsHosts*tsbsFields)
		}
	})
	t.Run("scan-io-low", e.scanIOLow)
	t.Run("info", e.infoTimeseries)

	// Head rows for the restart to replay: stop background sealing, seal
	// what is there, then write late rows into a sealed window and rows of
	// a new window, and take the second checkpoint.
	if v := doTS(t, e.rdb, "CONFIG", "SET", "nildb.ts-seal-interval", "24h"); v != "OK" {
		t.Fatalf("CONFIG SET nildb.ts-seal-interval: %v", v)
	}
	time.Sleep(2500 * time.Millisecond) // the sealer's 2 s timer fires once more and re-arms at 24 h
	doTS(t, e.rdb, "NIL.TSADMIN", "SEAL", "*")
	e.writeHeadRows(t)
	for _, ns := range []string{"0.__ts", tsbsNS} {
		st := pairs(t, doTS(t, e.rdb, "NIL.TSADMIN", "STATS", ns))
		if asInt(t, st["headRows"]) == 0 {
			t.Errorf("NIL.TSADMIN STATS %s: no head rows before the restart: %v", ns, st)
		}
	}
	doTS(t, e.rdb, "ROCKS.CHECKPOINT", cpAfter)
	var before map[string]canon
	t.Run("head", func(t *testing.T) {
		before = e.runQueries(t, false)
		e.checkCounts(t)
	})

	restart := func(args ...string) {
		t.Helper()
		e.rdb.Close()
		p.stop(t, syscall.SIGTERM)
		p = start(t, bin, addr, args...)
		e.rdb = tsClient(addr, 0)
	}
	same := func(t *testing.T, got map[string]canon) {
		t.Helper()
		for k, want := range before {
			if d := diffCanon(got[k], want); d != "" {
				t.Errorf("%s differs from the answer before the restart: %s", k, d)
			}
		}
	}

	restart("--dir", dir, "--ts-seal-interval", "24h")
	t.Run("restart", func(t *testing.T) {
		same(t, e.runQueries(t, false))
		e.checkCounts(t)
	})

	restart("--readonly", cpAfter)
	t.Run("readonly-after", func(t *testing.T) {
		same(t, e.runQueries(t, false))
		e.checkCounts(t)
		if msg := errTS(t, e.rdb, "TS.ADD", tsKey(0, 0), tsbsStart+5, 1); !strings.HasPrefix(msg, "ERR ") {
			t.Errorf("TS.ADD on --readonly: %s", msg)
		}
		if msg := errTS(t, e.rdb, "DOC.INSERT", tsbsNS, e.docJSON(tsbsRow{ts: tsbsStart + 5})); !strings.HasPrefix(msg, "ERR ") {
			t.Errorf("DOC.INSERT on --readonly: %s", msg)
		}
	})

	restart("--readonly", cpBefore)
	t.Run("readonly-before", func(t *testing.T) {
		if v := doTS(t, e.rdb, "GET", "plain"); v != "before" {
			t.Errorf("GET plain = %v", v)
		}
		if v := doTS(t, e.rdb, "DOC.COLLECTIONS", "tsbs"); len(v.([]any)) != 0 {
			t.Errorf("DOC.COLLECTIONS tsbs = %v, want none", v)
		}
		if n := asInt(t, doTS(t, e.rdb, "DOC.COUNT", tsbsNS)); n != 0 {
			t.Errorf("DOC.COUNT %s = %d", tsbsNS, n)
		}
		if msg := errTS(t, e.rdb, "TS.GET", tsKey(0, 0)); msg != "ERR TSDB: the key does not exist" {
			t.Errorf("TS.GET: %s", msg)
		}
		if v := doTS(t, e.rdb, "TS.MRANGE", "-", "+", "FILTER", "measurement=cpu"); len(v.([]any)) != 0 {
			t.Errorf("TS.MRANGE = %v, want no series", v)
		}
		if m := pairs(t, doTS(t, e.rdb, "NIL.KEYSTATS", 0)); m["TSDB-TYPE"] != int64(0) || m["keys"] != int64(1) {
			t.Errorf("NIL.KEYSTATS 0 = %v", m)
		}
	})
	e.rdb.Close()
	p.stop(t, syscall.SIGTERM)
}

// writeHeadRows writes, for every host, a late row into the sealed
// window of the first hour and a row of a new window after the data.
func (e *tsbsEnv) writeHeadRows(t testing.TB) {
	t.Helper()
	var rows []tsbsRow
	var cmd []any
	for h := range tsbsHosts {
		for _, at := range []struct {
			ts int64
			v  float64
		}{{tsbsStart + hourMS + 3000, 50}, {tsbsStart + 6*hourMS + 30*minuteMS + 7000, 60}} {
			r := tsbsRow{ts: at.ts, host: h}
			for f := range tsbsFields {
				r.vals[f] = at.v
			}
			rows = append(rows, r)
			if cmd == nil {
				cmd = []any{"TS.MADD"}
			}
			for f := range tsbsFields {
				cmd = append(cmd, tsKey(h, f), at.ts, formatValue(at.v))
				e.ts.add(h, f, at.ts, at.v)
			}
		}
	}
	e.pipeline(t, [][]any{cmd}, func(args []any, v any) error {
		if a, ok := v.([]any); !ok || len(a) != (len(args)-1)/3 {
			return fmt.Errorf("replied %v", v)
		}
		return nil
	})
	e.insertDocs(t, rows)
}

// scanIOLow checks that nildb.ts-scan-io-low starts at no, its default
// since phase 2, and that CONFIG SET yes takes effect: on RocksDB a
// NIL.AGGREGATE that decodes chunk bodies plans the shared pool under no
// and one worker under yes; the Rust engines have no I/O priority and
// plan the pool under both. The answer stays the same.
func (e *tsbsEnv) scanIOLow(t *testing.T) {
	q := e.queries()[0]
	workers := func() string {
		t.Helper()
		m := pairs(t, doTS(t, e.rdb, "NIL.AGGREGATE", tsbsNS, docPipeline(q), "EXPLAIN"))
		return fmt.Sprint(m["workers"])
	}
	get := func() string {
		t.Helper()
		a := doTS(t, e.rdb, "CONFIG", "GET", "nildb.ts-scan-io-low").([]any)
		return fmt.Sprint(a[1])
	}
	rocks := store.TestEngine() == store.EngineRocksDB
	if v := get(); v != "no" {
		t.Fatalf("nildb.ts-scan-io-low is %q at start, want the default no", v)
	}
	if w := workers(); w != "4" {
		t.Errorf("EXPLAIN workers under ts-scan-io-low no: %q, want 4", w)
	}
	if v := doTS(t, e.rdb, "CONFIG", "SET", "nildb.ts-scan-io-low", "yes"); v != "OK" {
		t.Fatalf("CONFIG SET: %v", v)
	}
	defer doTS(t, e.rdb, "CONFIG", "SET", "nildb.ts-scan-io-low", "no")
	if v := get(); v != "yes" {
		t.Errorf("CONFIG GET after SET yes: %q", v)
	}
	if w := workers(); rocks && w != "1 (io-low)" || !rocks && w != "4" {
		t.Errorf("EXPLAIN workers under ts-scan-io-low yes: %q", w)
	}
	if d := diffCanon(e.docAnswer(t, q, "NIL.AGGREGATE"), e.docWant(q)); d != "" {
		t.Errorf("NIL.AGGREGATE under ts-scan-io-low yes: %s", d)
	}
}

// infoTimeseries checks that INFO timeseries carries every field.
func (e *tsbsEnv) infoTimeseries(t *testing.T) {
	info, err := e.rdb.Info(e.ctx, "timeseries").Result()
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]int64{}
	for _, line := range strings.Split(info, "\r\n") {
		if k, v, ok := strings.Cut(line, ":"); ok {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Errorf("INFO timeseries line %q", line)
			}
			fields[k] = n
		}
	}
	for _, name := range []string{"ts_collections", "ts_entities", "ts_cache_bytes", "ts_cache_hits", "ts_cache_misses",
		"ts_tail_bytes", "ts_tail_evictions", "ts_windows_open", "ts_head_rows", "ts_watermark_lag_ms",
		"ts_seal_passes", "ts_seal_rows", "ts_seal_parts", "ts_seal_last_ms", "ts_late_rows",
		"ts_retention_partitions", "ts_sweeper_parts_deleted", "ts_mrange_waits", "ts_mrange_unslotted"} {
		if _, ok := fields[name]; !ok {
			t.Errorf("INFO timeseries lacks %s:\n%s", name, info)
		}
	}
	if fields["ts_collections"] != 2 || fields["ts_entities"] != tsbsHosts*tsbsFields+tsbsHosts {
		t.Errorf("INFO timeseries: %d collections and %d entities, want 2 and %d", fields["ts_collections"],
			fields["ts_entities"], tsbsHosts*tsbsFields+tsbsHosts)
	}
	if fields["ts_seal_passes"] == 0 || fields["ts_seal_rows"] == 0 || fields["ts_seal_parts"] == 0 {
		t.Errorf("INFO timeseries shows no seal work:\n%s", info)
	}
}

// TestTSKeysExecAndLeases runs, on one server, the Redis key commands on
// TS.* keys, DOC.* and TS.* reads inside EXEC of entities the same EXEC
// created (lead decision 8 of the build plan), and NIL.* reads at a held
// lease while retention, key expiry and a collection TTL move past what
// the lease saw (design 5.10, lead decision 7).
func TestTSKeysExecAndLeases(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the nildb binary")
	}
	bin := nildbBinary(t)
	addr := freeAddr(t)
	p := start(t, bin, addr, "--dir", filepath.Join(t.TempDir(), "data"), "--enable-debug-commands")
	t.Run("keys", func(t *testing.T) { tsKeyCommands(t, addr) })
	t.Run("exec", func(t *testing.T) { tsExecReads(t, addr) })
	// Last, because it moves the server clock.
	t.Run("leases", func(t *testing.T) { tsLeaseReads(t, addr) })
	p.stop(t, syscall.SIGTERM)
}

// TestTSWriteDefaults starts the binary without knob flags and checks the
// defaults of ts-performance-phase2.md section 2.4 through CONFIG GET and
// INFO rocksdb, then checks that the startup log warns about the loss
// window under --manual-wal-flush=yes and only then. The Rust engines
// refuse that flag at startup (TestBinaryManualWALFlush), so they stop
// after the defaults.
func TestTSWriteDefaults(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the nildb binary")
	}
	bin := nildbBinary(t)
	dir := filepath.Join(t.TempDir(), "data")
	addr := freeAddr(t)
	p := start(t, bin, addr, "--dir", dir)
	rdb := tsClient(addr, 0)
	for name, want := range map[string]string{
		"nildb.rate-limiter-auto-tune": "no",
		"nildb.rate-limiter-mode":      "all-io",
		"nildb.manual-wal-flush":       "no",
		"nildb.ts-scan-io-low":         "no",
		"nildb.ts-seal-mem-mb":         "512",
		"nildb.shutdown-timeout":       "30",
	} {
		if a := doTS(t, rdb, "CONFIG", "GET", name).([]any); len(a) != 2 || a[1] != want {
			t.Errorf("CONFIG GET %s = %v, want %s", name, a, want)
		}
	}
	info, err := rdb.Info(context.Background(), "rocksdb").Result()
	if err != nil || !strings.Contains(info, "rocksdb_rate_limiter_auto_tune:no\r\n") ||
		!strings.Contains(info, "rocksdb_manual_wal_flush:no\r\n") {
		t.Errorf("INFO rocksdb with the defaults: %v\n%s", err, info)
	}
	rdb.Close()
	if out := p.stop(t, syscall.SIGTERM); strings.Contains(out, manualWALFlushWarning) {
		t.Errorf("the log warns about manual-wal-flush, which is off:\n%s", out)
	}
	if store.TestEngine() != store.EngineRocksDB {
		return
	}

	p = start(t, bin, addr, "--dir", dir, "--manual-wal-flush=yes")
	rdb = tsClient(addr, 0)
	if v := doTS(t, rdb, "TS.ADD", "walkey", 1, 1); v != int64(1) {
		t.Errorf("TS.ADD under manual-wal-flush = %v", v)
	}
	info, err = rdb.Info(context.Background(), "rocksdb").Result()
	if err != nil || !strings.Contains(info, "rocksdb_manual_wal_flush:yes\r\n") {
		t.Errorf("INFO rocksdb under --manual-wal-flush=yes: %v\n%s", err, info)
	}
	rdb.Close()
	if out := p.stop(t, syscall.SIGTERM); strings.Count(out, manualWALFlushWarning) != 1 {
		t.Errorf("the log under --manual-wal-flush=yes does not carry the warning once:\n%s", out)
	}
}

func eqReply(t testing.TB, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %#v, want %#v", what, got, want)
	}
}

// tsKeyCommands checks TYPE, EXISTS, KEYS, SCAN, RENAME, DEL, EXPIRE and
// MOVE on TS.* keys, and that TS.GET and TS.MGET show no stale entry
// after DEL and RENAME.
func tsKeyCommands(t *testing.T, addr string) {
	c := tsClient(addr, 3)
	defer c.Close()
	none := "ERR TSDB: the key does not exist"
	eqReply(t, "TS.CREATE", doTS(t, c, "TS.CREATE", "k1", "LABELS", "kind", "probe"), "OK")
	eqReply(t, "TS.ADD", doTS(t, c, "TS.ADD", "k1", 1000, 1), int64(1000))
	eqReply(t, "TS.ADD", doTS(t, c, "TS.ADD", "k1", 2000, 2), int64(2000))
	eqReply(t, "TYPE k1", doTS(t, c, "TYPE", "k1"), "TSDB-TYPE")
	eqReply(t, "EXISTS k1", doTS(t, c, "EXISTS", "k1"), int64(1))
	eqReply(t, "KEYS *", doTS(t, c, "KEYS", "*"), []any{"k1"})
	eqReply(t, "SCAN 0 TYPE TSDB-TYPE", doTS(t, c, "SCAN", 0, "TYPE", "TSDB-TYPE"), []any{"0", []any{"k1"}})
	eqReply(t, "TS.GET k1", doTS(t, c, "TS.GET", "k1"), []any{int64(2000), "2"})

	eqReply(t, "RENAME k1 k2", doTS(t, c, "RENAME", "k1", "k2"), "OK")
	eqReply(t, "TS.GET k1 after RENAME", errTS(t, c, "TS.GET", "k1"), none)
	eqReply(t, "TS.GET k2 after RENAME", doTS(t, c, "TS.GET", "k2"), []any{int64(2000), "2"})
	eqReply(t, "TS.RANGE k2", doTS(t, c, "TS.RANGE", "k2", "-", "+"), []any{[]any{int64(1000), "1"}, []any{int64(2000), "2"}})
	eqReply(t, "TS.MGET after RENAME", doTS(t, c, "TS.MGET", "FILTER", "kind=probe"), []any{[]any{"k2", []any{}, []any{int64(2000), "2"}}})
	eqReply(t, "EXISTS k1 after RENAME", doTS(t, c, "EXISTS", "k1"), int64(0))
	eqReply(t, "TYPE k1 after RENAME", doTS(t, c, "TYPE", "k1"), "none")

	eqReply(t, "DEL k2", doTS(t, c, "DEL", "k2"), int64(1))
	eqReply(t, "TS.GET k2 after DEL", errTS(t, c, "TS.GET", "k2"), none)
	eqReply(t, "TS.MGET after DEL", doTS(t, c, "TS.MGET", "FILTER", "kind=probe"), []any{})
	// TS.ADD creates a new, empty series under the deleted name.
	eqReply(t, "TS.ADD k2 after DEL", doTS(t, c, "TS.ADD", "k2", 3000, 3), int64(3000))
	eqReply(t, "TS.RANGE k2 after DEL", doTS(t, c, "TS.RANGE", "k2", "-", "+"), []any{[]any{int64(3000), "3"}})

	eqReply(t, "EXPIRE k2 100", doTS(t, c, "EXPIRE", "k2", 100), int64(1))
	if ttl := asInt(t, doTS(t, c, "TTL", "k2")); ttl <= 0 || ttl > 100 {
		t.Errorf("TTL k2 = %d", ttl)
	}
	eqReply(t, "TS.GET k2 with a TTL", doTS(t, c, "TS.GET", "k2"), []any{int64(3000), "3"})
	eqReply(t, "PEXPIRE k2 50", doTS(t, c, "PEXPIRE", "k2", 50), int64(1))
	time.Sleep(150 * time.Millisecond)
	eqReply(t, "TS.GET k2 after its expiry", errTS(t, c, "TS.GET", "k2"), none)
	eqReply(t, "EXISTS k2 after its expiry", doTS(t, c, "EXISTS", "k2"), int64(0))
	eqReply(t, "KEYS * after the expiry", doTS(t, c, "KEYS", "*"), []any{})

	eqReply(t, "TS.CREATE k3", doTS(t, c, "TS.CREATE", "k3"), "OK")
	eqReply(t, "MOVE k3 0", errTS(t, c, "MOVE", "k3", 0), "ERR MOVE is not supported for time series keys")
	m := pairs(t, doTS(t, c, "NIL.KEYSTATS", 3))
	if m["TSDB-TYPE"] != int64(1) || m["keys"] != int64(1) {
		t.Errorf("NIL.KEYSTATS 3 = %v, want one TSDB-TYPE key", m)
	}
}

// tsExecReads checks that DOC.COUNT, DOC.FIND, DOC.AGGREGATE,
// DOC.DISTINCT, DOC.DELETE and DOC.STATS inside EXEC see an entity a
// DOC.INSERT earlier in the same EXEC created, and that DOC.COUNT over
// <db>.__ts sees a TS.* key created in the same EXEC.
func tsExecReads(t *testing.T, addr string) {
	c := tsClient(addr, 0)
	defer c.Close()
	ctx := context.Background()
	const ns = "exec.m"
	t0 := time.Date(2023, 11, 14, 22, 0, 0, 0, time.UTC).UnixMilli()
	row := func(ms int64, meta string, v int) string {
		return fmt.Sprintf(`{"t":%s,"m":%q,"v":%d}`, ejsonDate(ms), meta, v)
	}
	eqReply(t, "DOC.CREATE", doTS(t, c, "DOC.CREATE", ns, "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m"), "OK")
	doTS(t, c, "DOC.INSERT", ns, row(t0, "a", 1))
	cmds, err := c.TxPipelined(ctx, func(p goredis.Pipeliner) error {
		p.Do(ctx, "DOC.INSERT", ns, row(t0+1000, "b", 2), row(t0+2000, "b", 3))
		p.Do(ctx, "DOC.COUNT", ns)
		p.Do(ctx, "DOC.FIND", ns, `{"m":"b"}`, "SORT", `{"t":1}`)
		p.Do(ctx, "DOC.AGGREGATE", ns, `[{"$group":{"_id":"$m","n":{"$sum":1},"s":{"$sum":"$v"}}},{"$sort":{"_id":1}}]`)
		p.Do(ctx, "DOC.DISTINCT", ns, "m")
		p.Do(ctx, "DOC.DELETE", ns, `{"m":"b","t":{"$lte":`+ejsonDate(t0+1000)+`}}`, "MULTI")
		p.Do(ctx, "DOC.COUNT", ns)
		p.Do(ctx, "DOC.STATS", ns)
		p.Do(ctx, "TS.CREATE", "fresh", "LABELS", "g", "exec")
		p.Do(ctx, "TS.ADD", "fresh", 5, 1)
		p.Do(ctx, "DOC.COUNT", "0.__ts", `{"meta.__key":"fresh"}`)
		return nil
	})
	if err != nil {
		t.Fatalf("EXEC: %v", err)
	}
	val := func(i int) any { return cmds[i].(*goredis.Cmd).Val() }
	if n := val(0).([]any)[0]; n != int64(2) {
		t.Errorf("DOC.INSERT inside EXEC: n = %v", n)
	}
	eqReply(t, "DOC.COUNT inside EXEC", val(1), int64(3))
	docs, _ := cursorBatch(t, val(2))
	var vs []float64
	for _, d := range docs {
		vs = append(vs, number(t, d.Lookup("v")))
	}
	eqReply(t, "DOC.FIND m=b inside EXEC: v", vs, []float64{2, 3})
	groups, _ := cursorBatch(t, val(3))
	var got []string
	for _, g := range groups {
		got = append(got, fmt.Sprintf("%s:%v:%v", g.Lookup("_id").StringValue(), number(t, g.Lookup("n")), number(t, g.Lookup("s"))))
	}
	eqReply(t, "DOC.AGGREGATE inside EXEC", got, []string{"a:1:1", "b:2:5"})
	eqReply(t, "DOC.DISTINCT m inside EXEC", val(4), []any{`"a"`, `"b"`})
	eqReply(t, "DOC.DELETE inside EXEC", val(5), []any{"n", int64(1)})
	eqReply(t, "DOC.COUNT after the delete inside EXEC", val(6), int64(2))
	if n := pairs(t, val(7))["count"]; n != int64(2) {
		t.Errorf("DOC.STATS count inside EXEC = %v, want 2", n)
	}
	eqReply(t, "DOC.COUNT 0.__ts of a key created inside EXEC", val(10), int64(1))

	eqReply(t, "DOC.COUNT after EXEC", doTS(t, c, "DOC.COUNT", ns), int64(2))
	docs = cursorDocs(t, c, "DOC.FIND", ns, `{"m":"b"}`)
	if len(docs) != 1 || number(t, docs[0].Lookup("v")) != 3 {
		t.Errorf("DOC.FIND m=b after EXEC = %v, want the row with v 3", docs)
	}
	eqReply(t, "TS.RANGE fresh after EXEC", doTS(t, c, "TS.RANGE", "fresh", "-", "+"), []any{[]any{int64(5), "1"}})
}

// lease takes a NIL.SNAPSHOT lease and returns its id.
func lease(t testing.TB, c *goredis.Client) int64 {
	t.Helper()
	return asInt(t, pairs(t, doTS(t, c, "NIL.SNAPSHOT", "CREATE", "TTL", 600))["id"])
}

// serverMS is the server clock in Unix milliseconds, from TIME.
func serverMS(t testing.TB, c *goredis.Client) int64 {
	t.Helper()
	a := doTS(t, c, "TIME").([]any)
	sec, _ := strconv.ParseInt(a[0].(string), 10, 64)
	usec, _ := strconv.ParseInt(a[1].(string), 10, 64)
	return sec*1000 + usec/1000
}

// tsLeaseReads checks that NIL.* reads AT a held lease return what the
// lease saw: a TS.* key's RETENTION clamp after ingest moves past twice
// the retention and after TS.ALTER raises it, a TS.* key that expires
// after the lease, and a TTL collection after the clock passes the TTL.
func tsLeaseReads(t *testing.T, addr string) {
	c := tsClient(addr, 4)
	defer c.Close()
	countAt := func(ns, filter string, at ...any) int64 {
		t.Helper()
		pipeline := `[{"$count":"n"}]`
		if filter != "" {
			pipeline = `[{"$match":` + filter + `},{"$count":"n"}]`
		}
		docs := cursorDocs(t, c, append([]any{"NIL.AGGREGATE", ns, pipeline}, at...)...)
		if len(docs) == 0 {
			return 0
		}
		return int64(number(t, docs[0].Lookup("n")))
	}
	nilCount := func(ns, filter string, at ...any) int64 {
		t.Helper()
		return asInt(t, doTS(t, c, append([]any{"NIL.COUNT", ns, filter}, at...)...))
	}
	add := func(key string, from, to int) {
		t.Helper()
		args := []any{"TS.MADD"}
		for i := from; i < to; i++ {
			args = append(args, key, 1_000_000+i*1000, i)
		}
		doTS(t, c, args...)
	}

	// RETENTION 60 s: 60 samples, a lease, then 140 more samples, past
	// twice the retention.
	r := `{"meta.__key":"r"}`
	eqReply(t, "TS.CREATE r", doTS(t, c, "TS.CREATE", "r", "RETENTION", 60000), "OK")
	add("r", 0, 60)
	l1 := lease(t, c)
	eqReply(t, "count at the lease", countAt("4.__ts", r, "AT", l1), int64(60))
	add("r", 60, 200)
	eqReply(t, "count at the lease after the ingest", countAt("4.__ts", r, "AT", l1), int64(60))
	eqReply(t, "NIL.COUNT at the lease after the ingest", nilCount("4.__ts", r, "AT", l1), int64(60))
	// A fresh read clamps at the newest sample minus the retention.
	eqReply(t, "count on a fresh lease", countAt("4.__ts", r), int64(61))
	eqReply(t, "TS.ALTER r RETENTION", doTS(t, c, "TS.ALTER", "r", "RETENTION", 600000), "OK")
	eqReply(t, "count at the lease after TS.ALTER", countAt("4.__ts", r, "AT", l1), int64(60))

	// A key that expires after the lease was taken.
	ex := `{"meta.__key":"ex"}`
	eqReply(t, "TS.CREATE ex", doTS(t, c, "TS.CREATE", "ex"), "OK")
	add("ex", 0, 2)
	eqReply(t, "PEXPIRE ex", doTS(t, c, "PEXPIRE", "ex", 5000), int64(1))
	l2 := lease(t, c)
	eqReply(t, "NIL.COUNT of ex at its lease", nilCount("4.__ts", ex, "AT", l2), int64(2))
	eqReply(t, "NIL.DEBUG CLOCK-ADVANCE", doTS(t, c, "NIL.DEBUG", "CLOCK-ADVANCE", 10000), "OK")
	eqReply(t, "EXISTS ex after the clock passed its expiry", doTS(t, c, "EXISTS", "ex"), int64(0))
	eqReply(t, "NIL.COUNT of the expired ex at the lease", nilCount("4.__ts", ex, "AT", l2), int64(2))
	eqReply(t, "count of the expired ex at the lease", countAt("4.__ts", ex, "AT", l2), int64(2))
	eqReply(t, "NIL.COUNT of the expired ex on a fresh lease", nilCount("4.__ts", ex), int64(0))

	// A collection with a 60 s TTL: ten rows, a lease, the clock two
	// minutes on, five more rows.
	const ns = "lease.ttl"
	eqReply(t, "DOC.CREATE", doTS(t, c, "DOC.CREATE", ns, "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m", "EXPIREAFTERSECONDS", 60), "OK")
	insert := func(from int64, n int) {
		t.Helper()
		args := []any{"DOC.INSERT", ns}
		for i := range n {
			args = append(args, fmt.Sprintf(`{"t":%s,"m":"a","v":%d}`, ejsonDate(from+int64(i)*1000), i))
		}
		if got := doTS(t, c, args...).([]any)[0]; got != int64(n) {
			t.Fatalf("DOC.INSERT n = %v, want %d", got, n)
		}
	}
	insert(serverMS(t, c)-30_000, 10)
	l3 := lease(t, c)
	eqReply(t, "NIL.COUNT of the TTL collection at the lease", nilCount(ns, "{}", "AT", l3), int64(10))
	eqReply(t, "NIL.DEBUG CLOCK-ADVANCE", doTS(t, c, "NIL.DEBUG", "CLOCK-ADVANCE", 120_000), "OK")
	insert(serverMS(t, c)-10_000, 5)
	eqReply(t, "NIL.COUNT at the lease after the TTL passed", nilCount(ns, "{}", "AT", l3), int64(10))
	eqReply(t, "count at the lease after the TTL passed", countAt(ns, "", "AT", l3), int64(10))
	eqReply(t, "NIL.COUNT on a fresh lease", nilCount(ns, "{}"), int64(5))
	eqReply(t, "DOC.COUNT", doTS(t, c, "DOC.COUNT", ns), int64(5))

	// Every lease in NIL.SNAPSHOT LIST reports the ts bytes it pins.
	list := doTS(t, c, "NIL.SNAPSHOT", "LIST").([]any)
	if len(list) < 3 {
		t.Fatalf("NIL.SNAPSHOT LIST = %v, want the three leases", list)
	}
	for _, l := range list {
		if b, ok := pairs(t, l)["ts_bytes_since_created"].(int64); !ok || b < 0 {
			t.Errorf("lease %v has no ts_bytes_since_created", l)
		}
	}
	for _, id := range []int64{l1, l2, l3} {
		doTS(t, c, "NIL.SNAPSHOT", "RELEASE", id)
	}
}
