// Source: TSBS, github.com/timescale/tsbs at commit
// 8323e59c74027b108f4ad5ec5d3e498b0101a02e (internal/utils/time_interval.go
// RandWindow, cmd/tsbs_generate_queries/uses/common/common.go
// GetRandomSubsetPerm, uses/devops/common.go and the query durations); the
// RedisTimeSeries fork github.com/RedisTimeSeries/tsbs at commit
// 1af2981f8f0c7882885055968ab71aa06cd9e886,
// cmd/tsbs_generate_queries/databases/redistimeseries/devops.go and
// cmd/tsbs_run_queries_redistimeseries/functors.go (the high-cpu second
// query); and TSBS pull request #173 at gregorynoma/tsbs commit
// ed5fe4db800ada6462d5210a6cf7273bd524f2c6,
// cmd/tsbs_generate_queries/databases/mongo/devops-naive.go (the
// pipelines). Licence: MIT, Copyright (c) 2017-2021 Timescale, Inc. and (c)
// 2016 InfluxData; the full text is LICENSE-tsbs.txt in this directory.
// Modified by NilDB: the generators are reduced to the six W2 queries and
// return argument vectors and JSON text; the lastpoint pipeline sorts on
// time alone, the shape design section 5.4 rewrites; windows are cut to
// milliseconds as the fork's StartUnixMillis does. The SQL texts, the
// runner and the cross-checks are NilDB code.

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nil68657/nildb/internal/nlq"
	"github.com/nil68657/nildb/internal/sqlfront"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// queryNames are the six W2 queries (design section 10.3).
var queryNames = []string{
	"single-groupby-1-1-1", "cpu-max-all-1", "double-groupby-all",
	"high-cpu-1", "lastpoint", "groupby-orderby-limit",
}

// TSBS's query time ranges (uses/devops/common.go).
const (
	doubleGroupByDuration = 12 * time.Hour
	highCPUDuration       = 12 * time.Hour
	maxAllDuration        = 8 * time.Hour
	minuteMS              = 60_000
	hourMS                = 3_600_000
)

// draw is one random parameter draw of a query: a window [startMS, endMS)
// and the hosts it names.
type draw struct {
	name           string
	startMS, endMS int64
	hosts          []string
}

// queryCore is TSBS's devops.Core: the dataset's time range, its scale and
// the random source of the draws.
type queryCore struct {
	startNS, endNS int64
	scale          int
	rnd            *rand.Rand
}

func newQueryCore(c genConfig) *queryCore {
	return &queryCore{startNS: c.start.UnixNano(), endNS: c.start.Add(c.duration).UnixNano(), scale: c.scale,
		rnd: rand.New(rand.NewSource(c.seed))}
}

// randWindow is TimeInterval.RandWindow: a window of the given length at a
// uniform start inside the dataset, in nanoseconds.
func (q *queryCore) randWindow(window time.Duration) (int64, int64, error) {
	lower, upper := q.startNS, q.endNS-int64(window)
	if upper <= lower {
		return 0, 0, fmt.Errorf("a %v window does not fit in the %v of data", window, time.Duration(q.endNS-q.startNS))
	}
	s := lower + q.rnd.Int63n(upper-lower)
	return s, s + int64(window), nil
}

// randomHosts is getRandomHosts: n distinct hosts drawn one at a time.
func (q *queryCore) randomHosts(n int) ([]string, error) {
	if n > q.scale {
		return nil, fmt.Errorf("%d hosts asked for at scale %d", n, q.scale)
	}
	seen := map[int]bool{}
	out := make([]string, 0, n)
	for len(out) < n {
		if i := q.rnd.Intn(q.scale); !seen[i] {
			seen[i] = true
			out = append(out, "host_"+strconv.Itoa(i))
		}
	}
	return out, nil
}

// draw takes one draw for name in the order the fork's generator draws:
// window then hosts, except high-cpu, which draws its hosts first.
func (q *queryCore) draw(name string) (draw, error) {
	d := draw{name: name}
	var s, e int64
	var err error
	window := func(w time.Duration) {
		if err == nil {
			s, e, err = q.randWindow(w)
		}
	}
	hosts := func(n int) {
		if err == nil {
			d.hosts, err = q.randomHosts(n)
		}
	}
	switch name {
	case "single-groupby-1-1-1":
		window(time.Hour)
		hosts(1)
	case "cpu-max-all-1":
		window(maxAllDuration)
		hosts(1)
	case "double-groupby-all":
		window(doubleGroupByDuration)
	case "high-cpu-1":
		hosts(1)
		window(highCPUDuration)
	case "lastpoint":
	case "groupby-orderby-limit":
		window(time.Hour)
	default:
		return d, fmt.Errorf("unknown query %q; the queries are %s", name, strings.Join(queryNames, ", "))
	}
	d.startMS, d.endMS = s/1e6, e/1e6
	return d, err
}

func hostFilter(hosts []string) string {
	if len(hosts) == 1 {
		return "hostname=" + hosts[0]
	}
	return "hostname=(" + strings.Join(hosts, ",") + ")"
}

// tsCommand is the fork's command for a draw (L13 E1). The high-cpu
// functor's second command depends on the first reply; see highCPUSecond.
func tsCommand(d draw) []string {
	s, e := strconv.FormatInt(d.startMS, 10), strconv.FormatInt(d.endMS, 10)
	switch d.name {
	case "single-groupby-1-1-1":
		return []string{"TS.MRANGE", s, e, "AGGREGATION", "MAX", strconv.Itoa(minuteMS), "FILTER",
			"measurement=cpu", "fieldname=usage_user", hostFilter(d.hosts)}
	case "cpu-max-all-1":
		return []string{"TS.MRANGE", s, e, "AGGREGATION", "MAX", strconv.Itoa(hourMS), "FILTER",
			"measurement=cpu", hostFilter(d.hosts)}
	case "double-groupby-all":
		return []string{"TS.MRANGE", s, e, "AGGREGATION", "AVG", strconv.Itoa(hourMS), "FILTER",
			"measurement=cpu", "GROUPBY", "hostname", "REDUCE", "max"}
	case "high-cpu-1":
		return []string{"TS.MRANGE", s, e, "FILTER_BY_VALUE", "90.0", "1000", "FILTER",
			"fieldname=usage_user", "measurement=cpu", hostFilter(d.hosts), "GROUPBY", "fieldname", "REDUCE", "max"}
	case "lastpoint":
		return []string{"TS.MGET", "SELECTED_LABELS", "hostname", "fieldname", "FILTER", "measurement=cpu", "hostname!="}
	case "groupby-orderby-limit":
		return []string{"TS.MREVRANGE", "-", e, "COUNT", "5", "AGGREGATION", "MAX", strconv.Itoa(minuteMS),
			"FILTER", "measurement=cpu", "fieldname=usage_user"}
	}
	return nil
}

// highCPUSecond is the fork's FILTER_BY_TS functor: the timestamps of the
// first series of the first reply, then the first command's filter
// without its fieldname matcher and GROUPBY (commandArgs[7:len-4]). It
// returns nil when the first reply has no sample, which skips the second
// query as the fork does.
func highCPUSecond(first []string, reply []series) []string {
	if len(reply) == 0 || len(reply[0].samples) == 0 {
		return nil
	}
	args := []string{"TS.MRANGE", first[1], first[2], "FILTER_BY_TS"}
	for _, s := range reply[0].samples {
		args = append(args, strconv.FormatInt(s.ts, 10))
	}
	args = append(args, "FILTER")
	return append(args, first[8:len(first)-4]...)
}

func jdate(ms int64) string { return `{"$date":{"$numberLong":"` + strconv.FormatInt(ms, 10) + `"}}` }

func jstrings(ss []string) string {
	q := make([]string, len(ss))
	for i, s := range ss {
		q[i] = strconv.Quote(s)
	}
	return "[" + strings.Join(q, ",") + "]"
}

// accumulators returns `"<prefix><field>":{"<op>":"$<field>"}` for every
// field.
func accumulators(prefix, op string) string {
	parts := make([]string, numFields)
	for i, f := range fieldNames {
		parts[i] = `"` + prefix + f + `":{"` + op + `":"$` + f + `"}`
	}
	return strings.Join(parts, ",")
}

// pipeline is the NIL.AGGREGATE pipeline of a draw, after PR #173's naive
// generator. datasetStartMS is groupby-orderby-limit's lower bound.
func pipeline(d draw, datasetStartMS int64) string {
	timeRange := `"time":{"$gte":` + jdate(d.startMS) + `,"$lt":` + jdate(d.endMS) + `}`
	hosts := `"tags.hostname":{"$in":` + jstrings(d.hosts) + `}`
	switch d.name {
	case "single-groupby-1-1-1":
		return `[{"$match":{"measurement":"cpu",` + timeRange + `,` + hosts + `}},` +
			`{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"minute"}},"max_usage_user":{"$max":"$usage_user"}}},` +
			`{"$sort":{"_id":1}}]`
	case "cpu-max-all-1":
		return `[{"$match":{"measurement":"cpu",` + hosts + `,` + timeRange + `}},` +
			`{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"hour"}},` + accumulators("max_", "$max") + `}},` +
			`{"$sort":{"_id":1}}]`
	case "double-groupby-all":
		return `[{"$match":{"measurement":"cpu",` + timeRange + `}},` +
			`{"$group":{"_id":{"time":{"$dateTrunc":{"date":"$time","unit":"hour"}},"hostname":"$tags.hostname"},` +
			accumulators("avg_", "$avg") + `}},` +
			`{"$sort":{"_id.time":1,"_id.hostname":1}}]`
	case "high-cpu-1":
		return `[{"$match":{"measurement":"cpu",` + timeRange + `,"usage_user":{"$gt":90.0},` + hosts + `}},` +
			`{"$set":{"tags":"$tags.hostname"}}]`
	case "lastpoint":
		return `[{"$sort":{"time":-1}},` +
			`{"$group":{"_id":{"hostname":"$tags.hostname"},"time":{"$first":"$time"},` + accumulators("", "$first") +
			`,"measurement":{"$first":"$measurement"}}},` +
			`{"$sort":{"_id.hostname":1}}]`
	case "groupby-orderby-limit":
		return `[{"$match":{"measurement":"cpu","time":{"$gte":` + jdate(datasetStartMS) + `,"$lt":` + jdate(d.endMS) + `}}},` +
			`{"$group":{"_id":{"$dateTrunc":{"date":"$time","unit":"minute"}},"max_value":{"$max":"$usage_user"}}},` +
			`{"$sort":{"_id":-1}},{"$limit":5}]`
	}
	return ""
}

// sqlNames are the SQL names nlq.Infer gave the collection and the
// fields the queries read.
type sqlNames struct {
	table, time, hostname string
	fields                [numFields]string
}

// namesFor finds the table of ns and its columns in s.
func namesFor(s *nlq.Schema, ns string) (sqlNames, error) {
	var n sqlNames
	var t *nlq.Table
	for _, x := range s.Tables {
		if x.NS == ns && x.Parent == nil {
			t = x
		}
	}
	if t == nil {
		return n, fmt.Errorf("the sampled schema has no table for %s", ns)
	}
	n.table = t.Name
	col := func(path string) (string, error) {
		for _, c := range t.Columns {
			if c.Path == path {
				return c.Name, nil
			}
		}
		return "", fmt.Errorf("table %s has no column for %s", t.Name, path)
	}
	var err error
	if n.time, err = col("time"); err != nil {
		return n, err
	}
	if n.hostname, err = col("tags.hostname"); err != nil {
		return n, err
	}
	for i, f := range fieldNames {
		if n.fields[i], err = col(f); err != nil {
			return n, err
		}
	}
	return n, nil
}

// sqlTime is the literal for a window bound. The SQLite copy stores
// dates as whole seconds (nlq.DateText), and the data sits on whole
// seconds, so rounding a bound up to the next second selects the same
// rows as the millisecond bound the other paths use.
func sqlTime(ms int64) string {
	sec := (ms + 999) / 1000
	return "'" + time.Unix(sec, 0).UTC().Format("2006-01-02T15:04:05Z") + "'"
}

// sqlText is the TSBS query in SQLite's dialect, after TSBS's TimescaleDB
// generator: time_bucket becomes strftime with a calendar format, which
// sqlfront turns into $dateTrunc (design section 8.10), and DISTINCT ON
// becomes a GROUP BY with one MAX and bare columns, which SQLite reads
// from the row holding the maximum.
func sqlText(d draw, n sqlNames) string {
	window := n.time + " >= " + sqlTime(d.startMS) + " AND " + n.time + " < " + sqlTime(d.endMS)
	hosts := make([]string, len(d.hosts))
	for i, h := range d.hosts {
		hosts[i] = "'" + h + "'"
	}
	hostIn := n.hostname + " IN (" + strings.Join(hosts, ", ") + ")"
	minute := "strftime('%Y-%m-%dT%H:%M:00Z', " + n.time + ")"
	hour := "strftime('%Y-%m-%dT%H:00:00Z', " + n.time + ")"
	aggs := func(fn, prefix string) string {
		parts := make([]string, numFields)
		for i, f := range n.fields {
			parts[i] = fn + "(" + f + ") AS " + prefix + fieldNames[i]
		}
		return strings.Join(parts, ", ")
	}
	switch d.name {
	case "single-groupby-1-1-1":
		return "SELECT " + minute + " AS minute, MAX(" + n.fields[0] + ") AS max_usage_user FROM " + n.table +
			" WHERE " + hostIn + " AND " + window + " GROUP BY minute ORDER BY minute"
	case "cpu-max-all-1":
		return "SELECT " + hour + " AS hour, " + aggs("MAX", "max_") + " FROM " + n.table +
			" WHERE " + hostIn + " AND " + window + " GROUP BY hour ORDER BY hour"
	case "double-groupby-all":
		return "SELECT " + hour + " AS hour, " + n.hostname + ", " + aggs("AVG", "mean_") + " FROM " + n.table +
			" WHERE " + window + " GROUP BY hour, " + n.hostname + " ORDER BY hour, " + n.hostname
	case "high-cpu-1":
		return "SELECT * FROM " + n.table + " WHERE " + n.fields[0] + " > 90.0 AND " + window + " AND " + hostIn
	case "lastpoint":
		return "SELECT " + n.hostname + ", MAX(" + n.time + ") AS last_time, " + strings.Join(n.fields[:], ", ") +
			" FROM " + n.table + " GROUP BY " + n.hostname + " ORDER BY " + n.hostname
	case "groupby-orderby-limit":
		return "SELECT " + minute + " AS minute, MAX(" + n.fields[0] + ") AS max_usage_user FROM " + n.table +
			" WHERE " + n.time + " < " + sqlTime(d.endMS) + " GROUP BY minute ORDER BY minute DESC LIMIT 5"
	}
	return ""
}

// sqlRoute is the route nlq-eval uses: aggregates on NIL.AGGREGATE, finds
// and counts on the OLTP commands.
func sqlRoute(tr *sqlfront.Translation) sqlfront.Route {
	if tr.Kind == sqlfront.KindAggregate {
		return sqlfront.RouteAnalytic
	}
	return sqlfront.RouteOLTP
}

// sample is one [timestamp, value] of a TS.* reply.
type sample struct {
	ts int64
	v  float64
}

// series is one entry of a TS.MRANGE or TS.MGET reply: name, labels and
// samples (TS.MGET carries at most one).
type series struct {
	name    string
	labels  map[string]string
	samples []sample
}

// parseSeries reads a RESP2 TS.MRANGE or TS.MGET reply, [[name, labels,
// samples] ...], where a TS.MGET entry's third element is one sample.
func parseSeries(v any, mget bool) ([]series, error) {
	a, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("reply is %T, not an array", v)
	}
	out := make([]series, 0, len(a))
	for _, x := range a {
		e, ok := x.([]any)
		if !ok || len(e) != 3 {
			return nil, fmt.Errorf("series entry %v is not [name, labels, samples]", x)
		}
		s := series{name: fmt.Sprint(e[0]), labels: map[string]string{}}
		labels, _ := e[1].([]any)
		for _, l := range labels {
			if p, ok := l.([]any); ok && len(p) == 2 {
				s.labels[fmt.Sprint(p[0])] = fmt.Sprint(p[1])
			}
		}
		raw, _ := e[2].([]any)
		if mget {
			raw = []any{e[2]}
			if inner, _ := e[2].([]any); len(inner) == 0 {
				raw = nil
			}
		}
		for _, r := range raw {
			p, ok := r.([]any)
			if !ok || len(p) < 2 {
				return nil, fmt.Errorf("sample %v is not [ts, value]", r)
			}
			ts, ok := p[0].(int64)
			if !ok {
				return nil, fmt.Errorf("sample timestamp %v is %T, not an integer", p[0], p[0])
			}
			f, ok := toFloat(p[1])
			if !ok {
				return nil, fmt.Errorf("sample value %v is not a number", p[1])
			}
			s.samples = append(s.samples, sample{ts, f})
		}
		out = append(out, s)
	}
	return out, nil
}

// canon is a query result reduced to key → value, so two paths can be
// compared.
type canon map[string]float64

func key(parts ...any) string {
	s := make([]string, len(parts))
	for i, p := range parts {
		s[i] = fmt.Sprint(p)
	}
	return strings.Join(s, "|")
}

// fieldOfKey reads the field from a fork key "{host_3}_cpu_usage_user".
func fieldOfKey(k string) string {
	_, f, _ := strings.Cut(k, "_"+measurement+"_")
	return f
}

// canonTS reduces the TS.* replies of the queries the fork computes as
// TSBS does (L13 E5): single-groupby-1-1-1, cpu-max-all-1 and lastpoint.
func canonTS(name string, ss []series) canon {
	c := canon{}
	for _, s := range ss {
		for _, x := range s.samples {
			switch name {
			case "single-groupby-1-1-1":
				c[key(x.ts)] = x.v
			case "cpu-max-all-1":
				c[key(x.ts, fieldOfKey(s.name))] = x.v
			case "lastpoint":
				h := s.labels["hostname"]
				c[key(h, s.labels["fieldname"])] = x.v
				c[key(h, "time")] = float64(x.ts)
			}
		}
	}
	return c
}

func dateMS(v bson.RawValue) (int64, bool) {
	if v.Type != bson.TypeDateTime {
		return 0, false
	}
	return v.DateTime(), true
}

func numberOf(v bson.RawValue) float64 {
	switch v.Type {
	case bson.TypeDouble:
		return v.Double()
	case bson.TypeInt32:
		return float64(v.Int32())
	case bson.TypeInt64:
		return float64(v.Int64())
	}
	return math.NaN()
}

// canonDocs reduces NIL.AGGREGATE results.
func canonDocs(name string, docs []bson.Raw) (canon, error) {
	c := canon{}
	for _, d := range docs {
		id := d.Lookup("_id")
		switch name {
		case "single-groupby-1-1-1", "groupby-orderby-limit":
			ms, ok := dateMS(id)
			if !ok {
				return nil, fmt.Errorf("_id %v is not a date", id)
			}
			f := "max_usage_user"
			if name == "groupby-orderby-limit" {
				f = "max_value"
			}
			c[key(ms)] = numberOf(d.Lookup(f))
		case "cpu-max-all-1":
			ms, ok := dateMS(id)
			if !ok {
				return nil, fmt.Errorf("_id %v is not a date", id)
			}
			for _, f := range fieldNames {
				c[key(ms, f)] = numberOf(d.Lookup("max_" + f))
			}
		case "double-groupby-all":
			ms, ok := dateMS(d.Lookup("_id", "time"))
			if !ok {
				return nil, fmt.Errorf("_id.time of %v is not a date", d)
			}
			h := d.Lookup("_id", "hostname").StringValue()
			for _, f := range fieldNames {
				c[key(ms, h, f)] = numberOf(d.Lookup("avg_" + f))
			}
		case "high-cpu-1":
			ms, ok := dateMS(d.Lookup("time"))
			if !ok {
				return nil, fmt.Errorf("time of %v is not a date", d)
			}
			c[key(ms)] = numberOf(d.Lookup("usage_user"))
		case "lastpoint":
			h := d.Lookup("_id", "hostname").StringValue()
			ms, _ := dateMS(d.Lookup("time"))
			c[key(h, "time")] = float64(ms)
			for _, f := range fieldNames {
				c[key(h, f)] = numberOf(d.Lookup(f))
			}
		}
	}
	return c, nil
}

func textMS(v any) (int64, bool) {
	s, ok := v.(string)
	if !ok {
		return 0, false
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return 0, false
	}
	return t.UnixMilli(), true
}

func num(v any) float64 {
	if f, ok := toFloat(v); ok {
		return f
	}
	return math.NaN()
}

// canonRows reduces SQL result rows; columns follow the SELECT lists of
// sqlText.
func canonRows(name string, tr *sqlfront.Translation, rows [][]any, n sqlNames) (canon, error) {
	c := canon{}
	col := func(label string) int {
		for i, l := range tr.Columns {
			if strings.EqualFold(l, label) {
				return i
			}
		}
		return -1
	}
	for _, r := range rows {
		ms, ok := textMS(r[0])
		switch name {
		case "single-groupby-1-1-1", "groupby-orderby-limit":
			if !ok {
				return nil, fmt.Errorf("minute %v is not a date", r[0])
			}
			c[key(ms)] = num(r[1])
		case "cpu-max-all-1":
			if !ok {
				return nil, fmt.Errorf("hour %v is not a date", r[0])
			}
			for i, f := range fieldNames {
				c[key(ms, f)] = num(r[1+i])
			}
		case "double-groupby-all":
			if !ok {
				return nil, fmt.Errorf("hour %v is not a date", r[0])
			}
			for i, f := range fieldNames {
				c[key(ms, fmt.Sprint(r[1]), f)] = num(r[2+i])
			}
		case "high-cpu-1":
			ti, ui := col(n.time), col(n.fields[0])
			if ti < 0 || ui < 0 {
				return nil, fmt.Errorf("SELECT * has no %s or %s column", n.time, n.fields[0])
			}
			t, ok := textMS(r[ti])
			if !ok {
				return nil, fmt.Errorf("time %v is not a date", r[ti])
			}
			c[key(t)] = num(r[ui])
		case "lastpoint":
			h := fmt.Sprint(r[0])
			t, _ := textMS(r[1])
			c[key(h, "time")] = float64(t)
			for i, f := range fieldNames {
				c[key(h, f)] = num(r[2+i])
			}
		}
	}
	return c, nil
}

// diff describes the first difference between two results, "" when they
// agree within a relative 1e-9.
func diff(a, b canon) string {
	if len(a) != len(b) {
		return fmt.Sprintf("%d values against %d", len(a), len(b))
	}
	keys := make([]string, 0, len(a))
	for k := range a {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		x := a[k]
		y, ok := b[k]
		if !ok {
			return "key " + k + " missing"
		}
		if x == y || math.Abs(x-y) <= 1e-9*math.Max(math.Abs(x), math.Abs(y)) {
			continue
		}
		return fmt.Sprintf("%s: %v against %v", k, x, y)
	}
	return ""
}

// comparable lists the path pairs that compute the same thing for a
// query. The fork reduces double-groupby-all to a per-host max, returns
// five buckets per host for groupby-orderby-limit, and keeps high-cpu
// samples equal to 90 (FILTER_BY_VALUE is inclusive) where TSBS asks for
// usage_user > 90 (L13 E5), so those three compare the doc and sql paths
// only.
func comparable(name string) [][2]string {
	switch name {
	case "single-groupby-1-1-1", "cpu-max-all-1", "lastpoint":
		return [][2]string{{"ts", "doc"}, {"doc", "sql"}}
	}
	return [][2]string{{"doc", "sql"}}
}

type queryConfig struct {
	addr    string
	paths   []string
	names   []string
	n       int
	gen     genConfig
	db      int
	ns      string
	timeout time.Duration
}

func addQueryFlags(fs *flag.FlagSet, c *queryConfig) (path, q *string) {
	fs.StringVar(&c.addr, "addr", "127.0.0.1:6380", "NilDB address")
	path = fs.String("path", "all", "ts, doc, sql, or all three with cross-checks")
	q = fs.String("q", "all", "query name, or all: "+strings.Join(queryNames, ", "))
	fs.IntVar(&c.n, "n", 100, "random parameter draws per query")
	addGenFlags(fs, &c.gen)
	fs.IntVar(&c.db, "db", 0, "Redis database the ts path loaded")
	fs.StringVar(&c.ns, "ns", "tsbs.cpu", "collection the doc path loaded")
	fs.DurationVar(&c.timeout, "timeout", 5*time.Minute, "read timeout of one query")
	return path, q
}

func (c *queryConfig) resolve(path, q string) error {
	switch path {
	case "all":
		c.paths = []string{"ts", "doc", "sql"}
	case "ts", "doc", "sql":
		c.paths = []string{path}
	default:
		return fmt.Errorf("-path must be ts, doc, sql or all")
	}
	if q == "all" {
		c.names = queryNames
		return nil
	}
	for _, n := range strings.Split(q, ",") {
		if !contains(queryNames, n) {
			return fmt.Errorf("unknown query %q; the queries are %s", n, strings.Join(queryNames, ", "))
		}
		c.names = append(c.names, n)
	}
	return nil
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// queryResult is one query on one path.
type queryResult struct {
	Name, Path                       string
	Lat                              latency
	Errors                           int
	FirstErr                         string
	ChunksDecoded, ChunksFromHeaders int64 // INFO analytics deltas over the draws
	MemPeak                          int64 // largest analytics_last_mem_peak after a draw
	Command                          string
}

// queryCheck is the cross-check of one query between two paths.
type queryCheck struct {
	Name, A, B                string
	Compared, Skipped, Failed int
	First                     string
}

func cmdQuery(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	var c queryConfig
	path, q := addQueryFlags(fs, &c)
	fs.Parse(args)
	if err := c.resolve(*path, *q); err != nil {
		return err
	}
	t := &tally{}
	rs, checks, err := runQueries(ctx, c, t, w)
	fmt.Fprint(w, renderQueries(rs, checks))
	if err != nil {
		return err
	}
	if n := t.admission.Load(); n > 0 {
		return fmt.Errorf("%d admission refusals to TS.* commands", n)
	}
	for _, ch := range checks {
		if ch.Failed > 0 {
			return fmt.Errorf("%s: %s and %s disagree on %d draws: %s", ch.Name, ch.A, ch.B, ch.Failed, ch.First)
		}
	}
	return nil
}

// runner runs draws on one path.
type runner struct {
	c        *client
	ns       string
	dataset0 int64
	names    sqlNames
	schema   *nlq.Schema
}

// run executes a draw and returns its reduced result; skip is true when
// the result cannot be compared (the TS.* end bound is inclusive, so a
// draw whose end falls on a sample reads one more row there).
func (r *runner) run(ctx context.Context, path string, d draw) (canon, string, error) {
	switch path {
	case "ts":
		args := tsCommand(d)
		v, err := r.c.doStrings(ctx, args)
		if err != nil {
			return nil, strings.Join(args, " "), err
		}
		ss, err := parseSeries(v, d.name == "lastpoint")
		if err != nil {
			return nil, strings.Join(args, " "), err
		}
		if d.name == "high-cpu-1" {
			if second := highCPUSecond(args, ss); second != nil {
				v, err := r.c.doStrings(ctx, second)
				if err != nil {
					return nil, strings.Join(second, " "), err
				}
				if _, err := parseSeries(v, false); err != nil {
					return nil, strings.Join(second, " "), err
				}
			}
		}
		return canonTS(d.name, ss), strings.Join(args, " "), nil
	case "doc":
		p := pipeline(d, r.dataset0)
		args := []string{"NIL.AGGREGATE", r.ns, p, "BATCH", "100000"}
		docs, err := cursorDocs(ctx, r.c, args)
		if err != nil {
			return nil, strings.Join(args, " "), err
		}
		c, err := canonDocs(d.name, docs)
		return c, strings.Join(args, " "), err
	case "sql":
		sql := sqlText(d, r.names)
		tr, err := sqlfront.Compile(sql, r.schema, sqlfront.DefaultOptions())
		if err != nil {
			return nil, sql, fmt.Errorf("sqlfront refused %q: %w", sql, err)
		}
		args := append(tr.Command(sqlRoute(tr)), "BATCH", "100000")
		docs, err := cursorDocs(ctx, r.c, args)
		if err != nil {
			return nil, sql, err
		}
		rows := make([][]any, len(docs))
		for i, doc := range docs {
			rows[i] = tr.Row(doc)
		}
		c, err := canonRows(d.name, tr, rows, r.names)
		return c, sql, err
	}
	return nil, "", fmt.Errorf("unknown path %s", path)
}

// cursorDocs sends a DOC.FIND or NIL.AGGREGATE and follows its cursor to
// the end.
func cursorDocs(ctx context.Context, c *client, args []string) ([]bson.Raw, error) {
	v, err := c.doStrings(ctx, args)
	if err != nil {
		return nil, err
	}
	var out []bson.Raw
	for {
		a, ok := v.([]any)
		if !ok || len(a) != 3 {
			return nil, fmt.Errorf("%s replied %v, not a cursor", args[0], v)
		}
		docs, _ := a[2].([]any)
		for _, d := range docs {
			s, ok := d.(string)
			if !ok {
				return nil, fmt.Errorf("%s returned a %T document", args[0], d)
			}
			var raw bson.Raw
			if err := bson.UnmarshalExtJSON([]byte(s), true, &raw); err != nil {
				return nil, fmt.Errorf("reading a result document: %w", err)
			}
			out = append(out, raw)
		}
		id := toInt(a[0])
		if id == 0 {
			return out, nil
		}
		if v, err = c.do(ctx, "DOC.CURSOR", "READ", strconv.FormatInt(id, 10)); err != nil {
			return nil, err
		}
	}
}

// endOnSample reports whether a window's end falls on a sample time.
func endOnSample(d draw, g genConfig) bool {
	dt := g.interval.Milliseconds()
	return d.name != "lastpoint" && dt > 0 && (d.endMS-g.startMS())%dt == 0
}

// runQueries runs every query of c on every path, n draws each, and
// cross-checks the paths that compute the same thing.
func runQueries(ctx context.Context, c queryConfig, t *tally, w io.Writer) ([]*queryResult, []*queryCheck, error) {
	cl := dial(c.addr, c.db, 4, c.timeout, t)
	defer cl.close()
	r := &runner{c: cl, ns: c.ns, dataset0: c.gen.startMS()}
	if contains(c.paths, "sql") {
		db, _, _ := strings.Cut(c.ns, ".")
		s, err := nlq.Sample(ctx, cl.doer(), db, nlq.SampleOptions{})
		if err != nil {
			return nil, nil, fmt.Errorf("sampling %s for the sql path: %w", db, err)
		}
		if r.names, err = namesFor(s, c.ns); err != nil {
			return nil, nil, err
		}
		r.schema = s
	}
	var results []*queryResult
	var checks []*queryCheck
	for _, name := range c.names {
		core := newQueryCore(c.gen)
		draws := make([]draw, c.n)
		for i := range draws {
			d, err := core.draw(name)
			if err != nil {
				return results, checks, err
			}
			draws[i] = d
		}
		got := map[string][]canon{}
		for _, path := range c.paths {
			qr := &queryResult{Name: name, Path: path}
			h := newHist()
			before, _ := cl.info(ctx, "analytics")
			got[path] = make([]canon, len(draws))
			for i, d := range draws {
				t0 := time.Now()
				res, cmd, err := r.run(ctx, path, d)
				h.record(time.Since(t0))
				if i == 0 {
					qr.Command = cmd
				}
				if err != nil {
					qr.Errors++
					if qr.FirstErr == "" {
						qr.FirstErr = err.Error()
					}
					continue
				}
				got[path][i] = res
				if path != "ts" {
					if m, err := cl.info(ctx, "analytics"); err == nil {
						qr.MemPeak = max(qr.MemPeak, infoInt(m, "analytics_last_mem_peak"))
					}
				}
			}
			if after, err := cl.info(ctx, "analytics"); err == nil && before != nil {
				qr.ChunksDecoded = infoInt(after, "analytics_chunks_decoded") - infoInt(before, "analytics_chunks_decoded")
				qr.ChunksFromHeaders = infoInt(after, "analytics_chunks_from_headers") - infoInt(before, "analytics_chunks_from_headers")
			}
			qr.Lat = h.summary()
			results = append(results, qr)
			fmt.Fprintf(w, "tsbench query: %s on %s: p50 %.3f ms, %d errors\n", name, path, qr.Lat.P50, qr.Errors)
		}
		for _, pair := range comparable(name) {
			if !contains(c.paths, pair[0]) || !contains(c.paths, pair[1]) {
				continue
			}
			ch := &queryCheck{Name: name, A: pair[0], B: pair[1]}
			for i, d := range draws {
				a, b := got[pair[0]][i], got[pair[1]][i]
				if a == nil || b == nil || (pair[0] == "ts" && endOnSample(d, c.gen)) {
					ch.Skipped++
					continue
				}
				ch.Compared++
				if msg := diff(a, b); msg != "" {
					ch.Failed++
					if ch.First == "" {
						ch.First = fmt.Sprintf("draw %d: %s", i, msg)
					}
				}
			}
			checks = append(checks, ch)
		}
	}
	return results, checks, nil
}
