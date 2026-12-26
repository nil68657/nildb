package tscmd

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tsstore"
	goredis "github.com/redis/go-redis/v9"
)

// BenchmarkMrange times TS.MRANGE's two phase 2 changes (design 4.6 steps
// 6 and 7) on TS.* keys shaped like the TSBS fork's: 100 hosts × the 10
// cpu fields, 1,000 series with 12 labels each, 4 hours at 10 s from
// 2016-01-01. NILDB_BENCH_HOSTS sets another host count. The first 3
// hourly windows are sealed and the fourth is not. Sub-benchmarks:
//
//   - read/...: the series reads of TS.MRANGE double-groupby-all, through
//     one cursor (readSeries) or through one cursor per series (the
//     phase 1 structure, every series on its own View.Series). "tails"
//     runs on the command's own snapshot, where unsealed rows come from
//     tails; "reader" on a view over the store reader, where every
//     series reads its head (as inside EXEC): one head pass for the
//     cursor while the pass fits a quarter of nildb.ts-cache-mb, one
//     skip-scan per series otherwise.
//   - group/...: GROUPBY hostname REDUCE max over the read's series, one
//     group per host, and over 40,000 synthetic series in 4,000 groups
//     (the RocksDB report's scale), with groups found through a map or,
//     as in phase 1, by a linear search.
//   - revcount/...: TS.MREVRANGE groupby-orderby-limit (COUNT 5,
//     AGGREGATION max 60000, one series per host), newest windows first
//     with an early stop (newest) or every window forward and then
//     truncated.
//   - command/...: the fork's TS.MRANGE and TS.MREVRANGE shapes through
//     the server.
//
// Run it with make test PKG='-run XNONE -bench BenchmarkMrange ./internal/tscmd/'.
// At 400 hosts the reader plans skip-scan the fourth hour from SST files,
// and an analytic view does not cache the blocks its seeks decompress, so
// one read takes minutes.
func BenchmarkMrange(b *testing.B) {
	env := spawn(b, noSealer)
	cl := env.Client(b, 2)
	start, end := benchLoad(b, cl)

	coll, err := env.ts.Redis(0)
	if err != nil || coll == nil {
		b.Fatalf("collection of database 0: %v %v", coll, err)
	}
	ctx := func() *command.Ctx { return &command.Ctx{Store: env.Store, Now: time.Now(), DB: 0} }
	parse := func(cmd string, reverse bool) (rangeOpts, mrangeOpts, []tsstore.Matcher) {
		b.Helper()
		var mr mrangeOpts
		args := bytes.Fields([]byte(cmd))
		q, err := parseRange(args, 1, reverse, &mr)
		if err != nil {
			b.Fatalf("%s: %v", cmd, err)
		}
		f, err := parseFilter(mr.filter)
		if err != nil {
			b.Fatalf("%s: %v", cmd, err)
		}
		return q, mr, f
	}
	refsOf := func(f []tsstore.Matcher) []tsstore.KeyRef {
		b.Helper()
		c := ctx()
		refs, err := coll.Query(nil, 0, f, c.NowMS())
		if err != nil {
			b.Fatal(err)
		}
		return refs
	}
	view := func(reader bool) *tsstore.View {
		b.Helper()
		var v *tsstore.View
		var err error
		if reader {
			v, err = coll.NewView(env.Store, tsstore.ReadOpts{Analytic: true})
		} else {
			v, err = coll.NewView(nil, tsstore.ReadOpts{Analytic: true})
		}
		if err != nil {
			b.Fatal(err)
		}
		return v
	}

	dga := fmt.Sprintf("TS.MRANGE %d %d AGGREGATION avg 3600000 FILTER measurement=cpu GROUPBY hostname REDUCE max", start, end)
	q, mr, f := parse(dga, false)
	refs := refsOf(f)
	if len(refs) != benchHosts*len(forkFields) {
		b.Fatalf("double-groupby-all matched %d series, want %d", len(refs), benchHosts*len(forkFields))
	}
	reads := []struct {
		name string
		read func(*command.Ctx, *rangeOpts, *mrangeOpts, *tsstore.Collection, *tsstore.View, []tsstore.KeyRef) ([]mseries, error)
	}{
		{"cursor", readSeries},
		{"per-series", readSeriesPerKey},
	}
	for _, reader := range []bool{false, true} {
		mode := "tails"
		if reader {
			mode = "reader"
		}
		// Both plans must read the same rows before either is timed.
		var first []mseries
		for _, p := range reads {
			v := view(reader)
			t0 := time.Now()
			got, err := p.read(ctx(), &q, &mr, coll, v, refs)
			b.Logf("read/%s/%s: first read %v", mode, p.name, time.Since(t0))
			v.Close()
			if err != nil {
				b.Fatal(err)
			}
			if first == nil {
				first = got
			} else if !sameSeries(first, got) {
				b.Fatalf("read/%s: %s and %s differ", mode, reads[0].name, p.name)
			}
		}
		for _, p := range reads {
			b.Run("read/"+mode+"/"+p.name, func(b *testing.B) {
				c := ctx()
				for b.Loop() {
					v := view(reader)
					if _, err := p.read(c, &q, &mr, coll, v, refs); err != nil {
						b.Fatal(err)
					}
					v.Close()
				}
				b.ReportMetric(float64(len(refs)), "series/op")
			})
		}
	}

	// GROUPBY over the series of the read, and over a synthetic set ten
	// times the size.
	v := view(false)
	read, err := readSeries(ctx(), &q, &mr, coll, v, refs)
	v.Close()
	if err != nil {
		b.Fatal(err)
	}
	groupings := []struct {
		name  string
		group func([]mseries, []byte) []*mgroup
	}{
		{"map", groupSeries},
		{"linear", groupSeriesLinear},
	}
	for _, set := range []struct {
		name   string
		series []mseries
	}{
		{fmt.Sprintf("%d-series", len(read)), read},
		{"40000-series", syntheticSeries(40000, 10, 12)},
	} {
		if !sameGroups(groupSeries(set.series, mr.groupBy), groupSeriesLinear(set.series, mr.groupBy)) {
			b.Fatalf("group/%s: the map and the linear search differ", set.name)
		}
		for _, g := range groupings {
			b.Run("group/"+set.name+"/"+g.name, func(b *testing.B) {
				for b.Loop() {
					g.group(set.series, mr.groupBy)
				}
			})
		}
	}

	// groupby-orderby-limit: the newest 5 minute buckets of each series.
	gol := fmt.Sprintf("TS.MREVRANGE - %d COUNT 5 AGGREGATION max 60000 FILTER measurement=cpu fieldname=usage_user", end)
	rq, _, rf := parse(gol, true)
	rrefs := refsOf(rf)
	if len(rrefs) != benchHosts {
		b.Fatalf("groupby-orderby-limit matched %d series, want %d", len(rrefs), benchHosts)
	}
	revs := []struct {
		name string
		run  func(*rangeOpts, *tsstore.Collection, *tsstore.Cursor, *tsstore.Entity) (*rows, error)
	}{
		{"newest", func(q *rangeOpts, coll *tsstore.Collection, cu *tsstore.Cursor, e *tsstore.Entity) (*rows, error) {
			return q.newest(coll, cu, e, false, 0, 0)
		}},
		{"forward", func(q *rangeOpts, _ *tsstore.Collection, cu *tsstore.Cursor, e *tsstore.Entity) (*rows, error) {
			from, to := q.bounds()
			return q.aggregate(cu, e, from, to, false, 0, 0)
		}},
	}
	revRead := func(run func(*rangeOpts, *tsstore.Collection, *tsstore.Cursor, *tsstore.Entity) (*rows, error)) ([]*rows, error) {
		v := view(false)
		defer v.Close()
		ents := make([]*tsstore.Entity, len(rrefs))
		for i, r := range rrefs {
			ents[i] = r.Entity
		}
		from, to := rq.bounds()
		cu := v.Cursor(ents, from, to)
		defer cu.Close()
		out := make([]*rows, len(ents))
		for i, e := range ents {
			r, err := run(&rq, coll, cu, e)
			if err != nil {
				return nil, err
			}
			out[i] = r
		}
		return out, nil
	}
	want, err := revRead(revs[1].run)
	if err != nil {
		b.Fatal(err)
	}
	got, err := revRead(revs[0].run)
	if err != nil {
		b.Fatal(err)
	}
	if !slices.EqualFunc(want, got, func(a, b *rows) bool { return slices.Equal(a.ts, b.ts) && slices.Equal(a.v, b.v) }) {
		b.Fatal("revcount: newest and forward differ")
	}
	for _, p := range revs {
		b.Run("revcount/"+p.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := revRead(p.run); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(rrefs)), "series/op")
		})
	}

	// The fork's shapes through the server, as tsbench sends them.
	for _, cmd := range []struct{ name, line string }{
		{"single-groupby-1-1-1", fmt.Sprintf("TS.MRANGE %d %d AGGREGATION MAX 60000 FILTER measurement=cpu fieldname=usage_user hostname=host_87", end-mrHour, end)},
		{"cpu-max-all-1", fmt.Sprintf("TS.MRANGE %d %d AGGREGATION MAX 3600000 FILTER measurement=cpu hostname=host_87", start, end)},
		{"double-groupby-all", dga},
		{"groupby-orderby-limit", gol},
	} {
		args := fields(cmd.line)
		mustOK(b, cl, args...)
		b.Run("command/"+cmd.name, func(b *testing.B) {
			for b.Loop() {
				mustOK(b, cl, args...)
			}
		})
	}
}

// benchHosts is BenchmarkMrange's host count: 100, or
// $NILDB_BENCH_HOSTS.
var benchHosts = func() int {
	if n, err := strconv.Atoi(os.Getenv("NILDB_BENCH_HOSTS")); err == nil && n > 0 {
		return n
	}
	return 100
}()

// benchLoad creates the 10 TS.* keys per host of BenchmarkMrange and loads 4
// hours at 10 s, 1,000 samples per TS.MADD, sealing the first 3 hours. It
// returns the first and the last timestamp.
func benchLoad(b *testing.B, c *goredis.Client) (int64, int64) {
	b.Helper()
	const (
		start = int64(1451606400000) // 2016-01-01, the fork's start
		step  = int64(10000)
		hours = 4
	)
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(1, 2))
	key := func(h, f int) string { return fmt.Sprintf("cpu_%s{host_%d}", forkFields[f], h) }
	_, err := c.Pipelined(ctx, func(p goredis.Pipeliner) error {
		for h := range benchHosts {
			for f := range forkFields {
				p.Do(ctx, "TS.CREATE", key(h, f), "LABELS",
					"measurement", "cpu", "fieldname", forkFields[f], "hostname", fmt.Sprintf("host_%d", h),
					"region", fmt.Sprintf("region_%d", h%3), "datacenter", fmt.Sprintf("dc_%d", h%7), "rack", fmt.Sprint(h%41),
					"os", "Ubuntu16.04LTS", "arch", "x64", "team", fmt.Sprintf("team_%d", h%5), "service", fmt.Sprint(h%19),
					"service_version", fmt.Sprint(h%2), "service_environment", "production")
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	vals := make([]float64, benchHosts*len(forkFields))
	for i := range vals {
		vals[i] = rng.Float64() * 100
	}
	load := func(lo, hi int64) {
		b.Helper()
		const perCmd = 1000 // 100 timestamps × 10 fields of one host
		for h0 := 0; h0 < benchHosts; h0 += 4 {
			_, err := c.Pipelined(ctx, func(p goredis.Pipeliner) error {
				for h := h0; h < min(h0+4, benchHosts); h++ {
					for t0 := lo; t0 < hi; t0 += step * perCmd / int64(len(forkFields)) {
						args := make([]any, 0, 1+3*perCmd)
						args = append(args, "TS.MADD")
						for ts := t0; ts < min(hi, t0+step*perCmd/int64(len(forkFields))); ts += step {
							for f := range forkFields {
								i := h*len(forkFields) + f
								vals[i] = min(100, max(0, vals[i]+rng.Float64()*2-1))
								args = append(args, key(h, f), ts, vals[i])
							}
						}
						p.Do(ctx, args...)
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	}
	t0 := time.Now()
	load(start, start+(hours-1)*mrHour)
	t1 := time.Now()
	mustOK(b, c, "NIL.TSADMIN", "SEAL", "*")
	t2 := time.Now()
	load(start+(hours-1)*mrHour, start+hours*mrHour)
	b.Logf("%d series: loaded 3 hours in %v, sealed them in %v, loaded the fourth in %v",
		benchHosts*len(forkFields), t1.Sub(t0), t2.Sub(t1), time.Since(t2))
	return start, start + hours*mrHour - step
}

// readSeriesPerKey is readSeries with one cursor per series: the phase 1
// read, where each series went through its own View.Series.
func readSeriesPerKey(c *command.Ctx, q *rangeOpts, mr *mrangeOpts, coll *tsstore.Collection, view *tsstore.View, refs []tsstore.KeyRef) ([]mseries, error) {
	from, to := q.bounds()
	series := make([]mseries, 0, len(refs))
	for _, ref := range refs {
		cu := view.Cursor([]*tsstore.Entity{ref.Entity}, from, to)
		out, err := q.run(c, coll, view, cu, ref.Entity)
		cu.Close()
		if err != nil {
			return nil, err
		}
		if mr.excludeEmpty && out.len() == 0 {
			continue
		}
		series = append(series, mseries{key: ref.Key, labels: labelsOf(c, ref.Entity), rows: out})
	}
	return series, nil
}

// groupSeriesLinear is groupSeries with phase 1's lookup: a linear search
// over the groups found so far.
func groupSeriesLinear(series []mseries, by []byte) []*mgroup {
	var groups []*mgroup
	for i := range series {
		s := &series[i]
		v, ok := labelValue(s.labels, by)
		if !ok {
			continue
		}
		j := slices.IndexFunc(groups, func(g *mgroup) bool { return bytes.Equal(g.value, v) })
		if j < 0 {
			groups = append(groups, &mgroup{value: v, states: make(map[int64]*tsagg.State)})
			j = len(groups) - 1
		}
		groups[j].add(s)
	}
	slices.SortFunc(groups, func(a, b *mgroup) int { return bytes.Compare(a.value, b.value) })
	return groups
}

// syntheticSeries returns n series of rows hourly rows each, perGroup
// series to a hostname, with the fork's 12 labels.
func syntheticSeries(n, perGroup, rowsPer int) []mseries {
	out := make([]mseries, n)
	for i := range out {
		h := i / perGroup
		labels := []tsstore.Label{
			{Name: []byte("measurement"), Value: []byte("cpu")},
			{Name: []byte("fieldname"), Value: []byte(forkFields[i%len(forkFields)])},
			{Name: []byte("hostname"), Value: fmt.Appendf(nil, "host_%d", h)},
		}
		for _, l := range []string{"region", "datacenter", "rack", "os", "arch", "team", "service", "service_version", "service_environment"} {
			labels = append(labels, tsstore.Label{Name: []byte(l), Value: fmt.Appendf(nil, "%s_%d", l, h%9)})
		}
		r := &rows{width: 1}
		for j := range rowsPer {
			r.add(int64(j)*mrHour, float64(i+j))
		}
		out[i] = mseries{key: fmt.Appendf(nil, "cpu_%s{host_%d}", forkFields[i%len(forkFields)], h), labels: labels, rows: r}
	}
	return out
}

// sameSeries compares two reads key by key and row by row.
func sameSeries(a, b []mseries) bool {
	return slices.EqualFunc(a, b, func(x, y mseries) bool {
		return bytes.Equal(x.key, y.key) && slices.Equal(x.rows.ts, y.rows.ts) && slices.Equal(x.rows.v, y.rows.v)
	})
}

// sameGroups compares two groupings by value, sources and states.
func sameGroups(a, b []*mgroup) bool {
	return slices.EqualFunc(a, b, func(x, y *mgroup) bool {
		if !bytes.Equal(x.value, y.value) || !slices.EqualFunc(x.sources, y.sources, bytes.Equal) || len(x.states) != len(y.states) {
			return false
		}
		for ts, s := range x.states {
			t := y.states[ts]
			if t == nil {
				return false
			}
			p, _ := s.Result(tsagg.Max)
			q, _ := t.Result(tsagg.Max)
			if p != q {
				return false
			}
		}
		return true
	})
}
