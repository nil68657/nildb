package tscmd

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/cmddoc"
	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/docstore"
	"github.com/nil68657/nildb/internal/query"
	"github.com/nil68657/nildb/internal/testutil"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tsstore"
	goredis "github.com/redis/go-redis/v9"
)

func TestMrange(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		if v := mustOK(t, c, "TS.MRANGE", "-", "+", "FILTER", "a=1"); !isEmpty(v) {
			t.Fatalf("no TS.* keys: %#v", v)
		}
		for i, k := range []string{"s1", "s2", "s3"} {
			mustOK(t, c, "TS.CREATE", k, "LABELS", "dc", []string{"east", "east", "west"}[i], "Team", "t")
			for ts := range 6 {
				mustOK(t, c, "TS.ADD", k, ts*10, float64((i+1)*(ts+1)))
			}
		}
		// GROUPBY reducers against a brute-force reduction.
		for _, cs := range []struct {
			reducer string
			east    func(a, b float64) float64
		}{
			{"sum", func(a, b float64) float64 { return a + b }},
			{"max", math.Max},
			{"min", math.Min},
			{"avg", func(a, b float64) float64 { return (a + b) / 2 }},
			{"range", func(a, b float64) float64 { return math.Abs(a - b) }},
			{"count", func(a, b float64) float64 { return 2 }},
			{"var.p", func(a, b float64) float64 { m := (a + b) / 2; return ((a-m)*(a-m) + (b-m)*(b-m)) / 2 }},
		} {
			v := mustOK(t, c, "TS.MRANGE", "-", "+", "WITHLABELS", "FILTER", "Team=t", "GROUPBY", "dc", "REDUCE", cs.reducer)
			groups := mrangeEntries(t, v, proto, true)
			if len(groups) != 2 {
				t.Fatalf("%s: groups %v", cs.reducer, groups)
			}
			east := groups["dc=east"]
			if lv := labelsOf2(t, east.labels, proto); lv["dc"] != "east" || lv["__reducer__"] != cs.reducer || lv["__source__"] != "s1,s2" {
				t.Fatalf("%s: east labels %v", cs.reducer, lv)
			}
			if proto == 3 && (len(east.sources) != 2 || east.reducers[0] != cs.reducer) {
				t.Fatalf("%s: RESP3 metadata %v %v", cs.reducer, east.reducers, east.sources)
			}
			s := samples(t, east.samples)
			for i, p := range s {
				a, b := float64(i+1), float64(2*(i+1))
				if want := cs.east(a, b); math.Abs(p[1]-want) > 1e-9 || p[0] != float64(i*10) {
					t.Fatalf("%s: bucket %d = %v, want %v", cs.reducer, i, p, want)
				}
			}
		}
		// GROUPBY with no matching series: an empty array, an empty map.
		if v := mustOK(t, c, "TS.MRANGE", "-", "+", "FILTER", "Team=none", "GROUPBY", "dc", "REDUCE", "max"); !isEmpty(v) {
			t.Fatalf("GROUPBY over nothing: %#v", v)
		}
		// SELECTED_LABELS: byte-exact names (P8), nil for a missing label.
		v := mustOK(t, c, "TS.MRANGE", "0", "20", "SELECTED_LABELS", "team", "dc", "FILTER", "dc=west")
		entries := mrangeEntries(t, v, proto, false)
		w := entries["s3"]
		if lv := labelsOf2(t, w.labels, proto); lv["team"] != nil || lv["dc"] != "west" || len(lv) != 2 {
			t.Fatalf("selected labels %v", lv)
		}
		if s := samples(t, w.samples); !eqSamples(s, [][2]float64{{0, 3}, {10, 6}, {20, 9}}) {
			t.Fatalf("s3 samples %v", s)
		}
		if proto == 3 && len(w.aggregators) != 0 {
			t.Fatalf("aggregators without AGGREGATION %v", w.aggregators)
		}
		v = mustOK(t, c, "TS.MREVRANGE", "-", "+", "COUNT", 1, "AGGREGATION", "max,min", 20, "FILTER", "dc=east")
		entries = mrangeEntries(t, v, proto, false)
		if len(entries) != 2 {
			t.Fatalf("entries %v", entries)
		}
		r := entries["s2"].samples.([]any)[0].([]any)
		if len(r) != 3 || r[0] != int64(40) || num(t, r[1]) != 12 || num(t, r[2]) != 10 {
			t.Fatalf("s2 newest bucket %v", r)
		}
		if proto == 3 {
			if a := entries["s2"].aggregators; len(a) != 2 || a[0] != "max" || a[1] != "min" {
				t.Fatalf("RESP3 aggregators %v", a)
			}
		}
	})
}

type mrangeEntry struct {
	labels                         any
	samples                        any
	aggregators, reducers, sources []any
}

// mrangeEntries reads a TS.MRANGE reply under either protocol.
func mrangeEntries(t *testing.T, v any, proto int, grouped bool) map[string]mrangeEntry {
	t.Helper()
	out := map[string]mrangeEntry{}
	if proto == 2 {
		for _, e := range v.([]any) {
			a := e.([]any)
			out[a[0].(string)] = mrangeEntry{labels: a[1], samples: a[2]}
		}
		return out
	}
	meta := func(m any, name string) []any {
		mm := m.(map[any]any)
		x, _ := mm[name].([]any)
		return x
	}
	for k, e := range v.(map[any]any) {
		a := e.([]any)
		if grouped {
			out[k.(string)] = mrangeEntry{labels: a[0], reducers: meta(a[1], "reducers"), sources: meta(a[2], "sources"), samples: a[3]}
		} else {
			out[k.(string)] = mrangeEntry{labels: a[0], aggregators: meta(a[1], "aggregators"), samples: a[2]}
		}
	}
	return out
}

// rowsOf reads a range reply as rows of a timestamp followed by one value
// per aggregator.
func rowsOf(t testing.TB, v any) [][]float64 {
	t.Helper()
	arr, ok := v.([]any)
	if !ok {
		t.Fatalf("range reply %#v", v)
	}
	out := make([][]float64, len(arr))
	for i, s := range arr {
		p := s.([]any)
		r := []float64{float64(p[0].(int64))}
		for _, x := range p[1:] {
			r = append(r, num(t, x))
		}
		out[i] = r
	}
	return out
}

// sameRows compares rows bit for bit, any NaN equal to any NaN.
func sameRows(a, b [][]float64) bool {
	return slices.EqualFunc(a, b, func(x, y []float64) bool {
		return slices.EqualFunc(x, y, func(p, q float64) bool {
			return math.Float64bits(p) == math.Float64bits(q) || math.IsNaN(p) && math.IsNaN(q)
		})
	})
}

// fields splits a command written with spaces into arguments.
func fields(s string) []any {
	var out []any
	for _, f := range strings.Fields(s) {
		out = append(out, f)
	}
	return out
}

const mrHour = int64(3600000)

// mrBase is 20:00 on 1970-01-01, so the eight hours of mrangeData cross
// from one daily partition into the next (TS.* keys use hourly windows in
// daily partitions).
const mrBase = 20 * mrHour

// mrGroups are grp label values whose bytewise order differs from the
// order the keys that carry them are created in.
var mrGroups = []string{"b", "a", "B", "aa", "a b"}

// mrangeData creates n keys k00, k01, ..., in version order, with the
// labels set=all, half=a for the first half and b for the rest, and grp
// from mrGroups, except k01, which has no grp. Even keys share their
// timestamps, 61 s apart from mrBase; odd keys are offset by 7 ms per key
// index. The first six hours are sealed; then late samples go into the
// sealed third hour, and hours 7 and 8 stay unsealed. k03 has no sample,
// k04 only unsealed ones and k05 only sealed ones. Values lie in [0, 100),
// with a NaN in about one sample of forty.
func mrangeData(t *testing.T, c *goredis.Client, n int) []string {
	t.Helper()
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(8, 1))
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%02d", i)
		half := "a"
		if i >= n/2 {
			half = "b"
		}
		args := []any{"TS.CREATE", keys[i], "LABELS", "set", "all", "half", half}
		if i != 1 {
			args = append(args, "grp", mrGroups[i%len(mrGroups)])
		}
		mustOK(t, c, args...)
	}
	value := func() float64 {
		if rng.IntN(40) == 0 {
			return math.NaN()
		}
		return float64(rng.IntN(10000)) / 100
	}
	write := func(lo, hi int64, skip ...int) {
		t.Helper()
		_, err := c.Pipelined(ctx, func(p goredis.Pipeliner) error {
			for i, k := range keys {
				if slices.Contains(skip, i) {
					continue
				}
				off := int64(0)
				if i%2 == 1 {
					off = int64(7 * i)
				}
				for ts := lo; ts < hi; ts += 61000 {
					p.Do(ctx, "TS.ADD", k, ts+off, value())
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	write(mrBase, mrBase+6*mrHour, 3, 4)
	mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
	// Late samples in the sealed third hour, at times no grid sample has.
	_, err := c.Pipelined(ctx, func(p goredis.Pipeliner) error {
		for i, k := range keys {
			if i == 3 || i == 4 || i == 5 {
				continue
			}
			for m := range int64(6) {
				p.Do(ctx, "TS.ADD", k, mrBase+2*mrHour+m*600000+30500, value())
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	write(mrBase+6*mrHour, mrBase+8*mrHour, 3, 5)
	return keys
}

// noSealer keeps the background sealer from sealing during a test, so the
// windows mrangeData leaves unsealed stay unsealed.
func noSealer(c *config.Config) { c.TSSealInterval = time.Hour }

// TS.MRANGE and TS.MREVRANGE read every series through one cursor. Each
// series of their reply must equal TS.RANGE or TS.REVRANGE of its key with
// the same options, for sets of 40, 20 and 8 keys, outside EXEC (tails)
// and inside it (reader views: one head pass for the sets above 16 keys,
// a skip-scan per key for the set of 8).
func TestMrangeMatchesRange(t *testing.T) {
	env := spawn(t, noSealer)
	c := env.Client(t, 3)
	keys := mrangeData(t, c, 40)
	ts := func(j int64) string { return fmt.Sprint(mrBase + j*61000) }
	queries := []string{
		"- +",
		"- + COUNT 7",
		"80000000 95000000",
		"- + AGGREGATION avg 600000",
		"- + AGGREGATION sum 3600000",
		"- + AGGREGATION max,min,count 86400000",
		"75000000 99000000 AGGREGATION std.s 1234567 ALIGN 500",
		"- + FILTER_BY_VALUE 10 60 AGGREGATION count 900000",
		"- + AGGREGATION first,last 300000 EMPTY BUCKETTIMESTAMP +",
		"- + COUNT 4 AGGREGATION avg 600000",
		"- + COUNT 3 AGGREGATION max 60000",
		"- + COUNT 2 AGGREGATION sum 3600000 EMPTY",
		"- + COUNT 50 FILTER_BY_VALUE 20 70",
		"- + FILTER_BY_TS " + strings.Join([]string{ts(0), ts(5), ts(100), ts(233), ts(400), "5"}, " ") + " AGGREGATION countall 3600000",
	}
	sets := []struct {
		filter string
		keys   []string
	}{
		{"set=all", keys},
		{"half=a", keys[:20]},
		{"grp=a", nil},
	}
	for i, k := range keys {
		if i != 1 && mrGroups[i%len(mrGroups)] == "a" {
			sets[2].keys = append(sets[2].keys, k)
		}
	}
	ctx := context.Background()
	for _, rev := range []bool{false, true} {
		mcmd, cmd := "TS.MRANGE", "TS.RANGE"
		if rev {
			mcmd, cmd = "TS.MREVRANGE", "TS.REVRANGE"
		}
		for _, q := range queries {
			for _, set := range sets {
				margs := append(append([]any{mcmd}, fields(q)...), "FILTER", set.filter)
				got := mrangeEntries(t, mustOK(t, c, margs...), 3, false)
				if len(got) != len(set.keys) {
					t.Fatalf("%v: %d series, want %d", margs, len(got), len(set.keys))
				}
				want := map[string][][]float64{}
				for _, k := range set.keys {
					want[k] = rowsOf(t, mustOK(t, c, append([]any{cmd, k}, fields(q)...)...))
					e, ok := got[k]
					if !ok {
						t.Fatalf("%v: no series %s", margs, k)
					}
					if r := rowsOf(t, e.samples); !sameRows(r, want[k]) {
						t.Fatalf("%v: %s =\n%v\nwant (%s)\n%v", margs, k, r, cmd, want[k])
					}
				}
				// The same command inside EXEC reads through the transaction.
				cmds, err := c.TxPipelined(ctx, func(p goredis.Pipeliner) error {
					p.Do(ctx, margs...)
					return nil
				})
				if err != nil {
					t.Fatalf("EXEC %v: %v", margs, err)
				}
				inExec := mrangeEntries(t, cmds[0].(*goredis.Cmd).Val(), 3, false)
				if len(inExec) != len(set.keys) {
					t.Fatalf("EXEC %v: %d series, want %d", margs, len(inExec), len(set.keys))
				}
				for k, rows := range want {
					if r := rowsOf(t, inExec[k].samples); !sameRows(r, rows) {
						t.Fatalf("EXEC %v: %s =\n%v\nwant\n%v", margs, k, r, rows)
					}
				}
			}
		}
	}
	// EXCLUDEEMPTY drops k03, which has no sample, and keeps the rest.
	got := mrangeEntries(t, mustOK(t, c, "TS.MRANGE", "-", "+", "EXCLUDEEMPTY", "FILTER", "set=all"), 3, false)
	if _, ok := got["k03"]; ok || len(got) != len(keys)-1 {
		t.Fatalf("EXCLUDEEMPTY: %d series, k03 present %v", len(got), ok)
	}
}

// GROUPBY finds a series' group by its label value. Groups come in
// bytewise order of the value, each group's sources in version order, and
// each bucket reduces the group's series in that order; a series without
// the label joins no group.
func TestMrangeGroupByMap(t *testing.T) {
	env := spawn(t, noSealer)
	c3 := env.Client(t, 3)
	c2 := env.Client(t, 2)
	keys := mrangeData(t, c3, 40)
	ctx := context.Background()
	q := "- + FILTER_BY_VALUE 0 100 AGGREGATION avg 600000"
	series := map[string][][]float64{}
	for _, k := range keys {
		series[k] = rowsOf(t, mustOK(t, c3, append([]any{"TS.RANGE", k}, fields(q)...)...))
	}
	for _, red := range []string{"sum", "max", "avg", "std.s", "count"} {
		kind, ok := tsagg.ParseReducer(red)
		if !ok {
			t.Fatalf("reducer %s", red)
		}
		// The expected groups, by brute force over every key in version
		// order.
		type group struct {
			sources []string
			states  map[int64]*tsagg.State
		}
		groups := map[string]*group{}
		for i, k := range keys {
			if i == 1 {
				continue // no grp label
			}
			g := groups[mrGroups[i%len(mrGroups)]]
			if g == nil {
				g = &group{states: map[int64]*tsagg.State{}}
				groups[mrGroups[i%len(mrGroups)]] = g
			}
			g.sources = append(g.sources, k)
			for _, r := range series[k] {
				ts := int64(r[0])
				if g.states[ts] == nil {
					g.states[ts] = new(tsagg.State)
				}
				g.states[ts].Add(ts, r[1])
			}
		}
		values := slices.Sorted(maps.Keys(groups)) // Go orders strings bytewise
		args := append(append([]any{"TS.MRANGE"}, fields(q)...), "WITHLABELS", "FILTER", "set=all", "GROUPBY", "grp", "REDUCE", red)
		// RESP2 keeps the order of the groups.
		r2 := mustOK(t, c2, args...).([]any)
		if len(r2) != len(values) {
			t.Fatalf("%s: %d groups, want %d", red, len(r2), len(values))
		}
		for i, e := range r2 {
			a := e.([]any)
			if name := a[0].(string); name != "grp="+values[i] {
				t.Fatalf("%s: group %d is %q, want %q", red, i, name, "grp="+values[i])
			}
			g := groups[values[i]]
			lv := labelsOf2(t, a[1], 2)
			if src := lv["__source__"]; src != strings.Join(g.sources, ",") {
				t.Fatalf("%s: grp=%s sources %v, want %v", red, values[i], src, g.sources)
			}
			tss := slices.Sorted(maps.Keys(g.states))
			want := make([][]float64, len(tss))
			for j, ts := range tss {
				v, _ := g.states[ts].Result(kind)
				want[j] = []float64{float64(ts), v}
			}
			if got := rowsOf(t, a[2]); !sameRows(got, want) {
				t.Fatalf("%s: grp=%s rows\n%v\nwant\n%v", red, values[i], got, want)
			}
		}
		// RESP3 holds the same groups, and inside EXEC the same again.
		r3 := mrangeEntries(t, mustOK(t, c3, args...), 3, true)
		cmds, err := c3.TxPipelined(ctx, func(p goredis.Pipeliner) error {
			p.Do(ctx, args...)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		inExec := mrangeEntries(t, cmds[0].(*goredis.Cmd).Val(), 3, true)
		for i, e := range r2 {
			a := e.([]any)
			name := a[0].(string)
			want := rowsOf(t, a[2])
			for _, got := range []map[string]mrangeEntry{r3, inExec} {
				g, ok := got[name]
				if !ok || !sameRows(rowsOf(t, g.samples), want) || len(g.sources) != len(groups[values[i]].sources) {
					t.Fatalf("%s: RESP3 or EXEC group %s differs from RESP2: %v", red, name, g)
				}
			}
		}
	}
}

// newestCalls records the work of every reverse aggregation with COUNT
// that runs while it is installed.
type newestCalls struct {
	mu    sync.Mutex
	calls []newestWork
}

func watchNewest(t *testing.T) *newestCalls {
	w := &newestCalls{}
	f := func(wk newestWork) {
		w.mu.Lock()
		w.calls = append(w.calls, wk)
		w.mu.Unlock()
	}
	newestHook.Store(&f)
	t.Cleanup(func() { newestHook.Store(nil) })
	return w
}

// take returns the calls recorded since the last take.
func (w *newestCalls) take() []newestWork {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := w.calls
	w.calls = nil
	return out
}

// A reverse range with AGGREGATION and COUNT reads newest windows first
// and stops once COUNT buckets are complete. Its buckets must equal, bit
// for bit, the newest COUNT buckets of the forward aggregation, for random
// buckets, alignments, filters, EMPTY, BUCKETTIMESTAMP and LATEST, over
// sealed parts, unsealed rows, late rows and delete markers.
func TestRevrangeCountMatchesForward(t *testing.T) {
	env := spawn(t, noSealer)
	c := env.Client(t, 3)
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(3, 9))
	value := func() float64 {
		if rng.IntN(30) == 0 {
			return math.NaN()
		}
		return float64(rng.IntN(100000)) / 1000
	}
	pipe := func(fn func(p goredis.Pipeliner)) {
		t.Helper()
		if _, err := c.Pipelined(ctx, func(p goredis.Pipeliner) error { fn(p); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	day := 24 * mrHour
	for _, k := range []string{"dense", "sparse", "marked", "nanfirst", "src", "dst"} {
		mustOK(t, c, "TS.CREATE", k, "LABELS", "r", "1")
	}
	mustOK(t, c, "TS.CREATERULE", "src", "dst", "AGGREGATION", "avg", 600000)
	pipe(func(p goredis.Pipeliner) {
		// dense: every 10 s over six hours that cross midnight.
		for ts := day - 3*mrHour; ts < day+3*mrHour; ts += 10000 {
			p.Do(ctx, "TS.ADD", "dense", ts, value())
		}
		// sparse: every 25 minutes over two days.
		for ts := int64(0); ts < 2*day; ts += 1500000 {
			p.Do(ctx, "TS.ADD", "sparse", ts+int64(rng.IntN(1000)), value())
		}
		for ts := day; ts < day+5*mrHour; ts += 7000 {
			p.Do(ctx, "TS.ADD", "marked", ts, value())
		}
		// nanfirst: one sealed hour whose first sample is NaN, so tsagg
		// refuses its header while the bucket is empty.
		p.Do(ctx, "TS.ADD", "nanfirst", 3*mrHour, math.NaN())
		for ts := 3*mrHour + 1000; ts < 4*mrHour; ts += 30000 {
			p.Do(ctx, "TS.ADD", "nanfirst", ts, value())
		}
		for ts := day; ts < day+2*mrHour+1234567; ts += 9000 {
			p.Do(ctx, "TS.ADD", "src", ts, value())
		}
	})
	mustOK(t, c, "TS.DEL", "marked", day+mrHour+600000, day+2*mrHour+1000)
	mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
	pipe(func(p goredis.Pipeliner) {
		// Unsealed rows after the sealed ones, late rows in sealed windows
		// and a marker over sealed and unsealed rows.
		for ts := day + 3*mrHour; ts < day+4*mrHour; ts += 10000 {
			p.Do(ctx, "TS.ADD", "dense", ts, value())
		}
		for ts := day - 2*mrHour + 5; ts < day+mrHour; ts += 3600000 {
			p.Do(ctx, "TS.ADD", "dense", ts, value())
		}
		for ts := int64(2 * day); ts < 2*day+2*mrHour; ts += 1500000 {
			p.Do(ctx, "TS.ADD", "sparse", ts, value())
		}
		for ts := day + 5*mrHour; ts < day+6*mrHour; ts += 7000 {
			p.Do(ctx, "TS.ADD", "marked", ts, value())
		}
		for ts := day + 2*mrHour + 1234567; ts < day+3*mrHour; ts += 9000 {
			p.Do(ctx, "TS.ADD", "src", ts, value())
		}
	})
	mustOK(t, c, "TS.DEL", "marked", day+4*mrHour+100000, day+5*mrHour+200000)

	keys := []string{"dense", "sparse", "marked", "nanfirst", "dst"}
	aggs := []string{"max", "avg", "sum,count", "std.s,var.p", "first,last", "range", "min,countnan,countall"}
	buckets := []int64{60000, 600000, 1234567, mrHour, 5400000, 7200000, day}
	counts := []int{1, 2, 3, 5, 17, 1000}
	check := func(key string, opts []any, count int) {
		t.Helper()
		fwd := rowsOf(t, mustOK(t, c, append([]any{"TS.RANGE", key}, opts...)...))
		slices.Reverse(fwd)
		want := fwd[:min(count, len(fwd))]
		args := append(append([]any{"TS.REVRANGE", key}, opts...), "COUNT", count)
		if got := rowsOf(t, mustOK(t, c, args...)); !sameRows(got, want) {
			t.Fatalf("%v =\n%v\nwant the forward buckets\n%v", args, got, want)
		}
		margs := append(append([]any{"TS.MREVRANGE"}, opts...), "COUNT", count, "FILTER", "r=1")
		e, ok := mrangeEntries(t, mustOK(t, c, margs...), 3, false)[key]
		if !ok || !sameRows(rowsOf(t, e.samples), want) {
			t.Fatalf("%v: %s differs from TS.REVRANGE", margs, key)
		}
	}
	for range 400 {
		key := keys[rng.IntN(len(keys))]
		from, to := "-", "+"
		if rng.IntN(3) == 0 {
			lo := rng.Int64N(2 * day)
			from, to = fmt.Sprint(lo), fmt.Sprint(lo+rng.Int64N(day))
		}
		opts := []any{from, to}
		explicit := from != "-"
		if key == "dst" && rng.IntN(2) == 0 {
			opts = append(opts, "LATEST")
		}
		switch rng.IntN(6) {
		case 0:
			opts = append(opts, "FILTER_BY_VALUE", rng.IntN(50), 50+rng.IntN(50))
		case 1:
			// Times of the dense grid, some of which hold a sample.
			var list []any
			for range 1 + rng.IntN(20) {
				list = append(list, day-3*mrHour+rng.Int64N(7*360)*10000)
			}
			opts = append(append(opts, "FILTER_BY_TS"), list...)
		}
		switch rng.IntN(4) {
		case 0:
			opts = append(opts, "ALIGN", rng.Int64N(1000000))
		case 1:
			if explicit { // ALIGN start and end need explicit bounds
				opts = append(opts, "ALIGN", []string{"-", "+", "start", "end"}[rng.IntN(4)])
			}
		}
		opts = append(opts, "AGGREGATION", aggs[rng.IntN(len(aggs))], buckets[rng.IntN(len(buckets))])
		if rng.IntN(3) == 0 {
			opts = append(opts, "BUCKETTIMESTAMP", []string{"-", "+", "~"}[rng.IntN(3)])
		}
		if rng.IntN(3) == 0 {
			opts = append(opts, "EMPTY")
		}
		check(key, opts, counts[rng.IntN(len(counts))])
	}

	// COUNT 1 on minute buckets reads the newest window only; COUNT 100000
	// reads the whole series. A header that tsagg refuses at the replay
	// sends the read forward.
	calls := watchNewest(t)
	work := func(args ...any) newestWork {
		t.Helper()
		calls.take()
		mustOK(t, c, args...)
		wk := calls.take()
		if len(wk) != 1 {
			t.Fatalf("%v: %d reverse aggregations, want 1", args, len(wk))
		}
		return wk[0]
	}
	short := work("TS.REVRANGE", "dense", "-", "+", "COUNT", 1, "AGGREGATION", "max", 60000)
	long := work("TS.REVRANGE", "dense", "-", "+", "COUNT", 100000, "AGGREGATION", "max", 60000)
	if !short.stopped || long.stopped || short.forward || long.forward {
		t.Fatalf("COUNT 1: %+v; COUNT 100000: %+v", short, long)
	}
	if short.blocks+short.headers >= long.blocks+long.headers {
		t.Fatalf("COUNT 1 read %+v, no less than the whole series %+v", short, long)
	}
	check("dense", []any{"-", "+", "AGGREGATION", "max", 60000}, 1)
	if wk := work("TS.REVRANGE", "nanfirst", "-", "+", "COUNT", 1, "AGGREGATION", "avg", mrHour); !wk.forward {
		t.Fatalf("nanfirst: %+v, want the forward fallback", wk)
	}
	check("nanfirst", []any{"-", "+", "AGGREGATION", "avg", mrHour}, 1)
}

// tsDocEnv is a server with the DOC.* commands over a time-series store.
type tsDocEnv struct {
	*testutil.Env
	cat *catalog.Catalog
	ts  *tsstore.Store
}

func spawnDoc(t *testing.T) *tsDocEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("opens a store engine")
	}
	te := &tsDocEnv{}
	var q *query.Engine
	te.Env = testutil.Spawn(t, noSealer, func(r *command.Registry, e *testutil.Env) error {
		cat, err := catalog.Open(e.Store)
		if err != nil {
			return err
		}
		ds := docstore.New(e.Store, cat)
		if err := ds.ResumeBuilds(); err != nil {
			return err
		}
		ts, err := tsstore.Open(e.Store, cat, e.Cfg)
		if err != nil {
			return err
		}
		q = query.New(e.Store, e.Cfg)
		q.AttachTimeSeries(ts)
		cmddoc.Register(r, cat, ds, q, cmddoc.WithTimeSeries(ts))
		te.cat, te.ts = cat, ts
		return nil
	})
	t.Cleanup(func() {
		q.Close()
		if err := te.ts.Close(); err != nil {
			t.Errorf("tsstore close: %v", err)
		}
	})
	return te
}

// DOC.STATS counts a time-series collection through one cursor
// (cmddoc/timeseries.go). cmddoc's own tests use two entities; this one
// uses 40, so inside EXEC, where no entity reads a tail, the count comes
// from one head pass. Outside EXEC the entities read their tails. The
// count must equal the rows written and DOC.COUNT in every state.
func TestDocStatsCountsThroughCursor(t *testing.T) {
	e := spawnDoc(t)
	c := e.Client(t, 3)
	ctx := context.Background()
	const ns = "s.m"
	mustOK(t, c, "DOC.CREATE", ns, "TIMESERIES", "TIMEFIELD", "t", "METAFIELD", "m") // hourly windows
	base := time.Now().UnixMilli()/mrHour*mrHour - 4*mrHour
	date := func(ms int64) string { return fmt.Sprintf(`{"$date": {"$numberLong": "%d"}}`, ms) }
	insert := func(p goredis.Pipeliner, host int, ms int64) {
		p.Do(ctx, "DOC.INSERT", ns, fmt.Sprintf(`{"t": %s, "m": {"host": "h%02d"}, "v": %d}`, date(ms), host, host))
	}
	write := func(lo, hi int64, step int64) int64 {
		var n int64
		_, err := c.Pipelined(ctx, func(p goredis.Pipeliner) error {
			for h := range 40 {
				for ms := lo + int64(h); ms < hi; ms += step {
					insert(p, h, ms)
					n++
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	field := func(v any, name string) any {
		t.Helper()
		m, ok := v.(map[any]any)
		if !ok {
			t.Fatalf("reply %#v is not a map", v)
		}
		return m[name]
	}
	check := func(when string, want int64) {
		t.Helper()
		if got := field(mustOK(t, c, "DOC.STATS", ns), "count"); got != want {
			t.Fatalf("%s: DOC.STATS count %v, want %d", when, got, want)
		}
		if got := mustOK(t, c, "DOC.COUNT", ns); got != want {
			t.Fatalf("%s: DOC.COUNT %v, want %d", when, got, want)
		}
		cmds, err := c.TxPipelined(ctx, func(p goredis.Pipeliner) error {
			p.Do(ctx, "DOC.STATS", ns)
			insert(p, 7, base+3*mrHour+999)
			p.Do(ctx, "DOC.STATS", ns)
			p.Do(ctx, "DOC.DELETE", ns, fmt.Sprintf(`{"m.host": "h07", "t": %s}`, date(base+3*mrHour+999)), "MULTI")
			return nil
		})
		if err != nil {
			t.Fatalf("%s: EXEC: %v", when, err)
		}
		if got := field(cmds[0].(*goredis.Cmd).Val(), "count"); got != want {
			t.Fatalf("%s: DOC.STATS inside EXEC %v, want %d", when, got, want)
		}
		if got := field(cmds[2].(*goredis.Cmd).Val(), "count"); got != want+1 {
			t.Fatalf("%s: DOC.STATS after an insert inside EXEC %v, want %d", when, got, want+1)
		}
	}
	n := write(base, base+2*mrHour, 97000)
	check("unsealed", n)
	coll, ok := e.cat.Resolve(ns)
	if !ok {
		t.Fatalf("%s does not exist", ns)
	}
	if _, err := e.ts.Seal(coll, true); err != nil {
		t.Fatal(err)
	}
	check("sealed", n)
	n += write(base+2*mrHour, base+3*mrHour, 61000)
	n += write(base+mrHour+500, base+mrHour+600000, 200000) // late rows in a sealed window
	check("sealed and unsealed", n)
	// Delete one host's first hour: markers over parts.
	var gone int64
	for ms := base + 3; ms < base+mrHour; ms += 97000 {
		gone++
	}
	d := mustOK(t, c, "DOC.DELETE", ns, fmt.Sprintf(`{"m.host": "h03", "t": {"$lt": %s}}`, date(base+mrHour)), "MULTI")
	if got := field(d, "n"); got != gone {
		t.Fatalf("DOC.DELETE n %v, want %d", got, gone)
	}
	n -= gone
	check("after a delete", n)
	if _, err := e.ts.Seal(coll, true); err != nil {
		t.Fatal(err)
	}
	check("sealed again", n)
}
