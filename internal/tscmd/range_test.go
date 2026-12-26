package tscmd

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestRangeBasics(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		mustOK(t, c, "TS.CREATE", "k")
		for i := range 20 {
			mustOK(t, c, "TS.ADD", "k", 100+i*10, i)
		}
		all := samples(t, mustOK(t, c, "TS.RANGE", "k", "-", "+"))
		if len(all) != 20 || all[0][0] != 100 || all[19][0] != 290 {
			t.Fatalf("TS.RANGE - + %v", all)
		}
		rev := samples(t, mustOK(t, c, "TS.REVRANGE", "k", "-", "+", "COUNT", 3))
		if !eqSamples(rev, [][2]float64{{290, 19}, {280, 18}, {270, 17}}) {
			t.Fatalf("TS.REVRANGE COUNT 3 %v", rev)
		}
		if s := samples(t, mustOK(t, c, "TS.RANGE", "k", 150, 170)); !eqSamples(s, [][2]float64{{150, 5}, {160, 6}, {170, 7}}) {
			t.Fatalf("closed interval %v", s)
		}
		// EMPTY over a range without samples replies [] (L6 F16).
		if s := mustOK(t, c, "TS.RANGE", "k", 1000, 2000, "AGGREGATION", "sum", 10, "EMPTY").([]any); len(s) != 0 {
			t.Fatalf("EMPTY over nothing %v", s)
		}
		// EMPTY fills between the first and the last bucket with a sample.
		mustOK(t, c, "TS.CREATE", "gap")
		mustOK(t, c, "TS.MADD", "gap", 10, 1, "gap", 40, "nan", "gap", 45, 4)
		got := samples(t, mustOK(t, c, "TS.RANGE", "gap", 0, 100, "AGGREGATION", "last", 10, "EMPTY"))
		if !eqSamples(got, [][2]float64{{10, 1}, {20, 1}, {30, 1}, {40, 4}}) {
			t.Fatalf("EMPTY last %v", got)
		}
		got = samples(t, mustOK(t, c, "TS.RANGE", "gap", 0, 100, "AGGREGATION", "sum", 10, "EMPTY", "BUCKETTIMESTAMP", "end"))
		if !eqSamples(got, [][2]float64{{20, 1}, {30, 0}, {40, 0}, {50, 4}}) {
			t.Fatalf("EMPTY sum %v", got)
		}
		got = samples(t, mustOK(t, c, "TS.RANGE", "gap", 0, 100, "AGGREGATION", "count", 10, "BUCKETTIMESTAMP", "mid"))
		if !eqSamples(got, [][2]float64{{15, 1}, {45, 1}}) {
			t.Fatalf("count with mid stamps %v", got)
		}
		// Several aggregators give rows [ts, v1, v2, ...].
		rows := mustOK(t, c, "TS.REVRANGE", "k", 100, 199, "AGGREGATION", "min,max,count", 50).([]any)
		want := [][]float64{{150, 5, 9, 5}, {100, 0, 4, 5}}
		if len(rows) != 2 {
			t.Fatalf("multi-aggregator rows %v", rows)
		}
		for i, r := range rows {
			a := r.([]any)
			if a[0] != int64(want[i][0]) || num(t, a[1]) != want[i][1] || num(t, a[2]) != want[i][2] || num(t, a[3]) != want[i][3] {
				t.Fatalf("row %d = %v, want %v", i, a, want[i])
			}
		}
		// ALIGN start takes from; a bucket starting before 0 reports 0.
		got = samples(t, mustOK(t, c, "TS.RANGE", "k", 105, 140, "AGGREGATION", "count", 20, "ALIGN", "start"))
		if !eqSamples(got, [][2]float64{{105, 2}, {125, 2}}) {
			t.Fatalf("ALIGN start %v", got)
		}
		mustOK(t, c, "TS.ADD", "zero", 0, 1)
		got = samples(t, mustOK(t, c, "TS.RANGE", "zero", 0, 10, "AGGREGATION", "count", 10, "ALIGN", 5))
		if !eqSamples(got, [][2]float64{{0, 1}}) {
			t.Fatalf("negative bucket start %v", got)
		}
		// The retention clamp hides samples older than last - retention.
		mustOK(t, c, "TS.CREATE", "ret", "RETENTION", 100)
		mustOK(t, c, "TS.MADD", "ret", 1000, 1, "ret", 1050, 2, "ret", 1150, 3)
		if s := samples(t, mustOK(t, c, "TS.RANGE", "ret", "-", "+")); !eqSamples(s, [][2]float64{{1050, 2}, {1150, 3}}) {
			t.Fatalf("retention clamp %v", s)
		}
		mustErr(t, c, errNoKey, "TS.RANGE", "missing", "-", "+")
	})
}

// P7: FILTER_BY_TS keeps every listed timestamp, 200 here, where
// RedisTimeSeries' source stops at 128.
func TestRangeFilterByTS200(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	mustOK(t, c, "TS.CREATE", "k")
	args := []any{"TS.MADD"}
	for i := range 400 {
		args = append(args, "k", i, i)
	}
	mustOK(t, c, args...)
	q := []any{"TS.RANGE", "k", "-", "+", "FILTER_BY_TS"}
	for i := range 200 {
		q = append(q, 2*i)
	}
	s := samples(t, mustOK(t, c, q...))
	if len(s) != 200 {
		t.Fatalf("%d samples, want 200", len(s))
	}
	for i, p := range s {
		if p[0] != float64(2*i) {
			t.Fatalf("sample %d at %v", i, p[0])
		}
	}
	// With FILTER_BY_VALUE the two filters apply together.
	q = append(q, "FILTER_BY_VALUE", 100, 109)
	if s := samples(t, mustOK(t, c, q...)); !eqSamples(s, [][2]float64{{100, 100}, {102, 102}, {104, 104}, {106, 106}, {108, 108}}) {
		t.Fatalf("both filters %v", s)
	}
}

// Aggregates answered from sealed part headers equal the ones folded from
// the rows before the seal, for every aggregator, including buckets that
// straddle parts and windows.
func TestRangeHeadersEqualRows(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	rng := rand.New(rand.NewPCG(5, 6))
	hour := int64(3600000)
	mustOK(t, c, "TS.CREATE", "h")
	ctx := context.Background()
	_, err := c.Pipelined(ctx, func(p goredis.Pipeliner) error {
		for ts := int64(0); ts < 3*hour; ts += 7000 {
			v := float64(rng.IntN(1000)) / 10
			if rng.IntN(50) == 0 {
				v = math.NaN()
			}
			p.Do(ctx, "TS.ADD", "h", ts, v)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	aggs := []string{"avg", "sum", "min", "max", "range", "count", "first", "last", "std.p", "std.s", "var.p", "var.s", "countNaN", "countAll"}
	query := func() map[string][][]float64 {
		out := map[string][][]float64{}
		for _, b := range []int64{hour, hour / 2, 7 * 60000} {
			for _, a := range aggs {
				key := fmt.Sprintf("%s/%d", a, b)
				for _, r := range mustOK(t, c, "TS.RANGE", "h", "-", "+", "AGGREGATION", a, b).([]any) {
					row := r.([]any)
					out[key] = append(out[key], []float64{float64(row[0].(int64)), num(t, row[1])})
				}
			}
		}
		return out
	}
	before := query()
	mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
	after := query()
	for key, rows := range before {
		got := after[key]
		if len(got) != len(rows) {
			t.Fatalf("%s: %d buckets after the seal, %d before", key, len(got), len(rows))
		}
		for i := range rows {
			a, b := rows[i][1], got[i][1]
			same := a == b || math.IsNaN(a) && math.IsNaN(b) || math.Abs(a-b) <= 1e-9*math.Max(math.Abs(a), math.Abs(b))
			if rows[i][0] != got[i][0] || !same {
				t.Fatalf("%s bucket %d: %v after the seal, %v before", key, i, got[i], rows[i])
			}
		}
	}
}
