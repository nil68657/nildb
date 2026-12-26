package tscmd

import (
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestRules(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		mustOK(t, c, "TS.CREATE", "src")
		mustOK(t, c, "TS.CREATE", "sum", "DUPLICATE_POLICY", "BLOCK")
		mustOK(t, c, "TS.CREATE", "avg")
		mustOK(t, c, "TS.CREATERULE", "src", "sum", "AGGREGATION", "SUM", 10)
		mustOK(t, c, "TS.CREATERULE", "src", "avg", "AGGREGATION", "avg", 10, 5)
		dst := func(key string) [][2]float64 {
			t.Helper()
			return samples(t, mustOK(t, c, "TS.RANGE", key, "-", "+"))
		}
		// A bucket closes on the first sample of a later bucket.
		mustOK(t, c, "TS.MADD", "src", 1, 1, "src", 3, 2, "src", 8, 3)
		if s := dst("sum"); len(s) != 0 {
			t.Fatalf("open bucket written early: %v", s)
		}
		mustOK(t, c, "TS.ADD", "src", 12, 10)
		if s := dst("sum"); !eqSamples(s, [][2]float64{{0, 6}}) {
			t.Fatalf("sum after the bucket closed %v", s)
		}
		// The aligned rule's buckets start at 5 mod 10: [-5, 5) closed at 8.
		if s := dst("avg"); !eqSamples(s, [][2]float64{{0, 1.5}}) {
			t.Fatalf("avg %v", s)
		}
		// A late sample in a closed bucket aggregates it again; the
		// destination's sample is replaced even under BLOCK.
		mustOK(t, c, "TS.ADD", "src", 5, 100)
		if s := dst("sum"); !eqSamples(s, [][2]float64{{0, 106}}) {
			t.Fatalf("sum after a late sample %v", s)
		}
		// LATEST adds the open bucket, from the source.
		for _, cmd := range []string{"TS.RANGE", "TS.REVRANGE"} {
			s := samples(t, mustOK(t, c, cmd, "sum", "-", "+", "LATEST"))
			want := [][2]float64{{0, 106}, {10, 10}}
			if cmd == "TS.REVRANGE" {
				want = [][2]float64{{10, 10}, {0, 106}}
			}
			if !eqSamples(s, want) {
				t.Fatalf("%s LATEST %v", cmd, s)
			}
		}
		if g := mustOK(t, c, "TS.GET", "sum", "LATEST").([]any); g[0] != int64(10) || num(t, g[1]) != 10 {
			t.Fatalf("TS.GET LATEST %v", g)
		}
		if g := mustOK(t, c, "TS.GET", "sum").([]any); g[0] != int64(0) || num(t, g[1]) != 106 {
			t.Fatalf("TS.GET %v", g)
		}
		// TS.DEL on the source aggregates the touched closed bucket again,
		// or removes the destination sample when the bucket empties.
		if n := mustOK(t, c, "TS.DEL", "src", 5, 5); n != int64(1) {
			t.Fatalf("TS.DEL %v", n)
		}
		if s := dst("sum"); !eqSamples(s, [][2]float64{{0, 6}}) {
			t.Fatalf("sum after TS.DEL %v", s)
		}
		mustOK(t, c, "TS.ADD", "src", 25, 1) // closes bucket 10
		mustOK(t, c, "TS.DEL", "src", 0, 19)
		if s := dst("sum"); len(s) != 0 {
			t.Fatalf("sum after emptying two buckets %v", s)
		}
		// Gaps: buckets with no sample write nothing.
		mustOK(t, c, "TS.ADD", "src", 61, 2)
		if s := dst("sum"); !eqSamples(s, [][2]float64{{20, 1}}) {
			t.Fatalf("sum across a gap %v", s)
		}
		// Deleting the destination drops the rule lazily, at the next
		// source sample; the source keeps working.
		mustOK(t, c, "DEL", "avg")
		mustOK(t, c, "TS.ADD", "src", 75, 1)
		if r := infoMap(t, c, "src")["rules"]; (proto == 2 && len(r.([]any)) != 1) || (proto == 3 && len(r.(map[any]any)) != 1) {
			t.Fatalf("rules after DEL avg: %v", r)
		}
		mustOK(t, c, "TS.CREATE", "avg")
		mustOK(t, c, "TS.CREATERULE", "src", "avg", "AGGREGATION", "avg", 10)
		mustOK(t, c, "TS.DELETERULE", "src", "avg")
		mustErr(t, c, errNoRule, "TS.DELETERULE", "src", "avg")
		mustOK(t, c, "TS.ADD", "src", 95, 1)
		if s := dst("avg"); len(s) != 0 {
			t.Fatalf("a deleted rule still writes: %v", s)
		}
		// A destination keeps its samples when its rule goes.
		mustOK(t, c, "TS.DELETERULE", "src", "sum")
		if s := dst("sum"); len(s) != 3 {
			t.Fatalf("destination after TS.DELETERULE %v", s)
		}
		mustErr(t, c, errNoKey, "TS.CREATERULE", "src", "nope", "AGGREGATION", "avg", 10)
		mustErr(t, c, errNoKey, "TS.DELETERULE", "nope", "src")
	})
}

// Samples written in one TS.MADD that cross bucket boundaries aggregate
// the samples of the same command (the overlay outside EXEC).
func TestRulesWithinOneCommand(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	mustOK(t, c, "TS.CREATE", "s")
	mustOK(t, c, "TS.CREATE", "d")
	mustOK(t, c, "TS.CREATERULE", "s", "d", "AGGREGATION", "max", 10)
	mustOK(t, c, "TS.MADD", "s", 1, 5, "s", 2, 7, "s", 11, 1, "s", 12, 9, "s", 21, 0, "s", 3, 8)
	if s := samples(t, mustOK(t, c, "TS.RANGE", "d", "-", "+")); !eqSamples(s, [][2]float64{{0, 8}, {10, 9}}) {
		t.Fatalf("destination %v", s)
	}
}
