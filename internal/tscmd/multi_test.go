package tscmd

import (
	"context"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

// exec runs the commands in one MULTI/EXEC and returns each reply, an
// error reply as a goredis.Error.
func exec(t *testing.T, c *goredis.Client, cmds ...[]any) []any {
	t.Helper()
	ctx := context.Background()
	var out []*goredis.Cmd
	_, err := c.TxPipelined(ctx, func(p goredis.Pipeliner) error {
		for _, args := range cmds {
			out = append(out, p.Do(ctx, args...))
		}
		return nil
	})
	if err != nil {
		if _, ok := err.(goredis.Error); !ok {
			t.Fatalf("EXEC: %v", err)
		}
	}
	replies := make([]any, len(out))
	for i, cmd := range out {
		v, err := cmd.Result()
		if err != nil {
			if re, ok := err.(goredis.Error); ok {
				replies[i] = re
				continue
			}
			if err == goredis.Nil {
				continue
			}
			t.Fatalf("%v: %v", cmds[i], err)
		}
		replies[i] = v
	}
	return replies
}

func TestMultiReadsOwnWrites(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		// The design's example (5.1): TS.GET and TS.RANGE inside EXEC see
		// the TS.ADD queued before them.
		r := exec(t, c, []any{"TS.ADD", "k", 1, 5}, []any{"TS.GET", "k"}, []any{"TS.RANGE", "k", "-", "+"})
		if r[0] != int64(1) {
			t.Fatalf("TS.ADD %v", r[0])
		}
		if g := r[1].([]any); len(g) != 2 || g[0] != int64(1) || num(t, g[1]) != 5 {
			t.Fatalf("TS.GET %v", r[1])
		}
		if s := samples(t, r[2]); !eqSamples(s, [][2]float64{{1, 5}}) {
			t.Fatalf("TS.RANGE %v", s)
		}
		// Two TS.ADD at one timestamp under BLOCK: the second sees the first.
		r = exec(t, c, []any{"TS.ADD", "b", 7, 1}, []any{"TS.ADD", "b", 7, 2})
		if r[0] != int64(7) {
			t.Fatalf("first TS.ADD %v", r[0])
		}
		if e, ok := r[1].(goredis.Error); !ok || e.Error() != errDupBlock {
			t.Fatalf("second TS.ADD %#v, want the BLOCK error", r[1])
		}
		if s := samples(t, mustOK(t, c, "TS.RANGE", "b", "-", "+")); !eqSamples(s, [][2]float64{{7, 1}}) {
			t.Fatalf("after EXEC %v", s)
		}
		// TS.INCRBY twice in one EXEC adds up.
		r = exec(t, c, []any{"TS.INCRBY", "i", 2, "TIMESTAMP", 10}, []any{"TS.INCRBY", "i", 3, "TIMESTAMP", 10}, []any{"TS.GET", "i"})
		if g := r[2].([]any); g[0] != int64(10) || num(t, g[1]) != 5 {
			t.Fatalf("TS.GET after two TS.INCRBY %v", g)
		}
		// TS.DEL inside EXEC, then TS.GET: the newest sample left.
		mustOK(t, c, "TS.CREATE", "d", "DUPLICATE_POLICY", "LAST")
		mustOK(t, c, "TS.MADD", "d", 1, 1, "d", 2, 2, "d", 3, 3)
		r = exec(t, c, []any{"TS.DEL", "d", 2, 3}, []any{"TS.GET", "d"}, []any{"TS.ADD", "d", 3, 9}, []any{"TS.RANGE", "d", "-", "+"})
		if r[0] != int64(2) {
			t.Fatalf("TS.DEL %v", r[0])
		}
		if g := r[1].([]any); g[0] != int64(1) || num(t, g[1]) != 1 {
			t.Fatalf("TS.GET after TS.DEL %v", g)
		}
		if s := samples(t, r[3]); !eqSamples(s, [][2]float64{{1, 1}, {3, 9}}) {
			t.Fatalf("TS.RANGE %v", s)
		}
		// TS.MRANGE and TS.MGET inside EXEC see a key created in it.
		r = exec(t, c, []any{"TS.CREATE", "m", "LABELS", "g", "1"}, []any{"TS.ADD", "m", 4, 4},
			[]any{"TS.MGET", "FILTER", "g=1"}, []any{"TS.MRANGE", "-", "+", "FILTER", "g=1"})
		mg := r[2]
		if proto == 2 {
			e := mg.([]any)[0].([]any)
			if e[0] != "m" || e[2].([]any)[0] != int64(4) {
				t.Fatalf("TS.MGET %v", mg)
			}
		} else if e := mg.(map[any]any)["m"].([]any); e[1].([]any)[0] != int64(4) {
			t.Fatalf("TS.MGET %v", mg)
		}
		if proto == 2 {
			e := r[3].([]any)[0].([]any)
			if s := samples(t, e[2]); !eqSamples(s, [][2]float64{{4, 4}}) {
				t.Fatalf("TS.MRANGE %v", r[3])
			}
		} else if s := samples(t, r[3].(map[any]any)["m"].([]any)[2]); !eqSamples(s, [][2]float64{{4, 4}}) {
			t.Fatalf("TS.MRANGE %v", r[3])
		}
		// A rule created in the EXEC runs for samples added after it in
		// the same EXEC.
		r = exec(t, c, []any{"TS.CREATE", "src"}, []any{"TS.CREATE", "dst"},
			[]any{"TS.CREATERULE", "src", "dst", "AGGREGATION", "sum", 10},
			[]any{"TS.MADD", "src", 1, 1, "src", 2, 2, "src", 12, 5}, []any{"TS.RANGE", "dst", "-", "+"})
		if s := samples(t, r[4]); !eqSamples(s, [][2]float64{{0, 3}}) {
			t.Fatalf("destination inside EXEC %v", s)
		}
		if s := samples(t, mustOK(t, c, "TS.RANGE", "dst", "-", "+")); !eqSamples(s, [][2]float64{{0, 3}}) {
			t.Fatalf("destination after EXEC %v", s)
		}
		// NIL.TSADMIN is refused inside MULTI, and the EXEC aborts.
		ctx := context.Background()
		_, err := c.TxPipelined(ctx, func(p goredis.Pipeliner) error {
			p.Do(ctx, "NIL.TSADMIN", "SEAL", "*")
			return nil
		})
		if err == nil {
			t.Fatal("NIL.TSADMIN inside MULTI was accepted")
		}
	})
}

func TestMultiDiscardWritesNothing(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	conn := env.TCP(t)
	for _, line := range [][]string{{"MULTI"}, {"TS.ADD", "k", "1", "1"}, {"DISCARD"}} {
		conn.Do(line...)
	}
	mustErr(t, c, errNoKey, "TS.GET", "k")
	// A syntax error inside EXEC is that command's reply; the others run.
	r := exec(t, c, []any{"TS.ADD", "k", 1, 1}, []any{"TS.ADD", "k", "x", 1}, []any{"TS.GET", "k"})
	if e, ok := r[1].(goredis.Error); !ok || e.Error() != errTimestamp {
		t.Fatalf("bad timestamp inside EXEC: %#v", r[1])
	}
	if g := r[2].([]any); g[0] != int64(1) {
		t.Fatalf("TS.GET %v", g)
	}
}
