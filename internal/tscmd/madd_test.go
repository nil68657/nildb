package tscmd

import (
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestMadd(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		mustOK(t, c, "TS.CREATE", "a")
		mustOK(t, c, "TS.CREATE", "b", "RETENTION", 10)
		mustOK(t, c, "TS.ADD", "b", 100, 1)
		// One slot per triple: stored timestamps, or that sample's error.
		r := mustOK(t, c, "TS.MADD", "a", 1, 1, "b", 101, 2, "a", 1, 3, "b", 50, 4, "a", 2, 5).([]any)
		if r[0] != int64(1) || r[1] != int64(101) || r[4] != int64(2) {
			t.Fatalf("slots %v", r)
		}
		if e, ok := r[2].(goredis.Error); !ok || e.Error() != errDupBlock {
			t.Fatalf("duplicate slot %#v", r[2])
		}
		if e, ok := r[3].(goredis.Error); !ok || e.Error() != errRetention {
			t.Fatalf("retention slot %#v", r[3])
		}
		if s := samples(t, mustOK(t, c, "TS.RANGE", "a", "-", "+")); !eqSamples(s, [][2]float64{{1, 1}, {2, 5}}) {
			t.Fatalf("a %v", s)
		}
		// P5: a missing key fails the whole command and writes no slot.
		mustErr(t, c, errNoKey, "TS.MADD", "a", 3, 3, "nope", 3, 3)
		if s := samples(t, mustOK(t, c, "TS.RANGE", "a", 3, 3)); len(s) != 0 {
			t.Fatalf("TS.MADD with a missing key wrote %v", s)
		}
		mustOK(t, c, "SET", "str", "v")
		mustErr(t, c, errNotTSKey, "TS.MADD", "a", 4, 4, "str", 4, 4)
		mustErr(t, c, errTimestamp, "TS.MADD", "a", 4, 4, "a", "x", 4)
		mustErr(t, c, "ERR wrong number of arguments for 'ts.madd' command", "TS.MADD", "a", 4, 4, "a")
		// Several slots of one key at one timestamp see each other.
		mustOK(t, c, "TS.CREATE", "s", "DUPLICATE_POLICY", "SUM")
		r = mustOK(t, c, "TS.MADD", "s", 7, 1, "s", 7, 2, "s", 7, 3, "s", 6, "nan").([]any)
		if r[0] != int64(7) || r[1] != int64(7) || r[2] != int64(7) || r[3] != int64(6) {
			t.Fatalf("SUM slots %v", r)
		}
		if g := mustOK(t, c, "TS.GET", "s").([]any); g[0] != int64(7) || num(t, g[1]) != 6 {
			t.Fatalf("SUM of three slots %v", g)
		}
	})
}
