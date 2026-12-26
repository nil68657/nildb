package tscmd

import (
	"math"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestIncrDecr(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		// P6: TS.DECRBY on a missing key creates it with one sample at the
		// given timestamp. The sign of that sample is left to the baseline
		// step (the page says "set to subtrahend", the source stores the
		// negation).
		if v := mustOK(t, c, "TS.DECRBY", "d", 5, "TIMESTAMP", 100, "LABELS", "l", "v"); v != int64(100) {
			t.Fatalf("TS.DECRBY %v", v)
		}
		s := samples(t, mustOK(t, c, "TS.RANGE", "d", "-", "+"))
		if len(s) != 1 || s[0][0] != 100 || math.Abs(s[0][1]) != 5 {
			t.Fatalf("TS.DECRBY on an empty series: %v", s)
		}
		if keys := mustOK(t, c, "TS.QUERYINDEX", "l=v").([]any); len(keys) != 1 {
			t.Fatalf("labels of the created key: %v", keys)
		}
		// At the newest timestamp the sample changes under any policy; a
		// later timestamp adds a sample; an older one is refused.
		mustOK(t, c, "TS.INCRBY", "i", 2, "TIMESTAMP", 10)
		mustOK(t, c, "TS.INCRBY", "i", 3, "TIMESTAMP", 10)
		mustOK(t, c, "TS.INCRBY", "i", 4, "TIMESTAMP", 20)
		mustErr(t, c, errIncrOlder, "TS.INCRBY", "i", 1, "TIMESTAMP", 15)
		mustOK(t, c, "TS.DECRBY", "i", 1.5, "TIMESTAMP", 20)
		if s := samples(t, mustOK(t, c, "TS.RANGE", "i", "-", "+")); !eqSamples(s, [][2]float64{{10, 5}, {20, 7.5}}) {
			t.Fatalf("TS.INCRBY series %v", s)
		}
		// Without TIMESTAMP the server clock applies.
		ts := mustOK(t, c, "TS.INCRBY", "clock", 1).(int64)
		if ts < env.Clock.Now().UnixMilli()-5000 {
			t.Fatalf("clock timestamp %d", ts)
		}
		// NaN: refused as an addend and as the value to change.
		mustErr(t, c, errValue, "TS.INCRBY", "i", "nan")
		mustOK(t, c, "TS.ADD", "n", 1, "nan")
		mustErr(t, c, errIncrNaN, "TS.INCRBY", "n", 1, "TIMESTAMP", 2)
		mustOK(t, c, "SET", "str", "1")
		mustErr(t, c, errNotTSKey, "TS.INCRBY", "str", 1)
	})
}
