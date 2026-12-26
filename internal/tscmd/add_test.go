package tscmd

import (
	"math"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestAdd(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		// A missing key is created with the options given; on an existing
		// key they are ignored.
		mustOK(t, c, "TS.ADD", "k", 10, 1, "RETENTION", 1000, "LABELS", "a", "1")
		mustOK(t, c, "TS.ADD", "k", 20, 2, "RETENTION", 5, "LABELS", "a", "2")
		m := infoMap(t, c, "k")
		if m["retentionTime"] != int64(1000) || m["totalSamples"] != int64(2) {
			t.Fatalf("TS.INFO %v", m)
		}
		// "*" is the server clock.
		now := env.Clock.Now().UnixMilli()
		ts := mustOK(t, c, "TS.ADD", "now", "*", 1).(int64)
		if ts < now || ts > now+5000 {
			t.Fatalf("* gave %d, clock %d", ts, now)
		}
		// Duplicate policies, key policy and ON_DUPLICATE.
		for _, cs := range []struct {
			policy string
			want   float64
		}{{"first", 5}, {"last", 9}, {"min", 5}, {"max", 9}, {"sum", 14}} {
			key := "dup-" + cs.policy
			mustOK(t, c, "TS.CREATE", key, "DUPLICATE_POLICY", cs.policy)
			mustOK(t, c, "TS.ADD", key, 1, 5)
			if v := mustOK(t, c, "TS.ADD", key, 1, 9); v != int64(1) {
				t.Fatalf("%s: reply %v", key, v)
			}
			if g := mustOK(t, c, "TS.GET", key).([]any); num(t, g[1]) != cs.want {
				t.Fatalf("%s: %v, want %v", key, g, cs.want)
			}
			// ON_DUPLICATE overrides the key's policy for one sample.
			mustOK(t, c, "TS.ADD", key, 1, 100, "ON_DUPLICATE", "last")
			if g := mustOK(t, c, "TS.GET", key).([]any); num(t, g[1]) != 100 {
				t.Fatalf("%s ON_DUPLICATE last: %v", key, g)
			}
		}
		// A late sample below the newest one, in and out of retention.
		mustOK(t, c, "TS.CREATE", "late", "RETENTION", 100)
		mustOK(t, c, "TS.ADD", "late", 1000, 1)
		mustOK(t, c, "TS.ADD", "late", 950, 2)
		mustErr(t, c, errRetention, "TS.ADD", "late", 850, 3)
		mustErr(t, c, errDupBlock, "TS.ADD", "late", 950, 3)
		if s := samples(t, mustOK(t, c, "TS.RANGE", "late", "-", "+")); !eqSamples(s, [][2]float64{{950, 2}, {1000, 1}}) {
			t.Fatalf("late %v", s)
		}
		// IGNORE drops a near duplicate under LAST and replies the newest
		// timestamp.
		mustOK(t, c, "TS.CREATE", "ig", "DUPLICATE_POLICY", "LAST", "IGNORE", 10, 1)
		mustOK(t, c, "TS.ADD", "ig", 100, 5)
		if v := mustOK(t, c, "TS.ADD", "ig", 105, 5.5); v != int64(100) {
			t.Fatalf("ignored sample replied %v", v)
		}
		if v := mustOK(t, c, "TS.ADD", "ig", 111, 5.5); v != int64(111) {
			t.Fatalf("sample past IGNORE's time window replied %v", v)
		}
		// NaN is a value (Redis 8.6); IGNORE never treats it as close.
		mustOK(t, c, "TS.ADD", "ig", 112, "nan")
		if g := mustOK(t, c, "TS.GET", "ig").([]any); g[0] != int64(112) || !math.IsNaN(num(t, g[1])) {
			t.Fatalf("NaN sample %v", g)
		}
		mustErr(t, c, errValue, "TS.ADD", "k", 30, "inf")
		mustErr(t, c, errTimestamp, "TS.ADD", "k", "4611686018427387905", 1)
		mustErr(t, c, errTimestamp, "TS.ADD", "k", -1, 1)
		mustOK(t, c, "TS.ADD", "top", "4611686018427387904", 1)
		mustOK(t, c, "HSET", "h", "f", "v")
		mustErr(t, c, errNotTSKey, "TS.ADD", "h", 1, 1)
	})
}
