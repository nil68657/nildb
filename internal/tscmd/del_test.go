package tscmd

import (
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestDel(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		mustOK(t, c, "TS.CREATE", "k")
		for i := range 10 {
			mustOK(t, c, "TS.ADD", "k", i*1000, i)
		}
		if n := mustOK(t, c, "TS.DEL", "k", 2000, 4500); n != int64(3) {
			t.Fatalf("TS.DEL %v", n)
		}
		if n := mustOK(t, c, "TS.DEL", "k", 2000, 4500); n != int64(0) {
			t.Fatalf("second TS.DEL %v", n)
		}
		// Samples across a window boundary, then a seal: markers still
		// apply, and TS.GET follows the newest sample left.
		mustOK(t, c, "TS.ADD", "k", 3600000+5, 50)
		mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
		if n := mustOK(t, c, "TS.DEL", "k", 8000, "+"); n != int64(3) {
			t.Fatalf("TS.DEL to + %v", n)
		}
		if g := mustOK(t, c, "TS.GET", "k").([]any); g[0] != int64(7000) {
			t.Fatalf("TS.GET after deleting the newest samples %v", g)
		}
		mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
		want := [][2]float64{{0, 0}, {1000, 1}, {5000, 5}, {6000, 6}, {7000, 7}}
		if s := samples(t, mustOK(t, c, "TS.RANGE", "k", "-", "+")); !eqSamples(s, want) {
			t.Fatalf("after TS.DEL and seals %v", s)
		}
		if n := mustOK(t, c, "TS.DEL", "k", "-", "+"); n != int64(5) {
			t.Fatalf("TS.DEL - + %v", n)
		}
		if g := mustOK(t, c, "TS.GET", "k").([]any); len(g) != 0 {
			t.Fatalf("TS.GET of an emptied series %v", g)
		}
		mustErr(t, c, errNoKey, "TS.DEL", "missing", 0, 1)
		mustErr(t, c, errTimestamp, "TS.DEL", "k", "x", 1)
	})
}
