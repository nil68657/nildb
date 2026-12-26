package tscmd

import (
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestGet(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		// A database without any TS.* key: a missing key, or another type.
		mustErr(t, c, errNoKey, "TS.GET", "k")
		mustOK(t, c, "SET", "s", "v")
		mustErr(t, c, errNotTSKey, "TS.GET", "s")
		mustOK(t, c, "TS.CREATE", "k")
		if g := mustOK(t, c, "TS.GET", "k").([]any); len(g) != 0 {
			t.Fatalf("empty series %v", g)
		}
		mustOK(t, c, "TS.ADD", "k", 30, 3)
		mustOK(t, c, "TS.ADD", "k", 10, 1)
		if g := mustOK(t, c, "TS.GET", "k").([]any); g[0] != int64(30) || num(t, g[1]) != 3 {
			t.Fatalf("TS.GET %v", g)
		}
		// After a seal the newest sample comes from the sealed state.
		mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
		if g := mustOK(t, c, "TS.GET", "k", "LATEST").([]any); g[0] != int64(30) {
			t.Fatalf("TS.GET LATEST without a rule %v", g)
		}
		mustErr(t, c, "ERR syntax error", "TS.GET", "k", "NEWEST")
		mustErr(t, c, errNotTSKey, "TS.GET", "s")
	})
}
