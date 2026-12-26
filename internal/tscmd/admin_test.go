package tscmd

import (
	"context"
	"testing"

	"github.com/nil68657/nildb/internal/catalog"
	goredis "github.com/redis/go-redis/v9"
)

func TestAdmin(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		hour := int64(3600000)
		mustOK(t, c, "TS.CREATE", "k")
		mustOK(t, c, "TS.MADD", "k", 1, 1, "k", 2, 2, "k", hour+1, 3)
		fields := func(v any) map[string]int64 {
			t.Helper()
			out := map[string]int64{}
			switch x := v.(type) {
			case []any:
				for i := 0; i+1 < len(x); i += 2 {
					out[x[i].(string)] = x[i+1].(int64)
				}
			case map[any]any:
				for k, val := range x {
					out[k.(string)] = val.(int64)
				}
			}
			return out
		}
		st := fields(mustOK(t, c, "NIL.TSADMIN", "STATS", "0.__ts"))
		for _, f := range []string{"epoch", "entities", "windowsOpen", "sealableWindows", "headRows", "tailBytes", "parts",
			"headerBytes", "bodyBytes", "partitions", "watermark"} {
			if _, ok := st[f]; !ok {
				t.Fatalf("STATS lacks %s: %v", f, st)
			}
		}
		if st["entities"] != 1 || st["headRows"] != 3 || st["windowsOpen"] != 2 || st["watermark"] != hour+1 || st["parts"] != 0 {
			t.Fatalf("STATS before the seal %v", st)
		}
		seal := fields(mustOK(t, c, "NIL.TSADMIN", "SEAL", "0.__ts"))
		if seal["windows"] != 2 || seal["rows"] != 3 || seal["parts"] != 2 {
			t.Fatalf("SEAL %v", seal)
		}
		if _, ok := seal["ms"]; !ok {
			t.Fatalf("SEAL lacks ms: %v", seal)
		}
		st = fields(mustOK(t, c, "NIL.TSADMIN", "STATS", "0.__ts"))
		if st["headRows"] != 0 || st["parts"] != 2 || st["partitions"] != 1 || st["bodyBytes"] == 0 {
			t.Fatalf("STATS after the seal %v", st)
		}
		ret := fields(mustOK(t, c, "NIL.TSADMIN", "RETAIN", "*"))
		if _, ok := ret["partitions"]; !ok {
			t.Fatalf("RETAIN %v", ret)
		}
		mustOK(t, c, "DEL", "k")
		sw := fields(mustOK(t, c, "NIL.TSADMIN", "SWEEP", "*"))
		if sw["entities"] != 1 || sw["chunks"] != 2 {
			t.Fatalf("SWEEP after DEL %v", sw)
		}
		mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
		mustErr(t, c, "ERR nope is not a time-series collection", "NIL.TSADMIN", "SEAL", "nope")
		mustErr(t, c, "ERR * is not a time-series collection", "NIL.TSADMIN", "STATS", "*")
		mustErr(t, c, "ERR unknown subcommand 'FLUSH'. Try NIL.TSADMIN HELP.", "NIL.TSADMIN", "FLUSH", "*")
	})
	// A collection that is not a time series.
	if _, err := env.cat.Create("db.plain"); err != nil {
		t.Fatal(err)
	}
	c := env.Client(t, 2)
	mustErr(t, c, "ERR db.plain is not a time-series collection", "NIL.TSADMIN", "STATS", "db.plain")
	// A DOC.CREATE time-series collection is reachable by name too.
	if _, err := env.cat.CreateTimeSeries("db.metrics", catalog.TimeSeriesOptions{TimeField: "t"}); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Do(context.Background(), "NIL.TSADMIN", "STATS", "db.metrics").Result(); err != nil || len(v.([]any)) != 22 {
		t.Fatalf("STATS of a collection: %v %v", v, err)
	}
}
