package tscmd

import (
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

// infoMap reads TS.INFO into a map under either protocol.
func infoMap(t *testing.T, c *goredis.Client, key string) map[string]any {
	t.Helper()
	v := mustOK(t, c, "TS.INFO", key)
	switch x := v.(type) {
	case map[any]any:
		m := make(map[string]any, len(x))
		for k, val := range x {
			m[k.(string)] = val
		}
		return m
	case []any:
		m := make(map[string]any, len(x)/2)
		for i := 0; i+1 < len(x); i += 2 {
			m[x[i].(string)] = x[i+1]
		}
		return m
	}
	t.Fatalf("TS.INFO %#v", v)
	return nil
}

func TestCreate(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		if v := mustOK(t, c, "TS.CREATE", "a", "RETENTION", 60000, "CHUNK_SIZE", 128, "DUPLICATE_POLICY", "max",
			"ENCODING", "UNCOMPRESSED", "IGNORE", 3, 0.5, "LABELS", "x", "1", "y", "2"); v != "OK" {
			t.Fatalf("TS.CREATE %v", v)
		}
		m := infoMap(t, c, "a")
		for f, want := range map[string]any{"retentionTime": int64(60000), "chunkSize": int64(128), "duplicatePolicy": "max",
			"chunkType": "uncompressed", "ignoreMaxTimeDiff": int64(3), "totalSamples": int64(0), "chunkCount": int64(0)} {
			if m[f] != want {
				t.Errorf("%s = %#v, want %#v", f, m[f], want)
			}
		}
		if num(t, m["ignoreMaxValDiff"]) != 0.5 {
			t.Errorf("ignoreMaxValDiff %v", m["ignoreMaxValDiff"])
		}
		// Defaults come from the ts-* knobs.
		mustOK(t, c, "CONFIG", "SET", "nildb.ts-duplicate-policy", "sum")
		mustOK(t, c, "CONFIG", "SET", "nildb.ts-retention-policy", "500")
		mustOK(t, c, "CONFIG", "SET", "nildb.ts-chunk-size-bytes", "1024")
		mustOK(t, c, "CONFIG", "SET", "nildb.ts-encoding", "uncompressed")
		mustOK(t, c, "TS.CREATE", "d")
		m = infoMap(t, c, "d")
		if m["duplicatePolicy"] != "sum" || m["retentionTime"] != int64(500) || m["chunkSize"] != int64(1024) || m["chunkType"] != "uncompressed" {
			t.Errorf("knob defaults %v", m)
		}
		for k, v := range map[string]string{"ts-duplicate-policy": "block", "ts-retention-policy": "0", "ts-chunk-size-bytes": "4096", "ts-encoding": "compressed"} {
			mustOK(t, c, "CONFIG", "SET", "nildb."+k, v)
		}
		// The bare compressed and uncompressed tokens.
		mustOK(t, c, "TS.CREATE", "b", "uncompressed", "LABELS", "x", "1")
		if m := infoMap(t, c, "b"); m["chunkType"] != "uncompressed" {
			t.Errorf("bare uncompressed: %v", m["chunkType"])
		}
		mustOK(t, c, "TS.CREATE", "b2", "COMPRESSED")
		mustErr(t, c, errKeyExists, "TS.CREATE", "a")
		mustOK(t, c, "SET", "s", "v")
		mustErr(t, c, errNotTSKey, "TS.CREATE", "s")
		mustErr(t, c, "ERR wrong number of arguments for 'ts.create' command", "TS.CREATE")
		// An expired TS.* key is replaced.
		mustOK(t, c, "TS.CREATE", "e")
		mustOK(t, c, "PEXPIRE", "e", 1)
		env.Clock.Advance(10e6)
		mustOK(t, c, "TS.CREATE", "e")
	})
}
