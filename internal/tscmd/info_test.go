package tscmd

import (
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestInfo(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		mustOK(t, c, "TS.CREATE", "src", "RETENTION", 0, "LABELS", "a", "1")
		mustOK(t, c, "TS.CREATE", "dst")
		mustOK(t, c, "TS.CREATE", "dst2")
		mustOK(t, c, "TS.CREATERULE", "src", "dst", "AGGREGATION", "std.p", 60000, 5)
		mustOK(t, c, "TS.CREATERULE", "src", "dst2", "AGGREGATION", "countNaN", 1000)
		hour := int64(3600000)
		for _, ts := range []int64{10, 20, hour + 5, hour + 6} {
			mustOK(t, c, "TS.ADD", "src", ts, 1)
		}
		// RESP2 is a flat name and value array in the documented order.
		if proto == 2 {
			raw := mustOK(t, c, "TS.INFO", "src").([]any)
			names := []string{"totalSamples", "memoryUsage", "firstTimestamp", "lastTimestamp", "retentionTime", "chunkCount",
				"chunkSize", "chunkType", "duplicatePolicy", "labels", "sourceKey", "rules", "ignoreMaxTimeDiff", "ignoreMaxValDiff"}
			for i, n := range names {
				if raw[2*i] != n {
					t.Fatalf("field %d: %v, want %s", i, raw[2*i], n)
				}
			}
		}
		m := infoMap(t, c, "src")
		if m["totalSamples"] != int64(4) || m["firstTimestamp"] != int64(10) || m["lastTimestamp"] != int64(hour+6) ||
			m["chunkCount"] != int64(1) || m["sourceKey"] != nil {
			t.Fatalf("counts %v", m)
		}
		if mu := m["memoryUsage"].(int64); mu <= 0 {
			t.Fatalf("memoryUsage %d", mu)
		}
		rules := map[string][]any{}
		if proto == 2 {
			for _, r := range m["rules"].([]any) {
				a := r.([]any)
				rules[a[0].(string)] = a[1:]
			}
		} else {
			for k, r := range m["rules"].(map[any]any) {
				rules[k.(string)] = r.([]any)
			}
		}
		if r := rules["dst"]; len(r) != 3 || r[0] != int64(60000) || r[1] != "STD.P" || r[2] != int64(5) {
			t.Fatalf("rule to dst %v", r)
		}
		if r := rules["dst2"]; len(r) != 3 || r[1] != "COUNTNAN" {
			t.Fatalf("rule to dst2 %v", r)
		}
		if d := infoMap(t, c, "dst"); d["sourceKey"] != "src" {
			t.Fatalf("dst sourceKey %v", d["sourceKey"])
		}
		// After a seal the sealed parts count, and DEBUG lists them.
		mustOK(t, c, "NIL.TSADMIN", "SEAL", "*")
		m = infoMap(t, c, "src")
		if m["chunkCount"] != int64(2) || m["totalSamples"] != int64(4) {
			t.Fatalf("after the seal %v", m)
		}
		v := mustOK(t, c, "TS.INFO", "src", "DEBUG")
		var chunks []any
		if proto == 2 {
			raw := v.([]any)
			if raw[28] != "keySelfName" || raw[29] != "src" || raw[30] != "Chunks" {
				t.Fatalf("DEBUG fields %v", raw[28:])
			}
			chunks = raw[31].([]any)
		} else {
			mm := v.(map[any]any)
			if mm["keySelfName"] != "src" {
				t.Fatalf("keySelfName %v", mm["keySelfName"])
			}
			chunks = mm["Chunks"].([]any)
		}
		if len(chunks) != 2 {
			t.Fatalf("DEBUG chunks %v", chunks)
		}
		// A deleted destination drops out of the source's rules.
		mustOK(t, c, "DEL", "dst2")
		if r := infoMap(t, c, "src")["rules"]; (proto == 2 && len(r.([]any)) != 1) || (proto == 3 && len(r.(map[any]any)) != 1) {
			t.Fatalf("rules after DEL dst2: %v", r)
		}
		mustErr(t, c, errNoKey, "TS.INFO", "missing")
		mustErr(t, c, "ERR syntax error", "TS.INFO", "src", "VERBOSE")
	})
}
