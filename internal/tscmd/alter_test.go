package tscmd

import (
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestAlter(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		mustOK(t, c, "TS.CREATE", "k", "RETENTION", 100, "LABELS", "a", "1", "b", "2")
		mustOK(t, c, "TS.ALTER", "k", "CHUNK_SIZE", 256, "DUPLICATE_POLICY", "last", "IGNORE", 4, 2)
		m := infoMap(t, c, "k")
		if m["retentionTime"] != int64(100) || m["chunkSize"] != int64(256) || m["duplicatePolicy"] != "last" || m["ignoreMaxTimeDiff"] != int64(4) {
			t.Fatalf("after TS.ALTER %v", m)
		}
		// LABELS replaces the set; LABELS with nothing clears it.
		mustOK(t, c, "TS.ALTER", "k", "LABELS", "c", "3")
		if keys := mustOK(t, c, "TS.QUERYINDEX", "a=1").([]any); len(keys) != 0 {
			t.Fatalf("old label still indexed: %v", keys)
		}
		if keys := mustOK(t, c, "TS.QUERYINDEX", "c=3").([]any); len(keys) != 1 {
			t.Fatalf("new label not indexed: %v", keys)
		}
		mustOK(t, c, "TS.ALTER", "k", "LABELS")
		if keys := mustOK(t, c, "TS.QUERYINDEX", "c=3").([]any); len(keys) != 0 {
			t.Fatalf("cleared label still indexed: %v", keys)
		}
		// Raising RETENTION keeps what the old bound expired hidden
		// (tsstore's floor, design 4.8): 1050 fell out when 1200 came in.
		mustOK(t, c, "TS.ADD", "k", 1000, 1)
		mustOK(t, c, "TS.ADD", "k", 1050, 2)
		mustOK(t, c, "TS.ADD", "k", 1200, 3)
		mustOK(t, c, "TS.ALTER", "k", "RETENTION", 0)
		mustOK(t, c, "TS.ADD", "k", 1300, 4)
		if s := samples(t, mustOK(t, c, "TS.RANGE", "k", "-", "+")); !eqSamples(s, [][2]float64{{1200, 3}, {1300, 4}}) {
			t.Fatalf("after raising RETENTION %v", s)
		}
		mustErr(t, c, errEncodingAlter, "TS.ALTER", "k", "ENCODING", "uncompressed")
		mustErr(t, c, errEncodingAlter, "TS.ALTER", "k", "compressed")
		mustErr(t, c, errNoKey, "TS.ALTER", "missing", "RETENTION", 1)
		mustErr(t, c, errLabelNUL, "TS.ALTER", "k", "LABELS", "n\x00", "v")
	})
}
