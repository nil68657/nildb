package tscmd

import (
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestMget(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		// No TS.* key in the database: an empty reply.
		if v := mustOK(t, c, "TS.MGET", "FILTER", "a=1"); !isEmpty(v) {
			t.Fatalf("TS.MGET without keys %#v", v)
		}
		mustOK(t, c, "TS.CREATE", "x", "LABELS", "a", "1", "Host", "h1")
		mustOK(t, c, "TS.CREATE", "y", "LABELS", "a", "1")
		mustOK(t, c, "TS.ADD", "x", 5, 50)
		// SELECTED_LABELS matches names byte-exact (P8): "host" is not
		// "Host", and a missing label reports nil.
		v := mustOK(t, c, "TS.MGET", "SELECTED_LABELS", "host", "Host", "FILTER", "a=1")
		entries := mgetEntries(t, v, proto)
		if len(entries) != 2 {
			t.Fatalf("entries %v", entries)
		}
		x := entries["x"]
		if lv := labelsOf2(t, x.labels, proto); lv["host"] != nil || lv["Host"] != "h1" || len(lv) != 2 {
			t.Fatalf("x labels %v", lv)
		}
		if len(x.sample) != 2 || x.sample[0] != int64(5) || num(t, x.sample[1]) != 50 {
			t.Fatalf("x sample %v", x.sample)
		}
		if y := entries["y"]; len(y.sample) != 0 {
			t.Fatalf("y has no sample but reports %v", y.sample)
		}
		// Host!= keeps the series that have the label, Host= the others.
		entries = mgetEntries(t, mustOK(t, c, "TS.MGET", "WITHLABELS", "FILTER", "a=1", "Host!="), proto)
		if lv := labelsOf2(t, entries["x"].labels, proto); len(entries) != 1 || lv["a"] != "1" || lv["Host"] != "h1" {
			t.Fatalf("Host!= gave %v", entries)
		}
		entries = mgetEntries(t, mustOK(t, c, "TS.MGET", "FILTER", "a=1", "Host="), proto)
		if _, ok := entries["y"]; len(entries) != 1 || !ok || labelsOf2(t, entries["y"].labels, proto) != nil {
			t.Fatalf("Host= gave %v", entries)
		}
		mustErr(t, c, errMissingFilter, "TS.MGET", "LATEST", "WITHLABELS")
		mustErr(t, c, errNoMatcher, "TS.MGET", "FILTER", "a!=1")
		mustErr(t, c, errFilter, "TS.MGET", "FILTER", "a=\"x")
		mustErr(t, c, "ERR syntax error", "TS.MGET", "BOGUS", "FILTER", "a=1")
	})
}

type mgetEntry struct {
	labels any
	sample []any
}

// mgetEntries reads a TS.MGET reply under either protocol.
func mgetEntries(t *testing.T, v any, proto int) map[string]mgetEntry {
	t.Helper()
	out := map[string]mgetEntry{}
	if proto == 2 {
		for _, e := range v.([]any) {
			a := e.([]any)
			out[a[0].(string)] = mgetEntry{labels: a[1], sample: a[2].([]any)}
		}
		return out
	}
	for k, e := range v.(map[any]any) {
		a := e.([]any)
		out[k.(string)] = mgetEntry{labels: a[0], sample: a[1].([]any)}
	}
	return out
}

// labelsOf2 turns a labels reply into a map; nil values stay nil.
func labelsOf2(t *testing.T, v any, proto int) map[string]any {
	t.Helper()
	out := map[string]any{}
	if proto == 2 {
		for _, p := range v.([]any) {
			pair := p.([]any)
			out[pair[0].(string)] = pair[1]
		}
	} else {
		for k, val := range v.(map[any]any) {
			out[k.(string)] = val
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isEmpty(v any) bool {
	switch x := v.(type) {
	case []any:
		return len(x) == 0
	case map[any]any:
		return len(x) == 0
	}
	return false
}
