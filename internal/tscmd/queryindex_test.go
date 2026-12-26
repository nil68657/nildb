package tscmd

import (
	"slices"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

// keyList reads an array (RESP2) or set (RESP3) of keys, sorted.
func keyList(t *testing.T, v any) []string {
	t.Helper()
	var out []string
	switch x := v.(type) {
	case []any:
		for _, k := range x {
			out = append(out, k.(string))
		}
	case map[any]struct{}:
		for k := range x {
			out = append(out, k.(string))
		}
	default:
		t.Fatalf("key list %#v", v)
	}
	slices.Sort(out)
	return out
}

func TestQueryIndex(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		if v := keyList(t, mustOK(t, c, "TS.QUERYINDEX", "a=1")); len(v) != 0 {
			t.Fatalf("no TS.* keys: %v", v)
		}
		mustOK(t, c, "TS.CREATE", "k1", "LABELS", "a", "1", "b", "x")
		mustOK(t, c, "TS.CREATE", "k2", "LABELS", "a", "2", "b", "y")
		mustOK(t, c, "TS.CREATE", "k3", "LABELS", "a", "3")
		mustOK(t, c, "TS.CREATE", "k4", "LABELS", "A", "1")
		for _, cs := range []struct {
			filter []any
			want   []string
		}{
			{[]any{"a=1"}, []string{"k1"}},
			{[]any{"a=(1,2)"}, []string{"k1", "k2"}},
			{[]any{"a=(1,2,3)", "b!=x"}, []string{"k2", "k3"}},
			{[]any{"a=(1,2,3)", "b="}, []string{"k3"}},
			{[]any{"a=(1,2,3)", "b!="}, []string{"k1", "k2"}},
			{[]any{"a=(1,2,3)", "a!=(1,3)"}, []string{"k2"}},
			{[]any{"A=1"}, []string{"k4"}},
			{[]any{`b="x"`}, []string{"k1"}},
		} {
			got := keyList(t, mustOK(t, c, append([]any{"TS.QUERYINDEX"}, cs.filter...)...))
			if !slices.Equal(got, cs.want) {
				t.Fatalf("%v: %v, want %v", cs.filter, got, cs.want)
			}
		}
		// A deleted or expired key leaves the index.
		mustOK(t, c, "DEL", "k1")
		if got := keyList(t, mustOK(t, c, "TS.QUERYINDEX", "a=(1,2)")); !slices.Equal(got, []string{"k2"}) {
			t.Fatalf("after DEL %v", got)
		}
		mustErr(t, c, errNoMatcher, "TS.QUERYINDEX", "a!=1")
		mustErr(t, c, errFilter, "TS.QUERYINDEX", "a")
	})
}
