package tscmd

import (
	"slices"
	"testing"

	goredis "github.com/redis/go-redis/v9"
)

func TestQueryLabels(t *testing.T) {
	env := spawn(t, nil)
	both(t, env, func(t *testing.T, c *goredis.Client, proto int) {
		if v := keyList(t, mustOK(t, c, "TS.QUERYLABELS", "LABELS")); len(v) != 0 {
			t.Fatalf("no TS.* keys: %v", v)
		}
		mustOK(t, c, "TS.CREATE", "k1", "LABELS", "room", "kitchen", "type", "temp")
		mustOK(t, c, "TS.CREATE", "k2", "LABELS", "room", "study", "type", "humidity", "floor", "1")
		mustOK(t, c, "TS.CREATE", "k3", "LABELS", "room", "study", "type", "temp")
		for _, cs := range []struct {
			args []any
			want []string
		}{
			{[]any{"LABELS"}, []string{"floor", "room", "type"}},
			{[]any{"labels", "FILTER", "type=temp"}, []string{"room", "type"}},
			{[]any{"VALUES", "room"}, []string{"kitchen", "study"}},
			{[]any{"values", "type", "FILTER", "room=study"}, []string{"humidity", "temp"}},
			{[]any{"VALUES", "missing"}, nil},
		} {
			got := keyList(t, mustOK(t, c, append([]any{"TS.QUERYLABELS"}, cs.args...)...))
			if !slices.Equal(got, cs.want) {
				t.Fatalf("%v: %v, want %v", cs.args, got, cs.want)
			}
		}
		mustErr(t, c, errSubtype, "TS.QUERYLABELS", "KEYS")
		mustErr(t, c, "ERR wrong number of arguments for 'ts.querylabels' command", "TS.QUERYLABELS", "VALUES")
		mustErr(t, c, "ERR syntax error", "TS.QUERYLABELS", "LABELS", "room=study")
		mustErr(t, c, errMissingFilter, "TS.QUERYLABELS", "LABELS", "FILTER")
		mustErr(t, c, errNoMatcher, "TS.QUERYLABELS", "LABELS", "FILTER", "room!=x")
	})
}
