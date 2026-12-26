package tscmd

import (
	"testing"

	"github.com/nil68657/nildb/internal/resp"
)

func TestReplyNodes(t *testing.T) {
	r := &rows{width: 2}
	r.add(1, 1.5, 2)
	r.add(2, 3, 4)
	for _, c := range []struct {
		name   string
		n      node
		r2, r3 string
	}{
		{"value", valueNode(1.5), "+1.5\r\n", ",1.5\r\n"},
		{"value NaN", valueNode(nanValue()), "+NaN\r\n", ",nan\r\n"},
		{"pairs", pairsNode{strNode("a"), strNode("1"), strNode("b"), nullNode{}},
			"*2\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$1\r\nb\r\n$-1\r\n",
			"%2\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n_\r\n"},
		{"empty pairs", pairsNode{}, "*0\r\n", "%0\r\n"},
		{"map", mapNode{strNode("k"), intNode(1)}, "*2\r\n$1\r\nk\r\n:1\r\n", "%1\r\n$1\r\nk\r\n:1\r\n"},
		{"set", setNode{bulkNode("x")}, "*1\r\n$1\r\nx\r\n", "~1\r\n$1\r\nx\r\n"},
		{"proto", protoNode{r2: intNode(2), r3: intNode(3)}, ":2\r\n", ":3\r\n"},
		{"rows", r, "*2\r\n*3\r\n:1\r\n+1.5\r\n+2\r\n*3\r\n:2\r\n+3\r\n+4\r\n", "*2\r\n*3\r\n:1\r\n,1.5\r\n,2\r\n*3\r\n:2\r\n,3\r\n,4\r\n"},
		{"sample", sampleNode{ts: 5, v: 6, has: true}, "*2\r\n:5\r\n+6\r\n", "*2\r\n:5\r\n,6\r\n"},
		{"no sample", sampleNode{}, "*0\r\n", "*0\r\n"},
		{"status", statusNode("OK"), "+OK\r\n", "+OK\r\n"},
	} {
		if got := string(resp.Encode(reply(c.n), 2)); got != c.r2 {
			t.Errorf("%s RESP2: %q, want %q", c.name, got, c.r2)
		}
		if got := string(resp.Encode(reply(c.n), 3)); got != c.r3 {
			t.Errorf("%s RESP3: %q, want %q", c.name, got, c.r3)
		}
	}
	r.reverse()
	if r.ts[0] != 2 || r.v[0] != 3 || r.v[1] != 4 || r.v[2] != 1.5 {
		t.Fatalf("reverse %+v", r)
	}
	r.truncate(1)
	if r.len() != 1 || len(r.v) != 2 {
		t.Fatalf("truncate %+v", r)
	}
}

func nanValue() float64 {
	z := 0.0
	return z / z
}
