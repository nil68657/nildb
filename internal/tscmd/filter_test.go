package tscmd

import (
	"testing"

	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsstore"
)

func TestParseFilterErrors(t *testing.T) {
	for _, c := range []struct {
		exprs []string
		want  string
	}{
		{[]string{"a=1"}, ""},
		{[]string{"a=(1,2)", "b!=", "c="}, ""},
		{[]string{`a="x y"`}, ""},
		{[]string{"a!=1"}, errNoMatcher},
		{[]string{"a="}, errNoMatcher},
		{[]string{"=1"}, errFilter},
		{[]string{"a"}, errFilter},
		{[]string{"a=(1,)"}, errFilter},
		{[]string{`a="x`}, errFilter},
	} {
		var exprs [][]byte
		for _, e := range c.exprs {
			exprs = append(exprs, []byte(e))
		}
		_, err := parseFilter(exprs)
		if got := errText(err); got != c.want {
			t.Errorf("%v: %q, want %q", c.exprs, got, c.want)
		}
	}
}

func TestLabelSel(t *testing.T) {
	labels := []tsstore.Label{{Name: []byte("a"), Value: []byte("1")}, {Name: []byte("B"), Value: []byte("2")}}
	enc := func(n node, proto int) string { return string(resp.Encode(reply(n), proto)) }
	if got := enc(labelSel{}.node(labels), 2); got != "*0\r\n" {
		t.Errorf("no labels: %q", got)
	}
	if got := enc(labelSel{all: true}.node(labels), 3); got != "%2\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nB\r\n$1\r\n2\r\n" {
		t.Errorf("WITHLABELS: %q", got)
	}
	// SELECTED_LABELS keeps the order given, matches names byte-exact
	// (P8: "b" is not "B") and reports nil for a missing label.
	sel := labelSel{names: [][]byte{[]byte("b"), []byte("a")}}
	if got := enc(sel.node(labels), 2); got != "*2\r\n*2\r\n$1\r\nb\r\n$-1\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n" {
		t.Errorf("SELECTED_LABELS: %q", got)
	}
	if v, ok := labelValue(labels, []byte("B")); !ok || string(v) != "2" {
		t.Errorf("labelValue %q %v", v, ok)
	}
	if _, ok := labelValue(labels, []byte("b")); ok {
		t.Error("labelValue folded case")
	}
}
