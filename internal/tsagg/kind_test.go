package tsagg

import "testing"

func TestKindValuesPinned(t *testing.T) {
	// Rule records store a Kind byte (design section 3.8): renumbering
	// would change the aggregator of every stored rule.
	want := []Kind{Avg, Sum, Min, Max, Range, Count, First, Last, StdP, StdS, VarP, VarS, CountNaN, CountAll}
	for i, k := range want {
		if int(k) != i+1 {
			t.Errorf("%v = %d, want %d", k, k, i+1)
		}
	}
}

func TestParseKind(t *testing.T) {
	cases := map[string]Kind{
		"avg": Avg, "AVG": Avg, "Avg": Avg,
		"sum": Sum, "min": Min, "max": Max, "range": Range, "count": Count,
		"first": First, "last": Last, "LAST": Last,
		"std.p": StdP, "STD.P": StdP, "std.s": StdS, "var.p": VarP, "Var.S": VarS,
		"countNaN": CountNaN, "countnan": CountNaN, "COUNTNAN": CountNaN,
		"countAll": CountAll, "COUNTALL": CountAll,
	}
	for s, want := range cases {
		if got, ok := ParseKind(s); !ok || got != want {
			t.Errorf("ParseKind(%q) = %v, %v; want %v", s, got, ok, want)
		}
	}
	for _, s := range []string{"twa", "TWA", "", "avg,max", " avg", "std", "stdp", "std_p", "median", "count_nan"} {
		if k, ok := ParseKind(s); ok {
			t.Errorf("ParseKind(%q) = %v, want false", s, k)
		}
	}
}

func TestKindString(t *testing.T) {
	want := map[Kind]string{
		Avg: "avg", Sum: "sum", Min: "min", Max: "max", Range: "range", Count: "count",
		First: "first", Last: "last", StdP: "std.p", StdS: "std.s", VarP: "var.p", VarS: "var.s",
		CountNaN: "countnan", CountAll: "countall",
		0: "Kind(0)", 15: "Kind(15)",
	}
	for k, s := range want {
		if got := k.String(); got != s {
			t.Errorf("Kind(%d).String() = %q, want %q", uint8(k), got, s)
		}
		if k.valid() {
			if back, ok := ParseKind(k.String()); !ok || back != k {
				t.Errorf("ParseKind(%q) = %v, %v", k.String(), back, ok)
			}
		}
	}
}
