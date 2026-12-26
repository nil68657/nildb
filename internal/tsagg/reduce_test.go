package tsagg

import (
	"math"
	"testing"
)

func TestParseReducer(t *testing.T) {
	cases := map[string]Kind{
		"avg": Avg, "sum": Sum, "min": Min, "max": Max, "range": Range, "count": Count,
		"countNaN": CountNaN, "countAll": CountAll, "std.p": StdP, "std.s": StdS,
		"var.p": VarP, "var.s": VarS, "MAX": Max, "Std.S": StdS, "COUNTALL": CountAll,
	}
	for s, want := range cases {
		if got, ok := ParseReducer(s); !ok || got != want {
			t.Errorf("ParseReducer(%q) = %v, %v; want %v", s, got, ok, want)
		}
	}
	for _, s := range []string{"first", "FIRST", "last", "twa", "", "median"} {
		if k, ok := ParseReducer(s); ok {
			t.Errorf("ParseReducer(%q) = %v, want false", s, k)
		}
	}
}

func TestReducerOverSeries(t *testing.T) {
	// The redis.io TS.MRANGE example: per timestamp, max over stock:A
	// (100, 110, 120) and stock:B (120, 110, 100) gives 120, 110, 120.
	a := []float64{100, 110, 120}
	b := []float64{120, 110, 100}
	want := []float64{120, 110, 120}
	k, _ := ParseReducer("max")
	for i := range a {
		var s State
		s.Add(1000+int64(i)*10, a[i])
		s.Add(1000+int64(i)*10, b[i])
		if got, _ := s.Result(k); got != want[i] {
			t.Errorf("ts %d: max = %v, want %v", 1000+i*10, got, want[i])
		}
	}

	// "sum: Sum of all non-NaN values; NaN if no such values" (TS.MRANGE
	// reducer table); count reports 0 for the same group.
	var s State
	s.Add(1, math.NaN())
	s.Add(1, math.NaN())
	if v, ok := s.Result(Sum); !ok || !math.IsNaN(v) {
		t.Errorf("sum of NaN inputs = %v, %v; want NaN", v, ok)
	}
	if v, _ := s.Result(Count); v != 0 {
		t.Errorf("count of NaN inputs = %v, want 0", v)
	}
	s.Add(1, 4)
	if v, _ := s.Result(Avg); v != 4 {
		t.Errorf("avg skipping NaN = %v, want 4", v)
	}
}
