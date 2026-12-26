package tsagg

import (
	"math"
	"testing"
)

func TestEmptyValue(t *testing.T) {
	for _, k := range allKinds {
		got := EmptyValue(k, 7.5, true)
		none := EmptyValue(k, 7.5, false)
		switch k {
		case Sum, Count:
			if got != 0 || none != 0 {
				t.Errorf("%v: %v, %v; want 0", k, got, none)
			}
		case Last:
			if got != 7.5 {
				t.Errorf("last with a previous sample = %v, want 7.5", got)
			}
			if !math.IsNaN(none) {
				t.Errorf("last without one = %v, want NaN", none)
			}
		default:
			if !math.IsNaN(got) || !math.IsNaN(none) {
				t.Errorf("%v: %v, %v; want NaN", k, got, none)
			}
		}
	}
	if v := EmptyValue(0, 1, true); !math.IsNaN(v) {
		t.Errorf("EmptyValue(0) = %v, want NaN", v)
	}
	// A previous last of NaN passes through: the caller chose it.
	if v := EmptyValue(Last, math.NaN(), true); !math.IsNaN(v) {
		t.Errorf("EmptyValue(last, NaN) = %v", v)
	}
}
