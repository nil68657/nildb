package tscodec

import (
	"math"
	"testing"
)

func TestIntegral(t *testing.T) {
	cases := []struct {
		v    float64
		want bool
	}{
		{0, true},
		{math.Copysign(0, -1), false},
		{1, true},
		{-7, true},
		{1.5, false},
		{-(1 << 63), true},
		{1 << 63, false},
		{9007199254740993, true}, // rounds to 2^53+2, which is integral
		{1e300, false},
		{math.NaN(), false},
		{math.Inf(1), false},
		{math.Inf(-1), false},
		{5e-324, false},
	}
	for _, c := range cases {
		if got := Integral([]float64{c.v}); got != c.want {
			t.Errorf("Integral(%v) = %v", c.v, got)
		}
	}
	if !Integral(nil) || Integral([]float64{1, 2, 2.5}) || !Integral([]float64{1, -2, 1e15}) {
		t.Error("Integral over a slice")
	}
}

func TestFloatIntRoundTrip(t *testing.T) {
	vals := []float64{-(1 << 63), 0, 3, 3, -1e15, 1 << 62, 2}
	if !Integral(vals) {
		t.Fatal("test values are not integral")
	}
	var rows []testRow
	for i, v := range vals {
		rows = append(rows, testRow{int64(i), []FieldValue{fv(1, rvDouble(v))}})
	}
	h, body := buildPart(t, rows)
	if h.Cols[0].Enc != EncFloatInt {
		t.Fatalf("encoding %v, want EncFloatInt", h.Cols[0].Enc)
	}
	var b Block
	if err := Decode(&h, body, nil, &b); err != nil {
		t.Fatal(err)
	}
	if !sameBits(b.Cols[0].Floats, vals) {
		t.Fatalf("decoded %v, want %v", b.Cols[0].Floats, vals)
	}
}
