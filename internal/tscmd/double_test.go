package tscmd

import (
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

func TestFormatDouble(t *testing.T) {
	for _, c := range []struct {
		v    float64
		want string
	}{
		{0, "0"},
		{math.Copysign(0, -1), "-0"},
		{58, "58"},
		{-3, "-3"},
		{100, "100"},
		{1e16, "10000000000000000"},
		{1e17, "1E17"},
		{1e21, "1E21"},
		{38.24311829, "38.24311829"},
		{-0.2, "-2E-1"},
		{0.5, "5E-1"},
		{1.5, "1.5"},
		{123.456, "123.456"},
		{1e-7, "1E-7"},
		{1.7976931348623157e308, "1.7976931348623157E308"},
		{5e-324, "5E-324"},
		{math.NaN(), "NaN"},
		{math.Inf(1), "Infinity"},
		{math.Inf(-1), "-Infinity"},
	} {
		if got := FormatDouble(c.v); got != c.want {
			t.Errorf("FormatDouble(%v) = %q, want %q", c.v, got, c.want)
		}
	}
}

// Every text parses back to the value it came from, as go-redis and the
// TSBS runner parse it.
func TestFormatDoubleRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for range 100000 {
		var v float64
		switch rng.IntN(4) {
		case 0:
			v = math.Float64frombits(rng.Uint64())
		case 1:
			v = float64(rng.Int64N(1<<53)) - 1<<52
		case 2:
			v = math.Round(rng.Float64()*1e6) / 100
		default:
			v = rng.NormFloat64() * math.Pow(10, float64(rng.IntN(40)-20))
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		s := FormatDouble(v)
		got, err := strconv.ParseFloat(s, 64)
		if err != nil || got != v {
			t.Fatalf("FormatDouble(%v) = %q parses to %v, %v", v, s, got, err)
		}
	}
}
