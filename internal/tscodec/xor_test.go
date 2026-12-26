package tscodec

import (
	"errors"
	"math"
	"math/rand/v2"
	"testing"
)

// floatCases returns double sequences: random bit patterns (NaN payloads,
// infinities, subnormals, -0), the TSBS walk as doubles, a 0.01-rounded
// walk, and constants.
func floatCases(r *rand.Rand) map[string][]float64 {
	walks, _ := m7Data()
	random := make([]float64, 2000)
	for i := range random {
		random[i] = math.Float64frombits(r.Uint64())
	}
	walk := make([]float64, len(walks[0]))
	rounded := make([]float64, len(walks[0]))
	v := 50.0
	for i, x := range walks[0] {
		walk[i] = float64(x)
		v = min(100, max(0, v+r.NormFloat64()))
		rounded[i] = math.Round(v*100) / 100
	}
	return map[string][]float64{
		"empty":    nil,
		"one":      {math.Pi},
		"specials": {math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1), 0, 5e-324, -math.MaxFloat64, math.Float64frombits(0x7ff8dead00000001)},
		"random":   random,
		"walk":     walk,
		"rounded":  rounded,
		"constant": {2.5, 2.5, 2.5, 2.5},
	}
}

func sameBits(a, b []float64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if math.Float64bits(a[i]) != math.Float64bits(b[i]) {
			return false
		}
	}
	return true
}

func TestFloatsRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(17, 18))
	for name, v := range floatCases(r) {
		enc := AppendFloats([]byte{0xee}, v)
		if enc[0] != 0xee {
			t.Fatalf("%s: AppendFloats overwrote dst", name)
		}
		got, err := DecodeFloats([]float64{42}, enc[1:], len(v))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got[0] != 42 || !sameBits(got[1:], v) {
			t.Fatalf("%s: round trip differs", name)
		}
		var e floatEnc
		for _, x := range v {
			e.add(x)
		}
		if string(e.appendTo(nil)) != string(enc[1:]) || e.size() != len(enc)-1 {
			t.Fatalf("%s: floatEnc and AppendFloats disagree", name)
		}
	}
}

func TestFloatsCorrupt(t *testing.T) {
	r := rand.New(rand.NewPCG(19, 20))
	for name, v := range floatCases(r) {
		if len(v) == 0 {
			continue
		}
		enc := AppendFloats(nil, v)
		for n := range len(enc) {
			if _, err := DecodeFloats(nil, enc[:n], len(v)); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s: %d of %d bytes: %v", name, n, len(enc), err)
			}
		}
		if _, err := DecodeFloats(nil, append(enc, 0), len(v)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: trailing byte: %v", name, err)
		}
	}
	// '10' (reuse) before any leading and trailing counts were set.
	if _, err := DecodeFloats(nil, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0b1000_0000}, 2); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reuse without a window: %v", err)
	}
	// '11', 31 leading zeros, 40 significant bits: 71 > 64.
	if _, err := DecodeFloats(nil, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0b1111_1111, 0b1010_0000, 0, 0, 0, 0, 0, 0}, 2); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("window past 64 bits: %v", err)
	}
}
