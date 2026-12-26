package tscodec

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestZigZag(t *testing.T) {
	for _, c := range []struct {
		v int64
		u uint64
	}{{0, 0}, {-1, 1}, {1, 2}, {-2, 3}, {2, 4}, {math.MaxInt64, math.MaxUint64 - 1}, {math.MinInt64, math.MaxUint64}} {
		if got := ZigZag(c.v); got != c.u {
			t.Errorf("ZigZag(%d) = %d, want %d", c.v, got, c.u)
		}
		if got := UnZigZag(c.u); got != c.v {
			t.Errorf("UnZigZag(%d) = %d, want %d", c.u, got, c.v)
		}
	}
}

func TestSimple8bRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	for range 500 {
		width := r.IntN(61)
		vals := make([]uint64, r.IntN(1000))
		for i := range vals {
			if width > 0 && r.IntN(4) > 0 {
				vals[i] = r.Uint64() >> (64 - width)
			}
		}
		words, err := Simple8bPack(nil, vals)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Simple8bUnpack(nil, words)
		if err != nil || !slices.Equal(got, vals) {
			t.Fatalf("width %d: round trip differs (%v)", width, err)
		}
		n := 0
		for _, w := range words {
			n += s8bCount(w)
		}
		if n != len(vals) {
			t.Fatalf("words hold %d values, packed %d", n, len(vals))
		}
	}
}

func TestSimple8bRunsOfZeros(t *testing.T) {
	cases := []struct {
		n     int
		words []uint64
	}{
		{240, []uint64{0}},
		{480, []uint64{0, 0}},
		{120, []uint64{1 << 60}},
		{360, []uint64{0, 1 << 60}},
		// 119 zeros: no run selector, so 60, 30, 20, 8 and 1 of them.
		{119, []uint64{2 << 60, 3 << 60, 4 << 60, 8 << 60, 15 << 60}},
	}
	for _, c := range cases {
		words, err := Simple8bPack(nil, make([]uint64, c.n))
		if err != nil || !slices.Equal(words, c.words) {
			t.Errorf("%d zeros pack to %x (%v), want %x", c.n, words, err, c.words)
		}
	}
	// A run of ones is packed bit by bit, as jwilder's runs no longer apply.
	ones := make([]uint64, 60)
	for i := range ones {
		ones[i] = 1
	}
	if words, _ := Simple8bPack(nil, ones); len(words) != 1 || words[0] != 2<<60|(1<<60-1) {
		t.Errorf("60 ones pack to %x", words)
	}
}

func TestSimple8bLimits(t *testing.T) {
	if _, err := Simple8bPack(nil, []uint64{1, 1 << 60}); err == nil {
		t.Fatal("packed a value of 2^60")
	}
	words, err := Simple8bPack(nil, []uint64{1<<60 - 1, 0})
	if err != nil || len(words) != 2 || words[0] != 15<<60|(1<<60-1) {
		t.Fatalf("2^60-1 packed to %x (%v)", words, err)
	}
	for _, w := range []uint64{
		0 | 1,          // run selector with payload bits
		1<<60 | 1<<59,  // run selector with payload bits
		8<<60 | 1<<56,  // selector 8 uses 56 bits
		9<<60 | 1<<57,  // selector 9 uses 56 bits
		11<<60 | 1<<59, // selector 11 uses 60 bits: valid
	} {
		_, err := Simple8bUnpack(nil, []uint64{w})
		if valid := w>>60 == 11; valid != (err == nil) {
			t.Errorf("word %x: %v", w, err)
		}
		if err != nil && !errors.Is(err, ErrCorrupt) {
			t.Errorf("word %x: %v, want ErrCorrupt", w, err)
		}
	}
}

// TestSimple8bReady checks that an incremental packer that flushes when
// s8bReady says so writes the same words as packing everything at once.
func TestSimple8bReady(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	for range 300 {
		vals := make([]uint64, r.IntN(2000))
		mode := r.IntN(3)
		for i := range vals {
			switch mode {
			case 0:
				vals[i] = uint64(r.IntN(8))
			case 1:
				if r.IntN(50) == 0 {
					vals[i] = r.Uint64() >> uint(4+r.IntN(60))
				}
			default:
				vals[i] = r.Uint64() >> uint(4+r.IntN(60))
			}
		}
		var e intEnc
		e.add(0)
		prev := int64(0)
		for _, z := range vals {
			prev += UnZigZag(z)
			e.add(prev)
		}
		want, _ := Simple8bPack(nil, vals)
		if !slices.Equal(e.words, want[:len(e.words)]) {
			t.Fatal("an early flush chose a different word than batch packing")
		}
		if len(e.pend) >= 240 {
			t.Fatalf("%d values pending", len(e.pend))
		}
	}
}
