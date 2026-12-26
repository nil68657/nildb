package tscodec

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// intCases returns integer sequences: random int64s, TSBS walks, a constant
// run, the extremes (which need the varint escape), and small mixes.
func intCases(r *rand.Rand) map[string][]int64 {
	walks, _ := m7Data()
	random := make([]int64, 3000)
	for i := range random {
		random[i] = int64(r.Uint64())
	}
	small := make([]int64, 1000)
	for i := range small {
		small[i] = r.Int64N(2000) - 1000
	}
	late := slices.Clone(walks[1][:500])
	late = append(late, math.MaxInt64)
	late = append(late, walks[2][:100]...)
	return map[string][]int64{
		"empty":      nil,
		"one":        {-12345},
		"two":        {1, 2},
		"walk":       walks[0],
		"constant":   slices.Repeat([]int64{77}, 4096),
		"random":     random,
		"small":      small,
		"extremes":   {math.MinInt64, math.MaxInt64, 0, math.MinInt64},
		"late wide":  late,
		"ms dates":   {m7Start, m7Start + 10000, m7Start + 20000, m7Start + 20000},
		"2^60 delta": {0, 1 << 59, -(1 << 59)},
	}
}

func TestIntsRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(13, 14))
	for name, v := range intCases(r) {
		enc := AppendInts([]byte{0xee}, v)
		if enc[0] != 0xee {
			t.Fatalf("%s: AppendInts overwrote dst", name)
		}
		got, err := DecodeInts([]int64{42}, enc[1:], len(v))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got[0] != 42 || !slices.Equal(got[1:], v) {
			t.Fatalf("%s: round trip differs", name)
		}
		var e intEnc
		for _, x := range v {
			e.add(x)
		}
		inc := e.appendTo(nil)
		if string(inc) != string(enc[1:]) {
			t.Fatalf("%s: intEnc and AppendInts disagree", name)
		}
		if d := e.size() - len(inc); d < -16 || d > 16 {
			t.Errorf("%s: size estimate %d for %d bytes", name, e.size(), len(inc))
		}
		if !slices.Equal(e.values(nil), v) {
			t.Fatalf("%s: intEnc.values differs", name)
		}
	}
}

func TestIntsEscape(t *testing.T) {
	v := []int64{0, math.MaxInt64, 5}
	enc := AppendInts(nil, v)
	// | first 0 | count 0 | zv(MaxInt64) | zv(5 - MaxInt64) |
	if enc[0] != 0 || enc[1] != 0 {
		t.Fatalf("escaped form %x does not start with first value 0 and word count 0", enc)
	}
	// Deltas that fit 60 bits after zigzag use simple8b.
	if enc := AppendInts(nil, []int64{0, 1<<59 - 1}); enc[1] != 1 {
		t.Fatalf("a delta of 2^59-1 escaped: %x", enc)
	}
}

func TestIntsCorrupt(t *testing.T) {
	r := rand.New(rand.NewPCG(15, 16))
	for name, v := range intCases(r) {
		if len(v) == 0 {
			continue
		}
		enc := AppendInts(nil, v)
		for n := range len(enc) {
			if _, err := DecodeInts(nil, enc[:n], len(v)); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s: %d of %d bytes: %v", name, n, len(enc), err)
			}
		}
		if _, err := DecodeInts(nil, append(enc, 0), len(v)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: trailing byte: %v", name, err)
		}
		for _, n := range []int{len(v) + 1, len(v) - 1} {
			if n < 0 || n == 0 && len(enc) == 0 {
				continue
			}
			if _, err := DecodeInts(nil, enc, n); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s: %d values decoded as %d: %v", name, len(v), n, err)
			}
		}
	}
	if _, err := DecodeInts(nil, []byte{0, 1}, math.MaxInt); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("huge count: %v", err)
	}
	// One value with a non-zero word count.
	if _, err := DecodeInts(nil, []byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0xf0}, 1); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("one value with a word: %v", err)
	}
}
