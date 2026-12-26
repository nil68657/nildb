package tscodec

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// timeCases returns timestamp sequences: random int64s in any order,
// TSBS-shaped exact 10 s steps, 0 to 999 ms jitter, duplicates, and the
// delta-of-delta bucket edges.
func timeCases(r *rand.Rand) map[string][]int64 {
	_, exact := m7Data()
	cases := map[string][]int64{
		"empty":    nil,
		"one":      {math.MinInt64},
		"two":      {5, -5},
		"exact":    exact,
		"jittered": jitterTimes(r, exact),
		"equal":    {7, 7, 7, 7, 8, 8},
		"extremes": {math.MinInt64, math.MaxInt64, 0, math.MinInt64, math.MaxInt64, -1},
	}
	random := make([]int64, 2000)
	for i := range random {
		random[i] = int64(r.Uint64())
	}
	cases["random"] = random
	// dod values on both sides of every bucket edge.
	edges := []int64{0, 0}
	for _, n := range []int{14, 17, 20} {
		hi, lo := int64(1)<<(n-1), -(int64(1)<<(n-1))+1
		for _, d := range []int64{hi, hi + 1, lo, lo - 1} {
			last := edges[len(edges)-1]
			delta := last - edges[len(edges)-2]
			edges = append(edges, last+delta+d)
		}
	}
	cases["bucket edges"] = edges
	return cases
}

func TestTimesRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	for name, ts := range timeCases(r) {
		enc := AppendTimes([]byte{0xee}, ts)
		if enc[0] != 0xee {
			t.Fatalf("%s: AppendTimes overwrote dst", name)
		}
		got, err := DecodeTimes([]int64{42}, enc[1:], len(ts))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got[0] != 42 || !slices.Equal(got[1:], ts) {
			t.Fatalf("%s: round trip differs", name)
		}
		var e timeEnc
		for _, v := range ts {
			e.add(v)
		}
		if string(e.appendTo(nil)) != string(enc[1:]) || e.size() != len(enc)-1 {
			t.Fatalf("%s: timeEnc and AppendTimes disagree", name)
		}
	}
}

func TestTimesExactCostsOneBit(t *testing.T) {
	_, ts := m7Data()
	ts = ts[:360]
	enc := AppendTimes(nil, ts)
	head := varintLen(ts[0]) + varintLen(ts[1]-ts[0])
	if want := head + (len(ts)-2+7)/8; len(enc) != want {
		t.Fatalf("360 exact 10 s times take %d bytes, want %d", len(enc), want)
	}
}

func TestTimesCorrupt(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	for name, ts := range timeCases(r) {
		if len(ts) == 0 {
			continue
		}
		enc := AppendTimes(nil, ts)
		for n := range len(enc) {
			if _, err := DecodeTimes(nil, enc[:n], len(ts)); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%s: %d of %d bytes: %v", name, n, len(enc), err)
			}
		}
		if _, err := DecodeTimes(nil, append(enc, 0), len(ts)); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: trailing byte: %v", name, err)
		}
		if _, err := DecodeTimes(nil, enc, len(ts)+9); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: count too high: %v", name, err)
		}
	}
	for _, n := range []int{-1, math.MaxInt} {
		if out, err := DecodeTimes(nil, []byte{2, 2, 0}, n); !errors.Is(err, ErrCorrupt) || len(out) != 0 {
			t.Fatalf("count %d: %v, %d values", n, err, len(out))
		}
	}
	if _, err := DecodeTimes(nil, []byte{1}, 0); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bytes for zero times: %v", err)
	}
}
