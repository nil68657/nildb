package tsagg

import (
	"encoding/binary"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/nil68657/nildb/internal/tscodec"
)

type sample struct {
	ts int64
	v  float64
}

var allKinds = []Kind{Avg, Sum, Min, Max, Range, Count, First, Last, StdP, StdS, VarP, VarS, CountNaN, CountAll}

// exactKind reports the kinds that come out bit for bit the same on every
// path: counts, extremes and the first and last values.
func exactKind(k Kind) bool {
	switch k {
	case Min, Max, Range, Count, First, Last, CountNaN, CountAll:
		return true
	}
	return false
}

const bigPrec = 2200 // enough bits to add any float64 values exactly

// refResult computes kind k over ss by brute force: exact sums in
// big.Float, a two-pass variance and plain scans for the rest.
func refResult(k Kind, ss []sample) (float64, bool) {
	if len(ss) == 0 {
		return math.NaN(), false
	}
	var vals []sample
	for _, s := range ss {
		if !math.IsNaN(s.v) {
			vals = append(vals, s)
		}
	}
	switch k {
	case CountAll:
		return float64(len(ss)), true
	case CountNaN:
		return float64(len(ss) - len(vals)), true
	case Count:
		return float64(len(vals)), true
	}
	if len(vals) == 0 {
		return math.NaN(), true
	}
	n := new(big.Float).SetPrec(bigPrec).SetInt64(int64(len(vals)))
	sum := new(big.Float).SetPrec(bigPrec)
	lo, hi := vals[0].v, vals[0].v
	first, last := vals[0], vals[0]
	for _, s := range vals {
		sum.Add(sum, new(big.Float).SetPrec(bigPrec).SetFloat64(s.v))
		if s.v < lo {
			lo = s.v
		}
		if s.v > hi {
			hi = s.v
		}
		if s.ts < first.ts {
			first = s
		}
		if s.ts >= last.ts {
			last = s
		}
	}
	mean := new(big.Float).SetPrec(bigPrec).Quo(sum, n)
	m2 := new(big.Float).SetPrec(bigPrec)
	for _, s := range vals {
		d := new(big.Float).SetPrec(bigPrec).SetFloat64(s.v)
		d.Sub(d, mean)
		m2.Add(m2, d.Mul(d, d))
	}
	f := func(x *big.Float) float64 { v, _ := x.Float64(); return v }
	variance := func(sample bool) float64 {
		if !sample {
			return f(new(big.Float).SetPrec(bigPrec).Quo(m2, n))
		}
		if len(vals) == 1 {
			return math.NaN()
		}
		d := new(big.Float).SetPrec(bigPrec).SetInt64(int64(len(vals) - 1))
		return f(d.Quo(m2, d))
	}
	switch k {
	case Sum:
		return f(sum), true
	case Avg:
		return f(mean), true
	case Min:
		return lo, true
	case Max:
		return hi, true
	case Range:
		return hi - lo, true
	case First:
		return first.v, true
	case Last:
		return last.v, true
	case VarP:
		return variance(false), true
	case VarS:
		return variance(true), true
	case StdP:
		return math.Sqrt(variance(false)), true
	case StdS:
		return math.Sqrt(variance(true)), true
	}
	panic("unknown kind")
}

// absSum is the sum of |v| over the non-NaN samples, the scale a
// compensated sum's error is measured against.
func absSum(ss []sample) float64 {
	var t float64
	for _, s := range ss {
		if !math.IsNaN(s.v) {
			t += math.Abs(s.v)
		}
	}
	return t
}

// checkKinds compares every kind of s with the reference over ss. momTol
// is the relative tolerance of the variance kinds.
func checkKinds(t *testing.T, label string, s *State, ss []sample, momTol float64) {
	t.Helper()
	for _, k := range allKinds {
		got, ok := s.Result(k)
		want, wok := refResult(k, ss)
		if ok != wok {
			t.Fatalf("%s: %v ok %v, want %v (%d samples)", label, k, ok, wok, len(ss))
		}
		if !ok {
			continue
		}
		if math.IsNaN(want) || math.IsNaN(got) {
			if math.IsNaN(want) != math.IsNaN(got) {
				t.Fatalf("%s: %v = %v, want %v", label, k, got, want)
			}
			continue
		}
		var tol float64
		switch k {
		case Sum, Avg:
			tol = 1e-15*math.Abs(want) + 1e-24*absSum(ss)
		case VarP, VarS, StdP, StdS:
			tol = momTol * math.Abs(want)
		}
		if exactKind(k) {
			if math.Float64bits(got) != math.Float64bits(want) {
				t.Fatalf("%s: %v = %v, want exactly %v", label, k, got, want)
			}
		} else if math.Abs(got-want) > tol {
			t.Fatalf("%s: %v = %.17g, want %.17g (tolerance %g)", label, k, got, want, tol)
		}
	}
}

// randValue draws from one of four shapes, with NaN at rate nanRate.
func randValue(r *rand.Rand, shape int, nanRate float64) float64 {
	if r.Float64() < nanRate {
		return math.NaN()
	}
	switch shape {
	case 0:
		return r.Float64()*2000 - 1000
	case 1:
		return float64(r.IntN(101)) // TSBS-like integers
	case 2:
		return 1e3 + r.Float64() // offset from zero
	default:
		return math.Ldexp(r.Float64()-0.5, r.IntN(200)-100) // wide exponents
	}
}

// randSeries returns n samples with timestamps in a small range, so ties
// occur, in arrival order.
func randSeries(r *rand.Rand, n int) []sample {
	shape := r.IntN(4)
	nanRate := []float64{0, 0.1, 0.5, 1}[r.IntN(4)]
	ss := make([]sample, n)
	for i := range ss {
		ss[i] = sample{int64(r.IntN(2*n+1)) - int64(n), randValue(r, shape, nanRate)}
	}
	return ss
}

func addAll(s *State, ss []sample) {
	for _, x := range ss {
		s.Add(x.ts, x.v)
	}
}

func TestResultMatchesReference(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 3000 {
		ss := randSeries(r, r.IntN(200))
		var s State
		addAll(&s, ss)
		checkKinds(t, "series "+itoa(i), &s, ss, 1e-9)
	}
}

func TestNaNRules(t *testing.T) {
	nan := math.NaN()
	var s State
	addAll(&s, []sample{{1000, 10}, {2000, nan}, {3000, 20}, {4000, nan}, {5000, 30}})
	want := map[Kind]float64{
		Avg: 20, Sum: 60, Min: 10, Max: 30, Range: 20, Count: 3,
		First: 10, Last: 30, CountNaN: 2, CountAll: 5, VarP: 200.0 / 3, VarS: 100,
	}
	for k, w := range want {
		if got, ok := s.Result(k); !ok || math.Abs(got-w) > 1e-12 {
			t.Errorf("%v = %v, %v; want %v", k, got, ok, w)
		}
	}

	// A bucket of NaNs only has samples: the counts report them and every
	// kind that skips NaN reports NaN, Sum included.
	s.Reset()
	addAll(&s, []sample{{1, nan}, {2, nan}})
	for _, k := range allKinds {
		got, ok := s.Result(k)
		if !ok {
			t.Fatalf("%v of a NaN-only bucket: ok false", k)
		}
		switch k {
		case CountNaN, CountAll:
			if got != 2 {
				t.Errorf("%v = %v, want 2", k, got)
			}
		case Count:
			if got != 0 {
				t.Errorf("count = %v, want 0", got)
			}
		default:
			if !math.IsNaN(got) {
				t.Errorf("%v = %v, want NaN", k, got)
			}
		}
	}
}

func TestResultEmptyAndSingle(t *testing.T) {
	var s State
	for _, k := range allKinds {
		if _, ok := s.Result(k); ok {
			t.Fatalf("%v of an empty State: ok true", k)
		}
	}
	s.Add(7, 4.5)
	if _, ok := s.Result(0); ok {
		t.Fatal("Result(0): ok true")
	}
	if _, ok := s.Result(CountAll + 1); ok {
		t.Fatal("Result(15): ok true")
	}
	for k, want := range map[Kind]float64{VarP: 0, StdP: 0, Avg: 4.5, First: 4.5, Last: 4.5, Range: 0} {
		if got, _ := s.Result(k); got != want {
			t.Errorf("%v of one sample = %v, want %v", k, got, want)
		}
	}
	for _, k := range []Kind{VarS, StdS} {
		if got, ok := s.Result(k); !ok || !math.IsNaN(got) {
			t.Errorf("%v of one sample = %v, %v; want NaN, true", k, got, ok)
		}
	}
	s.Reset()
	if s != (State{}) {
		t.Fatalf("Reset left %+v", s)
	}
}

func TestFirstLastTies(t *testing.T) {
	var s State
	addAll(&s, []sample{{5, 1}, {3, 2}, {3, 3}, {9, 4}, {9, 5}, {4, 6}})
	if v, _ := s.Result(First); v != 2 {
		t.Errorf("first = %v, want 2 (the earlier of the two at ts 3)", v)
	}
	if v, _ := s.Result(Last); v != 5 {
		t.Errorf("last = %v, want 5 (the later of the two at ts 9)", v)
	}
}

func TestCompensatedSum(t *testing.T) {
	// L6 F52: 1e16, 1, 1, -1e16 gives 2; a plain float64 sum gives 0.
	ss := []sample{{1, 1e16}, {2, 1}, {3, 1}, {4, -1e16}}
	check := func(label string, s *State) {
		t.Helper()
		if v, _ := s.Result(Sum); v != 2 {
			t.Errorf("%s: sum = %v, want 2", label, v)
		}
		if v, _ := s.Result(Avg); v != 0.5 {
			t.Errorf("%s: avg = %v, want 0.5", label, v)
		}
	}
	var s State
	addAll(&s, ss)
	check("Add", &s)

	var a, b State
	addAll(&a, ss[:2])
	addAll(&b, ss[2:])
	a.Merge(&b)
	check("Merge", &a)

	var h State
	minTS, maxTS, st := partStats(t, ss)
	if !h.AddHeader(st, minTS, maxTS) {
		t.Fatal("AddHeader refused the part")
	}
	check("AddHeader", &h)
}

func TestWelfordLargeScale(t *testing.T) {
	// The squares of 2e154 overflow float64, so a sum of squares gives Inf
	// (RedisTimeSeries returns NaN above about 1.34e154, L6 F52). Welford's
	// update works on deviations of 1e152 and stays finite.
	var ss []sample
	for k := range 10 {
		ss = append(ss, sample{int64(k), 2e154 + float64(k)*1e152})
	}
	if sq := ss[0].v * ss[0].v; !math.IsInf(sq, 1) {
		t.Fatalf("2e154 squared = %v, want +Inf", sq)
	}
	var s State
	addAll(&s, ss)
	want := 8.25e304 // 1e304 times the population variance of 0..9
	for _, k := range []Kind{VarP, StdP, VarS, StdS} {
		v, _ := s.Result(k)
		if math.IsInf(v, 0) || math.IsNaN(v) {
			t.Fatalf("%v = %v, want a finite value", k, v)
		}
	}
	if v, _ := s.Result(VarP); math.Abs(v-want) > 1e-12*want {
		t.Fatalf("var.p = %v, want %v", v, want)
	}
	checkKinds(t, "1e154 scale", &s, ss, 1e-12)

	var a, b State
	addAll(&a, ss[:4])
	addAll(&b, ss[4:])
	a.Merge(&b)
	checkKinds(t, "1e154 scale merged", &a, ss, 1e-12)
}

func TestMergeHalves(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for i := range 3000 {
		ss := randSeries(r, r.IntN(200))
		k := 0
		if len(ss) > 0 {
			k = r.IntN(len(ss) + 1)
		}
		var one, a, b State
		addAll(&one, ss)
		addAll(&a, ss[:k])
		addAll(&b, ss[k:])
		bBefore := b
		a.Merge(&b)
		if !sameState(b, bBefore) {
			t.Fatal("Merge changed its argument")
		}
		label := "series " + itoa(i)
		checkKinds(t, label, &a, ss, 1e-9)
		for _, kind := range allKinds {
			if !exactKind(kind) {
				continue
			}
			got, ok := a.Result(kind)
			want, wok := one.Result(kind)
			if ok != wok || math.Float64bits(got) != math.Float64bits(want) && !(math.IsNaN(got) && math.IsNaN(want)) {
				t.Fatalf("%s: merged %v = %v, one pass %v", label, kind, got, want)
			}
		}
	}
}

func TestMergeManyPieces(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	for i := range 300 {
		ss := randSeries(r, 1+r.IntN(500))
		var total State
		for start := 0; start < len(ss); {
			end := min(len(ss), start+1+r.IntN(20))
			var piece State
			addAll(&piece, ss[start:end])
			total.Merge(&piece)
			start = end
		}
		checkKinds(t, "pieces "+itoa(i), &total, ss, 1e-9)
	}
}

func TestMergeSelf(t *testing.T) {
	ss := []sample{{1, 3}, {2, math.NaN()}, {5, -1}, {3, 8}}
	var s State
	addAll(&s, ss)
	s.Merge(&s)
	checkKinds(t, "self merge", &s, append(slices.Clone(ss), ss...), 1e-12)

	var empty State
	empty.Merge(&s)
	checkKinds(t, "into empty", &empty, append(slices.Clone(ss), ss...), 1e-12)
	before := s
	s.Merge(&State{})
	if !sameState(s, before) {
		t.Fatal("merging an empty State changed s")
	}
}

// partStats encodes ss, sorted by time, as one tscodec part with the value
// in field 1 and returns the header's times and the column's stats after a
// header round trip.
func partStats(t *testing.T, ss []sample) (minTS, maxTS int64, st tscodec.Stats) {
	t.Helper()
	b := tscodec.NewBuilder()
	for _, s := range ss {
		b.Add(s.ts, []tscodec.FieldValue{{Field: 1, V: double(s.v)}})
	}
	h, _, err := b.Finish(0)
	if err != nil {
		t.Fatal(err)
	}
	var p tscodec.Header
	if err := tscodec.ParseHeader(h.Append(nil), &p); err != nil {
		t.Fatal(err)
	}
	col, ok := p.Col(1)
	if !ok || col.Kind != tscodec.KindDouble {
		t.Fatalf("value column %+v, %v", col, ok)
	}
	return p.MinTime, p.MaxTime, col.Stats
}

func double(f float64) bson.RawValue {
	return bson.RawValue{Type: bson.TypeDouble, Value: binary.LittleEndian.AppendUint64(nil, math.Float64bits(f))}
}

// sortedSeries returns n samples in non-decreasing time order starting at
// t0, some sharing a timestamp.
func sortedSeries(r *rand.Rand, n int, t0 int64, shape int, nanRate float64) []sample {
	ss := make([]sample, n)
	ts := t0
	for i := range ss {
		ts += int64(r.IntN(3)) // 0 repeats the timestamp
		ss[i] = sample{ts, randValue(r, shape, nanRate)}
	}
	return ss
}

// cancels reports whether a part's sum of squares cannot give its variance
// to 2^-30, recomputed here from the bound AddHeader documents.
func cancels(st tscodec.Stats) bool {
	n := float64(st.Present - st.NaN)
	if st.FMin == st.FMax {
		return false
	}
	sum := st.FSum + st.FComp
	return !(st.FSumSq-sum*(sum/n) > (n+3)*0x1p-23*st.FSumSq)
}

func TestAddHeaderEqualsAdd(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	accepted := 0
	for i := range 3000 {
		shape := r.IntN(4)
		nanRate := []float64{0, 0, 0.05, 0.5}[r.IntN(4)]
		part := sortedSeries(r, 1+r.IntN(300), int64(r.IntN(1000))-500, shape, nanRate)
		minTS, maxTS, st := partStats(t, part)

		// Samples already in the bucket, before, after or among the part's.
		prior := randSeries(r, r.IntN(4)*r.IntN(10))
		var s State
		addAll(&s, prior)
		before := s
		label := "part " + itoa(i)

		if !s.AddHeader(st, minTS, maxTS) {
			if !sameState(s, before) {
				t.Fatalf("%s: refused AddHeader changed the State", label)
			}
			firstNaN := math.IsNaN(part[0].v) && st.NaN < st.Present
			lastNaN := math.IsNaN(part[len(part)-1].v) && st.NaN < st.Present
			if !firstNaN && !lastNaN && !math.IsInf(st.FSumSq, 0) && !cancels(st) {
				t.Fatalf("%s: AddHeader refused stats %+v without a documented reason", label, st)
			}
			continue
		}
		accepted++
		var rows State
		addAll(&rows, prior)
		addAll(&rows, part)
		all := append(slices.Clone(prior), part...)
		checkKinds(t, label, &s, all, 1e-8)
		for _, k := range allKinds {
			got, _ := s.Result(k)
			want, _ := rows.Result(k)
			same := math.Float64bits(got) == math.Float64bits(want) || math.IsNaN(got) && math.IsNaN(want)
			if exactKind(k) && !same {
				t.Fatalf("%s: header %v = %v, rows %v", label, k, got, want)
			}
			if k == Sum && len(prior) == 0 && !same {
				t.Fatalf("%s: header sum %v, rows %v; want the same bits", label, got, want)
			}
		}
	}
	if accepted < 1000 {
		t.Fatalf("AddHeader accepted %d of 3000 parts", accepted)
	}
}

func TestAddHeaderTSBSParts(t *testing.T) {
	// TSBS values are integers 0..100 with no NaN: every hourly part of
	// 360 samples must be answerable from its header.
	r := rand.New(rand.NewPCG(9, 10))
	var s, rows State
	var all []sample
	for hour := range 24 {
		part := make([]sample, 360)
		for i := range part {
			part[i] = sample{int64(hour)*3_600_000 + int64(i)*10_000, float64(r.IntN(101))}
		}
		minTS, maxTS, st := partStats(t, part)
		if !s.AddHeader(st, minTS, maxTS) {
			t.Fatalf("hour %d refused", hour)
		}
		addAll(&rows, part)
		all = append(all, part...)
	}
	checkKinds(t, "TSBS day", &s, all, 1e-9)
}

func TestAddHeaderRefusesNaNEnds(t *testing.T) {
	nan := math.NaN()
	cases := []struct {
		name  string
		prior []sample
		part  []sample
		ok    bool
	}{
		// first and last cannot be read from a header whose first or last
		// value is NaN while a non-NaN value exists.
		{"NaN first", nil, []sample{{10, nan}, {11, 1}, {12, 2}}, false},
		{"NaN last", nil, []sample{{10, 1}, {11, 2}, {12, nan}}, false},
		{"NaN first after NaN-only prior", []sample{{1, nan}}, []sample{{10, nan}, {11, 1}}, false},
		// FMin and FMax exclude NaN, so range and the rest come out right
		// when only middle values are NaN.
		{"NaN middle", nil, []sample{{10, 1}, {11, nan}, {12, 5}, {13, nan}, {14, 2}}, true},
		{"all NaN", nil, []sample{{10, nan}, {11, nan}}, true},
		{"all NaN after values", []sample{{1, 4}}, []sample{{10, nan}, {11, nan}}, true},
		// An earlier sample already decides first; a later one decides last.
		{"NaN first, prior earlier", []sample{{0, 7}}, []sample{{10, nan}, {11, 1}, {12, 2}}, true},
		{"NaN first, prior at minTS", []sample{{10, 7}}, []sample{{10, nan}, {11, 1}, {12, 2}}, true},
		{"NaN first, prior later", []sample{{11, 7}}, []sample{{10, nan}, {11, 1}, {12, 2}}, false},
		{"NaN last, prior later", []sample{{20, 7}}, []sample{{10, 1}, {11, 2}, {12, nan}}, true},
		{"NaN last, prior at maxTS", []sample{{12, 7}}, []sample{{10, 1}, {11, 2}, {12, nan}}, false},
	}
	for _, c := range cases {
		minTS, maxTS, st := partStats(t, c.part)
		var s State
		addAll(&s, c.prior)
		before := s
		if got := s.AddHeader(st, minTS, maxTS); got != c.ok {
			t.Errorf("%s: AddHeader = %v, want %v", c.name, got, c.ok)
			continue
		}
		if !c.ok {
			if !sameState(s, before) {
				t.Errorf("%s: refused AddHeader changed the State", c.name)
			}
			continue
		}
		var rows State
		addAll(&rows, c.prior)
		addAll(&rows, c.part)
		for _, k := range allKinds {
			got, gok := s.Result(k)
			want, wok := rows.Result(k)
			bad := gok != wok
			switch {
			case math.IsNaN(got) || math.IsNaN(want):
				bad = bad || math.IsNaN(got) != math.IsNaN(want)
			case exactKind(k):
				bad = bad || got != want
			default: // the moments go through a different rounding path
				bad = bad || math.Abs(got-want) > 1e-12*math.Abs(want)
			}
			if bad {
				t.Errorf("%s: header %v = %v, rows %v", c.name, k, got, want)
			}
		}
		checkKinds(t, c.name, &s, append(slices.Clone(c.prior), c.part...), 1e-12)
	}
}

func TestAddHeaderMoments(t *testing.T) {
	series := func(n int, f func(i int) float64) []sample {
		ss := make([]sample, n)
		for i := range ss {
			ss[i] = sample{int64(i), f(i)}
		}
		return ss
	}
	cases := []struct {
		name string
		part []sample
		ok   bool
	}{
		{"constant far from zero", series(100, func(int) float64 { return 1e9 }), true},
		{"wide spread", series(4096, func(i int) float64 { return float64(i % 101) }), true},
		// 1e9 plus or minus 0.5: the sum of squares is 1e20 per value and
		// the deviations 0.25, far below what its rounding can resolve.
		{"cancellation", series(100, func(i int) float64 { return 1e9 + float64(i%2) - 0.5 }), false},
		{"squares overflow", series(10, func(i int) float64 { return 2e154 + float64(i)*1e152 }), false},
	}
	for _, c := range cases {
		minTS, maxTS, st := partStats(t, c.part)
		var s State
		if got := s.AddHeader(st, minTS, maxTS); got != c.ok {
			t.Errorf("%s: AddHeader = %v, want %v", c.name, got, c.ok)
			continue
		}
		if c.ok {
			checkKinds(t, c.name, &s, c.part, 1e-8)
		} else if s != (State{}) {
			t.Errorf("%s: refused AddHeader changed the State", c.name)
		}
	}
}

func TestAddHeaderMalformed(t *testing.T) {
	var s State
	if !s.AddHeader(tscodec.Stats{}, 0, 0) || s != (State{}) {
		t.Fatal("a column with no present value must be accepted and add nothing")
	}
	bad := []tscodec.Stats{
		{Present: 1, NaN: 2},
		{Present: 2, FMin: 3, FMax: 1, FFirst: 1, FLast: 3},
		{Present: 2, FMin: math.NaN(), FMax: 1, FFirst: 1, FLast: 1},
		{Present: 2, FMin: 0, FMax: 1, FSum: math.Inf(1), FFirst: 0, FLast: 1},
	}
	for _, st := range bad {
		if s.AddHeader(st, 0, 1) || s != (State{}) {
			t.Errorf("AddHeader accepted %+v", st)
		}
	}
	if s.AddHeader(tscodec.Stats{Present: 1, FMin: 1, FMax: 1, FFirst: 1, FLast: 1, FSum: 1}, 5, 4) {
		t.Error("AddHeader accepted minTS > maxTS")
	}
}

// sameState compares two States field by field, treating NaN bits as
// values.
func sameState(a, b State) bool {
	fa := []float64{a.sum, a.comp, a.mean, a.m2, a.min, a.max, a.first, a.last}
	fb := []float64{b.sum, b.comp, b.mean, b.m2, b.min, b.max, b.first, b.last}
	for i := range fa {
		if math.Float64bits(fa[i]) != math.Float64bits(fb[i]) {
			return false
		}
	}
	return a.all == b.all && a.nan == b.nan && a.firstTS == b.firstTS && a.lastTS == b.lastTS
}

func itoa(i int) string { return strconv.Itoa(i) }

func TestSumOverflow(t *testing.T) {
	// Two samples of 1e308 overflow the sum; avg falls back to the
	// Welford mean, which stays finite.
	var s State
	s.Add(1, 1e308)
	s.Add(2, 1e308)
	if v, _ := s.Result(Sum); !math.IsInf(v, 1) {
		t.Errorf("sum = %v, want +Inf", v)
	}
	if v, _ := s.Result(Avg); v != 1e308 {
		t.Errorf("avg = %v, want 1e308", v)
	}
	s.Reset()
	s.Add(1, math.Inf(-1))
	s.Add(2, 5)
	if v, _ := s.Result(Sum); !math.IsInf(v, -1) {
		t.Errorf("sum with -Inf = %v, want -Inf", v)
	}
	if v, _ := s.Result(Min); !math.IsInf(v, -1) {
		t.Errorf("min with -Inf = %v, want -Inf", v)
	}
}
