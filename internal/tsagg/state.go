package tsagg

import (
	"math"

	"github.com/nil68657/nildb/internal/tscodec"
)

// State is one bucket of one series. Every kind except CountNaN and
// CountAll skips NaN. Sums are compensated; variance is Welford's.
//
// The zero State is an empty bucket. A State keeps what every Kind needs,
// so one State per bucket can answer several aggregators. A GROUPBY
// reducer is a State fed with each series' bucket value through Add.
type State struct {
	all, nan int64 // samples, and the NaN samples among them

	// The fields below describe the non-NaN samples. They are meaningful
	// only while all > nan.
	sum, comp       float64 // Neumaier sum and its compensation
	mean, m2        float64 // Welford mean and sum of squared deviations
	min, max        float64
	first, last     float64
	firstTS, lastTS int64
}

// Add adds one sample. Samples may arrive in any time order. Among
// samples with equal timestamps, first keeps the one added first and last
// the one added last.
func (s *State) Add(ts int64, v float64) {
	s.all++
	if math.IsNaN(v) {
		s.nan++
		return
	}
	n := s.all - s.nan
	if n == 1 {
		// Start from a zero sum as tscodec's statistics do, so a header
		// folded into an empty State gives the same sum bits as Add.
		s.sum, s.comp = neumaier(0, 0, v)
		s.mean, s.m2 = v, 0
		s.min, s.max = v, v
		s.first, s.firstTS = v, ts
		s.last, s.lastTS = v, ts
		return
	}
	s.sum, s.comp = neumaier(s.sum, s.comp, v)
	d := v - s.mean
	s.mean += d / float64(n)
	s.m2 += d * (v - s.mean)
	if v < s.min {
		s.min = v
	}
	if v > s.max {
		s.max = v
	}
	if ts < s.firstTS {
		s.first, s.firstTS = v, ts
	}
	if ts >= s.lastTS {
		s.last, s.lastTS = v, ts
	}
}

// AddHeader adds the samples of one chunk part from its header statistics
// and reports whether it could. st must be the Stats of a KindDouble column
// (every TS.* part is one). minTS and maxTS are the times of the part's
// first and last present values; when every row of the part holds the
// value, as in every TS.* part, they are Header.MinTime and Header.MaxTime.
//
// AddHeader cannot see which Kind the caller will ask for, so it accepts a
// header only when Result gives every Kind what Add over the part's rows
// would give, within float rounding for the sums and moments. It returns
// false and leaves s unchanged when:
//   - the first present value is NaN and the part has a non-NaN value,
//     unless s already holds a non-NaN sample at or before minTS;
//   - the last present value is NaN and the part has a non-NaN value,
//     unless s already holds a non-NaN sample after maxTS;
//   - the sum or the sum of squares overflowed;
//   - the sum of squares cannot give the variance to a relative error of
//     2^-30, which happens when the values lie far from zero compared with
//     their spread (a column of 1e9 plus or minus 1);
//   - the statistics contradict each other.
//
// On false the caller decodes the part and calls Add for each row. CountNaN
// and CountAll come from Present and NaN alone, so a part of NaNs only is
// always accepted.
func (s *State) AddHeader(st tscodec.Stats, minTS, maxTS int64) bool {
	all, nan := int64(st.Present), int64(st.NaN)
	if all == 0 {
		return true
	}
	if nan > all || minTS > maxTS {
		return false
	}
	no := all - nan
	if no == 0 {
		s.all += all
		s.nan += nan
		return true
	}
	ns := s.all - s.nan
	firstKnown := !math.IsNaN(st.FFirst)
	if !firstKnown && (ns == 0 || s.firstTS > minTS) {
		return false
	}
	lastKnown := !math.IsNaN(st.FLast)
	if !lastKnown && (ns == 0 || s.lastTS <= maxTS) {
		return false
	}
	if !(st.FMin <= st.FMax) || !finite(st.FSum) || !finite(st.FComp) {
		return false
	}
	mean, m2, ok := headerMoments(&st, no)
	if !ok {
		return false
	}
	s.all += all
	s.nan += nan
	if ns == 0 {
		s.sum, s.comp = st.FSum, st.FComp
		s.mean, s.m2 = mean, m2
		s.min, s.max = st.FMin, st.FMax
		s.first, s.firstTS = st.FFirst, minTS
		s.last, s.lastTS = st.FLast, maxTS
		return true
	}
	s.fold(ns, no, st.FSum, st.FComp, mean, m2, st.FMin, st.FMax)
	if firstKnown && minTS < s.firstTS {
		s.first, s.firstTS = st.FFirst, minTS
	}
	if lastKnown && maxTS >= s.lastTS {
		s.last, s.lastTS = st.FLast, maxTS
	}
	return true
}

// headerMoments returns the mean and the sum of squared deviations of a
// part's no non-NaN values, from its sum and sum of squares. tscodec adds
// the squares up plainly, so FSumSq carries a rounding error of at most
// about no·2^-53·FSumSq, and sum·mean adds about 3·2^-53·FSumSq more. ok is
// false when that error could exceed 2^-30 of m2, or FSumSq overflowed.
func headerMoments(st *tscodec.Stats, no int64) (mean, m2 float64, ok bool) {
	if st.FMin == st.FMax {
		return st.FMin, 0, true
	}
	if !finite(st.FSumSq) {
		return 0, 0, false
	}
	n := float64(no)
	sum := st.FSum + st.FComp
	mean = sum / n
	m2 = st.FSumSq - sum*mean
	if !(m2 > (n+3)*0x1p-23*st.FSumSq) {
		return 0, 0, false
	}
	return mean, m2, true
}

// Merge adds the samples of o to s, as if each had been added after the
// samples of s: on equal timestamps first keeps s's sample and last takes
// o's. o is not changed; s.Merge(s) doubles s.
func (s *State) Merge(o *State) {
	if o.all == 0 {
		return
	}
	src := *o
	ns := s.all - s.nan
	no := src.all - src.nan
	s.all += src.all
	s.nan += src.nan
	if no == 0 {
		return
	}
	if ns == 0 {
		s.sum, s.comp = src.sum, src.comp
		s.mean, s.m2 = src.mean, src.m2
		s.min, s.max = src.min, src.max
		s.first, s.firstTS = src.first, src.firstTS
		s.last, s.lastTS = src.last, src.lastTS
		return
	}
	s.fold(ns, no, src.sum, src.comp, src.mean, src.m2, src.min, src.max)
	if src.firstTS < s.firstTS {
		s.first, s.firstTS = src.first, src.firstTS
	}
	if src.lastTS >= s.lastTS {
		s.last, s.lastTS = src.last, src.lastTS
	}
}

// fold merges the sums, moments and extremes of a group of no non-NaN
// samples into the ns non-NaN samples of s, with Chan, Golub and LeVeque's
// pairwise update of the mean and m2.
func (s *State) fold(ns, no int64, sum, comp, mean, m2, lo, hi float64) {
	s.sum, s.comp = neumaier(s.sum, s.comp, sum)
	s.comp += comp
	fo := float64(no) / float64(ns+no)
	d := mean - s.mean
	s.mean += d * fo
	s.m2 += m2 + d*(d*(float64(ns)*fo))
	if lo < s.min {
		s.min = lo
	}
	if hi > s.max {
		s.max = hi
	}
}

// Result returns kind k over the samples added so far. ok is false when
// the bucket holds no sample, NaN included, or k is not a Kind.
//
// When every sample is NaN, Count reports 0 and every kind that skips NaN
// reports NaN, Sum included, as the redis.io TS.MRANGE reducer table
// states ("NaN if no such values"). StdS and VarS of a single non-NaN
// sample report NaN, since the sample variance of one value divides 0 by 0.
func (s *State) Result(k Kind) (v float64, ok bool) {
	if s.all == 0 || !k.valid() {
		return math.NaN(), false
	}
	n := s.all - s.nan
	switch k {
	case CountAll:
		return float64(s.all), true
	case CountNaN:
		return float64(s.nan), true
	case Count:
		return float64(n), true
	}
	if n == 0 {
		return math.NaN(), true
	}
	switch k {
	case Sum:
		if !finite(s.sum) {
			return s.sum, true // an infinite sample, or the sum overflowed
		}
		return s.sum + s.comp, true
	case Avg:
		if !finite(s.sum) {
			return s.mean, true
		}
		return (s.sum + s.comp) / float64(n), true
	case Min:
		return s.min, true
	case Max:
		return s.max, true
	case Range:
		return s.max - s.min, true
	case First:
		return s.first, true
	case Last:
		return s.last, true
	case VarP:
		return s.variance(n, false), true
	case VarS:
		return s.variance(n, true), true
	case StdP:
		return math.Sqrt(s.variance(n, false)), true
	default: // StdS
		return math.Sqrt(s.variance(n, true)), true
	}
}

// variance returns the population or sample variance of the n > 0 non-NaN
// samples.
func (s *State) variance(n int64, sample bool) float64 {
	m2 := max(s.m2, 0) // rounding in a merge can leave a tiny negative
	if !sample {
		return m2 / float64(n)
	}
	if n == 1 {
		return math.NaN()
	}
	return m2 / float64(n-1)
}

// Reset empties the bucket.
func (s *State) Reset() { *s = State{} }

// neumaier adds x to the compensated sum (sum, comp). It is the same
// update tscodec's statistics use, so a header's FSum and FComp equal what
// Add computes over the part's rows.
func neumaier(sum, comp, x float64) (float64, float64) {
	t := sum + x
	if math.Abs(sum) >= math.Abs(x) {
		comp += (sum - t) + x
	} else {
		comp += (x - t) + sum
	}
	return t, comp
}

func finite(f float64) bool { return !math.IsInf(f, 0) && !math.IsNaN(f) }
