package tscodec

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
)

// Stats are one column's statistics in a header. Integer kinds use the I
// fields and doubles the F fields; NaN is counted, never folded into F.
//
// IFirst, ILast, FFirst and FLast are the values of the earliest and latest
// present rows in the part's row order (time, then the order the rows were
// added). FFirst and FLast may be NaN. ISum is the sum modulo 2^64, and
// IOverflow reports that the exact sum does not fit an int64; partial sums
// that overflow and come back do not set it. FSum plus FComp is the
// Neumaier-compensated sum of the non-NaN values. When every present double
// is NaN, FMin and FMax are NaN and the sums are 0. A KindString column
// fills Str when the header has FlagStrStats. Every other kind fills only
// Present.
type Stats struct {
	Present, NaN        uint32
	IMin, IMax, ISum    int64
	IOverflow           bool
	IFirst, ILast       int64
	FMin, FMax          float64
	FSum, FComp, FSumSq float64 // Neumaier sum and its compensation
	FFirst, FLast       float64
	Str                 StrStats
}

const (
	// MaxStrStatValues is the most distinct values a string summary lists.
	MaxStrStatValues = 4
	// MaxStrStatBytes is the longest value a string summary holds. A
	// longer value keeps the summary from listing values, and a longer
	// minimum or maximum is cut to its first MaxStrStatBytes bytes.
	MaxStrStatBytes = 64
)

// StrStats summarizes a KindString column of a part whose header has
// FlagStrStats (ts-performance-phase2.md 3.5). It is exact when the
// column holds at most MaxStrStatValues distinct values, none longer than
// MaxStrStatBytes: Val then returns each of them, in bytewise order.
// Otherwise it holds the minimum and the maximum, each cut to
// MaxStrStatBytes. In the column header it follows the NaN count:
//
//	| distinct (uv) | k (uv) | k x ( length (uv) | bytes ) | cut (1) |
//
// where k is N and cut is Cut.
type StrStats struct {
	// Distinct counts the column's distinct values up to
	// MaxStrStatValues+1, which stands for that many or more. 0 means the
	// header carries no summary.
	Distinct uint8
	// N is how many values Val returns: Distinct for an exact summary,
	// otherwise 2.
	N uint8
	// Cut bit 0 marks Val(0) as a minimum cut to MaxStrStatBytes, bit 1
	// marks Val(1) as a cut maximum. An exact summary has Cut 0.
	Cut uint8

	ends [MaxStrStatValues]uint16 // end of value i in vals
	vals []byte
}

// newStrStats returns a summary of distinct values listing vals, which it
// copies into one buffer.
func newStrStats(distinct int, vals [][]byte, cut uint8) StrStats {
	n := 0
	for _, v := range vals {
		n += len(v)
	}
	s := StrStats{Distinct: uint8(distinct), N: uint8(len(vals)), Cut: cut, vals: make([]byte, 0, n)}
	for i, v := range vals {
		s.vals = append(s.vals, v...)
		s.ends[i] = uint16(len(s.vals))
	}
	return s
}

// Val returns value i, 0 <= i < N. The bytes stay valid as long as s does
// and must not be changed.
func (s *StrStats) Val(i int) []byte {
	lo := uint16(0)
	if i > 0 {
		lo = s.ends[i-1]
	}
	return s.vals[lo:s.ends[i]:s.ends[i]]
}

// Exact reports a summary that lists every distinct value.
func (s *StrStats) Exact() bool { return s.N > 0 && s.N == s.Distinct && s.Cut == 0 }

// Min returns the least value and whether it was cut. A cut minimum is a
// prefix of the true one, so it still bounds the column from below. With
// no summary it returns nil and true.
func (s *StrStats) Min() (v []byte, cut bool) {
	if s.N == 0 {
		return nil, true
	}
	return s.Val(0), s.Cut&1 != 0
}

// Max returns the greatest value and whether it was cut. A cut maximum
// bounds nothing. With no summary it returns nil and true.
func (s *StrStats) Max() (v []byte, cut bool) {
	if s.N == 0 {
		return nil, true
	}
	return s.Val(int(s.N) - 1), s.Cut&2 != 0
}

// appendStrStats appends s in its column header form.
func appendStrStats(dst []byte, s *StrStats) []byte {
	dst = binary.AppendUvarint(dst, uint64(s.Distinct))
	dst = binary.AppendUvarint(dst, uint64(s.N))
	for i := range int(s.N) {
		v := s.Val(i)
		dst = binary.AppendUvarint(dst, uint64(len(v)))
		dst = append(dst, v...)
	}
	return append(dst, s.Cut)
}

// parseStrStats reads a summary written by appendStrStats for a column
// with present rows into s, copying its values, and returns the bytes
// after it. It refuses a summary the Builder cannot write: a distinct
// count of 0, above MaxStrStatValues+1 or above present, a value count
// other than the distinct count or 2, a value longer than
// MaxStrStatBytes, a cut byte above 3 or a cut value shorter than
// MaxStrStatBytes, and values out of order.
func parseStrStats(src []byte, present uint32, s *StrStats) ([]byte, error) {
	d, n := binary.Uvarint(src)
	if n <= 0 || d == 0 || d > MaxStrStatValues+1 || d > uint64(present) {
		return src, ErrCorrupt
	}
	src = src[n:]
	k, n := binary.Uvarint(src)
	if n <= 0 || k != d && k != 2 || k > MaxStrStatValues {
		return src, ErrCorrupt
	}
	src = src[n:]
	var vals [MaxStrStatValues][]byte
	for i := range int(k) {
		l, n := binary.Uvarint(src)
		if n <= 0 || l > MaxStrStatBytes || l > uint64(len(src)-n) {
			return src, ErrCorrupt
		}
		vals[i] = src[n : n+int(l)]
		src = src[n+int(l):]
	}
	if len(src) == 0 || src[0] > 3 {
		return src, ErrCorrupt
	}
	cut := src[0]
	if k == d && cut == 0 {
		for i := 1; i < int(k); i++ {
			if bytes.Compare(vals[i-1], vals[i]) >= 0 {
				return src, ErrCorrupt
			}
		}
	} else if k != 2 || bytes.Compare(vals[0], vals[1]) > 0 ||
		cut&1 != 0 && len(vals[0]) != MaxStrStatBytes || cut&2 != 0 && len(vals[1]) != MaxStrStatBytes ||
		d == 1 && (cut != 3 || !bytes.Equal(vals[0], vals[1])) {
		return src, ErrCorrupt
	}
	*s = newStrStats(int(d), vals[:k], cut)
	return src[1:], nil
}

// statsAcc accumulates Stats for one column as values arrive.
type statsAcc struct {
	n int

	imin, imax, ifirst, ilast int64
	hi                        int64 // high word of the 128-bit sum
	lo                        uint64

	nan                             uint32
	fseen                           bool // a non-NaN double was added
	fmin, fmax, fsum, fcomp, fsumsq float64
	ffirst, flast                   float64
}

func (a *statsAcc) addInt(v int64) {
	if a.n == 0 {
		a.imin, a.imax, a.ifirst = v, v, v
	} else {
		a.imin = min(a.imin, v)
		a.imax = max(a.imax, v)
	}
	a.ilast = v
	var c uint64
	a.lo, c = bits.Add64(a.lo, uint64(v), 0)
	a.hi += v>>63 + int64(c)
	a.n++
}

func (a *statsAcc) addFloat(f float64) {
	if a.n == 0 {
		a.ffirst = f
	}
	a.flast = f
	a.n++
	if math.IsNaN(f) {
		a.nan++
		return
	}
	if !a.fseen {
		a.fmin, a.fmax, a.fseen = f, f, true
	} else {
		if f < a.fmin {
			a.fmin = f
		}
		if f > a.fmax {
			a.fmax = f
		}
	}
	a.fsum, a.fcomp = neumaier(a.fsum, a.fcomp, f)
	a.fsumsq += f * f
}

// neumaier adds x to the compensated sum (sum, comp).
func neumaier(sum, comp, x float64) (float64, float64) {
	t := sum + x
	if math.Abs(sum) >= math.Abs(x) {
		comp += (sum - t) + x
	} else {
		comp += (x - t) + sum
	}
	return t, comp
}

// result returns the Stats of a column of kind k with present rows.
func (a *statsAcc) result(k Kind, present int) Stats {
	s := Stats{Present: uint32(present)}
	switch {
	case intKind(k):
		s.IMin, s.IMax = a.imin, a.imax
		s.ISum = int64(a.lo)
		s.IOverflow = a.hi != int64(a.lo)>>63
		s.IFirst, s.ILast = a.ifirst, a.ilast
	case k == KindDouble:
		s.NaN = a.nan
		if a.fseen {
			s.FMin, s.FMax = a.fmin, a.fmax
			s.FSum, s.FComp, s.FSumSq = a.fsum, a.fcomp, a.fsumsq
		} else {
			s.FMin, s.FMax = math.NaN(), math.NaN()
		}
		s.FFirst, s.FLast = a.ffirst, a.flast
	}
	return s
}

// appendStats appends the kind-specific statistics of a column header.
func appendStats(dst []byte, k Kind, s *Stats) []byte {
	switch {
	case intKind(k):
		dst = binary.AppendVarint(dst, s.IMin)
		dst = binary.AppendVarint(dst, s.IMax)
		dst = binary.AppendVarint(dst, s.ISum)
		if s.IOverflow {
			dst = append(dst, 1)
		} else {
			dst = append(dst, 0)
		}
		dst = binary.AppendVarint(dst, s.IFirst)
		dst = binary.AppendVarint(dst, s.ILast)
	case k == KindDouble:
		for _, f := range [...]float64{s.FMin, s.FMax, s.FSum, s.FComp, s.FSumSq, s.FFirst, s.FLast} {
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(f))
		}
	}
	return dst
}

// parseStats reads the kind-specific statistics written by appendStats
// into s and returns the bytes after them.
func parseStats(src []byte, k Kind, s *Stats) ([]byte, error) {
	switch {
	case intKind(k):
		var vals [5]int64
		for i := range vals {
			v, n := binary.Varint(src)
			if n <= 0 {
				return src, ErrCorrupt
			}
			vals[i] = v
			src = src[n:]
			if i == 2 {
				if len(src) == 0 || src[0] > 1 {
					return src, ErrCorrupt
				}
				s.IOverflow = src[0] == 1
				src = src[1:]
			}
		}
		s.IMin, s.IMax, s.ISum, s.IFirst, s.ILast = vals[0], vals[1], vals[2], vals[3], vals[4]
	case k == KindDouble:
		if len(src) < 56 {
			return src, ErrCorrupt
		}
		f := func(i int) float64 { return math.Float64frombits(binary.LittleEndian.Uint64(src[8*i:])) }
		s.FMin, s.FMax, s.FSum, s.FComp, s.FSumSq, s.FFirst, s.FLast = f(0), f(1), f(2), f(3), f(4), f(5), f(6)
		src = src[56:]
	}
	return src, nil
}
