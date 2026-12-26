package tscodec

import (
	"encoding/binary"
	"math/bits"
	"slices"
)

// EncInt layout:
//
//	| first value (zv) | word count (uv) | simple8b words (u64 LE) ... |
//
// The words pack zigzag(v[i] - v[i-1]) for i >= 1, with wrapping
// subtraction, so any int64 sequence round-trips. Zero values write
// nothing; one value writes the first value and a word count of 0. When a
// zigzag delta does not fit in 60 bits, the column is written as
//
//	| first value (zv) | 0 (uv) | v[i] - v[i-1] (zv) for i >= 1 |
//
// which a reader tells apart because two or more values always take at
// least one simple8b word.

// AppendInts appends the EncInt form of v to dst.
func AppendInts(dst []byte, v []int64) []byte {
	if len(v) == 0 {
		return dst
	}
	dst = binary.AppendVarint(dst, v[0])
	zz := make([]uint64, len(v)-1)
	for i := 1; i < len(v); i++ {
		z := ZigZag(v[i] - v[i-1])
		if z > s8bMaxValue {
			dst = append(dst, 0)
			for j := 1; j < len(v); j++ {
				dst = binary.AppendVarint(dst, v[j]-v[j-1])
			}
			return dst
		}
		zz[i-1] = z
	}
	return appendWords(dst, zz)
}

// appendWords appends the word count and the simple8b words of zz, whose
// values are all below 2^60.
func appendWords(dst []byte, zz []uint64) []byte {
	var buf [64]uint64
	words := buf[:0]
	for len(zz) > 0 {
		w, n := s8bPackWord(zz)
		words = append(words, w)
		zz = zz[n:]
	}
	dst = binary.AppendUvarint(dst, uint64(len(words)))
	for _, w := range words {
		dst = binary.LittleEndian.AppendUint64(dst, w)
	}
	return dst
}

// DecodeInts appends n values decoded from the EncInt bytes src to dst. src
// must hold exactly n values.
func DecodeInts(dst []int64, src []byte, n int) ([]int64, error) {
	if n <= 0 {
		if n < 0 || len(src) != 0 {
			return dst, ErrCorrupt
		}
		return dst, nil
	}
	v, k := binary.Varint(src)
	if k <= 0 {
		return dst, ErrCorrupt
	}
	src = src[k:]
	cnt, k := binary.Uvarint(src)
	if k <= 0 {
		return dst, ErrCorrupt
	}
	src = src[k:]
	if n == 1 {
		if cnt != 0 || len(src) != 0 {
			return dst, ErrCorrupt
		}
		return append(dst, v), nil
	}
	base := len(dst)
	if cnt == 0 {
		// Escaped deltas: at least one byte each.
		if n-1 > len(src) {
			return dst, ErrCorrupt
		}
		dst = slices.Grow(dst, n)[:base+n]
		out := dst[base:]
		out[0] = v
		for i := 1; i < n; i++ {
			d, k := binary.Varint(src)
			if k <= 0 {
				return dst[:base], ErrCorrupt
			}
			src = src[k:]
			v += d
			out[i] = v
		}
		if len(src) != 0 {
			return dst[:base], ErrCorrupt
		}
		return dst, nil
	}
	if cnt > uint64(len(src))/8 || uint64(len(src)) != 8*cnt || uint64(n-1) > 240*cnt {
		return dst, ErrCorrupt
	}
	dst = slices.Grow(dst, n)[:base+n]
	out := dst[base:]
	out[0] = v
	pos := 1
	for i := 0; i < int(cnt); i++ {
		w := binary.LittleEndian.Uint64(src[8*i:])
		c := s8bCount(w)
		if c > n-pos {
			return dst[:base], ErrCorrupt
		}
		var ok bool
		if v, ok = unpackDeltas(out[pos:pos+c], w, v); !ok {
			return dst[:base], ErrCorrupt
		}
		pos += c
	}
	if pos != n {
		return dst[:base], ErrCorrupt
	}
	return dst, nil
}

// unpackDeltas decodes the zigzag deltas of word w into out, which has
// exactly as many slots as w holds, adding each to the running value v. It
// returns the last value, and false when w's unused bits are not zero.
func unpackDeltas(out []int64, w uint64, v int64) (int64, bool) {
	sel := w >> 60
	b := uint(s8bBits[sel])
	payload := w & s8bMaxValue
	if used := uint(len(out)) * b; used < 60 && payload>>used != 0 {
		return v, false
	}
	if b == 0 {
		for i := range out {
			out[i] = v
		}
		return v, true
	}
	mask := uint64(1)<<b - 1
	for i := range out {
		v += UnZigZag(payload & mask)
		payload >>= b
		out[i] = v
	}
	return v, true
}

// s8bPerWord[w] is how many values of bit length w one word holds when every
// value packed with them is as wide.
var s8bPerWord = func() (p [61]int) {
	for w := range p {
		for s := 0; s < 16; s++ {
			if s8bBits[s] >= uint8(w) {
				p[w] = s8bN[s]
				break
			}
		}
	}
	return p
}()

// intEnc builds the EncInt form one value at a time. It packs a simple8b
// word as soon as later values cannot change the greedy choice, so pending
// holds few values except in long runs of zeros, and the result is the same
// as AppendInts over every value.
type intEnc struct {
	n     int
	first int64
	prev  int64
	words []uint64
	pend  []uint64
	wide  uint8 // bit length of the widest pending value
	esc   bool  // deltas are kept as varints in escb
	escb  []byte
}

func (e *intEnc) reset() {
	e.n, e.first, e.prev = 0, 0, 0
	e.words = e.words[:0]
	e.pend = e.pend[:0]
	e.wide = 0
	e.esc = false
	e.escb = e.escb[:0]
}

func (e *intEnc) add(v int64) {
	if e.n == 0 {
		e.first, e.prev, e.n = v, v, 1
		return
	}
	d := v - e.prev
	e.prev = v
	e.n++
	if e.esc {
		e.escb = binary.AppendVarint(e.escb, d)
		return
	}
	z := ZigZag(d)
	if z > s8bMaxValue {
		e.escape()
		e.escb = binary.AppendVarint(e.escb, d)
		return
	}
	e.pend = append(e.pend, z)
	e.wide = max(e.wide, uint8(bits.Len64(z)))
	for s8bReady(len(e.pend), e.wide) {
		w, k := s8bPackWord(e.pend)
		e.words = append(e.words, w)
		e.pend = e.pend[:copy(e.pend, e.pend[k:])]
		e.wide = 0
		for _, p := range e.pend {
			e.wide = max(e.wide, uint8(bits.Len64(p)))
		}
	}
}

// escape moves the deltas packed so far to the varint form.
func (e *intEnc) escape() {
	zz, _ := Simple8bUnpack(nil, e.words)
	zz = append(zz, e.pend...)
	for _, z := range zz {
		e.escb = binary.AppendVarint(e.escb, UnZigZag(z))
	}
	e.esc = true
	e.words = e.words[:0]
	e.pend = e.pend[:0]
	e.wide = 0
}

// size estimates the encoded length. Packed words count exactly; pending
// values count as if they all shared the widest one's selector.
func (e *intEnc) size() int {
	if e.n == 0 {
		return 0
	}
	s := varintLen(e.first)
	if e.esc {
		return s + 1 + len(e.escb)
	}
	w := len(e.words)
	if p := len(e.pend); p > 0 {
		per := s8bPerWord[e.wide]
		w += (p + per - 1) / per
	}
	return s + uvarintLen(uint64(w)) + 8*w
}

// appendTo appends the encoded form without changing e.
func (e *intEnc) appendTo(dst []byte) []byte {
	if e.n == 0 {
		return dst
	}
	dst = binary.AppendVarint(dst, e.first)
	if e.esc {
		dst = append(dst, 0)
		return append(dst, e.escb...)
	}
	var buf [64]uint64
	tail := buf[:0]
	for p := e.pend; len(p) > 0; {
		w, k := s8bPackWord(p)
		tail = append(tail, w)
		p = p[k:]
	}
	dst = binary.AppendUvarint(dst, uint64(len(e.words)+len(tail)))
	for _, w := range e.words {
		dst = binary.LittleEndian.AppendUint64(dst, w)
	}
	for _, w := range tail {
		dst = binary.LittleEndian.AppendUint64(dst, w)
	}
	return dst
}

// values appends the values added so far to dst.
func (e *intEnc) values(dst []int64) []int64 {
	out, err := DecodeInts(dst, e.appendTo(nil), e.n)
	if err != nil {
		panic("tscodec: intEnc cannot decode its own bytes")
	}
	return out
}

func uvarintLen(u uint64) int { return (bits.Len64(u|1) + 6) / 7 }

func varintLen(v int64) int { return uvarintLen(ZigZag(v)) }
