package tscodec

import "math/bits"

// Bitmap is a set of row indexes: bit i is bit i%64 of word i/64.
type Bitmap []uint64

// Get reports whether bit i is set. Bits past the end are clear.
func (b Bitmap) Get(i int) bool {
	w := i >> 6
	return i >= 0 && w < len(b) && b[w]&(1<<(uint(i)&63)) != 0
}

// Set sets bit i, growing b as needed. i must not be negative.
func (b *Bitmap) Set(i int) {
	w := i >> 6
	for len(*b) <= w {
		*b = append(*b, 0)
	}
	(*b)[w] |= 1 << (uint(i) & 63)
}

// Count returns how many of bits 0 to n-1 are set.
func (b Bitmap) Count(n int) int {
	if n <= 0 {
		return 0
	}
	c := 0
	full := min(n>>6, len(b))
	for _, w := range b[:full] {
		c += bits.OnesCount64(w)
	}
	if r := n & 63; r != 0 && full < len(b) && full == n>>6 {
		c += bits.OnesCount64(b[full] & (1<<uint(r) - 1))
	}
	return c
}

// zeroBitmap returns a clear bitmap with room for n bits, reusing b's memory.
func zeroBitmap(b Bitmap, n int) Bitmap {
	w := (n + 63) >> 6
	if cap(b) < w {
		return make(Bitmap, w)
	}
	b = b[:w]
	clear(b)
	return b
}

// setRange sets bits lo to hi-1.
func (b Bitmap) setRange(lo, hi int) {
	for lo < hi {
		w := lo >> 6
		off := uint(lo) & 63
		n := min(hi-lo, 64-int(off))
		var m uint64
		if n == 64 {
			m = ^uint64(0)
		} else {
			m = (1<<uint(n) - 1) << off
		}
		b[w] |= m
		lo += n
	}
}
