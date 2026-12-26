// Copied from jwilder/encoding simple8b/encoding.go
// (https://github.com/jwilder/encoding/blob/master/simple8b/encoding.go,
// fetched 2026-10-20), Copyright (c) 2015 Jason Wilder, licensed under the
// MIT licence in LICENSE-jwilder-encoding.txt in this directory.
//
// Modified by NilDB: only the selector table and the greedy packing order
// are kept, as Simple8bPack and Simple8bUnpack over []uint64 words; the
// unrolled pack and unpack functions became loops; selectors 0 and 1 hold
// runs of 240 and 120 zeros where the original held runs of ones; canPack
// checks only the n values a run selector packs, where the original
// required every remaining value to fit; Simple8bUnpack refuses a word whose
// unused bits are not zero; s8bReady is new and tells an incremental encoder
// when later values can no longer change the greedy choice of a word.
//
// The original package comment, from the source:
//
// Package simple8b implements the 64bit integer encoding algoritm as published
// by Ann and Moffat in "Index compression using 64-bit words", Softw. Pract. Exper. 2010; 40:131–147
//
// It is capable of encoding multiple integers with values betweeen 0 and to 1^60 -1, in a single word.

package tscodec

import (
	"errors"
	"math/bits"
	"slices"
)

// A simple8b word holds a 4-bit selector in its top bits and up to 60 bits
// of values below it, the first value in the lowest bits:
//
//	selector  0   1   2  3  4  5  6  7  8  9 10 11 12 13 14 15
//	bits      0   0   1  2  3  4  5  6  7  8 10 12 15 20 30 60
//	values  240 120  60 30 20 15 12 10  8  7  6  5  4  3  2  1
//
// Selectors 0 and 1 are runs of zeros. Packing is greedy: each word takes
// the first selector, in table order, whose values all fit.

// s8bMaxValue is the largest value a simple8b word can hold.
const s8bMaxValue = 1<<60 - 1

var (
	s8bN    = [16]int{240, 120, 60, 30, 20, 15, 12, 10, 8, 7, 6, 5, 4, 3, 2, 1}
	s8bBits = [16]uint8{0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 30, 60}
)

// s8bWidthAbove[L] is the widest selector holding more than L values, for
// L below 240. A pending run of L values is ready to pack once a value is
// wider than that, because no selector needing more values can still fit.
var s8bWidthAbove = func() (w [240]uint8) {
	for l := range w {
		for s := 15; s >= 0; s-- {
			if s8bN[s] > l {
				w[l] = s8bBits[s]
				break
			}
		}
	}
	return w
}()

var errS8bRange = errors.New("tscodec: simple8b value above 2^60-1")

// ZigZag maps signed to unsigned so small magnitudes stay small:
// 0, -1, 1, -2 become 0, 1, 2, 3.
func ZigZag(v int64) uint64 { return uint64(v<<1) ^ uint64(v>>63) }

// UnZigZag inverts ZigZag.
func UnZigZag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

// Simple8bPack appends the simple8b words of src to dst. Every value must be
// below 2^60.
func Simple8bPack(dst []uint64, src []uint64) ([]uint64, error) {
	for _, v := range src {
		if v > s8bMaxValue {
			return dst, errS8bRange
		}
	}
	for len(src) > 0 {
		w, n := s8bPackWord(src)
		dst = append(dst, w)
		src = src[n:]
	}
	return dst, nil
}

// s8bPackWord packs the greedy choice of values from the front of src, all
// below 2^60, into one word and reports how many it took.
func s8bPackWord(src []uint64) (uint64, int) {
	if len(src) >= 120 {
		z := 0
		for z < 240 && z < len(src) && src[z] == 0 {
			z++
		}
		if z == 240 {
			return 0, 240
		}
		if z >= 120 {
			return 1 << 60, 120
		}
	}
	// need[i] is the widest value among src[0..i].
	var need [60]uint8
	m := uint8(0)
	lim := min(len(src), 60)
	for i := range lim {
		m = max(m, uint8(bits.Len64(src[i])))
		need[i] = m
	}
	for s := 2; s < 16; s++ {
		n := s8bN[s]
		if n <= lim && need[n-1] <= s8bBits[s] {
			w := uint64(s) << 60
			b := s8bBits[s]
			for i := range n {
				w |= src[i] << (uint(i) * uint(b))
			}
			return w, n
		}
	}
	// Unreachable for values below 2^60: selector 15 holds any one of them.
	panic("tscodec: simple8b value above 2^60-1")
}

// s8bReady reports whether the greedy choice for the next word of pending
// is fixed: no selector that needs more than len(pending) values can still
// fit them, whatever values follow. widest is the bit length of the widest
// pending value.
func s8bReady(pending int, widest uint8) bool {
	return pending >= 240 || (pending > 0 && widest > s8bWidthAbove[pending])
}

// Simple8bUnpack appends the values of the simple8b words in src to dst. It
// returns ErrCorrupt for a word whose unused bits are not zero, which
// Simple8bPack never writes.
func Simple8bUnpack(dst []uint64, src []uint64) ([]uint64, error) {
	for _, w := range src {
		var err error
		if dst, err = s8bUnpackWord(dst, w); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

// s8bCount returns how many values word w holds.
func s8bCount(w uint64) int { return s8bN[w>>60] }

// s8bUnpackWord appends the values of one word to dst.
func s8bUnpackWord(dst []uint64, w uint64) ([]uint64, error) {
	sel := w >> 60
	n := s8bN[sel]
	b := uint(s8bBits[sel])
	payload := w & s8bMaxValue
	if used := uint(n) * b; used < 60 && payload>>used != 0 {
		return dst, ErrCorrupt
	}
	base := len(dst)
	dst = slices.Grow(dst, n)[:base+n]
	out := dst[base:]
	if b == 0 {
		clear(out)
		return dst, nil
	}
	mask := uint64(1)<<b - 1
	for i := range out {
		out[i] = payload & mask
		payload >>= b
	}
	return dst, nil
}
