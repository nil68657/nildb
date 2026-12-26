// Copied from Prometheus tsdb/chunkenc/xor.go, the timestamp half of
// xorAppender.Append and xorIterator.Next
// (https://github.com/prometheus/prometheus/blob/main/tsdb/chunkenc/xor.go,
// fetched 2026-10-20), licensed under the Apache License, Version 2.0: see
// LICENSE-prometheus.txt and NOTICE-prometheus.txt in this directory.
// Prometheus took the code from github.com/dgryski/go-tsz, licensed under the
// BSD 2-Clause licence quoted below and in NOTICE-go-tsz.txt.
//
// Modified by NilDB: timestamps are encoded on their own, without the value
// stream and without the 2-byte sample count; the first delta is a zigzag
// varint (binary.AppendVarint) where Prometheus wrote a uvarint, so a part
// may hold equal or decreasing times; the encoder is incremental (timeEnc)
// and also runs in batch (AppendTimes); DecodeTimes decodes n values at once
// and refuses short or trailing input with ErrCorrupt.
//
// The original notices follow.
//
// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// The code in this file was largely written by Damian Gryski as part of
// https://github.com/dgryski/go-tsz and published under the license below.
// It was modified to accommodate reading from byte slices without modifying
// the underlying bytes, which would panic when reading from mmapped
// read-only byte slices.
//
// Copyright (c) 2015,2016 Damian Gryski <damian@gryski.com>
// All rights reserved.
//
// Redistribution and use in source and binary forms, with or without
// modification, are permitted provided that the following conditions are met:
//
// * Redistributions of source code must retain the above copyright notice,
// this list of conditions and the following disclaimer.
//
// * Redistributions in binary form must reproduce the above copyright notice,
// this list of conditions and the following disclaimer in the documentation
// and/or other materials provided with the distribution.
//
// THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
// ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
// WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
// DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
// FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
// DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
// SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
// CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
// OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
// OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

package tscodec

import (
	"encoding/binary"
	"slices"
)

// EncTime layout: | first ts (zv) | first delta (zv) | delta-of-delta bits |.
// One value writes only the first ts; zero values write nothing. Each later
// delta-of-delta takes '0' for 0, then '10' + 14 bits, '110' + 17 bits,
// '1110' + 20 bits or '1111' + 64 bits, most significant bit first, and the
// last byte is padded with zero bits.

// timeEnc encodes timestamps one at a time.
type timeEnc struct {
	n      int
	head   []byte // first ts and first delta
	b      bstream
	t      int64
	tDelta uint64
}

func (e *timeEnc) reset() {
	e.n = 0
	e.head = e.head[:0]
	e.b.stream = e.b.stream[:0]
	e.b.count = 0
	e.t, e.tDelta = 0, 0
}

func (e *timeEnc) add(t int64) {
	switch e.n {
	case 0:
		e.head = binary.AppendVarint(e.head, t)
	case 1:
		e.tDelta = uint64(t - e.t)
		e.head = binary.AppendVarint(e.head, int64(e.tDelta))
	default:
		tDelta := uint64(t - e.t)
		writeDoD(&e.b, int64(tDelta-e.tDelta))
		e.tDelta = tDelta
	}
	e.t = t
	e.n++
}

// writeDoD writes one delta-of-delta in Prometheus' buckets.
func writeDoD(b *bstream, dod int64) {
	switch {
	case dod == 0:
		b.writeBit(zero)
	case bitRange(dod, 14):
		b.writeBits(0b10, 2)
		b.writeBits(uint64(dod), 14)
	case bitRange(dod, 17):
		b.writeBits(0b110, 3)
		b.writeBits(uint64(dod), 17)
	case bitRange(dod, 20):
		b.writeBits(0b1110, 4)
		b.writeBits(uint64(dod), 20)
	default:
		b.writeBits(0b1111, 4)
		b.writeBits(uint64(dod), 64)
	}
}

// bitRange returns whether the given integer can be represented by nbits.
// See docs/bstream.md.
func bitRange(x int64, nbits uint8) bool {
	return -((1<<(nbits-1))-1) <= x && x <= 1<<(nbits-1)
}

func (e *timeEnc) size() int { return len(e.head) + len(e.b.stream) }

func (e *timeEnc) appendTo(dst []byte) []byte {
	dst = append(dst, e.head...)
	return append(dst, e.b.stream...)
}

// AppendTimes appends the EncTime form of ts to dst. The times may come in
// any order; a time-ordered part with a steady interval costs one bit per
// time after the second.
func AppendTimes(dst []byte, ts []int64) []byte {
	if len(ts) == 0 {
		return dst
	}
	dst = binary.AppendVarint(dst, ts[0])
	if len(ts) == 1 {
		return dst
	}
	tDelta := uint64(ts[1] - ts[0])
	dst = binary.AppendVarint(dst, int64(tDelta))
	b := bstream{stream: dst}
	for i := 2; i < len(ts); i++ {
		d := uint64(ts[i] - ts[i-1])
		writeDoD(&b, int64(d-tDelta))
		tDelta = d
	}
	return b.stream
}

// DecodeTimes appends n times decoded from src to dst. src must hold
// exactly n times.
func DecodeTimes(dst []int64, src []byte, n int) ([]int64, error) {
	if n <= 0 {
		if n < 0 || len(src) != 0 {
			return dst, ErrCorrupt
		}
		return dst, nil
	}
	t, k := binary.Varint(src)
	if k <= 0 {
		return dst, ErrCorrupt
	}
	src = src[k:]
	if n == 1 {
		if len(src) != 0 {
			return dst, ErrCorrupt
		}
		return append(dst, t), nil
	}
	d, k := binary.Varint(src)
	if k <= 0 {
		return dst, ErrCorrupt
	}
	src = src[k:]
	// Every time after the second takes at least one bit.
	if n-2 > 8*len(src) {
		return dst, ErrCorrupt
	}
	base := len(dst)
	dst = slices.Grow(dst, n)[:base+n]
	out := dst[base:]
	out[0] = t
	tDelta := uint64(d)
	t += d
	out[1] = t

	br := newBReader(src)
	for i := 2; i < n; i++ {
		// Fast path: a delta-of-delta of 0 is a single 0 bit.
		if br.valid > 0 && (br.buffer>>(br.valid-1))&1 == 0 {
			br.valid--
			t += int64(tDelta)
			out[i] = t
			continue
		}
		var d byte
		for range 4 {
			d <<= 1
			bit, err := br.readBitFast()
			if err != nil {
				bit, err = br.readBit()
			}
			if err != nil {
				return dst[:base], ErrCorrupt
			}
			if bit == zero {
				break
			}
			d |= 1
		}
		var sz uint8
		var dod int64
		switch d {
		case 0b0:
			// dod == 0
		case 0b10:
			sz = 14
		case 0b110:
			sz = 17
		case 0b1110:
			sz = 20
		case 0b1111:
			bits, err := br.readBits(64)
			if err != nil {
				return dst[:base], ErrCorrupt
			}
			dod = int64(bits)
		}
		if sz != 0 {
			bits, err := br.readBitsFast(sz)
			if err != nil {
				bits, err = br.readBits(sz)
			}
			if err != nil {
				return dst[:base], ErrCorrupt
			}
			// Account for negative numbers, which come back as high unsigned numbers.
			// See docs/bstream.md.
			if bits > (1 << (sz - 1)) {
				bits -= 1 << sz
			}
			dod = int64(bits)
		}
		tDelta = uint64(int64(tDelta) + dod)
		t += int64(tDelta)
		out[i] = t
	}
	if (br.bitsRead()+7)/8 != len(src) {
		return dst[:base], ErrCorrupt
	}
	return dst, nil
}
