// Copied from Prometheus tsdb/chunkenc/xor.go, the value half: xorWrite,
// xorRead and the first-value handling of xorAppender.Append and
// xorIterator.Next
// (https://github.com/prometheus/prometheus/blob/main/tsdb/chunkenc/xor.go,
// fetched 2026-10-20), licensed under the Apache License, Version 2.0: see
// LICENSE-prometheus.txt and NOTICE-prometheus.txt in this directory.
// Prometheus took the code from github.com/dgryski/go-tsz, licensed under the
// BSD 2-Clause licence quoted below and in NOTICE-go-tsz.txt.
//
// Modified by NilDB: values are encoded on their own, without timestamps or a
// sample count; the encoder is incremental (floatEnc) and also runs in batch
// (AppendFloats); DecodeFloats decodes n values at once; xorRead refuses a
// leading-zero count plus significant-bit count above 64 and a reuse of
// leading and trailing zeros before any were set, and DecodeFloats refuses
// short or trailing input, all with ErrCorrupt.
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
	"math"
	"math/bits"
	"slices"
)

// EncFloat layout: the first value's 64 bits, then per later value '0' when
// it equals the previous value, '10' and the significant bits of the XOR
// when they fit the previous leading and trailing zero counts, or '11', 5
// bits of leading zeros, 6 bits of significant-bit count (0 means 64) and
// the significant bits. Most significant bit first, last byte padded with
// zero bits. Zero values write nothing.

// floatEnc encodes doubles one at a time.
type floatEnc struct {
	n        int
	b        bstream
	v        float64
	leading  uint8
	trailing uint8
}

func (e *floatEnc) reset() {
	e.n = 0
	e.b.stream = e.b.stream[:0]
	e.b.count = 0
	e.v, e.leading, e.trailing = 0, 0, 0
}

func (e *floatEnc) add(v float64) {
	if e.n == 0 {
		e.b.writeBits(math.Float64bits(v), 64)
		e.leading = 0xff
	} else {
		xorWrite(&e.b, v, e.v, &e.leading, &e.trailing)
	}
	e.v = v
	e.n++
}

func (e *floatEnc) size() int { return len(e.b.stream) }

func (e *floatEnc) appendTo(dst []byte) []byte { return append(dst, e.b.stream...) }

// AppendFloats appends the EncFloat form of v to dst.
func AppendFloats(dst []byte, v []float64) []byte {
	if len(v) == 0 {
		return dst
	}
	e := floatEnc{b: bstream{stream: dst}}
	for _, x := range v {
		e.add(x)
	}
	return e.b.stream
}

// DecodeFloats appends n values decoded from the EncFloat bytes src to
// dst. src must hold exactly n values.
func DecodeFloats(dst []float64, src []byte, n int) ([]float64, error) {
	if n <= 0 {
		if n < 0 || len(src) != 0 {
			return dst, ErrCorrupt
		}
		return dst, nil
	}
	// 64 bits for the first value, then at least one bit per value.
	if len(src) < 8 || n-1 > 8*(len(src)-8) {
		return dst, ErrCorrupt
	}
	base := len(dst)
	dst = slices.Grow(dst, n)[:base+n]
	out := dst[base:]
	br := newBReader(src)
	first, err := br.readBits(64)
	if err != nil {
		return dst[:base], ErrCorrupt
	}
	val := math.Float64frombits(first)
	out[0] = val
	leading, trailing := uint8(0xff), uint8(0)
	for i := 1; i < n; i++ {
		// Fast path: an unchanged value is a single 0 bit.
		if br.valid > 0 && (br.buffer>>(br.valid-1))&1 == 0 {
			br.valid--
			out[i] = val
			continue
		}
		if err := xorRead(&br, &val, &leading, &trailing); err != nil {
			return dst[:base], ErrCorrupt
		}
		out[i] = val
	}
	if (br.bitsRead()+7)/8 != len(src) {
		return dst[:base], ErrCorrupt
	}
	return dst, nil
}

func xorWrite(b *bstream, newValue, currentValue float64, leading, trailing *uint8) {
	delta := math.Float64bits(newValue) ^ math.Float64bits(currentValue)

	if delta == 0 {
		b.writeBit(zero)
		return
	}
	b.writeBit(one)

	newLeading := uint8(bits.LeadingZeros64(delta))
	newTrailing := uint8(bits.TrailingZeros64(delta))

	// Clamp number of leading zeros to avoid overflow when encoding.
	if newLeading >= 32 {
		newLeading = 31
	}

	if *leading != 0xff && newLeading >= *leading && newTrailing >= *trailing {
		// In this case, we stick with the current leading/trailing.
		b.writeBit(zero)
		b.writeBits(delta>>*trailing, 64-int(*leading)-int(*trailing))
		return
	}

	// Update leading/trailing for the caller.
	*leading, *trailing = newLeading, newTrailing

	b.writeBit(one)
	b.writeBits(uint64(newLeading), 5)

	// Note that if newLeading == newTrailing == 0, then sigbits == 64. But
	// that value doesn't actually fit into the 6 bits we have.  Luckily, we
	// never need to encode 0 significant bits, since that would put us in
	// the other case (vdelta == 0).  So instead we write out a 0 and adjust
	// it back to 64 on unpacking.
	sigbits := 64 - newLeading - newTrailing
	b.writeBits(uint64(sigbits), 6)
	b.writeBits(delta>>newTrailing, int(sigbits))
}

func xorRead(br *bstreamReader, value *float64, leading, trailing *uint8) error {
	bit, err := br.readBitFast()
	if err != nil {
		bit, err = br.readBit()
	}
	if err != nil {
		return err
	}
	if bit == zero {
		return nil
	}
	bit, err = br.readBitFast()
	if err != nil {
		bit, err = br.readBit()
	}
	if err != nil {
		return err
	}

	var (
		bits                           uint64
		newLeading, newTrailing, mbits uint8
	)

	if bit == zero {
		// Reuse leading/trailing zero bits.
		if *leading == 0xff {
			return ErrCorrupt
		}
		newLeading, newTrailing = *leading, *trailing
		mbits = 64 - newLeading - newTrailing
	} else {
		bits, err = br.readBitsFast(5)
		if err != nil {
			bits, err = br.readBits(5)
		}
		if err != nil {
			return err
		}
		newLeading = uint8(bits)

		bits, err = br.readBitsFast(6)
		if err != nil {
			bits, err = br.readBits(6)
		}
		if err != nil {
			return err
		}
		mbits = uint8(bits)
		// 0 significant bits here means we overflowed and we actually
		// need 64; see comment in xrWrite.
		if mbits == 0 {
			mbits = 64
		}
		if int(newLeading)+int(mbits) > 64 {
			return ErrCorrupt
		}
		newTrailing = 64 - newLeading - mbits
		// Update leading/trailing zero bits for the caller.
		*leading, *trailing = newLeading, newTrailing
	}
	bits, err = br.readBitsFast(mbits)
	if err != nil {
		bits, err = br.readBits(mbits)
	}
	if err != nil {
		return err
	}
	vbits := math.Float64bits(*value)
	vbits ^= bits << newTrailing
	*value = math.Float64frombits(vbits)
	return nil
}
