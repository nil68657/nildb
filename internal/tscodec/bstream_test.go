package tscodec

import (
	"io"
	"math/rand/v2"
	"testing"
)

func TestBstreamRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for range 200 {
		type item struct {
			v uint64
			n int
		}
		var items []item
		var w bstream
		total := 0
		for range r.IntN(300) {
			n := 1 + r.IntN(64)
			v := r.Uint64()
			if n < 64 {
				v &= 1<<uint(n) - 1
			}
			if n == 1 && r.IntN(2) == 0 {
				w.writeBit(v == 1)
			} else {
				w.writeBits(v, n)
			}
			items = append(items, item{v, n})
			total += n
		}
		if len(w.stream) != (total+7)/8 {
			t.Fatalf("%d bits in %d bytes", total, len(w.stream))
		}
		br := newBReader(w.stream)
		for i, it := range items {
			var got uint64
			if it.n == 1 && i%2 == 0 {
				b, err := br.readBit()
				if err != nil {
					t.Fatal(err)
				}
				if b {
					got = 1
				}
			} else {
				var err error
				if got, err = br.readBits(uint8(it.n)); err != nil {
					t.Fatalf("item %d: %v", i, err)
				}
			}
			if got != it.v {
				t.Fatalf("item %d of %d bits: %x, want %x", i, it.n, got, it.v)
			}
		}
		if br.bitsRead() != total {
			t.Fatalf("bitsRead %d, wrote %d", br.bitsRead(), total)
		}
	}
}

func TestBstreamReadPastEnd(t *testing.T) {
	var w bstream
	w.writeBits(0x1ff, 9)
	br := newBReader(w.stream)
	if _, err := br.readBits(9); err != nil {
		t.Fatal(err)
	}
	// Seven padding bits remain; asking for more than that must fail.
	if _, err := br.readBits(8); err != io.EOF {
		t.Fatalf("read across the end: %v", err)
	}
	br = newBReader([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	if _, err := br.readBits(60); err != nil {
		t.Fatal(err)
	}
	if _, err := br.readBits(20); err != io.EOF {
		t.Fatalf("read of 20 bits with 12 left: %v", err)
	}
	empty := newBReader(nil)
	if _, err := empty.readBit(); err != io.EOF {
		t.Fatalf("readBit of an empty stream: %v", err)
	}
}
