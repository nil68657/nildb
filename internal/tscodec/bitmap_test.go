package tscodec

import (
	"math/rand/v2"
	"testing"
)

func TestBitmap(t *testing.T) {
	var b Bitmap
	if b.Get(0) || b.Get(-1) || b.Count(100) != 0 {
		t.Fatal("empty bitmap has bits")
	}
	r := rand.New(rand.NewPCG(1, 2))
	want := make([]bool, 300)
	for range 120 {
		i := r.IntN(len(want))
		want[i] = true
		b.Set(i)
	}
	count := 0
	for i, w := range want {
		if b.Get(i) != w {
			t.Fatalf("Get(%d) = %v", i, !w)
		}
		if b.Count(i) != count {
			t.Fatalf("Count(%d) = %d, want %d", i, b.Count(i), count)
		}
		if w {
			count++
		}
	}
	if b.Count(1<<20) != count || b.Count(-3) != 0 || b.Get(1<<20) {
		t.Fatal("Count or Get past the end")
	}
}

func TestBitmapSetRange(t *testing.T) {
	for lo := 0; lo < 140; lo += 7 {
		for hi := lo; hi < 200; hi += 11 {
			b := zeroBitmap(nil, 200)
			b.setRange(lo, hi)
			for i := range 200 {
				if b.Get(i) != (i >= lo && i < hi) {
					t.Fatalf("setRange(%d, %d): bit %d = %v", lo, hi, i, b.Get(i))
				}
			}
		}
	}
	b := zeroBitmap(nil, 64)
	b.setRange(0, 64)
	z := zeroBitmap(b, 64)
	if &z[0] != &b[0] || z.Count(64) != 0 {
		t.Fatal("zeroBitmap did not reuse and clear its argument")
	}
}
