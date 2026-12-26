package tscodec

import (
	"math/rand/v2"
	"runtime/metrics"
	"slices"
	"strings"
	"testing"
)

// The fuzz targets check that no input makes a decoder panic or allocate
// more than fuzzAllocLimit, and that whatever a decoder accepts encodes
// back to something it decodes to the same values.

const fuzzAllocLimit = 64 << 20

var allocSample = []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}

// checkAlloc runs f and fails when it allocated more than fuzzAllocLimit.
func checkAlloc(t *testing.T, f func()) {
	t.Helper()
	metrics.Read(allocSample)
	before := allocSample[0].Value.Uint64()
	f()
	metrics.Read(allocSample)
	if d := allocSample[0].Value.Uint64() - before; d > fuzzAllocLimit {
		t.Fatalf("allocated %d bytes", d)
	}
}

func seedTimes(f *testing.F) {
	r := rand.New(rand.NewPCG(31, 32))
	for _, ts := range timeCases(r) {
		f.Add(AppendTimes(nil, ts[:min(len(ts), 300)]), min(len(ts), 300))
	}
}

func FuzzDecodeTimes(f *testing.F) {
	seedTimes(f)
	f.Fuzz(func(t *testing.T, src []byte, n int) {
		checkAlloc(t, func() {
			out, err := DecodeTimes(nil, src, n)
			if err != nil {
				return
			}
			if len(out) != n {
				t.Fatalf("%d times for n = %d", len(out), n)
			}
			again, err := DecodeTimes(nil, AppendTimes(nil, out), n)
			if err != nil || !slices.Equal(again, out) {
				t.Fatalf("re-encoding differs: %v", err)
			}
		})
	})
}

func FuzzDecodeInts(f *testing.F) {
	r := rand.New(rand.NewPCG(33, 34))
	for _, v := range intCases(r) {
		v = v[:min(len(v), 300)]
		f.Add(AppendInts(nil, v), len(v))
	}
	f.Fuzz(func(t *testing.T, src []byte, n int) {
		checkAlloc(t, func() {
			out, err := DecodeInts(nil, src, n)
			if err != nil {
				return
			}
			if len(out) != n {
				t.Fatalf("%d values for n = %d", len(out), n)
			}
			again, err := DecodeInts(nil, AppendInts(nil, out), n)
			if err != nil || !slices.Equal(again, out) {
				t.Fatalf("re-encoding differs: %v", err)
			}
		})
	})
}

func FuzzDecodeFloats(f *testing.F) {
	r := rand.New(rand.NewPCG(35, 36))
	for _, v := range floatCases(r) {
		v = v[:min(len(v), 300)]
		f.Add(AppendFloats(nil, v), len(v))
	}
	f.Fuzz(func(t *testing.T, src []byte, n int) {
		checkAlloc(t, func() {
			out, err := DecodeFloats(nil, src, n)
			if err != nil {
				return
			}
			if len(out) != n {
				t.Fatalf("%d values for n = %d", len(out), n)
			}
			again, err := DecodeFloats(nil, AppendFloats(nil, out), n)
			if err != nil || !sameBits(again, out) {
				t.Fatalf("re-encoding differs: %v", err)
			}
		})
	})
}

// seedParts adds headers and bodies of random parts, and of parts whose
// string columns give each form of string summary: exact, five or more
// values, and long values with a cut minimum, a cut maximum or both.
func seedParts(add func(h Header, body []byte)) {
	r := rand.New(rand.NewPCG(37, 38))
	add(buildFuzzPart(goldenRows))
	for range 8 {
		add(buildFuzzPart(randomRows(r, 1+r.IntN(40))))
	}
	long := strings.Repeat("s", MaxStrStatBytes+3)
	for _, vals := range [][]string{
		{"cpu", "cpu", "cpu"},
		{"e", "b", "a", "d", "c", "f"},
		{long, "a"},
		{"z", "a" + long},
		{long, long},
	} {
		var rows []testRow
		for i, v := range vals {
			rows = append(rows, testRow{int64(i), []FieldValue{fv(1, rvString(v)), fv(2, rvInt64(int64(i)))}})
		}
		add(buildFuzzPart(rows))
	}
}

func buildFuzzPart(rows []testRow) (Header, []byte) {
	b := NewBuilder()
	for _, r := range rows {
		b.Add(r.ts, r.vals)
	}
	h, body, err := b.Finish(3)
	if err != nil {
		panic(err)
	}
	return h, body
}

func FuzzParseHeader(f *testing.F) {
	seedParts(func(h Header, _ []byte) { f.Add(h.Append(nil)) })
	f.Fuzz(func(t *testing.T, src []byte) {
		checkAlloc(t, func() {
			var h Header
			if ParseHeader(src, &h) != nil {
				return
			}
			enc := h.Append(nil)
			var h2 Header
			if err := ParseHeader(enc, &h2); err != nil {
				t.Fatalf("an accepted header does not parse after Append: %v", err)
			}
			if string(h2.Append(nil)) != string(enc) {
				t.Fatal("Append is not stable")
			}
		})
	})
}

func FuzzDecode(f *testing.F) {
	seedParts(func(h Header, body []byte) { f.Add(h.Append(nil), body, byte(0)) })
	f.Fuzz(func(t *testing.T, hdr, body []byte, sel byte) {
		checkAlloc(t, func() {
			var h Header
			if ParseHeader(hdr, &h) != nil {
				return
			}
			var fields []uint32
			if sel != 0 {
				fields = []uint32{}
				for i := range 8 {
					if sel&(1<<i) != 0 {
						fields = append(fields, uint32(i))
					}
				}
			}
			var b Block
			for _, check := range []func() error{
				func() error { return Decode(&h, body, fields, &b) },
				// Past the CRC, so the fuzzer reaches the column decoders.
				func() error { return decodeBody(&h, body, fields, &b) },
			} {
				if check() != nil {
					if b.N != 0 || len(b.Cols) != 0 {
						t.Fatal("a failed decode left rows")
					}
					continue
				}
				if b.N != int(h.Rows) || len(b.Time) != b.N {
					t.Fatalf("%d rows for a %d-row header", b.N, h.Rows)
				}
				for i := 1; i < b.N; i++ {
					if b.Time[i] < b.Time[i-1] {
						t.Fatal("times out of order")
					}
				}
				for ci := range b.Cols {
					checkColumn(t, &b.Cols[ci], b.N)
					for r := range b.N {
						if v := b.Value(ci, r); v.Type != 0 && !validValue(v.Type, v.Value) {
							t.Fatalf("decoded an invalid value %v %x", v.Type, v.Value)
						}
					}
				}
			}
		})
	})
}

func FuzzParseHeadRow(f *testing.F) {
	f.Add(AppendHeadRow(nil, []FieldValue{fv(1, rvDouble(1.5))}))
	f.Add(AppendDeleteMarker(nil, -5))
	for _, r := range randomRows(rand.New(rand.NewPCG(39, 40)), 8) {
		f.Add(AppendHeadRow(nil, r.vals))
	}
	f.Fuzz(func(t *testing.T, src []byte) {
		checkAlloc(t, func() {
			kind, out, to, err := ParseHeadRow(src, nil)
			if err != nil {
				return
			}
			if kind == RowDelete {
				if string(AppendDeleteMarker(nil, to)) != string(src) {
					t.Fatal("marker does not re-encode to its bytes")
				}
				return
			}
			for _, v := range out {
				if !validValue(v.V.Type, v.V.Value) {
					t.Fatalf("parsed an invalid value %v %x", v.V.Type, v.V.Value)
				}
			}
			kind2, out2, _, err := ParseHeadRow(AppendHeadRow(nil, out), nil)
			if err != nil || kind2 != RowSample || len(out2) != len(out) {
				t.Fatalf("re-encoded row: %v", err)
			}
			for i := range out {
				if out2[i].Field != out[i].Field || out2[i].V.Type != out[i].V.Type || string(out2[i].V.Value) != string(out[i].V.Value) {
					t.Fatalf("value %d differs after re-encoding", i)
				}
			}
		})
	})
}
