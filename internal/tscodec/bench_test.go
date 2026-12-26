package tscodec

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Benchmarks over L11 M7's data (size_test.go). Each reports B/pt, the
// encoded bytes per sample, and ns/pt, the time per sample.

type benchPart struct {
	h    Header
	body []byte
}

// encodeM7 encodes the walks narrow (fields == 1, doubles) or wide
// (fields == m7Fields, int64s) in 1-hour parts and returns the parts, the
// body bytes and the samples.
func encodeM7(b *Builder, walks [][]int64, ts []int64, fields int, keep bool) ([]benchPart, int, int) {
	var parts []benchPart
	bytes, samples := 0, 0
	vals := make([]FieldValue, fields)
	for f := range vals {
		typ := bson.TypeInt64
		if fields == 1 {
			typ = bson.TypeDouble
		}
		vals[f] = FieldValue{Field: uint32(f + 1), V: bson.RawValue{Type: typ, Value: make([]byte, 8)}}
	}
	finish := func() {
		h, body, err := b.Finish(0)
		if err != nil {
			panic(err)
		}
		bytes += len(body)
		if keep {
			parts = append(parts, benchPart{h, body})
		}
		b.Reset()
	}
	for e := 0; e < len(walks); e += fields {
		window := int64(math.MinInt64)
		for i, t := range ts {
			if w := t - t%m7Window; b.Rows() > 0 && (w != window || b.Full(m7Cap)) {
				finish()
				window = w
			} else if b.Rows() == 0 {
				window = w
			}
			for f := range vals {
				if fields == 1 {
					binary.LittleEndian.PutUint64(vals[f].V.Value, math.Float64bits(float64(walks[e][i])))
				} else {
					binary.LittleEndian.PutUint64(vals[f].V.Value, uint64(walks[e+f][i]))
				}
			}
			b.Add(t, vals)
			samples += fields
		}
		finish()
	}
	return parts, bytes, samples
}

func report(b *testing.B, bytes, samples int) {
	b.ReportMetric(float64(bytes)/float64(samples), "B/pt")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(samples), "ns/pt")
}

func BenchmarkEncodeNarrow(b *testing.B) { benchEncode(b, 1) }
func BenchmarkEncodeWide(b *testing.B)   { benchEncode(b, m7Fields) }

func benchEncode(b *testing.B, fields int) {
	walks, ts := m7Data()
	bld := NewBuilder()
	var bytes, samples int
	for b.Loop() {
		_, bytes, samples = encodeM7(bld, walks, ts, fields, false)
	}
	report(b, bytes, samples)
}

func BenchmarkDecodeNarrow(b *testing.B) { benchDecode(b, 1) }
func BenchmarkDecodeWide(b *testing.B)   { benchDecode(b, m7Fields) }

func benchDecode(b *testing.B, fields int) {
	walks, ts := m7Data()
	parts, bytes, samples := encodeM7(NewBuilder(), walks, ts, fields, true)
	var blk Block
	for b.Loop() {
		for i := range parts {
			if err := Decode(&parts[i].h, parts[i].body, nil, &blk); err != nil {
				b.Fatal(err)
			}
		}
	}
	report(b, bytes, samples)
}

// windows splits M7's times into 1-hour windows of 360 samples.
func windows(ts []int64) [][]int64 {
	var out [][]int64
	for lo := 0; lo < len(ts); lo += 360 {
		out = append(out, ts[lo:min(lo+360, len(ts))])
	}
	return out
}

func BenchmarkTimesExact(b *testing.B) {
	_, ts := m7Data()
	benchTimes(b, windows(ts))
}

func BenchmarkTimesJittered(b *testing.B) {
	_, ts := m7Data()
	benchTimes(b, windows(jitterTimes(rand.New(rand.NewPCG(2, 999)), ts)))
}

func benchTimes(b *testing.B, ws [][]int64) {
	encs := make([][]byte, len(ws))
	bytes, samples := 0, 0
	for i, w := range ws {
		encs[i] = AppendTimes(nil, w)
		bytes += len(encs[i])
		samples += len(w)
	}
	b.Run("append", func(b *testing.B) {
		var dst []byte
		for b.Loop() {
			for _, w := range ws {
				dst = AppendTimes(dst[:0], w)
			}
		}
		report(b, bytes, samples)
	})
	b.Run("decode", func(b *testing.B) {
		var dst []int64
		for b.Loop() {
			for i, e := range encs {
				var err error
				if dst, err = DecodeTimes(dst[:0], e, len(ws[i])); err != nil {
					b.Fatal(err)
				}
			}
		}
		report(b, bytes, samples)
	})
}

func BenchmarkIntsWalk(b *testing.B) {
	walks, _ := m7Data()
	var ws [][]int64
	for _, w := range walks[:100] {
		ws = append(ws, windows(w)...)
	}
	encs := make([][]byte, len(ws))
	bytes, samples := 0, 0
	for i, w := range ws {
		encs[i] = AppendInts(nil, w)
		bytes += len(encs[i])
		samples += len(w)
	}
	b.Run("append", func(b *testing.B) {
		var dst []byte
		for b.Loop() {
			for _, w := range ws {
				dst = AppendInts(dst[:0], w)
			}
		}
		report(b, bytes, samples)
	})
	b.Run("decode", func(b *testing.B) {
		var dst []int64
		for b.Loop() {
			for i, e := range encs {
				var err error
				if dst, err = DecodeInts(dst[:0], e, len(ws[i])); err != nil {
					b.Fatal(err)
				}
			}
		}
		report(b, bytes, samples)
	})
}

func BenchmarkFloatsWalk(b *testing.B) {
	walks, _ := m7Data()
	var ws [][]float64
	for _, w := range walks[:100] {
		for _, iw := range windows(w) {
			f := make([]float64, len(iw))
			for i, v := range iw {
				f[i] = float64(v)
			}
			ws = append(ws, f)
		}
	}
	encs := make([][]byte, len(ws))
	bytes, samples := 0, 0
	for i, w := range ws {
		encs[i] = AppendFloats(nil, w)
		bytes += len(encs[i])
		samples += len(w)
	}
	b.Run("append", func(b *testing.B) {
		var dst []byte
		for b.Loop() {
			for _, w := range ws {
				dst = AppendFloats(dst[:0], w)
			}
		}
		report(b, bytes, samples)
	})
	b.Run("decode", func(b *testing.B) {
		var dst []float64
		for b.Loop() {
			for i, e := range encs {
				var err error
				if dst, err = DecodeFloats(dst[:0], e, len(ws[i])); err != nil {
					b.Fatal(err)
				}
			}
		}
		report(b, bytes, samples)
	})
}

// BenchmarkAppenderNarrow fills one tail segment per series window, as
// after-commit tail updates do, and decodes it, as a TS.RANGE does.
func BenchmarkAppenderNarrow(b *testing.B) {
	walks, ts := m7Data()
	walks = walks[:100]
	val := make([]byte, 8)
	vals := []FieldValue{{Field: 1, V: bson.RawValue{Type: bson.TypeDouble, Value: val}}}
	samples := len(walks) * len(ts)
	var bytes int
	b.Run("add", func(b *testing.B) {
		for b.Loop() {
			bytes = 0
			for _, w := range walks {
				for lo := 0; lo < len(ts); lo += 360 {
					a := NewAppender()
					for i := lo; i < lo+360; i++ {
						binary.LittleEndian.PutUint64(val, math.Float64bits(float64(w[i])))
						a.Add(ts[i], vals)
					}
					bytes += a.Bytes()
				}
			}
		}
		report(b, bytes, samples)
	})
	var apps []*Appender
	for _, w := range walks {
		for lo := 0; lo < len(ts); lo += 360 {
			a := NewAppender()
			for i := lo; i < lo+360; i++ {
				binary.LittleEndian.PutUint64(val, math.Float64bits(float64(w[i])))
				a.Add(ts[i], vals)
			}
			apps = append(apps, a)
		}
	}
	b.Run("decode", func(b *testing.B) {
		var blk Block
		for b.Loop() {
			for _, a := range apps {
				if err := a.Decode(nil, &blk); err != nil {
					b.Fatal(err)
				}
			}
		}
		report(b, bytes, samples)
	})
}
