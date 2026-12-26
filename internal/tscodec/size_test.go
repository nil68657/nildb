package tscodec

import (
	"encoding/binary"
	"encoding/json"
	"flag"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// The size gate of build plan W1.1: L11 M7's data, 1,000 series of 1,440
// TSBS cpu samples 10 s apart from a fixed seed, cut into parts as §3.4
// cuts them (one part per series per 1-hour window unless the 60 KiB
// RocksDB cap or MaxPartRows comes first), in two shapes:
//
//   - narrow: one double field per entity, the TS.* case;
//   - wide: the same 1,000 series as 100 entities of 10 int64 fields, the
//     tsbs.cpu case.
//
// Only body bytes count; W3.1 counts headers and keys. The first run
// records both values in testdata/sizes.json; later runs fail when either
// grows by more than 10%. -update-sizes records them again.
//
// The same walks with 0 to 999 ms of independent jitter on every timestamp
// are recorded and gated the same way, as the narrow Builder output and
// with the values forced to EncFloat. The plan's 1.3 B/pt ceiling for them
// cannot hold: each jittered timestamp carries log2(1000) = 9.97 bits, so
// 1.246 B per sample is the floor for the time column alone, before any
// value byte. L11's scratch Gorilla codec (tmp/research-11/scratch/
// storage-ts/gorilla.go) gives 0.963 B/pt on the exact data, matching M7's
// 0.964, and 2.66 B/pt on this jitter, not M7's 1.262.

var updateSizes = flag.Bool("update-sizes", false, "rewrite testdata/sizes.json with the measured sizes")

const (
	m7Series  = 1000
	m7Samples = 1440
	m7Step    = 10_000    // ms
	m7Window  = 3_600_000 // ms, the default span (decision A4)
	m7Cap     = 60 << 10  // RocksDB value threshold (decision A10)
	m7Fields  = 10
)

// m7Start is 2026-10-20T00:00Z, L11's start time.
var m7Start = time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC).UnixMilli()

// tsbsWalk returns n samples of one TSBS cpu field: a random walk from a
// uniform start in [0, 100) with N(0,1) steps, clamped to [0, 100] and
// truncated to int64 (L11 X15).
func tsbsWalk(r *rand.Rand, n int) []int64 {
	v := r.Float64() * 100
	out := make([]int64, n)
	for i := range out {
		v = min(100, max(0, v+r.NormFloat64()))
		out[i] = int64(v)
	}
	return out
}

// m7Data returns the 1,000 walks of M7 and their exact 10 s timestamps.
func m7Data() ([][]int64, []int64) {
	r := rand.New(rand.NewPCG(1, 1440))
	walks := make([][]int64, m7Series)
	for i := range walks {
		walks[i] = tsbsWalk(r, m7Samples)
	}
	ts := make([]int64, m7Samples)
	for i := range ts {
		ts[i] = m7Start + int64(i)*m7Step
	}
	return walks, ts
}

// jitterTimes adds 0 to 999 ms to each timestamp.
func jitterTimes(r *rand.Rand, ts []int64) []int64 {
	out := make([]int64, len(ts))
	for i, t := range ts {
		out[i] = t + r.Int64N(1000)
	}
	return out
}

// partSizer feeds rows to a Builder, cutting parts at window boundaries
// and at Full, and counts body bytes and samples.
type partSizer struct {
	t       testing.TB
	b       *Builder
	window  int64
	bytes   int
	samples int
	parts   int
	check   bool
	blk     Block
	want    [][]bson.RawValue // per row, per field, for the round-trip check
}

func newPartSizer(t testing.TB, check bool) *partSizer {
	return &partSizer{t: t, b: NewBuilder(), window: math.MinInt64, check: check}
}

func (p *partSizer) add(ts int64, vals []FieldValue) {
	w := ts - ts%m7Window
	if p.b.Rows() > 0 && (w != p.window || p.b.Full(m7Cap)) {
		p.flush()
	}
	p.window = w
	p.b.Add(ts, vals)
	p.samples += len(vals)
	if p.check {
		row := make([]bson.RawValue, len(vals))
		for i, v := range vals {
			row[i] = bson.RawValue{Type: v.V.Type, Value: append([]byte(nil), v.V.Value...)}
		}
		p.want = append(p.want, row)
	}
}

func (p *partSizer) flush() {
	if p.b.Rows() == 0 {
		return
	}
	h, body, err := p.b.Finish(0)
	if err != nil {
		p.t.Fatal(err)
	}
	p.bytes += len(body)
	p.parts++
	if p.check {
		if err := Decode(&h, body, nil, &p.blk); err != nil {
			p.t.Fatal(err)
		}
		for r, row := range p.want {
			for c, want := range row {
				got := p.blk.Value(c, r)
				if got.Type != want.Type || string(got.Value) != string(want.Value) {
					p.t.Fatalf("part %d row %d field %d: %v, want %v", p.parts, r, c, got, want)
				}
			}
		}
		p.want = p.want[:0]
	}
	p.b.Reset()
}

func (p *partSizer) bytesPerSample() float64 {
	p.flush()
	return float64(p.bytes) / float64(p.samples)
}

// narrowBPt encodes every walk as its own entity with one double field.
func narrowBPt(t testing.TB, walks [][]int64, times func(series int) []int64, check bool) float64 {
	p := newPartSizer(t, check)
	val := make([]byte, 8)
	vals := []FieldValue{{Field: 1, V: bson.RawValue{Type: bson.TypeDouble, Value: val}}}
	for s, walk := range walks {
		ts := times(s)
		for i, v := range walk {
			binary.LittleEndian.PutUint64(val, math.Float64bits(float64(v)))
			p.add(ts[i], vals)
		}
		p.flush()
	}
	return p.bytesPerSample()
}

// wideBPt encodes the walks as entities of m7Fields int64 fields.
func wideBPt(t testing.TB, walks [][]int64, ts []int64, check bool) float64 {
	p := newPartSizer(t, check)
	vals := make([]FieldValue, m7Fields)
	for f := range vals {
		vals[f] = FieldValue{Field: uint32(f + 1), V: bson.RawValue{Type: bson.TypeInt64, Value: make([]byte, 8)}}
	}
	for host := 0; host < len(walks); host += m7Fields {
		for i := range ts {
			for f := range vals {
				binary.LittleEndian.PutUint64(vals[f].V.Value, uint64(walks[host+f][i]))
			}
			p.add(ts[i], vals)
		}
		p.flush()
	}
	return p.bytesPerSample()
}

// xorBPt is the body size of narrow parts whose values are forced to
// EncFloat: L11 M7's Gorilla row (delta-of-delta times, XOR of float64(v)).
func xorBPt(walks [][]int64, times func(series int) []int64) float64 {
	total, samples := 0, 0
	for s, walk := range walks {
		ts := times(s)
		for lo := 0; lo < len(walk); {
			hi := lo
			w := ts[lo] - ts[lo]%m7Window
			for hi < len(walk) && ts[hi]-ts[hi]%m7Window == w {
				hi++
			}
			vals := make([]float64, hi-lo)
			for i := range vals {
				vals[i] = float64(walk[lo+i])
			}
			timeBlob := 2 + len(AppendTimes(nil, ts[lo:hi]))
			valBlob := 2 + len(AppendFloats(nil, vals))
			total += 1 + 1 + uvarintLen(uint64(timeBlob)) + uvarintLen(uint64(timeBlob+valBlob)) + timeBlob + valBlob
			samples += hi - lo
			lo = hi
		}
	}
	return float64(total) / float64(samples)
}

type sizeRecord struct {
	Date            string  `json:"date"`
	Data            string  `json:"data"`
	NarrowBPt       float64 `json:"narrow_body_bytes_per_sample"`
	WideBPt         float64 `json:"wide_body_bytes_per_sample"`
	JitterNarrowBPt float64 `json:"jitter_narrow_body_bytes_per_sample"`
	JitterFloatBPt  float64 `json:"jitter_encfloat_body_bytes_per_sample"`
}

func TestBodySizes(t *testing.T) {
	walks, ts := m7Data()
	exact := func(int) []int64 { return ts }
	narrow := narrowBPt(t, walks, exact, true)
	wide := wideBPt(t, walks, ts, true)
	t.Logf("exact 10 s: narrow %.3f B/pt, wide %.3f B/pt, narrow forced to EncFloat %.3f B/pt", narrow, wide, xorBPt(walks, exact))

	jr := rand.New(rand.NewPCG(2, 999))
	jittered := make([][]int64, len(walks))
	for i := range jittered {
		jittered[i] = jitterTimes(jr, ts)
	}
	jit := func(s int) []int64 { return jittered[s] }
	jNarrow := narrowBPt(t, walks, jit, true)
	jXOR := xorBPt(walks, jit)
	t.Logf("0 to 999 ms jitter: narrow %.3f B/pt, narrow forced to EncFloat %.3f B/pt", jNarrow, jXOR)

	path := filepath.Join("testdata", "sizes.json")
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) || *updateSizes {
		round := func(v float64) float64 { return math.Round(v*1000) / 1000 }
		rec := sizeRecord{
			Date: time.Now().UTC().Format(time.DateOnly),
			Data: "L11 M7: 1,000 series x 1,440 TSBS cpu samples, exact 10 s from 2026-10-20T00:00Z, PCG seed (1, 1440); " +
				"jitter: 0 to 999 ms on every timestamp, PCG seed (2, 999); 1-hour parts, 60 KiB cap; body bytes only",
			NarrowBPt:       round(narrow),
			WideBPt:         round(wide),
			JitterNarrowBPt: round(jNarrow),
			JitterFloatBPt:  round(jXOR),
		}
		out, _ := json.MarshalIndent(rec, "", "  ")
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("recorded %s: %s", path, out)
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	var rec sizeRecord
	if err := json.Unmarshal(raw, &rec); err != nil || rec.NarrowBPt <= 0 || rec.WideBPt <= 0 ||
		rec.JitterNarrowBPt <= 0 || rec.JitterFloatBPt <= 0 {
		t.Fatalf("%s: %v %+v", path, err, rec)
	}
	for _, g := range []struct {
		name     string
		got, rec float64
	}{
		{"narrow", narrow, rec.NarrowBPt},
		{"wide", wide, rec.WideBPt},
		{"jittered narrow", jNarrow, rec.JitterNarrowBPt},
		{"jittered EncFloat", jXOR, rec.JitterFloatBPt},
	} {
		if g.got > g.rec*1.1 {
			t.Errorf("%s: %.3f B/pt, more than 10%% above the %.3f recorded on %s", g.name, g.got, g.rec, rec.Date)
		}
	}
}
