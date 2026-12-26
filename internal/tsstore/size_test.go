package tsstore

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TSBS cpu-only shape (design 10.3): per host ten tags and ten fields,
// each a random walk with N(0,1) steps clamped to [0, 100] and written as
// int64, every 10 s.
var tsbsFields = []string{"usage_user", "usage_system", "usage_idle", "usage_nice", "usage_iowait",
	"usage_irq", "usage_softirq", "usage_steal", "usage_guest", "usage_guest_nice"}

const (
	tsbsHosts    = 40
	tsbsInterval = 10_000
	tsbsRows     = 6 * 3600 * 1000 / tsbsInterval // six hours
)

type walk struct {
	v   []float64
	rng *rand.Rand
}

func newWalk(seed uint64) *walk {
	w := &walk{v: make([]float64, len(tsbsFields)), rng: rand.New(rand.NewPCG(seed, 99))}
	for i := range w.v {
		w.v[i] = w.rng.Float64() * 100
	}
	return w
}

func (w *walk) step() []int64 {
	out := make([]int64, len(w.v))
	for i := range w.v {
		w.v[i] = min(max(w.v[i]+w.rng.NormFloat64(), 0), 100)
		out[i] = int64(math.Round(w.v[i]))
	}
	return out
}

// sizeOf sums the chunk keys of a collection: body, header and key bytes,
// and the header bytes the same parts would take without string
// summaries (ts-performance-phase2.md 3.5), as phase 1 wrote them.
func (e *env) sizeOf(c *Collection) (body, header, keys, phase1 int64) {
	lo, hi := tagBounds(c.id, layout.TSChunk)
	it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	var h tscodec.Header
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, _, kind, _, _, _, _ := layout.SplitTSChunkKey(it.Key())
		keys += int64(len(it.Key()))
		if kind != layout.ChunkHeader {
			body += int64(len(it.Value()))
			continue
		}
		header += int64(len(it.Value()))
		if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
			e.t.Fatal(err)
		}
		h.Flags &^= tscodec.FlagStrStats
		phase1 += int64(len(h.Append(nil)))
	}
	return body, header, keys, phase1
}

// TestStoredSizeTSBS stores six hours of TSBS-shaped data for 40 hosts
// both ways, wide (one collection, ten fields and the measurement string
// "cpu" per row, as tsbench writes it) and narrow (400 TS.* series), seals
// it and reports body, header and key bytes per sample, and the time each
// seal took. The wide shape must stay at or below 1 B per sample (design
// 10.3); the narrow one is reported against it. B3's keep rule
// (ts-performance-phase2.md 3.7) allows string summaries at most 0.01
// header bytes per sample over the same headers without them.
func TestStoredSizeTSBS(t *testing.T) {
	if raceEnabled {
		t.Skip("864,000 samples per shape are too slow under the race detector")
	}
	e := newEnv(t)
	wide := e.collection("tsbs.cpu", catalog.TimeSeriesOptions{TimeField: "time", MetaField: "tags"})
	start := wide.Window(e.nowMS()) - 7*3600_000
	walks := make([]*walk, tsbsHosts)
	for h := range walks {
		walks[h] = newWalk(uint64(h))
	}
	tags := func(h int) bson.D {
		return bson.D{{Key: "hostname", Value: fmt.Sprintf("host_%d", h)}, {Key: "region", Value: "eu-west-1"},
			{Key: "datacenter", Value: "eu-west-1a"}, {Key: "rack", Value: fmt.Sprint(h % 100)}, {Key: "os", Value: "Ubuntu16.04LTS"},
			{Key: "arch", Value: "x64"}, {Key: "team", Value: "SF"}, {Key: "service", Value: "6"},
			{Key: "service_version", Value: "0"}, {Key: "service_environment", Value: "test"}}
	}
	narrow := e.redis()
	series := make([][]*Entity, tsbsHosts)
	for h := range tsbsHosts {
		names := make([]string, len(tsbsFields))
		for f := range tsbsFields {
			names[f] = fmt.Sprintf("host_%d_cpu_%s", h, tsbsFields[f])
		}
		series[h] = make([]*Entity, len(tsbsFields))
		if err := e.run(keyLocks(narrow, names...), func(w *WriteCtx) error {
			for f, n := range names {
				ent, err := narrow.CreateKey(w, 0, []byte(n), Attrs{Dup: DupLast})
				if err != nil {
					return err
				}
				series[h][f] = ent
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for r := 0; r < tsbsRows; r += 60 {
		var docs []bson.Raw
		vals := make([][][]int64, tsbsHosts)
		for h := range tsbsHosts {
			for i := range 60 {
				v := walks[h].step()
				vals[h] = append(vals[h], v)
				d := bson.D{{Key: "measurement", Value: "cpu"}, {Key: "time", Value: dateMS(start + int64(r+i)*tsbsInterval)}, {Key: "tags", Value: tags(h)}}
				for f, name := range tsbsFields {
					d = append(d, bson.E{Key: name, Value: v[f]})
				}
				docs = append(docs, mkDoc(t, d))
			}
		}
		e.insert(wide, docs...)
		if err := e.run([]store.LockKey{catalog.CollLock(narrow.id, false)}, func(w *WriteCtx) error {
			for h := range tsbsHosts {
				for i := range 60 {
					for f := range tsbsFields {
						if _, err := narrow.AddSample(w, series[h][f], start+int64(r+i)*tsbsInterval, float64(vals[h][i][f]), 0); err != nil {
							return err
						}
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	sealed := func(c *Collection) time.Duration {
		at := time.Now()
		e.seal(c)
		return time.Since(at)
	}
	wideSeal, narrowSeal := sealed(wide), sealed(narrow)
	samples := float64(tsbsHosts * tsbsRows * len(tsbsFields))
	report := func(name string, c *Collection, took time.Duration) (total, rise float64) {
		body, header, keys, phase1 := e.sizeOf(c)
		total = float64(body+header+keys) / samples
		rise = float64(header-phase1) / samples
		t.Logf("%s on %s: body %.3f, header %.3f (%.4f without string summaries), keys %.3f, total %.3f B per sample; seal %v",
			name, e.st.Engine(), float64(body)/samples, float64(header)/samples, float64(phase1)/samples, float64(keys)/samples, total, took)
		return total, rise
	}
	w, rise := report("wide (tsbs.cpu, 10 fields and measurement per row)", wide, wideSeal)
	n, _ := report("narrow (400 TS.* series)", narrow, narrowSeal)
	t.Logf("narrow / wide = %.2f", n/w)
	if w > 1 {
		t.Errorf("wide shape stores %.3f B per sample, above 1", w)
	}
	if rise > 0.01 {
		t.Errorf("string summaries add %.4f header bytes per sample, above 0.01", rise)
	}
}
