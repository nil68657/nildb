package tsstore

import (
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// TestStatsMatchBruteForce compares Collection.Stats and Entity.Info with
// counts taken key by key after random writes, deletes and seals.
func TestStatsMatchBruteForce(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	rng := rand.New(rand.NewPCG(5, 5))
	keys := []string{"a", "b", "c", "d"}
	model := map[string]map[int64]bool{}
	for _, k := range keys {
		e.create(k, Attrs{Dup: DupLast})
		model[k] = map[int64]bool{}
	}
	for round := range 6 {
		for range 300 {
			k := keys[rng.IntN(len(keys))]
			ts := w + int64(rng.IntN(5*3600))*1000
			e.mustAdd(k, ts, float64(rng.IntN(50)))
			model[k][ts] = true
		}
		if round%2 == 1 {
			k := keys[rng.IntN(len(keys))]
			from := w + int64(rng.IntN(5*3600))*1000
			to := from + 600_000
			e.del(k, from, to)
			for ts := range model[k] {
				if ts >= from && ts <= to {
					delete(model[k], ts)
				}
			}
		}
		if round%3 != 2 {
			if _, err := e.ts.Seal(c.Coll, round%2 == 0); err != nil {
				t.Fatal(err)
			}
		}
		check := func(what string) {
			t.Helper()
			st, err := c.Stats(e.st)
			if err != nil {
				t.Fatal(err)
			}
			// Brute force over the ts keys.
			var parts, hbytes, bbytes int64
			partitions := map[int64]bool{}
			sealedRows := map[uint64]int64{}
			sealedParts := map[uint64]int64{}
			lo, hi := tagBounds(c.id, layout.TSChunk)
			it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
			var h tscodec.Header
			for it.SeekToFirst(); it.Valid(); it.Next() {
				_, p, kind, ent, _, _, _ := layout.SplitTSChunkKey(it.Key())
				partitions[p] = true
				if kind == layout.ChunkHeader {
					parts++
					hbytes += int64(len(it.Value()))
					if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
						t.Fatal(err)
					}
					sealedRows[ent] += int64(h.Rows)
					sealedParts[ent]++
				} else {
					bbytes += int64(len(it.Value()))
				}
			}
			it.Close()
			heads := int64(e.headRows(c))
			if st.Parts != parts || st.HeaderBytes != hbytes || st.BodyBytes != bbytes || st.Partitions != len(partitions) ||
				st.HeadRows != heads || st.Entities != len(keys) || st.Epoch != c.epoch.Load() {
				t.Fatalf("%s: Stats %+v; brute force parts %d, header %d B, body %d B, partitions %d, head rows %d",
					what, st, parts, hbytes, bbytes, len(partitions), heads)
			}
			for _, k := range keys {
				ent := e.key(k)
				in := ent.Info()
				n := int64(len(model[k]))
				first, last := int64(1<<62), int64(-1<<62)
				for ts := range model[k] {
					first, last = min(first, ts), max(last, ts)
				}
				if in.SealedRows != sealedRows[ent.Version] || in.SealedParts != sealedParts[ent.Version] ||
					in.SealedRows+in.TailRows != n || ent.Samples() != n || in.Last != last {
					t.Fatalf("%s: %s Info %+v; brute force sealed rows %d, parts %d, samples %d, last %d",
						what, k, in, sealedRows[ent.Version], sealedParts[ent.Version], n, last)
				}
				if in.First > first {
					t.Fatalf("%s: %s First %d after the first sample %d", what, k, in.First, first)
				}
			}
		}
		check("round")
	}
	var b strings.Builder
	e.ts.Info(&b)
	for _, line := range []string{"ts_collections:1\r\n", "ts_entities:4\r\n", "ts_seal_passes:"} {
		if !strings.Contains(b.String(), line) {
			t.Errorf("INFO timeseries lacks %q:\n%s", line, b.String())
		}
	}
}
