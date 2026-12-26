package tsstore

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// heapSampler records the largest runtime.MemStats.HeapInuse it sees
// while it runs: every 20 ms, and at every call of sample.
type heapSampler struct {
	peak atomic.Uint64
	stop chan struct{}
	done sync.WaitGroup
}

func readHeapInuse() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapInuse
}

func startHeapSampler() *heapSampler {
	h := &heapSampler{stop: make(chan struct{})}
	h.sample()
	h.done.Add(1)
	go func() {
		defer h.done.Done()
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-h.stop:
				return
			case <-t.C:
				h.sample()
			}
		}
	}()
	return h
}

func (h *heapSampler) sample() {
	n := readHeapInuse()
	for {
		cur := h.peak.Load()
		if n <= cur || h.peak.CompareAndSwap(cur, n) {
			return
		}
	}
}

func (h *heapSampler) finish() uint64 {
	close(h.stop)
	h.done.Wait()
	h.sample()
	return h.peak.Load()
}

// TestSealWindowMemory seals two windows of 20 million head rows each,
// 4,000 TS.* keys with 5,000 samples per key and window, and checks that
// the Go heap (HeapInuse) grows by at most ts-seal-mem-mb plus 64 MiB
// while each seals, and that every head row reached a part
// (ts-performance-phase2.md 4.4). The first window seals at the default
// budget in one pass: with nothing sealed yet the estimate takes 8 bytes
// per row, 160 MiB, under the 205 MiB (40% of 512) the sealer may hold
// live. The second seals at 64 MiB, whose estimate (the first window's
// sealed bytes per row) passes the 25.6 MiB it may hold, so it seals in
// entity-range sub-passes.
// Tails are kept out of the heap (ts-cache-mb 1) so the baseline holds
// little the collector could leave as garbage. It runs only with
// NILDB_LONG_TESTS=1.
func TestSealWindowMemory(t *testing.T) {
	if os.Getenv("NILDB_LONG_TESTS") != "1" {
		t.Skip("set NILDB_LONG_TESTS=1: writes and seals 40 million samples")
	}
	const (
		keys      = 4000
		perKey    = 5000
		rows      = keys * perKey
		step      = int64(720) // ms between two samples of one key: 5,000 per hour
		splitMB   = 64
		slackMB   = 64
		commitMax = 5000
	)
	e := newEnvCfg(t, func(cfg *config.Config) { cfg.TSCacheMB = 1 })
	c := e.redis()
	// Window a is older than window b, so a pass without includeOpen
	// seals a alone once b holds rows.
	a := e.windowStart(c) + 2*c.spanMS
	b := a + c.spanMS
	ents := make([]*Entity, keys)
	for i := range ents {
		ents[i] = e.create(fmt.Sprintf("mem%04d", i), Attrs{Dup: DupLast})
	}
	start := time.Now()
	for _, w := range []int64{a, b} {
		for i, ent := range ents {
			if err := e.run(keyLocks(c, fmt.Sprintf("mem%04d", i)), func(wc *WriteCtx) error {
				for j := range perKey {
					if _, err := c.AddSample(wc, ent, w+int64(j)*step+int64(i%700), float64(j%97)+0.25*float64(i%4), 0); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Logf("%s: wrote %d samples in %s", e.st.Engine(), 2*rows, time.Since(start).Round(time.Millisecond))

	sealOne := func(name string, w int64, budgetMB int, includeOpen bool) {
		t.Helper()
		if err := e.cfg.Set("nildb.ts-seal-mem-mb", strconv.Itoa(budgetMB)); err != nil {
			t.Fatal(err)
		}
		runtime.GC()
		runtime.GC()
		base := readHeapInuse()
		var hs *heapSampler
		testHook = func(point string, _ *Collection) {
			if point == "seal:read" && hs != nil {
				hs.sample()
			}
		}
		defer func() { testHook = nil }()
		plan, err := e.ts.planSeal(c, w, c.epoch.Load(), e.ts.sealLimit())
		if err != nil {
			t.Fatal(err)
		}
		passesBefore := e.ts.stats.sealSubpasses.Load()
		hs = startHeapSampler()
		t0 := time.Now()
		st, err := e.ts.Seal(c.Coll, includeOpen)
		elapsed := time.Since(t0)
		peak := hs.finish()
		if err != nil {
			t.Fatalf("%s: Seal: %v", name, err)
		}
		if st.Windows != 1 || st.Rows != rows {
			t.Fatalf("%s: seal %+v, want 1 window of %d rows", name, st, rows)
		}
		grew := int64(peak) - int64(base)
		limit := int64(budgetMB+slackMB) << 20
		subpasses := e.ts.stats.sealSubpasses.Load() - passesBefore
		t.Logf("%s: budget %d MiB, %s, %.2f s per million rows, heap %d MiB before, peak %d MiB, grew %d MiB (limit %d MiB), estimate %.1f MiB in %d ranges, ts_seal_peak_bytes %.1f MiB, %d head reads",
			name, budgetMB, elapsed.Round(time.Millisecond), elapsed.Seconds()/(rows/1e6), base>>20, peak>>20, grew>>20, limit>>20,
			float64(plan.est)/(1<<20), len(plan.ranges), float64(e.ts.stats.sealPeakBytes.Load())/(1<<20), max(subpasses, 1))
		if grew > limit {
			t.Errorf("%s: the heap grew by %d MiB while sealing, more than %d MiB", name, grew>>20, limit>>20)
		}
		if got := sealedRowsIn(t, e, c, w); got != rows {
			t.Errorf("%s: the parts of the window hold %d rows, want %d", name, got, rows)
		}
		lo, hi := layout.TSHeadWindowBounds(c.id, w, ^uint32(0))
		if n := e.tsKeys(lo, hi); n != 0 {
			t.Errorf("%s: %d head rows left in the window", name, n)
		}
		if budgetMB == splitMB && subpasses < 2 {
			t.Errorf("%s: %d head reads; the 64 MiB budget should split the window", name, subpasses)
		}
		if budgetMB != splitMB && subpasses != 0 {
			t.Errorf("%s: %d head reads; the default budget should seal the window in one", name, subpasses)
		}
	}
	sealOne("window a", a, config.Default().TSSealMemMB, false)
	sealOne("window b", b, splitMB, true)

	var info strings.Builder
	e.ts.Info(&info)
	for _, f := range []string{"ts_seal_peak_bytes:", "ts_seal_subpasses:"} {
		if !strings.Contains(info.String(), f) {
			t.Errorf("INFO timeseries lacks %s", f)
		}
	}
}

// sealedRowsIn sums the rows of every part header in window w.
func sealedRowsIn(t *testing.T, e *env, c *Collection, w int64) int64 {
	t.Helper()
	lo, hi := layout.TSHeaderBounds(c.id, c.Partition(w))
	it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	var h tscodec.Header
	var n int64
	for it.SeekToFirst(); it.Valid(); it.Next() {
		_, _, _, _, win, _, ok := layout.SplitTSChunkKey(it.Key())
		if !ok || win != w {
			continue
		}
		if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
			t.Fatal(err)
		}
		n += int64(h.Rows)
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return n
}
