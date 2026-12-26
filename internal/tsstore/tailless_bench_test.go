package tsstore

import (
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// newBigCacheEnv is newEnv with the block cache at the server's
// default size (block-cache-mb), so a benchmark finds blocks in the cache
// as a server would.
func newBigCacheEnv(tb testing.TB) *env {
	tb.Helper()
	clock := &config.OffsetClock{}
	e := &env{t: tb, dir: tb.TempDir(), fsync: store.FsyncNo, clock: clock, cfg: quietConfig(clock)}
	sc := storeConfig(e.dir, e.fsync, clock)
	sc.BlockCacheBytes = e.cfg.BlockCacheBytes()
	st, err := store.Open(sc)
	if err != nil {
		tb.Fatalf("store.Open: %v", err)
	}
	e.openOn(st)
	tb.Cleanup(e.close)
	return e
}

// BenchmarkTailLessRange reads one series whose tail was evicted out of
// a head window of 10 million rows: 25,000 keys, each with a sample every
// 9 s for an hour, in two epochs (ts-performance-phase2.md 4.5). range
// reads the series' hour through a fresh OLTP view; point is the
// stored-value lookup TS.ADD runs at an existing timestamp, under the
// key's lock; window-scan reads every key of the window, which is what a
// tail-less read cost before the skip-scan. The store has the server's
// block cache; the compacted runs repeat range and point after a flush
// and a full compaction of the ts family. The bar for range and point is
// 1 ms; seeks/op and keys/op count the skip-scan's work.
func BenchmarkTailLessRange(b *testing.B) {
	const series, steps, gap = 25_000, 400, 9000
	e := newBigCacheEnv(b)
	c := e.redis()
	start := time.Now()
	w, ents := e.wideWindow(series, steps, gap, 2)
	b.Logf("%d head rows written in %v", series*steps, time.Since(start).Round(time.Millisecond))
	key := wideKey(series / 2)
	ent := ents[series/2]
	e.evictTail(ent)

	var seeks, keys atomic.Int64
	count := func(wk readWork) {
		if wk.op == "head" {
			seeks.Add(int64(wk.seeks))
			keys.Add(int64(wk.keys))
		}
	}
	measure := func(b *testing.B, op func()) {
		seeks.Store(0)
		keys.Store(0)
		workHook.Store(&count)
		defer workHook.Store(nil)
		b.ResetTimer()
		for b.Loop() {
			op()
		}
		b.StopTimer()
		b.ReportMetric(float64(seeks.Load())/float64(b.N), "seeks/op")
		b.ReportMetric(float64(keys.Load())/float64(b.N), "keys/op")
	}

	rangeRead := func(b *testing.B) {
		measure(b, func() {
			v, err := c.NewView(nil, ReadOpts{})
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			err = v.Series(ent, w, w+c.spanMS-1, false, []uint32{valueField}, nil, func(_ *tscodec.Header, blk *tscodec.Block) error {
				n += blk.N
				return nil
			})
			v.Close()
			if err != nil || n != steps {
				b.Fatalf("read %d samples, %v", n, err)
			}
		})
	}
	pointRead := func(b *testing.B) {
		ts := w + 100*gap
		measure(b, func() {
			unlock := e.st.Lock(keyLocks(c, key))
			state := command.NewTxnState()
			now := e.clock.Now()
			wc := &WriteCtx{Txn: e.st.Begin(), Reader: e.st, Hooks: state, Now: now, Seq: e.st.VersionGen().Next(now), State: state}
			v, found, err := c.storedAt(wc, ent, nil, ts)
			wc.Txn.Discard()
			unlock()
			if err != nil || !found || v != 100 {
				b.Fatalf("stored value %v, %v, %v", v, found, err)
			}
		})
	}
	b.Run("range", rangeRead)
	b.Run("point", pointRead)
	b.Run("window-scan", func(b *testing.B) {
		measure(b, func() {
			lo, _ := layout.TSHeadWindowBounds(c.id, w, 0)
			_, hi := layout.TSHeadWindowBounds(c.id, w, math.MaxUint32)
			it := e.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
			n := 0
			for it.SeekToFirst(); it.Valid(); it.Next() {
				if _, _, _, _, e, _, _, ok := layout.SplitTSHeadKey(it.Key()); ok && e == ent.Version {
					n++
				}
			}
			err := it.Err()
			it.Close()
			if err != nil || n != steps {
				b.Fatalf("scan found %d rows, %v", n, err)
			}
		})
	})
	lo, hi := layout.TSCollBounds(c.id)
	if err := e.st.Flush(store.CFTS); err != nil {
		b.Fatal(err)
	}
	if err := e.st.Compact(store.CFTS, lo, hi); err != nil {
		b.Fatal(err)
	}
	b.Run("range-compacted", rangeRead)
	b.Run("point-compacted", pointRead)
}
