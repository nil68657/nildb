package tsstore

import (
	"errors"
	"fmt"
	"testing"

	"github.com/nil68657/nildb/internal/config"
)

// TestCacheEvictionKeepsLastSamples ingests 10,000 keys into a 1 MiB
// cache: tails are evicted, but every entity keeps its true last sample,
// so TS.ADD at an existing unsealed timestamp under BLOCK still fails.
func TestCacheEvictionKeepsLastSamples(t *testing.T) {
	e := newEnvCfg(t, func(cfg *config.Config) { cfg.TSCacheMB = 1 })
	c := e.redis()
	w := e.windowStart(c)
	const keys = 10_000
	for b := 0; b < keys; b += 500 {
		var names []string
		for i := b; i < b+500; i++ {
			names = append(names, fmt.Sprintf("k%05d", i))
		}
		if err := e.run(keyLocks(c, names...), func(wc *WriteCtx) error {
			for i, name := range names {
				ent, err := c.CreateKey(wc, 0, []byte(name), Attrs{Dup: DupBlock})
				if err != nil {
					return err
				}
				for j := range 4 {
					if _, err := c.AddSample(wc, ent, w+int64(j)*1000+int64(i%7), float64(b+i+j), 0); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if e.ts.cache.evictions.Load() == 0 {
		t.Fatalf("no tail was evicted; cache holds %d bytes", e.ts.cache.bytes.Load())
	}
	incomplete := 0
	for _, ent := range c.entities() {
		ent.mu.Lock()
		if ent.incomplete > 0 {
			incomplete++
		}
		ent.mu.Unlock()
	}
	if incomplete == 0 {
		t.Fatal("every tail survived")
	}
	for _, i := range []int{0, 1, 4999, 9999} {
		name := fmt.Sprintf("k%05d", i)
		ent := e.key(name)
		b := i / 500 * 500
		wantTS, wantV := w+3000+int64((i-b)%7), float64(i+3)
		if ts, v, ok := ent.Last(); !ok || ts != wantTS || v != wantV {
			t.Errorf("%s: Last = %d %v %v, want %d %v", name, ts, v, ok, wantTS, wantV)
		}
		if _, err := e.add(name, w+1000+int64((i-b)%7), 1, 0); !errors.Is(err, ErrDuplicate) {
			t.Errorf("%s: add at an existing time: %v", name, err)
		}
		if got := e.series(c, ent, minTime, maxTime); len(got) != 4 || got[3].ts != wantTS {
			t.Errorf("%s: series %v", name, got)
		}
	}
	e.seal(c)
	for _, ent := range c.entities()[:10] {
		ent.mu.Lock()
		inc := ent.incomplete
		ent.mu.Unlock()
		if inc != 0 {
			t.Errorf("entity %d still has %d incomplete windows after its windows sealed", ent.Version, inc)
		}
	}
	if e.ts.cache.tail.Load() < 0 {
		t.Errorf("tail bytes went negative: %d", e.ts.cache.tail.Load())
	}
}
