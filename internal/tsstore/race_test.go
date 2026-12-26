package tsstore

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
)

// TestEpochFence runs eight writers, each holding the collection's shared
// lock for its whole command, against 200 seal passes. Two of them also
// delete ranges of their own samples. No acknowledged sample is lost or
// counted twice, and no deleted sample comes back.
func TestEpochFence(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	const writers = 8
	passes := 200
	var stop atomic.Bool
	models := make([]map[int64]bool, writers)
	var wg sync.WaitGroup
	errs := make(chan error, writers+1)
	for i := range writers {
		models[i] = map[int64]bool{}
		key := fmt.Sprintf("w%d", i)
		e.create(key, Attrs{Dup: DupLast})
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(i), 1))
			next := w + int64(i)
			for n := 0; !stop.Load(); n++ {
				if i < 2 && n%7 == 6 {
					from := w + int64(rng.IntN(int(next-w+1)))
					to := from + int64(rng.IntN(2_000))
					if err := e.run(keyLocks(c, key), func(wc *WriteCtx) error {
						ent, _, err := c.Key(wc.Reader, 0, []byte(key), wc.Now.UnixMilli())
						if err != nil {
							return err
						}
						_, err = c.DeleteRange(wc, ent, from, to)
						return err
					}); err != nil {
						errs <- err
						return
					}
					for ts := range models[i] {
						if ts >= from && ts <= to {
							delete(models[i], ts)
						}
					}
					continue
				}
				var batch []int64
				if err := e.run(keyLocks(c, key), func(wc *WriteCtx) error {
					ent, _, err := c.Key(wc.Reader, 0, []byte(key), wc.Now.UnixMilli())
					if err != nil {
						return err
					}
					for range 5 {
						next += 100 // data time stays inside a few windows
						if _, err := c.AddSample(wc, ent, next, float64(next), 0); err != nil {
							return err
						}
						batch = append(batch, next)
					}
					return nil
				}); err != nil {
					errs <- err
					return
				}
				for _, ts := range batch {
					models[i][ts] = true
				}
			}
		}()
	}
	for range passes {
		if _, err := e.ts.Seal(c.Coll, true); err != nil {
			t.Fatal(err)
		}
	}
	stop.Store(true)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	check := func(what string) {
		for i := range writers {
			key := fmt.Sprintf("w%d", i)
			got := e.series(c, e.key(key), minTime, maxTime)
			if len(got) != len(models[i]) {
				t.Fatalf("%s: %s has %d samples, model %d", what, key, len(got), len(models[i]))
			}
			for j, s := range got {
				if !models[i][s.ts] || (j > 0 && got[j-1].ts >= s.ts) {
					t.Fatalf("%s: %s sample %v is not in the model or repeats", what, key, s)
				}
			}
		}
	}
	check("after the race")
	e.seal(c)
	check("after a final seal")
	e.reopen()
	c = e.redis()
	check("after reopen")
}

// TestEntityCacheRaces races Key and Query misses against TS.ADD, DEL,
// RENAME and FLUSHDB-style invalidations. Once the writers stop, every
// cached name maps to the entity the store holds and every entity's last
// sample is its newest sample.
func TestEntityCacheRaces(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	keys := make([]string, 10)
	for i := range keys {
		keys[i] = fmt.Sprintf("c%d", i)
		e.create(keys[i], Attrs{Dup: DupLast, Labels: []Label{{Name: []byte("g"), Value: []byte("x")}}})
	}
	iters := 300
	if raceEnabled {
		iters = 100
	}
	var tsGen atomic.Int64
	tsGen.Store(w)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	run := func(seed uint64, fn func(rng *rand.Rand) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, 2))
			for range iters {
				if err := fn(rng); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for g := range 2 { // writers
		run(uint64(g), func(rng *rand.Rand) error {
			_, err := e.add(keys[rng.IntN(len(keys))], tsGen.Add(1000), float64(rng.IntN(9)), 0)
			return err
		})
	}
	for g := range 3 { // readers that miss
		run(uint64(10+g), func(rng *rand.Rand) error {
			k := keys[rng.IntN(len(keys))]
			e.ts.InvalidateKey(0, []byte(k))
			if _, _, err := c.Key(e.st, 0, []byte(k), e.nowMS()); err != nil {
				return err
			}
			f, _ := ParseFilter([][]byte{[]byte("g=x")})
			_, err := c.Query(e.st, 0, f, e.nowMS())
			return err
		})
	}
	run(20, func(rng *rand.Rand) error { // DEL and re-create
		k := keys[rng.IntN(len(keys))]
		e.redisDel(0, k)
		_, err := e.add(k, tsGen.Add(1000), 1, 0)
		return err
	})
	run(21, func(rng *rand.Rand) error { // RENAME away and back
		k := keys[rng.IntN(len(keys))]
		e.redisRename(0, k, k+"-tmp")
		e.redisRename(0, k+"-tmp", k)
		return nil
	})
	run(22, func(rng *rand.Rand) error {
		e.ts.InvalidateDB(uint8(rng.IntN(2)) * 255)
		return nil
	})
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for _, k := range keys {
		cached, ok, err := c.Key(e.st, 0, []byte(k), e.nowMS())
		if err != nil || !ok {
			t.Fatalf("%s: %v %v", k, ok, err)
		}
		stored, _, _, err := c.resolveKey(e.st, 0, []byte(k), e.nowMS())
		if err != nil || stored == nil || stored.Version != cached.Version {
			t.Fatalf("%s: cached version %d, store %v (%v)", k, cached.Version, stored, err)
		}
		got := e.series(c, cached, minTime, maxTime)
		ts, _, has := cached.Last()
		if len(got) > 0 && (!has || ts != got[len(got)-1].ts) {
			t.Errorf("%s: Last %d (%v), newest sample %d", k, ts, has, got[len(got)-1].ts)
		}
	}
}
