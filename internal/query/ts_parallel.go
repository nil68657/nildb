package query

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/nil68657/nildb/internal/tscodec"
)

// Block-plan parallelism (design section 5.4). A plan runs on the
// command's goroutine and adds the helpers it could take from the pool.
// Each worker takes morsels of entities from a shared cursor, scans them
// with its own iterators on the run's view (a View is safe for concurrent
// use) and folds their units into its own group table; the tables merge
// at the end by scan position.
//
// View.Headers walks every header of each partition it visits and keeps
// the morsel's entities, so a morsel costs one pass over the range's
// headers. Morsels are therefore large: an even share of the entities per
// worker, halved so a slow morsel does not hold up the end, and never
// below 64 entities.

// morselSize returns how many entities one morsel holds.
func morselSize(ents, workers int) int {
	if workers <= 1 {
		return max(ents, 1)
	}
	return max(64, (ents+2*workers-1)/(2*workers))
}

// runBlocks runs a block $group or $count over rd's entities and returns
// its groups in scan order, and the bytes their tables hold charged.
func (p *tsPlan) runBlocks(x *Exec, rd *tsRead, sp *bgSpec) ([]*bgSlot, int64, error) {
	helpers := 0
	if p.workers > 1 {
		helpers = p.e.pool.take(p.workers-1, p.e.knobs().TSAggWorkers)
		defer p.e.pool.give(helpers)
	}
	n := helpers + 1
	sinks := make([]*bgSink, n)
	for i := range sinks {
		sinks[i] = newBGSink(sp, rd)
	}
	size := morselSize(len(rd.ents), n)
	scratch := int64(tscodec.MaxPartRows * 8 * (len(rd.fields) + 2))
	var next atomic.Int64
	var failed atomic.Bool
	errs := make([]error, n)
	work := func(i int) {
		defer func() {
			if r := recover(); r != nil {
				errs[i] = fmt.Errorf("query: time-series block worker: %v", r)
				failed.Store(true)
			}
		}()
		err := x.mem.Grow(sp.stage, scratch)
		defer x.mem.Shrink(scratch)
		sc := newScanner(rd)
		for err == nil && !failed.Load() {
			lo := int(next.Add(1)-1) * size
			if lo >= len(rd.ents) {
				return
			}
			err = sc.run(rd.ents[lo:min(lo+size, len(rd.ents))], sinks[i])
		}
		if err != nil {
			errs[i] = err
			failed.Store(true)
		}
	}
	var wg sync.WaitGroup
	for i := 1; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			work(i)
		}()
	}
	work(0)
	wg.Wait()
	charged := func() int64 {
		var n int64
		for _, s := range sinks {
			n += s.charged
		}
		return n
	}
	for _, err := range errs {
		if err != nil {
			return nil, charged(), err
		}
	}
	slots, err := mergeSinks(sinks)
	return slots, charged(), err
}
