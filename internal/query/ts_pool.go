package query

import "sync/atomic"

// workerPool is the store-wide pool of block-executor helper slots, sized
// by nildb.ts-agg-workers (design section 5.4, decision A21). A plan runs
// on the command's own goroutine and adds one helper per slot it holds. It
// takes only the slots that are free when it starts and never waits for
// one, so two concurrent plans that each want three helpers of a pool of
// four get three and one, and run six goroutines between them, not eight.
// The size is read at every take, so CONFIG SET of the knob applies to the
// next plan; slots taken under a larger size are returned as usual.
type workerPool struct {
	used atomic.Int64
	peak atomic.Int64 // the most slots held at once, for tests
}

// take claims up to want slots of a pool of size and returns how many it
// claimed.
func (p *workerPool) take(want, size int) int {
	if want <= 0 {
		return 0
	}
	for {
		u := p.used.Load()
		free := int64(size) - u
		if free <= 0 {
			return 0
		}
		n := min(int64(want), free)
		if !p.used.CompareAndSwap(u, u+n) {
			continue
		}
		for pk := p.peak.Load(); u+n > pk && !p.peak.CompareAndSwap(pk, u+n); pk = p.peak.Load() {
		}
		return int(n)
	}
}

// give returns n slots.
func (p *workerPool) give(n int) {
	if n > 0 {
		p.used.Add(-int64(n))
	}
}
