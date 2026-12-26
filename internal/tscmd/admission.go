package tscmd

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nil68657/nildb/internal/config"
)

// TS.MRANGE admission (decision A22, design 5.8 step 1). A FIFO of
// nildb.ts-mrange-max-concurrent slots bounds how many bulk reads run at
// once; a command waits at most nildb.ts-mrange-queue-wait for a slot and
// then runs without one. It never replies "too many analytical queries",
// which go-redis does not retry, and never takes a counted lease. EXEC
// skips the queue.

type admission struct {
	cfg *config.Config

	mu    sync.Mutex
	inUse int
	queue []*waiter

	waits     atomic.Int64 // commands that found every slot taken
	unslotted atomic.Int64 // commands that ran without a slot after the wait

	bucket byteBucket
}

type waiter struct {
	ch      chan struct{}
	granted bool // guarded by admission.mu
}

func newAdmission(cfg *config.Config) *admission {
	return &admission{cfg: cfg, bucket: byteBucket{now: time.Now, sleep: time.Sleep}}
}

// acquire takes a slot, waiting up to the queue wait, and returns the
// function that gives it back (a no-op when the command runs unslotted).
func (a *admission) acquire() func() {
	k := a.cfg.Knobs()
	a.mu.Lock()
	a.grantLocked(k.TSMRangeMaxConcurrent)
	if a.inUse < k.TSMRangeMaxConcurrent && len(a.queue) == 0 {
		a.inUse++
		a.mu.Unlock()
		return a.release
	}
	w := &waiter{ch: make(chan struct{})}
	a.queue = append(a.queue, w)
	a.mu.Unlock()
	a.waits.Add(1)
	t := time.NewTimer(k.TSMRangeQueueWait)
	defer t.Stop()
	select {
	case <-w.ch:
		return a.release
	case <-t.C:
	}
	a.mu.Lock()
	if w.granted {
		a.mu.Unlock()
		return a.release
	}
	if i := slices.Index(a.queue, w); i >= 0 {
		a.queue = slices.Delete(a.queue, i, i+1)
	}
	a.mu.Unlock()
	a.unslotted.Add(1)
	return func() {}
}

// release gives a slot back and hands free slots to the oldest waiters.
func (a *admission) release() {
	a.mu.Lock()
	a.inUse--
	a.grantLocked(a.cfg.Knobs().TSMRangeMaxConcurrent)
	a.mu.Unlock()
}

// grantLocked hands free slots to queued waiters, oldest first. A lowered
// slot count takes effect as slots come back.
func (a *admission) grantLocked(slots int) {
	for len(a.queue) > 0 && a.inUse < slots {
		w := a.queue[0]
		a.queue = a.queue[1:]
		w.granted = true
		a.inUse++
		close(w.ch)
	}
}

// readBucket returns the byte bucket every TS.MRANGE read charges, at
// the current nildb.analytics-read-bps.
func (a *admission) readBucket() *byteBucket {
	a.bucket.setRate(a.cfg.Knobs().AnalyticsReadBPS)
	return &a.bucket
}

// byteBucket is the token bucket that bounds how fast TS.MRANGE reads
// (nildb.analytics-read-bps, design 5.8 step 2): each key and value read
// costs its bytes, and a taker that overdraws the bucket sleeps until the
// debt is paid. It follows query.Bucket; tscmd keeps its own so it does
// not import the query package. A rate of 0 turns it off.
type byteBucket struct {
	mu     sync.Mutex
	rate   int64
	tokens float64
	last   time.Time

	now   func() time.Time
	sleep func(time.Duration)
}

// burst is the bucket's capacity: 50 ms of reads, at least 16 KiB.
func burst(rate int64) float64 { return max(float64(rate)/20, 16<<10) }

func (b *byteBucket) setRate(rate int64) {
	b.mu.Lock()
	if rate != b.rate {
		if b.rate == 0 {
			b.tokens = burst(rate)
		}
		b.rate = rate
		b.tokens = min(b.tokens, burst(rate))
	}
	b.mu.Unlock()
}

// Take charges n bytes; it implements tsstore.ByteTaker.
func (b *byteBucket) Take(n int) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	rate := b.rate
	if rate <= 0 {
		b.mu.Unlock()
		return
	}
	now := b.now()
	if !b.last.IsZero() {
		b.tokens = min(b.tokens+now.Sub(b.last).Seconds()*float64(rate), burst(rate))
	}
	b.last = now
	b.tokens -= float64(n)
	var wait time.Duration
	if b.tokens < 0 {
		wait = time.Duration(-b.tokens / float64(rate) * float64(time.Second))
	}
	b.mu.Unlock()
	if wait > 0 {
		b.sleep(wait)
	}
}
