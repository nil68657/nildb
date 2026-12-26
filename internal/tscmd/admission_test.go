package tscmd

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/config"
)

func TestAdmissionQueue(t *testing.T) {
	cfg := config.Default()
	cfg.TSMRangeMaxConcurrent = 2
	cfg.TSMRangeQueueWait = time.Second
	a := newAdmission(&cfg)
	r1, r2 := a.acquire(), a.acquire()
	// A third command waits; a released slot goes to it, oldest first.
	got := make(chan int, 2)
	go func() { a.acquire(); got <- 1 }()
	time.Sleep(20 * time.Millisecond)
	go func() { a.acquire(); got <- 2 }()
	time.Sleep(20 * time.Millisecond)
	r1()
	if first := <-got; first != 1 {
		t.Fatalf("slot went to waiter %d, want the oldest", first)
	}
	r2()
	if second := <-got; second != 2 {
		t.Fatalf("second slot went to %d", second)
	}
	if a.waits.Load() != 2 || a.unslotted.Load() != 0 {
		t.Fatalf("waits %d unslotted %d", a.waits.Load(), a.unslotted.Load())
	}
	// With every slot held, a command runs unslotted after the wait.
	cfg.TSMRangeQueueWait = 30 * time.Millisecond
	start := time.Now()
	release := a.acquire()
	if d := time.Since(start); d < 25*time.Millisecond || d > time.Second {
		t.Fatalf("unslotted after %v", d)
	}
	release() // a no-op
	if a.unslotted.Load() != 1 || a.inUse != 2 {
		t.Fatalf("unslotted %d, in use %d", a.unslotted.Load(), a.inUse)
	}
}

func TestByteBucket(t *testing.T) {
	var slept time.Duration
	now := time.Unix(0, 0)
	b := &byteBucket{now: func() time.Time { return now }, sleep: func(d time.Duration) { slept += d }}
	b.Take(1 << 30) // rate 0: off
	if slept != 0 {
		t.Fatal("an unset bucket slept")
	}
	b.setRate(1 << 20)
	b.Take(int(burst(1<<20)) + 1<<20) // one second of debt beyond the burst
	if slept < 900*time.Millisecond || slept > 1100*time.Millisecond {
		t.Fatalf("slept %v, want about 1s", slept)
	}
}

// Ten concurrent TS.MRANGE with four slots: none fails, four run in a
// slot, six wait one second and then run without one.
func TestAdmissionTenMranges(t *testing.T) {
	env := spawn(t, nil)
	c := env.Client(t, 2)
	mustOK(t, c, "TS.ADD", "m", 1, 1, "LABELS", "g", "1")
	hold := 2 * time.Second
	sleep := func() { time.Sleep(hold) }
	mrangeHook.Store(&sleep)
	defer mrangeHook.Store(nil)
	var wg sync.WaitGroup
	took := make([]time.Duration, 10)
	errs := make([]any, 10)
	for i := range 10 {
		cl := env.Client(t, 2)
		mustOK(t, cl, "PING")
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			errs[i] = do(t, cl, "TS.MRANGE", "-", "+", "FILTER", "g=1")
			took[i] = time.Since(start)
		}()
	}
	wg.Wait()
	mrangeHook.Store(nil)
	for i, e := range errs {
		if !isArrayOf(e, 1) {
			t.Fatalf("TS.MRANGE %d replied %#v", i, e)
		}
		// A waiter runs after at most the 1 s queue wait, so no command
		// takes two holds.
		if took[i] > hold+time.Second+800*time.Millisecond {
			t.Fatalf("TS.MRANGE %d took %v", i, took[i])
		}
	}
	if w, _ := strconv.Atoi(infoField(t, c, "timeseries", "ts_mrange_waits")); w != 6 {
		t.Fatalf("ts_mrange_waits %d, want 6", w)
	}
	if u, _ := strconv.Atoi(infoField(t, c, "timeseries", "ts_mrange_unslotted")); u != 6 {
		t.Fatalf("ts_mrange_unslotted %d, want 6", u)
	}
}

func isArrayOf(v any, n int) bool {
	a, ok := v.([]any)
	return ok && len(a) == n
}
