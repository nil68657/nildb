package query

import (
	"math/rand/v2"
	"sync"
	"testing"
)

// TestAccountantConcurrent runs 16 goroutines against one Accountant. In
// the first phase every goroutine grows and then waits until all have, so
// the true maximum of used is the sum of the grows and peak must equal it.
// The second phase grows and shrinks at random; used returns to 0 and peak
// never drops. Run it with -race.
func TestAccountantConcurrent(t *testing.T) {
	const workers = 16
	a := NewAccountant(0)
	var grown, release sync.WaitGroup
	grown.Add(workers)
	release.Add(1)
	var done sync.WaitGroup
	var want int64
	for w := range workers {
		n := int64(1000 + w*37)
		want += n
		done.Add(1)
		go func() {
			defer done.Done()
			if err := a.Grow("$group", n); err != nil {
				t.Error(err)
			}
			grown.Done()
			release.Wait()
			a.Shrink(n)
		}()
	}
	grown.Wait()
	if got := a.Used(); got != want {
		t.Errorf("used with every grow held = %d, want %d", got, want)
	}
	release.Done()
	done.Wait()
	if a.Used() != 0 {
		t.Fatalf("used after every shrink = %d, want 0", a.Used())
	}
	if a.Peak() != want {
		t.Fatalf("peak = %d, want the true maximum %d", a.Peak(), want)
	}

	// Random phase: each goroutine keeps a stack of charges and returns
	// them all. Every Used() a goroutine reads right after its own Grow is
	// a value used held, so peak is at least the largest of them.
	var mu sync.Mutex
	var seen int64
	for w := range workers {
		done.Add(1)
		go func() {
			defer done.Done()
			r := rand.New(rand.NewPCG(uint64(w), 7))
			var held []int64
			local := int64(0)
			for range 2000 {
				if len(held) == 0 || r.IntN(3) > 0 {
					n := int64(1 + r.IntN(500))
					if err := a.Grow("$sort", n); err != nil {
						t.Error(err)
						return
					}
					local = max(local, a.Used())
					held = append(held, n)
					continue
				}
				a.Shrink(held[len(held)-1])
				held = held[:len(held)-1]
			}
			for _, n := range held {
				a.Shrink(n)
			}
			mu.Lock()
			seen = max(seen, local)
			mu.Unlock()
		}()
	}
	done.Wait()
	if a.Used() != 0 {
		t.Fatalf("used after the random phase = %d, want 0", a.Used())
	}
	if a.Peak() < max(seen, want) {
		t.Fatalf("peak %d is below an observed total %d", a.Peak(), max(seen, want))
	}
}

func TestAccountantLimit(t *testing.T) {
	a := NewAccountant(100)
	if err := a.Grow("$group", 100); err != nil {
		t.Fatalf("at the limit: %v", err)
	}
	err := a.Grow("$group", 1)
	const want = "ERR $group exceeded memory limit of 100 bytes (allowDiskUse is not supported)"
	if err == nil || err.Error() != want {
		t.Fatalf("past the limit: %v, want %q", err, want)
	}
	a.Shrink(1000)
	if a.Used() != 0 || a.Peak() != 101 || a.Limit() != 100 {
		t.Fatalf("used %d peak %d limit %d", a.Used(), a.Peak(), a.Limit())
	}
	// A negative grow returns bytes, as a shrinking accumulator reports.
	if err := a.Grow("$group", 50); err != nil {
		t.Fatal(err)
	}
	if err := a.Grow("$group", -20); err != nil || a.Used() != 30 {
		t.Fatalf("negative grow: used %d, %v", a.Used(), err)
	}
}

// TestStatsLastMemPeak checks that a run records its Accountant peak in
// the Stats it was given.
func TestStatsLastMemPeak(t *testing.T) {
	e, c := findEnv(t)
	var st Stats
	_, got, err := e.aggregate(c, `[{"$sort": {"z": 1}}]`, Options{Stats: &st})
	if err != nil || len(got) == 0 {
		t.Fatalf("sort: %d rows, %v", len(got), err)
	}
	if st.LastMemPeak.Load() <= 0 || st.Rows.Load() != int64(len(got)) {
		t.Fatalf("LastMemPeak %d, Rows %d for %d sorted rows", st.LastMemPeak.Load(), st.Rows.Load(), len(got))
	}
	if st.Blocks.Load() != 0 || st.ChunksDecoded.Load() != 0 || st.ChunksFromHeaders.Load() != 0 || st.HeadRows.Load() != 0 {
		t.Fatalf("a row plan moved the block counters")
	}
}
