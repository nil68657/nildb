package tsstore

import (
	"time"

	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/store"
)

// Timestamps the store accepts and reads, in Unix milliseconds. The range
// (about ±146,000 years) leaves room for window and partition arithmetic
// at both ends without overflow.
const (
	minTime int64 = -1 << 62
	maxTime int64 = 1 << 62
)

// Part and batch limits (design sections 3.4, 4.6 and 4.8).
const (
	// sealBatchBytes is the most part bytes one sealer commit carries.
	sealBatchBytes = 4 << 20
	// sweepRoundBytes is the most key and value bytes one sweeper round
	// deletes; the next round resumes where it stopped.
	sweepRoundBytes = 256 << 20
	// graveTTL is how long a swept entity stays visible to views whose
	// reader still sees it alive: the longest lease (store.DefaultLeaseMax).
	graveTTL = 10 * time.Minute
	// pendingTTL is how long an entity created by a command that never
	// committed stays in the pending map before the sweeper drops it.
	pendingTTL = time.Hour
	// valueField is the field id of a TS.* sample's value (design 3.5).
	valueField uint32 = 1
	// entityOverhead estimates the memory of one cached entity without
	// its tail, for the ts-cache-mb budget.
	entityOverhead = 320
)

// Tunables that tests lower. They are variables only for that reason.
var (
	// sealBatchEntities is the most entities one sealer commit carries.
	sealBatchEntities = 1024
	// pgheapSubRange is the most keys one pgheap range delete covers
	// (design 4.6 step 5 and 4.8).
	pgheapSubRange = 4096
)

// Test hooks. Production code never sets them.
var (
	// testHook runs at the named points of a seal pass and of recovery:
	// "seal:epoch" after the epoch bump commits, "seal:read" after the
	// pass read a window's head rows and before it writes parts (between
	// design 4.6 steps 2 and 4), "seal:batch" after each part batch
	// commits, "seal:delete" before the head range delete, and "recovery"
	// before Open's recovery seal.
	testHook func(point string, c *Collection)
	// rangeDeleteHook sees every ts range delete the store commits, with
	// the number of keys in it when the engine is pgheap (0 otherwise).
	rangeDeleteHook func(lo, hi []byte, keys int)
)

func hook(point string, c *Collection) {
	if testHook != nil {
		testHook(point, c)
	}
}

// partCap is the byte cap of one chunk part or tail segment on an engine
// (decision A10): RocksDB's and the LSM's value threshold, a quarter page
// minus the key on the B+ tree, and pgheap's TOAST threshold.
func partCap(engine string) int {
	switch engine {
	case store.EngineBTree:
		return 980
	case store.EnginePgHeap:
		return 1900
	}
	return 60 << 10
}

// knobs reads the runtime knobs; a nil config gives the defaults.
func (s *Store) knobs() config.Knobs { return s.cfg.Knobs() }

// cacheBudget is ts-cache-mb in bytes.
func (s *Store) cacheBudget() int64 { return int64(s.knobs().TSCacheMB) << 20 }

// now reads the store clock.
func (s *Store) now() time.Time { return s.st.Clock()() }

// floorTo returns the start of the bin of width w (in ms) that holds ts,
// with ts clamped into [minTime, maxTime].
func floorTo(ts, w int64) int64 {
	ts = clampTime(ts)
	m := ts % w
	if m < 0 {
		m += w
	}
	return ts - m
}

func clampTime(ts int64) int64 { return min(max(ts, minTime), maxTime) }
