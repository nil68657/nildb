package query

import (
	"fmt"
	"sync/atomic"

	"github.com/nil68657/nildb/internal/doc"
)

// Accountant charges the memory that blocking stages ($group, $sort, the
// geo candidate sets, distinct values) hold against one limit per run:
// MAXMEM, 100 MiB by default for NIL.AGGREGATE and 32 MiB for DOC.*. There
// is no spill; crossing the limit fails the run with MongoDB's wording
// (architecture.md section 7). Row-path stages call it from the one
// goroutine that drives a run; the block executor's workers call it
// concurrently, so used and peak are atomic (design section 5.12).
type Accountant struct {
	limit int64
	used  atomic.Int64
	peak  atomic.Int64
}

// NewAccountant returns an accountant for limit bytes; 0 means unlimited.
func NewAccountant(limit int64) *Accountant { return &Accountant{limit: limit} }

// Grow charges n bytes on behalf of stage ("$group", "$sort", ...) and
// fails once the total passes the limit. A negative n returns bytes, as an
// accumulator whose state shrank reports. Peak records every total Grow
// reaches, so it is the largest value used ever held.
func (a *Accountant) Grow(stage string, n int64) error {
	u := a.used.Add(n)
	for p := a.peak.Load(); u > p; p = a.peak.Load() {
		if a.peak.CompareAndSwap(p, u) {
			break
		}
	}
	if a.limit > 0 && u > a.limit {
		return MemLimitError(stage, a.limit)
	}
	return nil
}

// Shrink returns n bytes; used never goes below 0.
func (a *Accountant) Shrink(n int64) {
	for {
		u := a.used.Load()
		if a.used.CompareAndSwap(u, max(u-n, 0)) {
			return
		}
	}
}

// Used returns the bytes charged now.
func (a *Accountant) Used() int64 { return a.used.Load() }

// Peak returns the most bytes charged at once.
func (a *Accountant) Peak() int64 { return a.peak.Load() }

// Limit returns the limit, 0 for none.
func (a *Accountant) Limit() int64 { return a.limit }

// MemLimitError is the error a stage reports when the run's memory limit
// is crossed: "ERR $group exceeded memory limit of N bytes (allowDiskUse
// is not supported)".
func MemLimitError(stage string, limit int64) error {
	return &doc.Error{Code: CodeMemoryLimit, Msg: fmt.Sprintf("%s exceeded memory limit of %d bytes (allowDiskUse is not supported)", stage, limit)}
}
