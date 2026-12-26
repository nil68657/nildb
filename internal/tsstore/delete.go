package tsstore

import (
	"bytes"
	"slices"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// DeleteRange deletes e's samples in [from, to] (TS.DEL, and DOC.DELETE
// once per matching entity): it counts them through a view and writes
// one delete marker into the head of every window that holds one, under
// the current epoch (design 4.9). The sealer applies the markers when it
// seals those windows again. The caller holds the collection's lock
// (shared for TS.DEL with the key's lock, exclusive for DOC.DELETE).
func (c *Collection) DeleteRange(w *WriteCtx, e *Entity, from, to int64) (deleted int64, err error) {
	defer w.flushNoHooks()
	if c.isDropped() {
		return 0, ErrDropped
	}
	from, to = clampTime(from), clampTime(to)
	if from > to {
		return 0, nil
	}
	var r store.Reader
	if w.Reader != nil && isTxn(w.Reader) {
		r = w.Reader
	}
	v, err := c.NewView(r, ReadOpts{})
	if err != nil {
		return 0, err
	}
	defer v.Close()
	perWin := make(map[int64]int64)
	err = v.series(e, from, to, false, []uint32{}, nil, true, func(_ *tscodec.Header, b *tscodec.Block) error {
		for i := range b.N {
			perWin[c.Window(b.Time[i])]++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if len(perWin) == 0 {
		return 0, nil
	}
	// The newest sample that survives: the last sample unless it is in
	// range, then the newest one before from.
	var hasNew bool
	var newTS int64
	var newVal float64
	if c.redis {
		hasLast, last, lastVal := c.effectiveLast(e, c.overlay(w).peek(e.Version))
		switch {
		case !hasLast:
		case last < from || last > to:
			hasNew, newTS, newVal = true, last, lastVal
		default:
			err = v.series(e, minTime, from-1, true, []uint32{valueField}, nil, true, func(_ *tscodec.Header, b *tscodec.Block) error {
				if hasNew || b.N == 0 {
					return nil
				}
				i := b.N - 1
				hasNew, newTS = true, b.Time[i]
				if len(b.Cols) > 0 && b.Cols[0].Has(i) {
					newVal = columnFloat(&b.Cols[0], i)
				}
				return nil
			})
			if err != nil {
				return 0, err
			}
		}
	}
	wins := make([]int64, 0, len(perWin))
	for win := range perWin {
		wins = append(wins, win)
	}
	slices.Sort(wins)
	for i, win := range wins {
		n := perWin[win]
		deleted += n
		pr := &pendRow{kind: tscodec.RowDelete, to: to, net: -n}
		if c.redis && i == len(wins)-1 {
			pr.last, pr.hasNew, pr.newTS, pr.lastV = lastSet, hasNew, newTS, newVal
		}
		c.putHead(w, e, max(from, win), tscodec.AppendDeleteMarker(nil, to), pr)
	}
	if oe := c.overlay(w).ent(e.Version); oe != nil {
		oe.deleted = append(oe.deleted, [2]int64{from, to})
		for ts := range oe.samples {
			if ts >= from && ts <= to {
				delete(oe.samples, ts)
			}
		}
		if c.redis {
			oe.known, oe.hasLast, oe.lastTS, oe.lastVal = true, hasNew, newTS, newVal
		}
	}
	return deleted, nil
}

// deleteRange deletes [lo, hi) of ts in one commit, or on pgheap in
// sub-ranges of at most pgheapSubRange keys, each its own commit (design
// 4.6 step 5, 4.8). extra adds puts to the last commit. With lock, every
// commit runs under LockColl(C, shared) after checking C was not
// dropped; DropCollection, whose caller holds the exclusive lock, passes
// false.
func (s *Store) deleteRange(c *Collection, lo, hi []byte, extra func(store.Txn), lock bool) error {
	commit := func(a, b []byte, keys int, last bool) error {
		var unlock func()
		if lock {
			unlock = s.st.Lock([]store.LockKey{catalog.CollLock(c.id, false)})
			defer unlock()
			if c.isDropped() {
				return errStop
			}
		}
		txn := s.st.Begin()
		if bytes.Compare(a, b) < 0 {
			if err := txn.DeleteRange(store.CFTS, a, b); err != nil {
				txn.Discard()
				return err
			}
		}
		if last && extra != nil {
			extra(txn)
		}
		if err := txn.Commit(); err != nil {
			return err
		}
		if rangeDeleteHook != nil {
			rangeDeleteHook(a, b, keys)
		}
		s.written.add(s.now().UnixMilli(), int64(len(a)+len(b)))
		return nil
	}
	if s.st.Engine() != store.EnginePgHeap {
		return commit(lo, hi, 0, true)
	}
	bounds, counts, err := s.subRanges(lo, hi)
	if err != nil {
		return err
	}
	for i := 0; i+1 < len(bounds); i++ {
		if err := commit(bounds[i], bounds[i+1], counts[i], i+2 == len(bounds)); err != nil {
			return err
		}
	}
	return nil
}

// subRanges splits [lo, hi) at every pgheapSubRange-th key: bounds[i],
// bounds[i+1] is one sub-range holding counts[i] keys.
func (s *Store) subRanges(lo, hi []byte) (bounds [][]byte, counts []int, err error) {
	bounds = [][]byte{slices.Clone(lo)}
	it := s.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	n := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		if n == pgheapSubRange {
			bounds = append(bounds, slices.Clone(it.Key()))
			counts = append(counts, n)
			n = 0
		}
		n++
	}
	if err := it.Err(); err != nil {
		return nil, nil, err
	}
	bounds = append(bounds, slices.Clone(hi))
	counts = append(counts, n)
	return bounds, counts, nil
}

// deleteBounds deletes TSCollBounds(c) after a drop (pgheap, in
// sub-ranges) or for an orphan coll_id at Open.
func (s *Store) deleteBounds(c *Collection, id uint32, lock bool) error {
	lo, hi := layout.TSCollBounds(id)
	if hi == nil {
		return nil
	}
	if err := s.deleteRange(c, lo, hi, nil, lock); err != nil {
		return err
	}
	s.st.ScheduleCompact(store.CFTS, lo, hi)
	return nil
}
