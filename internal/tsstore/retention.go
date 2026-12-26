package tsstore

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// Collection TTL (design 4.8). Every ts-retention-interval the job drops,
// oldest first, each partition at or above the dropped-through mark X
// whose end is at or below now - TTL: one batch holding the partition's
// range delete, one range delete per head window inside it, the T record
// changes and the put X = end of the partition (on pgheap, sub-ranges
// with X in the last). A partition with no key only moves X. X is never
// moved back, so each partition gets at most one range delete in its life,
// and the sealer deletes without sealing any head row a writer still put
// at or below X. Reads clamp to the TTL, so a reply never depends on
// whether the job ran. Retention takes no exclusive collection lock.
// Close stops the job between partitions and while it reads a
// partition's headers, before that partition's batch (errAbandoned).

// RetainStats report one NIL.TSADMIN RETAIN.
type RetainStats struct {
	Partitions, Windows int
	Rows                int64
	Elapsed             time.Duration
}

func (s *Store) runRetention() {
	defer s.wg.Done()
	for {
		t := time.NewTimer(s.knobs().TSRetentionInterval)
		select {
		case <-s.stop:
			t.Stop()
			return
		case <-t.C:
		}
		_, _ = s.Retain(nil)
	}
}

// Retain runs the retention job over coll (nil: every collection).
func (s *Store) Retain(coll *catalog.Collection) (RetainStats, error) {
	start := time.Now()
	if s.readOnly {
		return RetainStats{}, ErrReadOnlyCall
	}
	colls, err := s.target(coll)
	if err != nil {
		return RetainStats{}, err
	}
	var total RetainStats
	for _, c := range colls {
		if c.ttlMS <= 0 {
			continue
		}
		c.maint.Lock()
		st, err := s.retainLocked(c)
		c.maint.Unlock()
		total.Partitions += st.Partitions
		total.Windows += st.Windows
		total.Rows += st.Rows
		if err != nil && !errors.Is(err, errStop) {
			total.Elapsed = time.Since(start)
			return total, err
		}
	}
	total.Elapsed = time.Since(start)
	return total, nil
}

func (s *Store) retainLocked(c *Collection) (RetainStats, error) {
	var st RetainStats
	if c.isDropped() {
		return st, nil
	}
	bound := s.now().UnixMilli() - c.ttlMS
	pmax := floorTo(bound, c.partMS) - c.partMS // newest partition that ended at or below bound
	x := c.xmark.Load()
	if pmax+c.partMS <= x {
		return st, nil
	}
	from := max(x, minTime)
	v := &View{c: c, r: s.st, mode: viewReader}
	parts, err := v.partitions(from, pmax)
	if err != nil {
		return st, err
	}
	heads, err := s.headWindowsIn(c, from, pmax+c.partMS-c.spanMS)
	if err != nil {
		return st, err
	}
	byPart := make(map[int64][]int64)
	for _, w := range heads {
		p := c.Partition(w)
		byPart[p] = append(byPart[p], w)
	}
	all := slices.Clone(parts)
	for p := range byPart {
		if !slices.Contains(all, p) {
			all = append(all, p)
		}
	}
	slices.Sort(all)
	for _, p := range all {
		if p > pmax {
			break
		}
		if s.stopping() {
			return st, errAbandoned
		}
		n, err := s.dropPartition(c, p, byPart[p])
		if err != nil {
			return st, err
		}
		st.Partitions++
		st.Windows += len(byPart[p])
		st.Rows += n
		hook("retain:partition", c) // after the partition's batch committed
	}
	if end := pmax + c.partMS; end > c.xmark.Load() {
		if s.stopping() {
			return st, errAbandoned
		}
		err := s.commitShared(c, func(txn store.Txn) {
			txn.Put(store.CFTS, layout.TSDroppedKey(c.id), binary.BigEndian.AppendUint64(nil, uint64(end)))
		})
		if err != nil {
			return st, err
		}
		c.xmark.Store(end)
	}
	s.stats.retentionPartitions.Add(int64(st.Partitions))
	return st, nil
}

// commitShared commits fn's writes under LockColl(C, shared) unless C was
// dropped.
func (s *Store) commitShared(c *Collection, fn func(store.Txn)) error {
	unlock := s.st.Lock([]store.LockKey{catalog.CollLock(c.id, false)})
	defer unlock()
	if c.isDropped() {
		return errStop
	}
	txn := s.st.Begin()
	fn(txn)
	return txn.Commit()
}

// headWindowsIn returns the head windows in [wlo, whi] with a skip-scan.
func (s *Store) headWindowsIn(c *Collection, wlo, whi int64) ([]int64, error) {
	wlo, whi = c.Window(wlo), c.Window(whi)
	if wlo > whi {
		return nil, nil
	}
	lo, _ := layout.TSHeadWindowBounds(c.id, wlo, 0)
	_, hi := layout.TSHeadWindowBounds(c.id, whi, math.MaxUint32)
	it := s.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	defer it.Close()
	var out []int64
	for it.SeekToFirst(); it.Valid(); {
		_, w, _, _, _, _, _, ok := layout.SplitTSHeadKey(it.Key())
		if !ok {
			it.Next()
			continue
		}
		out = append(out, w)
		if w > maxTime-c.spanMS {
			break
		}
		next, _ := layout.TSHeadWindowBounds(c.id, w+c.spanMS, 0)
		it.Seek(next)
	}
	return out, it.Err()
}

// dropPartition deletes partition p and its head windows and moves X to
// its end, then forgets them in memory. It returns the chunk rows it
// removed.
func (s *Store) dropPartition(c *Collection, p int64, wins []int64) (int64, error) {
	// Sealed statistics of the partition, per entity.
	type delta struct{ rows, parts, bytes int64 }
	deltas := make(map[uint64]*delta)
	var rows int64
	hlo, hhi := layout.TSHeaderBounds(c.id, p)
	it := s.st.Iter(store.CFTS, hlo, hhi, store.IterOpts{})
	var h tscodec.Header
	seen := 0
	for it.SeekToFirst(); it.Valid(); it.Next() {
		if seen++; seen%stopEvery == 0 && s.stopping() {
			it.Close()
			return 0, errAbandoned
		}
		_, _, _, ent, _, _, ok := layout.SplitTSChunkKey(it.Key())
		if !ok {
			continue
		}
		if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
			it.Close()
			return 0, err
		}
		d := deltas[ent]
		if d == nil {
			d = &delta{}
			deltas[ent] = d
		}
		d.rows += int64(h.Rows)
		d.parts++
		d.bytes += int64(len(it.Value())) + int64(h.BodyLen) + 64
		rows += int64(h.Rows)
	}
	err := it.Err()
	it.Close()
	if err != nil {
		return 0, err
	}
	end := p + c.partMS
	newStats := make(map[*Entity]sealedStats)
	for ver, d := range deltas {
		e := c.entity(ver)
		if e == nil {
			continue
		}
		e.mu.Lock()
		ns := e.sealed
		e.mu.Unlock()
		ns.rows -= d.rows
		ns.parts -= d.parts
		ns.bytes -= d.bytes
		if ns.rows <= 0 {
			ns = sealedStats{first: maxTime, last: minTime}
		} else if ns.first < end {
			ns.first = end // the earliest surviving part starts at or after the drop
		}
		newStats[e] = ns
	}
	putMark := func(txn store.Txn) {
		for e, ns := range newStats {
			txn.Put(store.CFTS, layout.TSStatsKey(nil, c.id, e.Version), encodeStats(ns, c.redis))
		}
		txn.Put(store.CFTS, layout.TSDroppedKey(c.id), binary.BigEndian.AppendUint64(nil, uint64(end)))
	}
	plo, phi := layout.TSPartitionBounds(c.id, p)
	if s.st.Engine() == store.EnginePgHeap {
		for _, w := range wins {
			lo, hi := layout.TSHeadWindowBounds(c.id, w, math.MaxUint32)
			if err := s.deleteRange(c, lo, hi, nil, true); err != nil {
				return 0, err
			}
		}
		if err := s.deleteRange(c, plo, phi, putMark, true); err != nil {
			return 0, err
		}
	} else {
		err := s.deleteRange(c, plo, phi, func(txn store.Txn) {
			for _, w := range wins {
				lo, hi := layout.TSHeadWindowBounds(c.id, w, math.MaxUint32)
				_ = txn.DeleteRange(store.CFTS, lo, hi)
			}
			putMark(txn)
		}, true)
		if err != nil {
			return 0, err
		}
		if rangeDeleteHook != nil {
			for _, w := range wins {
				lo, hi := layout.TSHeadWindowBounds(c.id, w, math.MaxUint32)
				rangeDeleteHook(lo, hi, 0)
			}
		}
	}
	c.xmark.Store(end)
	s.st.ScheduleCompact(store.CFTS, plo, phi)
	for _, w := range wins {
		lo, hi := layout.TSHeadWindowBounds(c.id, w, math.MaxUint32)
		s.st.ScheduleCompact(store.CFTS, lo, hi)
	}
	for e, ns := range newStats {
		e.mu.Lock()
		e.sealed = ns
		e.mu.Unlock()
	}
	c.wmu.Lock()
	var memWins []int64
	for w := range c.wins {
		if w >= p && w < end {
			memWins = append(memWins, w)
		}
	}
	c.wmu.Unlock()
	for _, w := range memWins {
		c.dropWindow(w)
	}
	return rows, nil
}
