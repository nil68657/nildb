package tsstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// The sweeper (design 4.8). Every ts-sweep-interval it visits the hidden
// collections of TS.* keys and point-deletes, in batches committed under
// LockColl(C, shared):
//   - every part (header and body) of a live key whose max time is below
//     max(last - RETENTION, floor), up to sweepRoundBytes of keys per
//     round, resuming where the last round stopped;
//   - every part of a dead key (DEL, expiry, FLUSHDB: the version map no
//     longer names its version), then its T, E, L, R and r records.
// The sealer drops the head rows of dead keys. Close stops a round while
// it reads headers, before any delete, and between entities once the
// batch holding the entities before is committed (errAbandoned), so an
// entity's deletes and its T record never part.

// SweepStats report one NIL.TSADMIN SWEEP.
type SweepStats struct {
	Chunks, Labels, Entities int
	Elapsed                  time.Duration
}

func (s *Store) runSweeper() {
	defer s.wg.Done()
	for {
		t := time.NewTimer(s.knobs().TSSweepInterval)
		select {
		case <-s.stop:
			t.Stop()
			return
		case <-t.C:
		}
		_, _ = s.Sweep(nil)
	}
}

// Sweep runs a sweeper round over coll (nil: every collection).
func (s *Store) Sweep(coll *catalog.Collection) (SweepStats, error) {
	start := time.Now()
	if s.readOnly {
		return SweepStats{}, ErrReadOnlyCall
	}
	colls, err := s.target(coll)
	if err != nil {
		return SweepStats{}, err
	}
	var total SweepStats
	now := s.now()
	for _, c := range colls {
		c.pruneGraves(now)
		if !c.redis {
			continue
		}
		c.maint.Lock()
		st, err := s.sweepLocked(c, now)
		c.maint.Unlock()
		total.Chunks += st.Chunks
		total.Labels += st.Labels
		total.Entities += st.Entities
		if err != nil && !errors.Is(err, errStop) {
			total.Elapsed = time.Since(start)
			return total, err
		}
	}
	total.Elapsed = time.Since(start)
	return total, nil
}

// sweepBatchKeys is the most deletes one sweeper commit carries. It is a
// variable only so tests can lower it.
var sweepBatchKeys = 1024

type sweepEnt struct {
	e       *Entity // nil for a version with no cached entity
	dead    bool
	bound   int64 // parts with max time below it go
	keys    [][]byte
	rows    int64
	parts   int64
	bytes   int64
	firstOK bool
	first   int64 // min time of the first surviving part seen
}

func (s *Store) sweepLocked(c *Collection, now time.Time) (SweepStats, error) {
	var st SweepStats
	if c.isDropped() {
		return st, nil
	}
	// Versions with an entity record, and which of them are dead.
	var vers []uint64
	if err := c.scanPrefix(s.st, layout.TSEntity, func(k, _ []byte) error {
		if len(k) == 13 {
			vers = append(vers, binary.BigEndian.Uint64(k[5:]))
		}
		return nil
	}); err != nil {
		return st, err
	}
	live, err := s.liveVersions(c, slices.Clone(vers))
	if err != nil {
		return st, err
	}
	liveSet := make(map[uint64]bool, len(live))
	for _, v := range live {
		liveSet[v] = true
	}
	ents := make(map[uint64]*sweepEnt)
	for _, v := range vers {
		se := &sweepEnt{e: c.entity(v), dead: !liveSet[v], bound: minTime}
		if !se.dead && se.e != nil {
			se.e.mu.Lock()
			if a := se.e.Attrs; a != nil && a.Retention > 0 && se.e.hasLast {
				se.bound = max(se.e.lastTS-a.Retention, se.e.Floor)
			} else {
				se.bound = se.e.Floor
			}
			se.e.mu.Unlock()
		}
		ents[v] = se
	}

	// Parts, partition by partition, from the resume cursor.
	v := &View{c: c, r: s.st, mode: viewReader}
	parts, err := v.partitions(minTime, maxTime)
	if err != nil {
		return st, err
	}
	budget := int64(sweepRoundBytes)
	var resume []byte
	var h tscodec.Header
	seen := 0
scan:
	for _, p := range parts {
		lo, hi := layout.TSHeaderBounds(c.id, p)
		if c.sweepCursor != nil && bytes.Compare(c.sweepCursor, hi) >= 0 {
			continue
		}
		it := s.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
		if c.sweepCursor != nil && bytes.Compare(c.sweepCursor, lo) > 0 {
			it.Seek(c.sweepCursor)
		} else {
			it.SeekToFirst()
		}
		for ; it.Valid(); it.Next() {
			if seen++; seen%stopEvery == 0 && s.stopping() {
				it.Close()
				return st, errAbandoned
			}
			_, _, _, ent, win, num, ok := layout.SplitTSChunkKey(it.Key())
			if !ok {
				continue
			}
			se := ents[ent]
			if se == nil {
				se = &sweepEnt{dead: true, bound: minTime}
				ents[ent] = se
			}
			if err := tscodec.ParseHeader(it.Value(), &h); err != nil {
				it.Close()
				return st, err
			}
			if !se.dead && h.MaxTime >= se.bound {
				if !se.firstOK {
					se.firstOK, se.first = true, h.MinTime
				}
				continue
			}
			if budget <= 0 {
				resume = slices.Clone(it.Key())
				it.Close()
				break scan
			}
			size := int64(len(it.Value())) + int64(h.BodyLen) + 64
			se.keys = append(se.keys, slices.Clone(it.Key()), layout.TSChunkKey(nil, c.id, p, layout.ChunkBody, ent, win, num))
			se.rows += int64(h.Rows)
			se.parts++
			se.bytes += size
			budget -= size
		}
		err := it.Err()
		it.Close()
		if err != nil {
			return st, err
		}
	}
	c.sweepCursor = resume

	order := make([]uint64, 0, len(ents))
	for ver := range ents {
		order = append(order, ver)
	}
	slices.Sort(order)
	b := &sweepBatch{s: s, c: c, txn: s.st.Begin(), now: now}
	defer func() { b.txn.Discard() }()
	for _, ver := range order {
		se := ents[ver]
		if s.stopping() {
			// Commit what the entities before this one queued, which
			// finishes an entity whose deletes spanned a batch.
			if err := b.commit(); err != nil {
				return st, err
			}
			return st, errAbandoned
		}
		for _, k := range se.keys {
			b.txn.Delete(store.CFTS, k)
			b.n++
			if b.n >= sweepBatchKeys {
				if err := b.commit(); err != nil {
					return st, err
				}
			}
		}
		st.Chunks += int(se.parts)
		s.stats.sweeperParts.Add(se.parts)
		switch {
		case se.dead:
			n, err := s.deadRecords(c, b, ver)
			if err != nil {
				return st, err
			}
			st.Labels += n
			st.Entities++
			if se.e != nil {
				b.gone = append(b.gone, se.e)
			}
		case se.parts > 0 && se.e != nil:
			e := se.e
			e.mu.Lock()
			ns := e.sealed
			e.mu.Unlock()
			ns.rows -= se.rows
			ns.parts -= se.parts
			ns.bytes -= se.bytes
			if ns.rows <= 0 {
				ns = sealedStats{first: maxTime, last: minTime}
			} else if se.firstOK {
				ns.first = se.first
			}
			b.txn.Put(store.CFTS, layout.TSStatsKey(nil, c.id, ver), encodeStats(ns, c.redis))
			b.n++
			b.apply = append(b.apply, func() {
				e.mu.Lock()
				e.sealed = ns
				e.mu.Unlock()
			})
		}
		if b.n >= sweepBatchKeys {
			if err := b.commit(); err != nil {
				return st, err
			}
		}
	}
	if err := b.commit(); err != nil {
		return st, err
	}
	return st, nil
}

// deadRecords queues the deletes of a dead key's T, E, L, R and r records
// and returns the label entries it removes.
func (s *Store) deadRecords(c *Collection, b *sweepBatch, ver uint64) (int, error) {
	b.txn.Delete(store.CFTS, layout.TSStatsKey(nil, c.id, ver))
	b.txn.Delete(store.CFTS, layout.TSEntityKey(nil, c.id, ver))
	b.n += 2
	labels := 0
	if v, ok, err := s.st.Get(store.CFTS, layout.TSEntityKey(nil, c.id, ver)); err != nil {
		return 0, err
	} else if ok {
		if rec, err := decodeEntity(v, true); err == nil && rec.attrs != nil {
			for _, k := range keyLabelKeys(c.id, ver, rec.attrs.Labels) {
				b.txn.Delete(store.CFTS, k)
				b.n++
				labels++
			}
		}
	}
	rules, err := c.scanRules(s.st, ver)
	if err != nil {
		return 0, err
	}
	for _, r := range rules {
		b.txn.Delete(store.CFTS, layout.TSRuleKey(nil, c.id, r.Src, r.Dst))
		b.txn.Delete(store.CFTS, layout.TSRuleDstKey(nil, c.id, r.Dst))
		b.n += 2
	}
	if v, ok, err := s.st.Get(store.CFTS, layout.TSRuleDstKey(nil, c.id, ver)); err != nil {
		return 0, err
	} else if ok && len(v) == 8 {
		b.txn.Delete(store.CFTS, layout.TSRuleKey(nil, c.id, binary.BigEndian.Uint64(v), ver))
		b.txn.Delete(store.CFTS, layout.TSRuleDstKey(nil, c.id, ver))
		b.n += 2
	}
	return labels, nil
}

type sweepBatch struct {
	s     *Store
	c     *Collection
	txn   store.Txn
	n     int
	apply []func()
	gone  []*Entity // dead keys whose records the batch deletes
	now   time.Time
}

// applied runs the batch's cache changes once its deletes are durable. The
// dead keys leave the entity maps and the label postings together, one
// pass per list (Collection.remove).
func (b *sweepBatch) applied() {
	for _, fn := range b.apply {
		fn()
	}
	b.c.remove(b.gone, b.now)
	b.apply, b.gone = nil, nil
}

func (b *sweepBatch) commit() error {
	if b.txn.Len() == 0 {
		b.applied()
		return nil
	}
	unlock := b.s.st.Lock([]store.LockKey{catalog.CollLock(b.c.id, false)})
	if b.c.isDropped() {
		unlock()
		b.txn.Discard()
		return errStop
	}
	err := b.txn.Commit()
	unlock()
	if err != nil {
		return err
	}
	b.applied()
	b.txn, b.n = b.s.st.Begin(), 0
	hook("sweep:batch", b.c)
	return nil
}
