package tsstore

import (
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
	"github.com/nil68657/nildb/internal/layout"
)

// The entity cache (design 4.4). Every entity of every loaded collection
// stays in memory; the ts-cache-mb budget is enforced by evicting tails,
// CLOCK over entities. An evicted tail leaves its windows marked
// incomplete, and reads of that entity scan the head through their
// snapshot until those windows are sealed. The entity itself, with its
// last sample, is never evicted, so TS.ADD's fast path (ts > last, no
// read under BLOCK) can trust it.
//
// Name mappings of TS.* keys are guarded by generations: one counter per
// stripe of (db, key) and one per database. A fill records both before
// its store read and installs only if neither moved.

const genStripes = 4096

// keyEntry maps a TS.* key name to its entity.
type keyEntry struct {
	e        *Entity
	expireMS int64
}

type cacheState struct {
	budget func() int64

	mu    sync.Mutex
	ring  []*Entity
	slot  map[*Entity]cacheSlot
	hand  int
	holes int

	bytes     atomic.Int64 // entities and tails
	tail      atomic.Int64 // tails alone
	hits      atomic.Int64
	misses    atomic.Int64
	evictions atomic.Int64
	evicting  atomic.Bool
}

// cacheSlot is an entity's place on the ring and the size it was counted
// at, so removing it never reads attributes TS.ALTER may be changing.
type cacheSlot struct {
	idx  int
	size int64
}

func (cs *cacheState) init(budget func() int64) {
	cs.budget = budget
	cs.slot = make(map[*Entity]cacheSlot)
}

func entitySize(e *Entity) int64 {
	n := int64(entityOverhead + len(e.canon) + len(e.Meta.Value))
	if e.Attrs != nil {
		for _, l := range e.Attrs.Labels {
			n += int64(len(l.Name) + len(l.Value) + 48)
		}
	}
	return n
}

// add counts e and puts it on the CLOCK ring.
func (cs *cacheState) add(e *Entity) {
	cs.mu.Lock()
	if _, ok := cs.slot[e]; !ok {
		size := entitySize(e)
		cs.slot[e] = cacheSlot{idx: len(cs.ring), size: size}
		cs.ring = append(cs.ring, e)
		cs.bytes.Add(size)
	}
	cs.mu.Unlock()
}

// remove takes e off the ring and uncounts it and its tail.
func (cs *cacheState) remove(e *Entity) {
	cs.mu.Lock()
	sl, ok := cs.slot[e]
	if ok {
		delete(cs.slot, e)
		cs.ring[sl.idx] = nil
		cs.holes++
		cs.bytes.Add(-sl.size)
		if cs.holes > 64 && cs.holes > len(cs.ring)/2 {
			cs.compactLocked()
		}
	}
	cs.mu.Unlock()
	if ok {
		e.mu.Lock()
		cs.bytes.Add(-int64(e.tailBytes))
		cs.tail.Add(-int64(e.tailBytes))
		e.tailBytes = 0
		e.mu.Unlock()
	}
}

func (cs *cacheState) compactLocked() {
	out := cs.ring[:0]
	for _, e := range cs.ring {
		if e != nil {
			sl := cs.slot[e]
			sl.idx = len(out)
			cs.slot[e] = sl
			out = append(out, e)
		}
	}
	clear(cs.ring[len(out):])
	cs.ring = out
	cs.holes = 0
	if cs.hand >= len(cs.ring) {
		cs.hand = 0
	}
}

// grew records n more tail bytes and evicts when over budget. The caller
// holds no entity lock.
func (cs *cacheState) grew(n int) {
	if n == 0 {
		return
	}
	cs.tail.Add(int64(n))
	if cs.bytes.Add(int64(n)) > cs.budget() && n > 0 {
		cs.evict()
	}
}

// evictIfOver evicts when the cache is over its budget.
func (cs *cacheState) evictIfOver() {
	if cs.bytes.Load() > cs.budget() {
		cs.evict()
	}
}

// evict drops tails, CLOCK over entities, until the cache is under 90%
// of its budget or no tail is left.
func (cs *cacheState) evict() {
	if !cs.evicting.CompareAndSwap(false, true) {
		return
	}
	defer cs.evicting.Store(false)
	cs.mu.Lock()
	defer cs.mu.Unlock()
	target := cs.budget() * 9 / 10
	n := len(cs.ring)
	for steps := 0; steps < 2*n && cs.bytes.Load() > target; steps++ {
		if cs.hand >= len(cs.ring) {
			cs.hand = 0
		}
		e := cs.ring[cs.hand]
		cs.hand++
		if e == nil {
			continue
		}
		if e.ref.Swap(false) {
			continue
		}
		e.mu.Lock()
		freed := e.dropTailLocked()
		e.mu.Unlock()
		if freed > 0 {
			cs.bytes.Add(-int64(freed))
			cs.tail.Add(-int64(freed))
			cs.evictions.Add(1)
		}
	}
}

// stripe returns the generation stripe of (db, key).
func stripe(db uint8, key []byte) int {
	var d xxhash.Digest
	d.Reset()
	_, _ = d.Write([]byte{db})
	_, _ = d.Write(key)
	return int(d.Sum64() & (genStripes - 1))
}

// gens returns the generations a fill of (db, key) must find unchanged.
func (s *Store) gens(db uint8, key []byte) (uint64, uint64) {
	return s.keyGen[stripe(db, key)].Load(), s.dbGen[db%layout.NumDBs].Load()
}

// InvalidateKey drops the cached mapping of key in db and bumps the
// generation of its stripe, so a fill that read the store before this
// call never installs. The Redis key hook calls it before the commit of
// every command that writes or deletes the key's metadata, and again after.
func (s *Store) InvalidateKey(db uint8, key []byte) {
	if db >= layout.NumDBs {
		return
	}
	s.keyGen[stripe(db, key)].Add(1)
	if c := s.redisColl[db].Load(); c != nil {
		c.kmu.Lock()
		delete(c.keys, string(key))
		c.kmu.Unlock()
	}
}

// InvalidateDB drops every cached mapping of db (255: every database) and
// bumps the database's generation. FLUSHDB and FLUSHALL call it.
func (s *Store) InvalidateDB(db uint8) {
	for d := range uint8(layout.NumDBs) {
		if db != 255 && d != db {
			continue
		}
		s.dbGen[d].Add(1)
		if c := s.redisColl[d].Load(); c != nil {
			c.kmu.Lock()
			c.keys = make(map[string]keyEntry)
			c.kmu.Unlock()
		}
	}
}

// installKey maps key to e unless a generation moved since g1, g2 were
// read. It never replaces a mapping to the same version.
func (c *Collection) installKey(key []byte, e *Entity, expireMS int64, g1, g2 uint64) {
	s := c.s
	c.kmu.Lock()
	defer c.kmu.Unlock()
	if a, b := s.gens(c.db, key); a != g1 || b != g2 {
		return
	}
	if cur, ok := c.keys[string(key)]; ok && cur.e == e && cur.expireMS == expireMS {
		return
	}
	c.keys[string(key)] = keyEntry{e: e, expireMS: expireMS}
}
