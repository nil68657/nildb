// Package tsstore is NilDB's time-series store (docs/design/
// aliasing-and-timeseries.md sections 3 to 5): the entity records and
// cache, the field dictionaries, the durable head of unsealed rows and
// the in-memory tails over it, the sealer that turns head rows into
// chunk parts, collection TTL retention by partition, the sweeper of
// per-key RETENTION and dead TS.* keys, delete markers, the label index,
// compaction-rule records, and snapshot views that merge chunks with the
// head. Every key lives in the ts column family (layout/ts.go).
//
// Writes go into the command's transaction and change the caches only in
// after-commit hooks (WriteCtx). Locks are the caller's: see WriteCtx.
// Background work (sealer, retention, sweeper) takes a per-collection
// maintenance mutex, then collection locks, and commits in small batches.
//
// A read-only store (store.OpenReadOnly) is opened with Open as well; it
// then writes nothing and starts nothing, and every read scans the head
// through its snapshot.
package tsstore

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
)

// Store owns the time-series state of one database: collections, the
// entity cache, tails, the sealer, the retention job and the sweeper.
type Store struct {
	st       *store.Store
	cat      *catalog.Catalog
	cfg      *config.Config
	readOnly bool
	partCap  int

	mu        sync.Mutex
	colls     map[uint32]*Collection
	redisColl [layout.NumDBs]atomic.Pointer[Collection]
	redisMu   sync.Mutex

	keyGen [genStripes]atomic.Uint64
	dbGen  [layout.NumDBs]atomic.Uint64

	cache   cacheState
	stats   counters
	written bytesRing

	stop      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closed    atomic.Bool
}

// Open loads every time-series collection, deletes the ts keys of coll_ids
// the catalog no longer has, bumps each epoch, seals the windows a crash
// left behind and rebuilds the open windows' tails (section 4.6). It starts
// the background goroutines. On a read-only store (st.ReadOnly()) it writes
// nothing and starts nothing: no orphan delete, no epoch bump, no recovery
// seal, no goroutines. It still scans the open windows for watermarks and
// last samples, but builds no tails, so every entity is "tail incomplete"
// and reads scan the head through their snapshot. A nil cfg uses the
// defaults.
func Open(st *store.Store, cat *catalog.Catalog, cfg *config.Config) (*Store, error) {
	if cfg == nil {
		d := config.Default()
		cfg = &d
	}
	s := &Store{
		st:       st,
		cat:      cat,
		cfg:      cfg,
		readOnly: st.ReadOnly(),
		partCap:  partCap(st.Engine()),
		colls:    make(map[uint32]*Collection),
		stop:     make(chan struct{}),
	}
	s.cache.init(s.cacheBudget)
	if !s.readOnly {
		if err := s.removeOrphans(); err != nil {
			return nil, fmt.Errorf("tsstore: remove dropped collections: %w", err)
		}
	}
	var loaded []*Collection
	for _, coll := range cat.Collections() {
		if coll.TimeSeries() == nil {
			continue
		}
		c := newCollection(s, coll)
		if err := c.load(st); err != nil {
			return nil, fmt.Errorf("tsstore: load %s: %w", coll.NS, err)
		}
		s.colls[coll.ID] = c
		if c.redis {
			s.redisColl[c.db].Store(c)
		}
		loaded = append(loaded, c)
	}
	for _, c := range loaded {
		if err := s.recover(c); err != nil {
			return nil, fmt.Errorf("tsstore: recover %s: %w", c.Coll.NS, err)
		}
	}
	if !s.readOnly {
		s.wg.Add(3)
		go s.runSealer()
		go s.runRetention()
		go s.runSweeper()
	}
	return s, nil
}

// Close stops the background goroutines and waits for them. Everything
// the store holds is durable already. A second Close returns nil.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.stop)
		s.wg.Wait()
	})
	return nil
}

// errNotTS refuses a collection without time-series options.
var errNotTS = errors.New("tsstore: not a time-series collection")

// Collection returns the runtime state of a time-series collection,
// loading it on first use (a collection created after Open).
func (s *Store) Collection(coll *catalog.Collection) (*Collection, error) {
	if coll == nil || coll.TimeSeries() == nil {
		return nil, errNotTS
	}
	if coll.Dropped() {
		return nil, ErrDropped
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.colls[coll.ID]; c != nil {
		return c, nil
	}
	c := newCollection(s, coll)
	if err := c.load(s.st); err != nil {
		return nil, err
	}
	s.colls[coll.ID] = c
	if c.redis {
		s.redisColl[c.db].Store(c)
	}
	return c, nil
}

// collections returns every loaded collection.
func (s *Store) collections() []*Collection {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Collection, 0, len(s.colls))
	for _, c := range s.colls {
		out = append(out, c)
	}
	return out
}

// Catalog returns the catalog the store was opened with. tscmd resolves
// NIL.TSADMIN namespaces through it and checks whether <db>.__ts exists
// before a read, so a read never creates the hidden collection.
func (s *Store) Catalog() *catalog.Catalog { return s.cat }

// redisOpts are the options of the hidden <db>.__ts (design 3.7).
var redisOpts = catalog.TimeSeriesOptions{Kind: catalog.TSRedis, TimeField: "time", MetaField: "meta", SpanSeconds: 3600, PartitionSeconds: 86400}

// Redis returns <db>.__ts, creating it (and the layout marker) on first use.
func (s *Store) Redis(db uint8) (*Collection, error) {
	if db >= layout.NumDBs {
		return nil, fmt.Errorf("tsstore: database %d out of range", db)
	}
	if c := s.redisColl[db].Load(); c != nil && !c.isDropped() {
		return c, nil
	}
	s.redisMu.Lock()
	defer s.redisMu.Unlock()
	if c := s.redisColl[db].Load(); c != nil && !c.isDropped() {
		return c, nil
	}
	coll, _, err := s.cat.EnsureTimeSeries(catalog.RedisNS(db), redisOpts)
	if err != nil {
		return nil, err
	}
	return s.Collection(coll)
}

// DropCollection drops a time-series collection. The caller holds coll's
// exclusive lock. It marks the collection dropped, so the sealer, the
// retention job and the sweeper stop before their next batch (section 4.8),
// calls drop (cmddoc passes ds.DropCollection, whose batch holds the
// collection's ts range except on pgheap), deletes the ts range in
// sub-ranges on pgheap, and clears the collection's maps once drop has
// returned nil. It never takes the maintenance mutex (section 4.6).
func (s *Store) DropCollection(coll *catalog.Collection, drop func() error) error {
	s.mu.Lock()
	c := s.colls[coll.ID]
	s.mu.Unlock()
	if c != nil {
		c.dropped.Store(true)
	}
	if err := drop(); err != nil {
		if c != nil {
			c.dropped.Store(false)
		}
		return err
	}
	var err error
	if s.st.Engine() == store.EnginePgHeap && !s.readOnly {
		err = s.deleteBounds(c, coll.ID, false)
	}
	if c != nil {
		c.clear()
		s.mu.Lock()
		if s.colls[coll.ID] == c {
			delete(s.colls, coll.ID)
		}
		s.mu.Unlock()
		if c.redis {
			s.redisColl[c.db].CompareAndSwap(c, nil)
		}
	}
	return err
}

// bytesRing counts bytes written to ts per second of the store clock for
// the last hour (BytesWrittenSince).
type bytesRing struct {
	mu   sync.Mutex
	secs [ringSeconds]int64
	n    [ringSeconds]int64
}

const ringSeconds = 3600

func (b *bytesRing) add(ms, n int64) {
	if n <= 0 {
		return
	}
	sec := floorTo(ms, 1000) / 1000
	i := int(((sec % ringSeconds) + ringSeconds) % ringSeconds)
	b.mu.Lock()
	if b.secs[i] != sec {
		b.secs[i], b.n[i] = sec, 0
	}
	b.n[i] += n
	b.mu.Unlock()
}

func (b *bytesRing) since(from, now int64) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	var sum int64
	for i := range b.secs {
		if s := b.secs[i]; s >= from && s <= now && b.n[i] > 0 {
			sum += b.n[i]
		}
	}
	return sum
}

// BytesWrittenSince returns the bytes written to ts since t, at one second
// resolution, for up to an hour back: the head rows, parts and range
// deletes the store committed, which bounds what a lease taken at t pins.
func (s *Store) BytesWrittenSince(t time.Time) int64 {
	return s.written.since(t.Unix(), s.now().Unix())
}
