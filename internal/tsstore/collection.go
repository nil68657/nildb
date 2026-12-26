package tsstore

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
)

// Collection is the runtime state of one time-series collection.
type Collection struct {
	Coll *catalog.Collection
	Opts catalog.TimeSeriesOptions

	s       *Store
	id      uint32
	spanMS  int64
	partMS  int64
	ttlMS   int64 // 0: no TTL
	redis   bool  // the hidden <db>.__ts of TS.* keys
	db      uint8 // redis only
	dropped atomic.Bool

	epoch   atomic.Uint32 // the epoch writers stamp on head rows
	sealSeq atomic.Uint64 // bumped whenever tail rows are dropped (seal, retention)
	maint   sync.Mutex    // sealer, retention and sweeper of this collection

	wm    atomic.Int64 // watermark: largest ingested timestamp; minTime when none
	xmark atomic.Int64 // retention's dropped-through mark; minTime when none

	dict fieldDict

	emu       sync.RWMutex
	byVersion map[uint64]*Entity
	byRaw     map[string]*Entity   // meta bytes as received (type byte, value)
	byHash    map[uint64][]*Entity // canonical meta hash
	pending   map[uint64]*pendingEnt
	byCanonP  map[string]*Entity // pending collection entities by canonical meta
	grave     []graveEnt

	kmu  sync.Mutex
	keys map[string]keyEntry // redis: key name -> entity

	labels labelIndex // redis: label posting lists in memory (labels.go)

	sweepCursor []byte // where the next sweeper round resumes; maint guards it

	compactMu sync.Mutex
	compactAt map[int64]time.Time // window -> when its head range was last scheduled

	wmu  sync.Mutex
	wins map[int64]*winState
	// markWins holds every window that may have a delete marker in its
	// head, as any reader of this process may see it: putHead adds the
	// window before the marker commits and countHead adds those it finds.
	// Nothing removes one, so a lease taken before a seal still finds the
	// markers it sees. wmu guards it.
	markWins map[int64]struct{}
}

// pendingEnt is an entity a command created whose commit has not run its
// after-commit hook yet.
type pendingEnt struct {
	e     *Entity
	added time.Time
}

// graveEnt is an entity the sweeper removed, kept for views whose reader
// still sees it alive.
type graveEnt struct {
	e       *Entity
	removed time.Time
}

// winState is one window of the window table.
type winState struct {
	gens      map[uint32]int64 // head rows (samples and markers) per epoch
	lastWrite int64            // store clock, ms
	sealed    bool             // a seal pass of this process sealed the window before
	mayParts  bool             // parts may exist: a seal pass started, or recovery found head rows
	ents      map[*Entity]struct{}
}

func (w *winState) rows() int64 {
	var n int64
	for _, c := range w.gens {
		n += c
	}
	return n
}

func (w *winState) maxGen() (uint32, bool) {
	var g uint32
	ok := false
	for k := range w.gens {
		if !ok || k > g {
			g, ok = k, true
		}
	}
	return g, ok
}

func newCollection(s *Store, coll *catalog.Collection) *Collection {
	o := *coll.TimeSeries()
	c := &Collection{
		Coll:      coll,
		Opts:      o,
		s:         s,
		id:        coll.ID,
		spanMS:    o.SpanSeconds * 1000,
		partMS:    o.PartitionSeconds * 1000,
		ttlMS:     o.ExpireAfterSeconds * 1000,
		redis:     o.Kind == catalog.TSRedis,
		byVersion: make(map[uint64]*Entity),
		byRaw:     make(map[string]*Entity),
		byHash:    make(map[uint64][]*Entity),
		pending:   make(map[uint64]*pendingEnt),
		byCanonP:  make(map[string]*Entity),
		keys:      make(map[string]keyEntry),
		wins:      make(map[int64]*winState),
	}
	if c.redis {
		c.db, _ = catalog.IsRedisNS(coll.NS)
	}
	c.wm.Store(minTime)
	c.xmark.Store(minTime)
	c.dict.init(c.redis)
	return c
}

// Window returns the start of ts's window.
func (c *Collection) Window(ts int64) int64 { return floorTo(ts, c.spanMS) }

// Partition returns the start of ts's partition.
func (c *Collection) Partition(ts int64) int64 { return floorTo(ts, c.partMS) }

// Fields returns the collection's field dictionary.
func (c *Collection) Fields() Dict { return &c.dict }

// FieldNames returns the names in the collection's field dictionary in id
// order: every measurement field name an insert has used, including one
// whose batch has not committed yet. Nothing removes a name, so a field
// stays listed after retention or a delete removed its last sample. The
// time and meta fields are not in the dictionary. DOC.ALIAS ADD on a
// time-series collection looks here, under the collection's exclusive
// lock, for a name that folds to the new alias (server-aliases.md 4.2
// step 3); catalog.ValidateAlias checks the time and meta fields.
func (c *Collection) FieldNames() []string { return c.dict.list() }

// isDropped reports whether the collection was dropped.
func (c *Collection) isDropped() bool { return c.dropped.Load() || c.Coll.Dropped() }

// Dict maps the field names of a collection to the ids its chunks and
// head rows use. Id 0 is the time field.
type Dict interface {
	ID(name string) (uint32, bool)
	Name(id uint32) (string, bool)
	Len() int
}

// fieldDict is the per-collection field dictionary (decision A35). An id
// becomes durable once a batch holding its F record committed; until
// then every writer that uses it writes the record again.
type fieldDict struct {
	mu      sync.RWMutex
	byName  map[string]uint32
	names   map[uint32]string
	durable map[uint32]bool
	next    uint32
	fixed   bool // the hidden collection: id 1 is "value", nothing else
}

func (d *fieldDict) init(redis bool) {
	d.byName = make(map[string]uint32)
	d.names = make(map[uint32]string)
	d.durable = make(map[uint32]bool)
	d.next = 1
	if redis {
		d.fixed = true
		d.byName["value"] = valueField
		d.names[valueField] = "value"
		d.durable[valueField] = true
		d.next = valueField + 1
	}
}

func (d *fieldDict) ID(name string) (uint32, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	id, ok := d.byName[name]
	return id, ok
}

func (d *fieldDict) Name(id uint32) (string, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	n, ok := d.names[id]
	return n, ok
}

func (d *fieldDict) Len() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.names)
}

// list returns every name of the dictionary in id order.
func (d *fieldDict) list() []string {
	d.mu.RLock()
	ids := make([]uint32, 0, len(d.names))
	for id := range d.names {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = d.names[id]
	}
	d.mu.RUnlock()
	return out
}

// lookupOrAdd returns name's id, allocating the next one for a new name.
// needRecord reports that the caller must put the F record in its batch.
func (d *fieldDict) lookupOrAdd(name string) (id uint32, needRecord bool, err error) {
	d.mu.RLock()
	id, ok := d.byName[name]
	dur := d.durable[id]
	d.mu.RUnlock()
	if ok {
		return id, !dur, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if id, ok := d.byName[name]; ok {
		return id, !d.durable[id], nil
	}
	if d.fixed {
		return 0, false, fmt.Errorf("tsstore: the TS.* collection has no field %q", name)
	}
	if d.next == math.MaxUint32 {
		return 0, false, fmt.Errorf("tsstore: field ids exhausted")
	}
	id = d.next
	d.next++
	d.byName[name] = id
	d.names[id] = name
	return id, true, nil
}

func (d *fieldDict) markDurable(id uint32) {
	d.mu.Lock()
	d.durable[id] = true
	d.mu.Unlock()
}

func (d *fieldDict) load(id uint32, name string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.byName[name] = id
	d.names[id] = name
	d.durable[id] = true
	d.next = max(d.next, id+1)
}

// load reads the collection's records: epoch, dropped-through mark, field
// dictionary, entity records, sealed statistics and rules.
func (c *Collection) load(r store.Reader) error {
	if v, ok, err := r.Get(store.CFTS, layout.TSEpochKey(c.id)); err != nil {
		return err
	} else if ok {
		if len(v) != 4 {
			return corrupt("epoch of %d bytes", len(v))
		}
		c.epoch.Store(binary.BigEndian.Uint32(v))
	}
	if v, ok, err := r.Get(store.CFTS, layout.TSDroppedKey(c.id)); err != nil {
		return err
	} else if ok {
		if len(v) != 8 {
			return corrupt("dropped-through mark of %d bytes", len(v))
		}
		c.xmark.Store(int64(binary.BigEndian.Uint64(v)))
	}
	if err := c.scanPrefix(r, layout.TSField, func(k, v []byte) error {
		if len(k) != 9 {
			return nil
		}
		c.dict.load(binary.BigEndian.Uint32(k[5:]), string(v))
		return nil
	}); err != nil {
		return err
	}
	if err := c.scanPrefix(r, layout.TSEntity, func(k, v []byte) error {
		if len(k) != 13 {
			return nil
		}
		ver := binary.BigEndian.Uint64(k[5:])
		e, err := c.entityFromRecord(ver, v)
		if err != nil {
			return err
		}
		c.installLocked(e)
		return nil
	}); err != nil {
		return err
	}
	if err := c.scanPrefix(r, layout.TSStats, func(k, v []byte) error {
		if len(k) != 13 {
			return nil
		}
		e := c.byVersion[binary.BigEndian.Uint64(k[5:])]
		if e == nil {
			return nil
		}
		st, err := decodeStats(v, c.redis)
		if err != nil {
			return err
		}
		e.sealed = st
		if c.redis && st.rows > 0 {
			e.setLastLocked(st.last, st.lastVal)
		}
		return nil
	}); err != nil {
		return err
	}
	return c.scanPrefix(r, layout.TSRule, func(k, v []byte) error {
		if len(k) != 21 {
			return nil
		}
		if e := c.byVersion[binary.BigEndian.Uint64(k[5:])]; e != nil {
			e.hasRules.Store(true)
		}
		if e := c.byVersion[binary.BigEndian.Uint64(k[13:])]; e != nil {
			e.isDest.Store(true)
		}
		return nil
	})
}

// scanPrefix visits every key of the collection with record tag tag.
func (c *Collection) scanPrefix(r store.Reader, tag byte, fn func(k, v []byte) error) error {
	p := binary.BigEndian.AppendUint32(nil, c.id)
	p = append(p, tag)
	hi := append(slices.Clone(p[:4]), tag+1)
	it := r.Iter(store.CFTS, p, hi, store.IterOpts{FillCache: true})
	defer it.Close()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		if err := fn(it.Key(), it.Value()); err != nil {
			return err
		}
	}
	return it.Err()
}

// entityFromRecord builds an entity from its E record.
func (c *Collection) entityFromRecord(ver uint64, v []byte) (*Entity, error) {
	rec, err := decodeEntity(v, c.redis)
	if err != nil {
		return nil, err
	}
	e := newEntity(c, ver, rec.created)
	if c.redis {
		e.Attrs = rec.attrs
		e.Floor = rec.floor
	} else {
		e.Meta = rec.meta
		e.canon = canonBytes(rec.meta)
	}
	return e, nil
}

// installLocked adds e to the entity maps. The caller holds emu or owns
// the collection exclusively (load).
func (c *Collection) installLocked(e *Entity) *Entity {
	if prev := c.byVersion[e.Version]; prev != nil {
		return prev
	}
	c.byVersion[e.Version] = e
	if c.redis {
		c.index(e)
	} else {
		h := metaHash(e.canon)
		c.byHash[h] = append(c.byHash[h], e)
	}
	c.s.cache.add(e)
	return e
}

// index lists e's labels in the in-memory postings.
func (c *Collection) index(e *Entity) {
	e.mu.Lock()
	if e.Attrs != nil {
		c.labels.add(e.Version, e.Attrs.Labels)
	}
	e.mu.Unlock()
}

// unindex takes the labels of es out of the in-memory postings. A TS.ALTER
// LABELS hook that runs after e.gone is set removes its own old pairs and
// adds none (AlterKey), so with gone set first nothing is left behind.
func (c *Collection) unindex(es []*Entity) {
	dels := make([]labelDel, 0, len(es))
	for _, e := range es {
		e.mu.Lock()
		if e.Attrs != nil {
			dels = append(dels, labelDel{ver: e.Version, labels: e.Attrs.Labels})
		}
		e.mu.Unlock()
	}
	c.labels.removeAll(dels)
}

// entity returns the cached or pending entity with version ver.
func (c *Collection) entity(ver uint64) *Entity {
	c.emu.RLock()
	defer c.emu.RUnlock()
	if e := c.byVersion[ver]; e != nil {
		return e
	}
	if p := c.pending[ver]; p != nil {
		return p.e
	}
	return nil
}

// entityAt returns the entity with version ver as r sees it: the cached
// or pending one, or one built from its E record through r (not cached).
// It returns nil when r holds no record.
func (c *Collection) entityAt(r store.Reader, ver uint64) (*Entity, error) {
	if e := c.entity(ver); e != nil {
		return e, nil
	}
	v, ok, err := r.Get(store.CFTS, layout.TSEntityKey(nil, c.id, ver))
	if err != nil || !ok {
		return nil, err
	}
	e, err := c.entityFromRecord(ver, v)
	if err != nil {
		return nil, err
	}
	if sv, ok, err := r.Get(store.CFTS, layout.TSStatsKey(nil, c.id, ver)); err != nil {
		return nil, err
	} else if ok {
		if st, err := decodeStats(sv, c.redis); err == nil {
			e.sealed = st
			if c.redis && st.rows > 0 {
				e.setLastLocked(st.last, st.lastVal)
			}
		}
	}
	e.incomplete = 1 // no tail: reads scan the head
	return e, nil
}

// entities returns every cached entity, ordered by version.
func (c *Collection) entities() []*Entity {
	c.emu.RLock()
	out := make([]*Entity, 0, len(c.byVersion))
	for _, e := range c.byVersion {
		out = append(out, e)
	}
	c.emu.RUnlock()
	slices.SortFunc(out, func(a, b *Entity) int { return cmpU64(a.Version, b.Version) })
	return out
}

func cmpU64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// remove takes es out of the entity maps and the label postings (the
// sweeper, one commit's dead keys at a time) and keeps them in the
// graveyard for older views. The name cache and the postings are passed
// over once for the whole set.
func (c *Collection) remove(es []*Entity, now time.Time) {
	if len(es) == 0 {
		return
	}
	set := make(map[*Entity]bool, len(es))
	c.emu.Lock()
	for _, e := range es {
		set[e] = true
		if c.byVersion[e.Version] != e {
			continue
		}
		delete(c.byVersion, e.Version)
		if !c.redis {
			h := metaHash(e.canon)
			c.byHash[h] = slices.DeleteFunc(c.byHash[h], func(x *Entity) bool { return x == e })
			if len(c.byHash[h]) == 0 {
				delete(c.byHash, h)
			}
		}
		c.grave = append(c.grave, graveEnt{e: e, removed: now})
	}
	if !c.redis {
		for k, x := range c.byRaw {
			if set[x] {
				delete(c.byRaw, k)
			}
		}
	}
	c.emu.Unlock()
	for _, e := range es {
		e.gone.Store(true)
	}
	if c.redis {
		c.unindex(es)
	}
	c.kmu.Lock()
	for k, ke := range c.keys {
		if set[ke.e] {
			delete(c.keys, k)
		}
	}
	c.kmu.Unlock()
	for _, e := range es {
		c.s.cache.remove(e)
	}
}

// pruneGraves drops graveyard entries older than graveTTL and pending
// entities older than pendingTTL whose commit never ran, and takes the
// latter's labels out of the postings unless their E record exists.
func (c *Collection) pruneGraves(now time.Time) {
	var stale []*Entity
	c.emu.Lock()
	c.grave = slices.DeleteFunc(c.grave, func(g graveEnt) bool { return now.Sub(g.removed) > graveTTL })
	for v, p := range c.pending {
		if now.Sub(p.added) > pendingTTL {
			delete(c.pending, v)
			for k, x := range c.byCanonP {
				if x == p.e {
					delete(c.byCanonP, k)
				}
			}
			if c.redis {
				stale = append(stale, p.e)
			}
		}
	}
	c.emu.Unlock()
	for _, e := range stale {
		c.unindexUncommitted(e)
	}
}

// unindexUncommitted takes a pruned pending entity out of the postings.
// When its E record exists, the batch committed and only its after-commit
// hook was lost, so Query must keep finding the key, and it stays listed.
// The check under emu keeps an entity that commitEntity installed after
// the read.
func (c *Collection) unindexUncommitted(e *Entity) {
	_, ok, err := c.s.st.Get(store.CFTS, layout.TSEntityKey(nil, c.id, e.Version))
	if err != nil || ok {
		return
	}
	c.emu.Lock()
	if c.byVersion[e.Version] == nil && c.pending[e.Version] == nil {
		c.unindex([]*Entity{e})
	}
	c.emu.Unlock()
}

// winLocked returns the window table entry of w, creating it. The caller
// holds wmu.
func (c *Collection) winLocked(w int64) *winState {
	ws := c.wins[w]
	if ws == nil {
		ws = &winState{gens: make(map[uint32]int64), ents: make(map[*Entity]struct{})}
		c.wins[w] = ws
	}
	return ws
}

// raiseWatermark moves the watermark up to ts.
func (c *Collection) raiseWatermark(ts int64) {
	for {
		cur := c.wm.Load()
		if ts <= cur || c.wm.CompareAndSwap(cur, ts) {
			return
		}
	}
}

// clear empties the collection's maps once it is dropped.
func (c *Collection) clear() {
	c.emu.Lock()
	ents := make([]*Entity, 0, len(c.byVersion))
	for _, e := range c.byVersion {
		ents = append(ents, e)
	}
	c.byVersion = make(map[uint64]*Entity)
	c.byRaw = make(map[string]*Entity)
	c.byHash = make(map[uint64][]*Entity)
	c.pending = make(map[uint64]*pendingEnt)
	c.byCanonP = make(map[string]*Entity)
	c.grave = nil
	c.emu.Unlock()
	for _, e := range ents {
		e.gone.Store(true)
		c.s.cache.remove(e)
	}
	c.labels.reset()
	c.kmu.Lock()
	c.keys = make(map[string]keyEntry)
	c.kmu.Unlock()
	c.wmu.Lock()
	c.wins = make(map[int64]*winState)
	c.wmu.Unlock()
}

// ttlBound returns the lowest visible time of a TTL collection at asOf
// (Unix ms), or minTime.
func (c *Collection) ttlBound(asOfMS int64) int64 {
	if c.ttlMS <= 0 {
		return minTime
	}
	return asOfMS - c.ttlMS
}

// fieldVals is a scratch helper: the values of a block row, in column
// order, for the columns that hold one.
func blockRow(b *tscodec.Block, row int, dst []tscodec.FieldValue) []tscodec.FieldValue {
	dst = dst[:0]
	for ci := range b.Cols {
		col := &b.Cols[ci]
		if !col.Has(row) {
			continue
		}
		dst = append(dst, tscodec.FieldValue{Field: col.Field, V: b.Value(ci, row)})
	}
	return dst
}
