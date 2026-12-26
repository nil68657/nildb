package tsstore

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TS.* keys (design 4.2, 3.6). A key's entity lives in the hidden
// collection <db>.__ts; its metadata is a TTimeSeries entry in meta whose
// version is the entity version, and the version map names the key, so
// RENAME needs no time-series code. Rules (TS.CREATERULE) run in tscmd,
// which reads them with Rules and writes destinations with AddSample.

// Errors of the TS.* write path. Their texts are what RedisTimeSeries
// sends after "ERR "; tscmd maps them with errors.Is.
var (
	ErrNotTSKey     = errors.New("TSDB: the key is not a TSDB key")
	ErrKeyExists    = errors.New("TSDB: key already exists")
	ErrRetention    = errors.New("TSDB: Timestamp is older than retention")
	ErrDuplicate    = errors.New("TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode")
	ErrTimeRange    = errors.New("TSDB: invalid timestamp")
	ErrNotRedis     = errors.New("tsstore: not the TS.* collection of a database")
	ErrDropped      = errors.New("tsstore: the collection was dropped")
	ErrStoreClosed  = errors.New("tsstore: closed")
	ErrReadOnlyCall = errors.New("tsstore: the store is read-only")
)

// isTxn reports whether r is a transaction's read-your-writes reader.
func isTxn(r store.Reader) bool {
	_, ok := r.(store.Txn)
	return ok
}

// Key resolves a TS.* key of db: its entity and whether it exists. A key
// of another type returns ErrNotTSKey. Through a transaction's reader it
// never uses the name cache; otherwise a miss installs its result under
// the generation rule of design 4.4.
func (c *Collection) Key(r store.Reader, db uint8, key []byte, nowMS int64) (*Entity, bool, error) {
	if !c.redis {
		return nil, false, ErrNotRedis
	}
	if r == nil {
		r = c.s.st
	}
	if !isTxn(r) {
		c.kmu.Lock()
		ke, ok := c.keys[string(key)]
		c.kmu.Unlock()
		if ok && !ke.e.gone.Load() {
			if ke.expireMS != 0 && ke.expireMS <= nowMS {
				return nil, false, nil
			}
			c.s.cache.hits.Add(1)
			ke.e.ref.Store(true)
			return ke.e, true, nil
		}
		c.s.cache.misses.Add(1)
	}
	g1, g2 := c.s.gens(db, key)
	e, expire, cached, err := c.resolveKey(r, db, key, nowMS)
	if err != nil || e == nil {
		return nil, false, err
	}
	if cached && !isTxn(r) {
		c.installKey(key, e, expire, g1, g2)
	}
	return e, true, nil
}

// resolveKey reads key's metadata through r and finds its entity.
func (c *Collection) resolveKey(r store.Reader, db uint8, key []byte, nowMS int64) (e *Entity, expireMS int64, cached bool, err error) {
	v, ok, err := r.Get(store.CFMeta, layout.MetaKey(nil, db, key))
	if err != nil || !ok {
		return nil, 0, false, err
	}
	m, err := layout.DecodeMeta(v)
	if err != nil {
		return nil, 0, false, err
	}
	if m.Expired(nowMS) {
		return nil, 0, false, nil
	}
	if m.Type != layout.TTimeSeries {
		return nil, 0, false, ErrNotTSKey
	}
	if e = c.entity(m.Version); e != nil {
		return e, m.ExpireMS, true, nil
	}
	e, err = c.entityAt(r, m.Version)
	if err != nil {
		return nil, 0, false, err
	}
	if e == nil {
		return nil, 0, false, corrupt("TS.* key %q has version %d and no entity record", key, m.Version)
	}
	return e, m.ExpireMS, false, nil
}

// CreateKey creates a TS.* key with attributes a: its metadata and
// version-map entry, its entity record and its label index entries. Its
// labels enter the in-memory postings before the batch commits, as the
// entity enters the pending map. A live TS.* key returns ErrKeyExists, a
// live key of another type ErrNotTSKey; an expired key is replaced.
func (c *Collection) CreateKey(w *WriteCtx, db uint8, key []byte, a Attrs) (*Entity, error) {
	defer w.flushNoHooks()
	if !c.redis {
		return nil, ErrNotRedis
	}
	if c.isDropped() {
		return nil, ErrDropped
	}
	r := w.reader(c.s)
	nowMS := w.Now.UnixMilli()
	mk := layout.MetaKey(nil, db, key)
	if v, ok, err := r.Get(store.CFMeta, mk); err != nil {
		return nil, err
	} else if ok {
		m, err := layout.DecodeMeta(v)
		if err != nil {
			return nil, err
		}
		if !m.Expired(nowMS) {
			if m.Type == layout.TTimeSeries {
				return nil, ErrKeyExists
			}
			return nil, ErrNotTSKey
		}
		if m.Type.IsCollection() {
			w.Txn.Delete(store.CFMeta, layout.VersionKey(nil, m.Version))
		}
	}
	c.s.InvalidateKey(db, key)
	g1, g2 := c.s.gens(db, key)
	ver := c.s.st.VersionGen().Next(w.Now)
	w.Txn.Put(store.CFMeta, mk, layout.Meta{Type: layout.TTimeSeries, Version: ver}.Encode(nil))
	w.Txn.Put(store.CFMeta, layout.VersionKey(nil, ver), layout.VersionEntry{DB: db, Key: key}.Encode(nil))
	attrs := a.clone()
	if attrs.Dup == 0 {
		attrs.Dup = DupBlock
	}
	e := newEntity(c, ver, nowMS)
	e.Attrs = attrs
	w.Txn.Put(store.CFTS, layout.TSEntityKey(nil, c.id, ver), encodeKeyEntity(attrs, e.Floor, e.Created))
	for _, k := range keyLabelKeys(c.id, ver, attrs.Labels) {
		w.Txn.Put(store.CFTS, k, nil)
	}
	c.addPending(e, w.Now)
	c.labels.add(ver, attrs.Labels)
	keyCopy := append([]byte(nil), key...)
	w.addFn(c.s, func() {
		c.commitEntity(e, "")
		c.installKey(keyCopy, e, 0, g1, g2)
	})
	if oe := c.overlay(w).ent(ver); oe != nil {
		oe.known, oe.attrs, oe.floor, oe.hasAttrs = true, attrs.clone(), e.Floor, true
	}
	return e, nil
}

// AlterMask says which fields of Attrs TS.ALTER named.
type AlterMask uint8

const (
	AlterRetention AlterMask = 1 << iota
	AlterChunkSize
	AlterDup
	AlterIgnore
	AlterLabels
)

// AlterKey changes the attributes of a TS.* key that set names. Raising
// RETENTION from a non-zero value (to a larger one, or to 0) sets the
// floor to last - old retention, so samples the old bound expired stay
// gone (design 4.8). The caller holds the key's lock.
func (c *Collection) AlterKey(w *WriteCtx, e *Entity, a Attrs, set AlterMask) error {
	defer w.flushNoHooks()
	if !c.redis {
		return ErrNotRedis
	}
	if c.isDropped() {
		return ErrDropped
	}
	ov := c.overlay(w)
	oe := ov.peek(e.Version)
	cur, floor := e.Attributes(), e.FloorMS()
	if oe != nil && oe.hasAttrs {
		cur, floor = oe.attrs.clone(), oe.floor
	}
	if cur == nil {
		cur = &Attrs{Dup: DupBlock}
	}
	next := cur.clone()
	if set&AlterRetention != 0 {
		if cur.Retention != 0 && (a.Retention == 0 || a.Retention > cur.Retention) {
			if hasLast, last, _ := c.effectiveLast(e, oe); hasLast {
				floor = max(floor, last-cur.Retention)
			}
		}
		next.Retention = a.Retention
	}
	if set&AlterChunkSize != 0 {
		next.ChunkSize = a.ChunkSize
	}
	if set&AlterDup != 0 {
		next.Dup = a.Dup
	}
	if set&AlterIgnore != 0 {
		next.IgnoreMaxTime, next.IgnoreMaxVal = a.IgnoreMaxTime, a.IgnoreMaxVal
	}
	if set&AlterLabels != 0 {
		for _, k := range keyLabelKeys(c.id, e.Version, cur.Labels) {
			w.Txn.Delete(store.CFTS, k)
		}
		next.Labels = (&Attrs{Labels: a.Labels}).clone().Labels
		for _, k := range keyLabelKeys(c.id, e.Version, next.Labels) {
			w.Txn.Put(store.CFTS, k, nil)
		}
	}
	w.Txn.Put(store.CFTS, layout.TSEntityKey(nil, c.id, e.Version), encodeKeyEntity(next, floor, e.Created))
	fin := next.clone()
	labels := set&AlterLabels != 0
	w.addFn(c.s, func() {
		e.mu.Lock()
		if labels {
			// The postings follow Attrs. Once the sweeper has set gone it
			// takes out whatever Attrs then holds, so this hook removes
			// the pairs it replaces and adds none (Collection.unindex).
			var old []Label
			if e.Attrs != nil {
				old = e.Attrs.Labels
			}
			if e.gone.Load() {
				c.labels.remove(e.Version, old)
			} else {
				c.labels.replace(e.Version, old, fin.Labels)
			}
		}
		e.Attrs, e.Floor = fin, floor
		e.mu.Unlock()
	})
	if oe := ov.ent(e.Version); oe != nil {
		oe.attrs, oe.floor, oe.hasAttrs = next.clone(), floor, true
	}
	return nil
}

// addParams are the attributes AddSample reads, copied without the
// labels so the per-sample path allocates nothing for them.
type addParams struct {
	retention, ignoreMS, floor int64
	ignoreVal                  float64
	dup                        DupPolicy
}

func paramsOf(a *Attrs, floor int64) addParams {
	p := addParams{floor: floor, dup: DupBlock}
	if a != nil {
		p.retention, p.ignoreMS, p.ignoreVal, p.dup = a.Retention, a.IgnoreMaxTime, a.IgnoreMaxVal, a.Dup
	}
	return p
}

func (e *Entity) addParams() addParams {
	e.mu.Lock()
	defer e.mu.Unlock()
	return paramsOf(e.Attrs, e.Floor)
}

// effectiveLast is e's last sample as this transaction sees it.
func (c *Collection) effectiveLast(e *Entity, oe *ovEnt) (bool, int64, float64) {
	if oe != nil && oe.known {
		return oe.hasLast, oe.lastTS, oe.lastVal
	}
	ts, v, ok := e.Last()
	return ok, ts, v
}

// AddResult is what TS.ADD replies.
type AddResult struct {
	Stored  int64 // the timestamp TS.ADD replies
	Ignored bool  // IGNORE dropped the sample
}

// AddSample adds one sample to a TS.* key (design 4.2 steps 2 to 7).
// onDup is ON_DUPLICATE, 0 for the key's own policy. It returns
// ErrRetention for a sample older than the retention bound and
// ErrDuplicate for a duplicate under BLOCK. The caller holds the
// collection's shared lock and the key's lock.
func (c *Collection) AddSample(w *WriteCtx, e *Entity, ts int64, v float64, onDup DupPolicy) (AddResult, error) {
	defer w.flushNoHooks()
	if !c.redis {
		return AddResult{}, ErrNotRedis
	}
	if c.isDropped() {
		return AddResult{}, ErrDropped
	}
	if ts < minTime || ts > maxTime {
		return AddResult{}, ErrTimeRange
	}
	ov := c.overlay(w)
	oe := ov.peek(e.Version)
	ap := e.addParams()
	if oe != nil && oe.hasAttrs {
		ap = paramsOf(oe.attrs, oe.floor)
	}
	hasLast, last, lastVal := c.effectiveLast(e, oe)
	if hasLast && ap.retention > 0 && ts < last-ap.retention || ts < ap.floor {
		return AddResult{}, ErrRetention
	}
	pol := onDup
	if pol == 0 {
		pol = ap.dup
	}
	if pol == 0 {
		pol = DupBlock
	}
	if pol == DupLast && hasLast && !e.isDest.Load() && ts >= last && ts-last <= ap.ignoreMS &&
		math.Abs(v-lastVal) <= ap.ignoreVal {
		return AddResult{Stored: last, Ignored: true}, nil
	}
	val, net := v, int64(1)
	if hasLast && ts <= last {
		stored, found, err := c.storedAt(w, e, oe, ts)
		if err != nil {
			return AddResult{}, err
		}
		if found {
			net = 0
			switch pol {
			case DupBlock:
				return AddResult{}, ErrDuplicate
			case DupFirst:
				return AddResult{Stored: ts}, nil
			case DupMin:
				if !(v < stored) {
					return AddResult{Stored: ts}, nil
				}
			case DupMax:
				if !(v > stored) {
					return AddResult{Stored: ts}, nil
				}
			case DupSum:
				val = stored + v
			}
		}
	}
	row := tscodec.AppendHeadRow(make([]byte, 0, 12), []tscodec.FieldValue{{Field: valueField, V: doubleValue(val)}})
	vals := []tscodec.FieldValue{{Field: valueField, V: doubleValue(val)}}
	c.putHead(w, e, ts, row, &pendRow{kind: tscodec.RowSample, vals: vals, net: net, last: lastAdvance, lastV: val})
	if oe := ov.ent(e.Version); oe != nil {
		oe.samples[ts] = val
		switch {
		case !hasLast || ts > last:
			oe.known, oe.hasLast, oe.lastTS, oe.lastVal = true, true, ts, val
		case ts == last:
			oe.known, oe.hasLast, oe.lastTS, oe.lastVal = true, true, ts, val
		default:
			oe.known, oe.hasLast, oe.lastTS, oe.lastVal = true, hasLast, last, lastVal
		}
	}
	return AddResult{Stored: ts}, nil
}

func doubleValue(f float64) bson.RawValue {
	return bson.RawValue{Type: bson.TypeDouble, Value: binary.LittleEndian.AppendUint64(nil, math.Float64bits(f))}
}

// storedAt returns the value the series holds at ts: what this
// transaction wrote, or what a view reads (the tail copy and the chunks,
// or the head when the tail is incomplete; through the transaction's
// reader inside EXEC).
func (c *Collection) storedAt(w *WriteCtx, e *Entity, oe *ovEnt, ts int64) (float64, bool, error) {
	if oe != nil {
		if v, ok := oe.samples[ts]; ok {
			return v, true, nil
		}
		for _, d := range oe.deleted {
			if ts >= d[0] && ts <= d[1] {
				return 0, false, nil
			}
		}
	}
	var r store.Reader
	if w.Reader != nil && isTxn(w.Reader) {
		r = w.Reader
	}
	v, err := c.NewView(r, ReadOpts{})
	if err != nil {
		return 0, false, err
	}
	defer v.Close()
	var val float64
	found := false
	err = v.series(e, ts, ts, false, []uint32{valueField}, nil, false, func(_ *tscodec.Header, b *tscodec.Block) error {
		for i := range b.N {
			if b.Time[i] == ts && len(b.Cols) > 0 && b.Cols[0].Has(i) {
				val, found = columnFloat(&b.Cols[0], i), true
			}
		}
		return nil
	})
	return val, found, err
}

// columnFloat reads a numeric cell as a float64.
func columnFloat(col *tscodec.Column, row int) float64 {
	switch col.Kind {
	case tscodec.KindDouble:
		return col.Floats[row]
	case tscodec.KindInt32, tscodec.KindInt64, tscodec.KindDate:
		return float64(col.Ints[row])
	case tscodec.KindBSON:
		rv := col.Raw[row]
		if f, ok := rv.AsFloat64OK(); ok {
			return f
		}
	}
	return math.NaN()
}
