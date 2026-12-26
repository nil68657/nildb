package tsstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/nil68657/nildb/internal/layout"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// DupPolicy is a TS.* key's DUPLICATE_POLICY: what TS.ADD does with a
// sample at a timestamp the series already holds.
type DupPolicy uint8

const (
	DupBlock DupPolicy = iota + 1
	DupFirst
	DupLast
	DupMin
	DupMax
	DupSum
)

var dupNames = [...]string{DupBlock: "block", DupFirst: "first", DupLast: "last", DupMin: "min", DupMax: "max", DupSum: "sum"}

// ParseDupPolicy accepts block, first, last, min, max and sum in any
// letter case.
func ParseDupPolicy(s string) (DupPolicy, bool) {
	for p := DupBlock; p <= DupSum; p++ {
		if strings.EqualFold(s, dupNames[p]) {
			return p, true
		}
	}
	return 0, false
}

// String returns the lowercase name TS.INFO reports.
func (p DupPolicy) String() string {
	if p >= DupBlock && p <= DupSum {
		return dupNames[p]
	}
	return fmt.Sprintf("DupPolicy(%d)", uint8(p))
}

// Label is one label of a TS.* key. Names and values match byte-exact.
type Label struct{ Name, Value []byte }

// Attrs are a TS.* key's settable attributes, kept in its entity record.
type Attrs struct {
	Retention     int64 // ms; 0 keeps everything
	Dup           DupPolicy
	ChunkSize     int64 // bytes, reported by TS.INFO; sealing is by time window
	Uncompressed  bool  // reported by TS.INFO; NilDB encodes every chunk
	IgnoreMaxTime int64
	IgnoreMaxVal  float64
	Labels        []Label
}

func (a *Attrs) clone() *Attrs {
	if a == nil {
		return nil
	}
	c := *a
	c.Labels = make([]Label, len(a.Labels))
	for i, l := range a.Labels {
		c.Labels[i] = Label{Name: bytes.Clone(l.Name), Value: bytes.Clone(l.Value)}
	}
	return &c
}

// label returns the value of the label called name.
func (a *Attrs) label(name []byte) ([]byte, bool) {
	if a == nil {
		return nil, false
	}
	for _, l := range a.Labels {
		if bytes.Equal(l.Name, name) {
			return l.Value, true
		}
	}
	return nil, false
}

// Entity is one series: a meta value of a collection, or a TS.* key.
//
// Version, Coll, Meta and Created never change. Attrs and Floor change on
// TS.ALTER; read them through Attributes and FloorMS, which take the
// entity's lock, unless the caller holds the key's lock (TS.ALTER does).
type Entity struct {
	Version uint64
	Coll    uint32
	Meta    bson.RawValue // canonical meta of a collection entity; zero for a TS.* key
	Attrs   *Attrs        // TS.* keys only
	Floor   int64         // TS.* keys: the lowest timestamp a raised RETENTION may show
	Created int64

	c     *Collection
	canon []byte // canonical meta: BSON type byte, then the value (collections)

	mu         sync.Mutex
	hasLast    bool
	lastTS     int64
	lastVal    float64
	sealed     sealedStats
	wins       map[int64]*entWin // windows with unsealed head rows
	tail       map[int64]*tailWin
	tailBytes  int
	incomplete int // windows whose tail misses rows (evicted)

	ref      atomic.Bool // CLOCK reference bit
	hasRules atomic.Bool // the entity is the source of a rule
	isDest   atomic.Bool // the entity is the destination of a rule
	gone     atomic.Bool // swept or dropped
}

// sealedStats mirror the entity's T record (design 3.6).
type sealedStats struct {
	rows, parts, bytes int64
	first, last        int64
	lastVal            float64
}

// entWin is one window of an entity with unsealed head rows: the highest
// epoch among them, the net sample count each epoch added (new samples
// minus samples a marker deleted), and the earliest time written.
type entWin struct {
	maxGen uint32
	net    []genCount
	minTS  int64
}

type genCount struct {
	gen uint32
	n   int64
}

func (w *entWin) add(gen uint32, n int64) {
	w.maxGen = max(w.maxGen, gen)
	for i := range w.net {
		if w.net[i].gen == gen {
			w.net[i].n += n
			return
		}
	}
	w.net = append(w.net, genCount{gen, n})
}

// dropThrough removes the counts of epochs up to e and reports whether
// any epoch is left.
func (w *entWin) dropThrough(e uint32) bool {
	w.net = slices.DeleteFunc(w.net, func(g genCount) bool { return g.gen <= e })
	return w.maxGen > e
}

func (w *entWin) total() int64 {
	var n int64
	for _, g := range w.net {
		n += g.n
	}
	return n
}

func newEntity(c *Collection, version uint64, created int64) *Entity {
	return &Entity{
		Version: version,
		Coll:    c.id,
		Floor:   minTime,
		Created: created,
		c:       c,
		sealed:  sealedStats{first: math.MaxInt64, last: math.MinInt64},
		wins:    make(map[int64]*entWin),
		tail:    make(map[int64]*tailWin),
	}
}

// Last returns the newest sample of a TS.* key: the live cache value.
func (e *Entity) Last() (ts int64, v float64, ok bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lastTS, e.lastVal, e.hasLast
}

// Attributes returns a copy of the entity's attributes (nil for a
// collection entity).
func (e *Entity) Attributes() *Attrs {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.Attrs.clone()
}

// FloorMS returns the entity's floor (design 4.8): the lowest timestamp a
// raised RETENTION may show again.
func (e *Entity) FloorMS() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.Floor
}

// Samples returns the entity's sealed rows plus its unsealed samples.
func (e *Entity) Samples() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sealed.rows + e.unsealedLocked()
}

func (e *Entity) unsealedLocked() int64 {
	var n int64
	for _, w := range e.wins {
		n += w.total()
	}
	return n
}

// EntityInfo is TS.INFO's counts: memoryUsage is SealedBytes + TailBytes,
// chunkCount is SealedParts (at least 1 once there is a sample).
type EntityInfo struct {
	First, Last, SealedRows, SealedParts, SealedBytes, TailRows, TailBytes int64
}

// Info returns the entity's counts. TailRows counts unsealed samples, net
// of superseded and deleted ones. First and Last are the earliest and
// newest timestamps written; for a TS.* key Last is the newest sample.
// Both are 0 when the entity holds no sample.
func (e *Entity) Info() EntityInfo {
	e.mu.Lock()
	defer e.mu.Unlock()
	in := EntityInfo{
		SealedRows:  e.sealed.rows,
		SealedParts: e.sealed.parts,
		SealedBytes: e.sealed.bytes,
		TailRows:    e.unsealedLocked(),
		TailBytes:   int64(e.tailBytes),
	}
	first, last := int64(math.MaxInt64), int64(math.MinInt64)
	if e.sealed.rows > 0 {
		first, last = e.sealed.first, e.sealed.last
	}
	for _, w := range e.wins {
		first = min(first, w.minTS)
	}
	if e.hasLast {
		last = max(last, e.lastTS)
	}
	if in.SealedRows+in.TailRows > 0 && first <= last {
		in.First, in.Last = first, last
	} else if e.hasLast {
		in.First, in.Last = e.lastTS, e.lastTS
	}
	if c := e.c; c != nil && c.redis && e.hasLast {
		in.Last = e.lastTS
	}
	return in
}

// setLast moves the last sample forward; it never moves it back.
func (e *Entity) setLastLocked(ts int64, v float64) {
	if !e.hasLast || ts >= e.lastTS {
		e.hasLast, e.lastTS, e.lastVal = true, ts, v
	}
}

// Entity records (design 3.6).

const (
	fCreated     = "created_ms"
	fMeta        = "meta"
	fRetention   = "retention"
	fDup         = "dup"
	fChunkSize   = "chunk_size"
	fUncompr     = "uncompressed"
	fIgnoreMS    = "ignore_ms"
	fIgnoreVal   = "ignore_val"
	fFloor       = "floor"
	fLabels      = "labels"
	statsFormat  = 0x01
	statsTSExtra = 8
)

var errRecord = errors.New("tsstore: corrupt record")

func corrupt(format string, a ...any) error {
	return fmt.Errorf("%w: %s", errRecord, fmt.Sprintf(format, a...))
}

// encodeCollEntity returns {meta, created_ms}; meta is left out when the
// entity has none.
func encodeCollEntity(meta bson.RawValue, created int64) []byte {
	idx, d := bsoncore.AppendDocumentStart(nil)
	if meta.Type != 0 {
		d = bsoncore.AppendValueElement(d, fMeta, bsoncore.Value{Type: bsoncore.Type(meta.Type), Data: meta.Value})
	}
	d = bsoncore.AppendInt64Element(d, fCreated, created)
	d, _ = bsoncore.AppendDocumentEnd(d, idx)
	return d
}

// encodeKeyEntity returns a TS.* key's entity record.
func encodeKeyEntity(a *Attrs, floor, created int64) []byte {
	idx, d := bsoncore.AppendDocumentStart(nil)
	d = bsoncore.AppendInt64Element(d, fCreated, created)
	d = bsoncore.AppendInt64Element(d, fRetention, a.Retention)
	d = bsoncore.AppendStringElement(d, fDup, a.Dup.String())
	d = bsoncore.AppendInt64Element(d, fChunkSize, a.ChunkSize)
	d = bsoncore.AppendBooleanElement(d, fUncompr, a.Uncompressed)
	d = bsoncore.AppendInt64Element(d, fIgnoreMS, a.IgnoreMaxTime)
	d = bsoncore.AppendDoubleElement(d, fIgnoreVal, a.IgnoreMaxVal)
	d = bsoncore.AppendInt64Element(d, fFloor, floor)
	aidx, d := bsoncore.AppendArrayElementStart(d, fLabels)
	for i, l := range a.Labels {
		pidx, dd := bsoncore.AppendArrayElementStart(d, arrayIndex(i))
		dd = bsoncore.AppendBinaryElement(dd, "0", 0, l.Name)
		dd = bsoncore.AppendBinaryElement(dd, "1", 0, l.Value)
		d, _ = bsoncore.AppendArrayEnd(dd, pidx)
	}
	d, _ = bsoncore.AppendArrayEnd(d, aidx)
	d, _ = bsoncore.AppendDocumentEnd(d, idx)
	return d
}

func arrayIndex(i int) string { return itoa(i) }

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	n := len(b)
	for i > 0 {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
	}
	return string(b[n:])
}

// entityRecord is a decoded E record.
type entityRecord struct {
	created int64
	meta    bson.RawValue // collections
	attrs   *Attrs        // TS.* keys
	floor   int64
}

func decodeEntity(v []byte, redis bool) (entityRecord, error) {
	raw := bson.Raw(v)
	if err := raw.Validate(); err != nil {
		return entityRecord{}, corrupt("entity record: %v", err)
	}
	rec := entityRecord{floor: minTime}
	rec.created, _ = raw.Lookup(fCreated).AsInt64OK()
	if !redis {
		if mv, err := raw.LookupErr(fMeta); err == nil {
			rec.meta = bson.RawValue{Type: mv.Type, Value: slices.Clone(mv.Value)}
		}
		return rec, nil
	}
	a := &Attrs{Dup: DupBlock}
	a.Retention, _ = raw.Lookup(fRetention).AsInt64OK()
	if s, ok := raw.Lookup(fDup).StringValueOK(); ok {
		if p, ok := ParseDupPolicy(s); ok {
			a.Dup = p
		}
	}
	a.ChunkSize, _ = raw.Lookup(fChunkSize).AsInt64OK()
	a.Uncompressed, _ = raw.Lookup(fUncompr).BooleanOK()
	a.IgnoreMaxTime, _ = raw.Lookup(fIgnoreMS).AsInt64OK()
	a.IgnoreMaxVal, _ = raw.Lookup(fIgnoreVal).DoubleOK()
	if f, ok := raw.Lookup(fFloor).AsInt64OK(); ok {
		rec.floor = f
	}
	if arr, ok := raw.Lookup(fLabels).ArrayOK(); ok {
		vals, err := arr.Values()
		if err != nil {
			return entityRecord{}, corrupt("entity labels: %v", err)
		}
		for _, pv := range vals {
			pair, ok := pv.ArrayOK()
			if !ok {
				return entityRecord{}, corrupt("entity label is %s", pv.Type)
			}
			nv, err1 := pair.IndexErr(0)
			vv, err2 := pair.IndexErr(1)
			if err1 != nil || err2 != nil {
				return entityRecord{}, corrupt("entity label pair")
			}
			_, name, ok1 := nv.BinaryOK()
			_, val, ok2 := vv.BinaryOK()
			if !ok1 || !ok2 {
				return entityRecord{}, corrupt("entity label is not BinData")
			}
			a.Labels = append(a.Labels, Label{Name: slices.Clone(name), Value: slices.Clone(val)})
		}
	}
	rec.attrs = a
	return rec, nil
}

// Sealed statistics (T):
//
//	| format = 0x01 (1) | sealed rows (uv) | sealed parts (uv) | sealed bytes (uv) |
//	| first ts (zv) | last sealed ts (zv) | last sealed value f64 LE (8, TS.* keys only) |
func encodeStats(st sealedStats, redis bool) []byte {
	b := []byte{statsFormat}
	b = binary.AppendUvarint(b, uint64(max(st.rows, 0)))
	b = binary.AppendUvarint(b, uint64(max(st.parts, 0)))
	b = binary.AppendUvarint(b, uint64(max(st.bytes, 0)))
	b = binary.AppendVarint(b, st.first)
	b = binary.AppendVarint(b, st.last)
	if redis {
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(st.lastVal))
	}
	return b
}

func decodeStats(v []byte, redis bool) (sealedStats, error) {
	var st sealedStats
	if len(v) == 0 || v[0] != statsFormat {
		return st, corrupt("sealed statistics format")
	}
	p := v[1:]
	var vals [3]uint64
	for i := range vals {
		u, n := binary.Uvarint(p)
		if n <= 0 {
			return st, corrupt("sealed statistics")
		}
		vals[i], p = u, p[n:]
	}
	st.rows, st.parts, st.bytes = int64(vals[0]), int64(vals[1]), int64(vals[2])
	var ts [2]int64
	for i := range ts {
		x, n := binary.Varint(p)
		if n <= 0 {
			return st, corrupt("sealed statistics times")
		}
		ts[i], p = x, p[n:]
	}
	st.first, st.last = ts[0], ts[1]
	if redis {
		if len(p) != statsTSExtra {
			return st, corrupt("sealed statistics value")
		}
		st.lastVal = math.Float64frombits(binary.LittleEndian.Uint64(p))
		p = p[statsTSExtra:]
	}
	if len(p) != 0 {
		return st, corrupt("sealed statistics trailing bytes")
	}
	return st, nil
}

// keyLabelKeys returns the L keys of a TS.* key's labels.
func keyLabelKeys(coll uint32, version uint64, labels []Label) [][]byte {
	out := make([][]byte, 0, len(labels))
	for _, l := range labels {
		out = append(out, layout.TSLabelKey(nil, coll, l.Name, l.Value, version))
	}
	return out
}
