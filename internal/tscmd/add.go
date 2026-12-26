package tscmd

import (
	"errors"
	"math"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.ADD, and the sample-writing path that TS.MADD, TS.INCRBY, TS.DECRBY
// and the compaction rules share (design section 4.2).

// valueFields reads a TS.* sample's value column, field id 1 (design 3.5).
var valueFields = []uint32{1}

// errStop ends a Series walk early.
var errStop = errors.New("tscmd: stop")

// ovSlot is the command.TxnState key of a transaction's txnOverlay.
type ovSlot struct{}

// txnOverlay is what one transaction (an autocommit command, or every
// queued command of one EXEC) wrote to TS.* keys, as later steps of the
// same transaction need it before the commit: tsstore's caches change
// only in after-commit hooks, and outside EXEC the command's reads go to
// committed state. tsstore keeps its own overlay for duplicate checks;
// this one feeds what tscmd decides itself: TS.INCRBY's base value, the
// MIN, MAX and SUM NaN check, and the buckets compaction rules aggregate.
type txnOverlay struct {
	ents  map[ovKey]*entOverlay
	rules map[ruleKey]ruleState
	keys  map[hookKey]struct{} // keys the Redis key hook saw (design 4.4)
}

type ovKey struct {
	coll uint32
	ver  uint64
}

type ruleKey struct {
	coll     uint32
	src, dst uint64
}

type ruleState struct {
	rule    tsstore.Rule
	deleted bool
}

type hookKey struct {
	db  uint8
	key string
}

// entOverlay is one entity as this transaction sees it.
type entOverlay struct {
	known   bool // has, lastTS and lastVal are this transaction's view
	has     bool
	lastTS  int64
	lastVal float64
	attrs   *tsstore.Attrs    // the attributes this transaction gave or read
	samples map[int64]float64 // values written at each timestamp, for entities with rules
	deleted [][2]int64        // ranges TS.DEL removed
}

// overlayOf returns c's transaction overlay, creating it. A Ctx without a
// TxnState (built by hand in a test) gets one for the command alone.
func overlayOf(c *command.Ctx) *txnOverlay {
	if c.State == nil {
		return newOverlay()
	}
	if ov, ok := c.State.Value(ovSlot{}).(*txnOverlay); ok {
		return ov
	}
	ov := newOverlay()
	c.State.SetValue(ovSlot{}, ov)
	return ov
}

func newOverlay() *txnOverlay {
	return &txnOverlay{ents: make(map[ovKey]*entOverlay), rules: make(map[ruleKey]ruleState)}
}

// ent returns e's entry, creating it.
func (ov *txnOverlay) ent(coll uint32, ver uint64) *entOverlay {
	k := ovKey{coll, ver}
	oe := ov.ents[k]
	if oe == nil {
		oe = &entOverlay{}
		ov.ents[k] = oe
	}
	return oe
}

// setSample records the value now stored at ts.
func (oe *entOverlay) setSample(ts int64, v float64) {
	if oe.samples == nil {
		oe.samples = make(map[int64]float64)
	}
	oe.samples[ts] = v
}

// deleteRange records a TS.DEL of [from, to].
func (oe *entOverlay) deleteRange(from, to int64) {
	for ts := range oe.samples {
		if ts >= from && ts <= to {
			delete(oe.samples, ts)
		}
	}
	oe.deleted = append(oe.deleted, [2]int64{from, to})
	if oe.known && oe.has && oe.lastTS >= from && oe.lastTS <= to {
		oe.known = false
	}
}

// deletedAt reports whether a TS.DEL of this transaction removed ts and
// no later write put a sample back.
func (oe *entOverlay) deletedAt(ts int64) bool {
	if _, ok := oe.samples[ts]; ok {
		return false
	}
	for _, d := range oe.deleted {
		if ts >= d[0] && ts <= d[1] {
			return true
		}
	}
	return false
}

// hookSaw reports whether the key hook saw (db, key) in c's transaction.
func hookSaw(c *command.Ctx, db uint8, key []byte) bool {
	if c.State == nil {
		return false
	}
	ov, ok := c.State.Value(ovSlot{}).(*txnOverlay)
	if !ok || ov.keys == nil {
		return false
	}
	_, saw := ov.keys[hookKey{db, string(key)}]
	return saw
}

// cmdWrite is one write command's context: the WriteCtx every tsstore
// call of the command shares, the transaction overlay, and a read view
// started on first use.
type cmdWrite struct {
	h    *handlers
	c    *command.Ctx
	coll *tsstore.Collection
	w    *tsstore.WriteCtx
	ov   *txnOverlay
	view *tsstore.View
	dsts map[uint64]*tsstore.Entity // rule destinations this command resolved; nil when gone
}

func (h *handlers) newWrite(c *command.Ctx, coll *tsstore.Collection) *cmdWrite {
	w := &tsstore.WriteCtx{Txn: c.Txn, Reader: c.Reader(), Now: c.Now}
	if c.Store != nil {
		w.Seq = c.Store.VersionGen().Next(c.Now)
	}
	if c.State != nil {
		w.Hooks, w.State = c.State, c.State
	}
	return &cmdWrite{h: h, c: c, coll: coll, w: w, ov: overlayOf(c)}
}

func (cw *cmdWrite) close() {
	if cw.view != nil {
		cw.view.Close()
		cw.view = nil
	}
}

// readView returns the command's read view: through the transaction
// inside EXEC, otherwise a snapshot of committed state, which the
// overlay completes with this command's own writes.
func (cw *cmdWrite) readView() (*tsstore.View, error) {
	if cw.view == nil {
		v, err := readView(cw.c, cw.coll, tsstore.ReadOpts{})
		if err != nil {
			return nil, err
		}
		cw.view = v
	}
	return cw.view, nil
}

// ruleReader is the reader rule records are read through: the
// transaction's inside EXEC, tsstore's default (the live store, with its
// "has rules" flags) otherwise.
func (cw *cmdWrite) ruleReader() store.Reader {
	if cw.c.InExec {
		return cw.c.Reader()
	}
	return nil
}

// ent returns e's overlay entry with its last sample known. Inside EXEC
// Entity.Last excludes the transaction's own writes, so the newest sample
// is read through the transaction instead.
func (cw *cmdWrite) ent(e *tsstore.Entity) (*entOverlay, error) {
	oe := cw.ov.ent(e.Coll, e.Version)
	if oe.known {
		return oe, nil
	}
	var (
		ts  int64
		v   float64
		has bool
	)
	if cw.c.InExec {
		view, err := cw.readView()
		if err != nil {
			return nil, err
		}
		if ts, v, has, err = newest(view, e); err != nil {
			return nil, err
		}
	} else {
		ts, v, has = e.Last()
	}
	oe.known, oe.has, oe.lastTS, oe.lastVal = true, has, ts, v
	return oe, nil
}

// attrs returns e's attributes as this transaction sees them.
func (cw *cmdWrite) attrs(e *tsstore.Entity, oe *entOverlay) *tsstore.Attrs {
	if oe.attrs == nil {
		oe.attrs = e.Attributes()
		if oe.attrs == nil {
			oe.attrs = &tsstore.Attrs{Dup: tsstore.DupBlock}
		}
	}
	return oe.attrs
}

// keyOrCreate resolves key, creating it with o when it is missing (TS.ADD,
// TS.INCRBY and TS.DECRBY). A key of another type is "the key is not a
// TSDB key".
func (cw *cmdWrite) keyOrCreate(key []byte, o *createOpts) (*tsstore.Entity, error) {
	c := cw.c
	e, ok, err := cw.coll.Key(keyReader(c, key), c.DB, key, c.NowMS())
	if err != nil || ok {
		return e, err
	}
	a := o.attrs(cw.h.cfg.Knobs())
	e, err = cw.coll.CreateKey(cw.w, c.DB, key, a)
	if err != nil {
		return nil, err
	}
	oe := cw.ov.ent(e.Coll, e.Version)
	oe.known, oe.has, oe.attrs = true, false, e.Attributes()
	return e, nil
}

// add writes one sample through tsstore.AddSample and keeps the overlay
// and the compaction rules current. onDup is ON_DUPLICATE, 0 for the
// key's policy.
func (cw *cmdWrite) add(e *tsstore.Entity, ts int64, v float64, onDup tsstore.DupPolicy) (tsstore.AddResult, error) {
	oe, err := cw.ent(e)
	if err != nil {
		return tsstore.AddResult{}, err
	}
	rules, err := cw.rules(e)
	if err != nil {
		return tsstore.AddResult{}, err
	}
	track := len(rules) > 0
	newVal := v
	if oe.has && ts <= oe.lastTS {
		// The slow path of design 4.2 step 5: a sample may exist at ts.
		pol := onDup
		if pol == 0 {
			pol = cw.attrs(e, oe).Dup
		}
		nanRule := pol == tsstore.DupMin || pol == tsstore.DupMax || pol == tsstore.DupSum
		var stored float64
		found := false
		switch {
		case ts == oe.lastTS:
			stored, found = oe.lastVal, true
		case track || nanRule:
			if stored, found, err = cw.storedAt(e, oe, ts); err != nil {
				return tsstore.AddResult{}, err
			}
		}
		if found {
			// Redis 8.6: MIN, MAX and SUM refuse to combine NaN with a
			// number (L6 F33).
			if nanRule && math.IsNaN(stored) != math.IsNaN(v) {
				return tsstore.AddResult{}, fail(errDupNaN)
			}
			newVal = applyPolicy(pol, stored, v)
		}
	}
	res, err := cw.coll.AddSample(cw.w, e, ts, v, onDup)
	if err != nil || res.Ignored {
		return res, err
	}
	switch {
	case !oe.has || ts > oe.lastTS:
		oe.has, oe.lastTS, oe.lastVal = true, ts, newVal
	case ts == oe.lastTS:
		oe.lastVal = newVal
	}
	if track {
		oe.setSample(ts, newVal)
		if err := cw.runRules(e, rules, ts); err != nil {
			return res, err
		}
	}
	return res, nil
}

// applyPolicy returns the value a duplicate leaves at its timestamp.
func applyPolicy(p tsstore.DupPolicy, stored, v float64) float64 {
	switch p {
	case tsstore.DupFirst:
		return stored
	case tsstore.DupMin:
		if v < stored {
			return v
		}
		return stored
	case tsstore.DupMax:
		if v > stored {
			return v
		}
		return stored
	case tsstore.DupSum:
		return stored + v
	}
	return v
}

// storedAt returns the value e holds at ts: this transaction's write, or
// what the read view finds.
func (cw *cmdWrite) storedAt(e *tsstore.Entity, oe *entOverlay, ts int64) (float64, bool, error) {
	if v, ok := oe.samples[ts]; ok {
		return v, true, nil
	}
	if oe.deletedAt(ts) {
		return 0, false, nil
	}
	view, err := cw.readView()
	if err != nil {
		return 0, false, err
	}
	var val float64
	found := false
	err = view.Series(e, ts, ts, false, valueFields, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
		for i := range b.N {
			if b.Time[i] == ts && b.Cols[0].Has(i) {
				val, found = cellValue(&b.Cols[0], i), true
			}
		}
		return nil
	})
	return val, found, err
}

// newest returns e's newest sample as v reads it.
func newest(v *tsstore.View, e *tsstore.Entity) (ts int64, val float64, ok bool, err error) {
	err = v.Series(e, 0, maxTS, true, valueFields, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
		for i := b.N - 1; i >= 0; i-- {
			if b.Cols[0].Has(i) {
				ts, val, ok = b.Time[i], cellValue(&b.Cols[0], i), true
				return errStop
			}
		}
		return nil
	})
	if errors.Is(err, errStop) {
		err = nil
	}
	return ts, val, ok, err
}

// cellValue reads a numeric cell as a float64. TS.* values are doubles;
// the other kinds come from a collection read through the same code.
func cellValue(col *tscodec.Column, row int) float64 {
	switch col.Kind {
	case tscodec.KindDouble:
		return col.Floats[row]
	case tscodec.KindInt32, tscodec.KindInt64, tscodec.KindDate:
		return float64(col.Ints[row])
	case tscodec.KindBSON:
		if f, ok := col.Raw[row].AsFloat64OK(); ok {
			return f
		}
	}
	return math.NaN()
}

// Compaction rules (design 3.8, 4.2 step 6). tsstore keeps the R and r
// records; tscmd runs them. A bucket closes when a source sample opens a
// later one: its aggregate goes to the destination at the bucket start. A
// late source sample in a closed bucket aggregates that bucket again and
// supersedes the destination's sample (L6 F31). Destination writes use
// LAST, so a recomputed bucket replaces the old value under any policy.

// rules returns e's rules with this transaction's changes applied.
func (cw *cmdWrite) rules(e *tsstore.Entity) ([]tsstore.Rule, error) {
	rs, err := cw.coll.Rules(cw.ruleReader(), e)
	if err != nil || len(cw.ov.rules) == 0 {
		return rs, err
	}
	out := rs[:0]
	for _, r := range rs {
		if st, ok := cw.ov.rules[ruleKey{e.Coll, r.Src, r.Dst}]; ok {
			if st.deleted {
				continue
			}
			r = st.rule
		}
		out = append(out, r)
	}
	return out, nil
}

func (cw *cmdWrite) putRule(r tsstore.Rule) {
	cw.coll.PutRule(cw.w, r)
	cw.ov.rules[ruleKey{cw.coll.Coll.ID, r.Src, r.Dst}] = ruleState{rule: r}
}

func (cw *cmdWrite) deleteRule(src, dst uint64) (bool, error) {
	ok, err := cw.coll.DeleteRule(cw.w, src, dst)
	if err == nil && ok {
		cw.ov.rules[ruleKey{cw.coll.Coll.ID, src, dst}] = ruleState{deleted: true}
	}
	return ok, err
}

// entityOf returns the live TS.* key with version ver in the command's
// database, or nil when it was deleted, expired, renamed away or
// replaced: a rule whose other end is gone is dropped lazily.
func entityOf(c *command.Ctx, coll *tsstore.Collection, ver uint64) (*tsstore.Entity, []byte, error) {
	v, ok, err := c.Reader().Get(store.CFMeta, layout.VersionKey(nil, ver))
	if err != nil || !ok {
		return nil, nil, err
	}
	ve, err := layout.DecodeVersionEntry(v)
	if err != nil || ve.DB != c.DB || ve.Expired(c.NowMS()) {
		return nil, nil, err
	}
	e, ok, err := coll.Key(keyReader(c, ve.Key), c.DB, ve.Key, c.NowMS())
	switch {
	case errors.Is(err, tsstore.ErrNotTSKey):
		return nil, nil, nil
	case err != nil:
		return nil, nil, err
	case !ok || e.Version != ver:
		return nil, nil, nil
	}
	return e, ve.Key, nil
}

// dst returns the live destination of rule r, resolving it once per
// command.
func (cw *cmdWrite) dst(r tsstore.Rule) (*tsstore.Entity, error) {
	if e, ok := cw.dsts[r.Dst]; ok {
		return e, nil
	}
	e, _, err := entityOf(cw.c, cw.coll, r.Dst)
	if err != nil {
		return nil, err
	}
	if cw.dsts == nil {
		cw.dsts = make(map[uint64]*tsstore.Entity)
	}
	cw.dsts[r.Dst] = e
	return e, nil
}

// runRules applies src's rules to a sample written at ts.
func (cw *cmdWrite) runRules(src *tsstore.Entity, rules []tsstore.Rule, ts int64) error {
	for _, r := range rules {
		dst, err := cw.dst(r)
		if err != nil {
			return err
		}
		if dst == nil {
			if _, err := cw.deleteRule(r.Src, r.Dst); err != nil {
				return err
			}
			continue
		}
		start := tsagg.Grid{Bucket: r.Bucket, Align: r.Align}.Start(ts)
		switch {
		case r.Current == minBucket:
			r.Current = start
			cw.putRule(r)
		case start > r.Current:
			if err := cw.compact(src, dst, r, r.Current); err != nil {
				return err
			}
			r.Current = start
			cw.putRule(r)
		case start < r.Current:
			if err := cw.compact(src, dst, r, start); err != nil {
				return err
			}
		}
	}
	return nil
}

// compact writes the aggregate of src's bucket at start into dst, or
// removes dst's sample there when the bucket is now empty.
func (cw *cmdWrite) compact(src, dst *tsstore.Entity, r tsstore.Rule, start int64) error {
	view, err := cw.readView()
	if err != nil {
		return err
	}
	val, ok, err := bucketValue(view, src, cw.ov.ent(src.Coll, src.Version), tsagg.Kind(r.Agg), start, r.Bucket)
	if err != nil {
		return err
	}
	stamp := max(start, 0)
	doe, err := cw.ent(dst)
	if err != nil {
		return err
	}
	if !ok {
		if _, err := cw.coll.DeleteRange(cw.w, dst, stamp, stamp); err != nil {
			return err
		}
		doe.deleteRange(stamp, stamp)
		return nil
	}
	if _, err := cw.coll.AddSample(cw.w, dst, stamp, val, tsstore.DupLast); err != nil {
		// A bucket older than the destination's retention is not updated
		// (L6 F31).
		if errors.Is(err, tsstore.ErrRetention) {
			return nil
		}
		return err
	}
	switch {
	case !doe.has || stamp > doe.lastTS:
		doe.has, doe.lastTS, doe.lastVal = true, stamp, val
	case stamp == doe.lastTS:
		doe.lastVal = val
	}
	return nil
}

// bucketValue aggregates src's samples in the bucket [start, start+bucket)
// with kind: what view reads, completed by the overlay oe (nil for a
// read). ok is false when the bucket holds no sample.
func bucketValue(view *tsstore.View, src *tsstore.Entity, oe *entOverlay, kind tsagg.Kind, start, bucket int64) (float64, bool, error) {
	end := start + bucket - 1
	if end < start { // overflow near the top of the range
		end = math.MaxInt64
	}
	var st tsagg.State
	err := view.Series(src, max(start, 0), min(end, maxTS), false, valueFields, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
		for i := range b.N {
			t := b.Time[i]
			if !b.Cols[0].Has(i) {
				continue
			}
			if oe != nil {
				if _, over := oe.samples[t]; over || oe.deletedAt(t) {
					continue
				}
			}
			st.Add(t, cellValue(&b.Cols[0], i))
		}
		return nil
	})
	if err != nil {
		return 0, false, err
	}
	if oe != nil {
		for t, v := range oe.samples {
			if t >= start && t <= end {
				st.Add(t, v)
			}
		}
	}
	v, ok := st.Result(kind)
	return v, ok, nil
}

// latestOf returns the open bucket of the rule that feeds dst (LATEST,
// design 5.7 step 6 and 5.9): its start and the aggregate of the source's
// samples in it so far.
func latestOf(c *command.Ctx, coll *tsstore.Collection, view *tsstore.View, dst *tsstore.Entity) (int64, float64, bool, error) {
	var r store.Reader
	if c.InExec {
		r = c.Reader()
	}
	rule, ok, err := coll.SourceOf(r, dst)
	if err != nil || !ok || rule.Current == minBucket {
		return 0, 0, false, err
	}
	src, _, err := entityOf(c, coll, rule.Src)
	if err != nil || src == nil {
		return 0, 0, false, err
	}
	v, ok, err := bucketValue(view, src, nil, tsagg.Kind(rule.Agg), rule.Current, rule.Bucket)
	if err != nil || !ok {
		return 0, 0, false, err
	}
	return max(rule.Current, 0), v, true, nil
}

// TS.ADD key timestamp value [RETENTION ms] [ENCODING e] [CHUNK_SIZE n]
// [DUPLICATE_POLICY p] [ON_DUPLICATE p] [IGNORE t v] [LABELS l v ...]

type addArgs struct {
	key   []byte
	ts    []byte
	v     float64
	opts  createOpts
	onDup tsstore.DupPolicy
}

func parseAdd(args [][]byte) (any, [][]byte, error) {
	if _, ok := parseTS(args[2], 0); !ok {
		return nil, nil, fail(errTimestamp)
	}
	v, ok := parseValue(args[3])
	if !ok {
		return nil, nil, fail(errValue)
	}
	o, x, err := parseCreateOpts(args, 4, optEncoding|optOnDuplicate)
	if err != nil {
		return nil, nil, err
	}
	return &addArgs{key: args[1], ts: args[2], v: v, opts: o, onDup: x.onDup}, args[1:2], nil
}

func (h *handlers) add(c *command.Ctx, args [][]byte) resp.Reply {
	wc, rep := h.prepared(c, args, parseAdd)
	if rep != nil {
		return rep
	}
	a := wc.args.(*addArgs)
	ts, _ := parseTS(a.ts, c.NowMS())
	cw := h.newWrite(c, wc.coll)
	defer cw.close()
	e, err := cw.keyOrCreate(a.key, &a.opts)
	if err != nil {
		return toReply(err)
	}
	res, err := cw.add(e, ts, a.v, a.onDup)
	if err != nil {
		return toReply(err)
	}
	return resp.Int(res.Stored)
}
