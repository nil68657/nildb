package tsstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The streaming seal (ts-performance-phase2.md 4.4; design 4.6 steps 2
// to 6). sealWindow reads a window's head through one iterator per epoch,
// merged by (ts, entity, cmdseq, row), the order each epoch's keys already
// have. Per entity it keeps the part it is encoding, the samples of its
// current timestamp, its live delete markers and its finished parts, so a
// pass holds about the encoded bytes of the window, not its head rows. An
// entity that already has parts in the window (a late re-seal, or a pass
// repeated after a crash) takes the buffered path, buildWindow, with the
// rows its parts did not absorb. Every entity's parts wait until the head
// has been read to the end and then commit in the batches of sealBatch,
// so all of an entity's parts commit together (design 4.6 step 4).
//
// The budget is ts-seal-mem-mb, the Go heap a pass may add. Go's
// collector lets the heap grow to about twice the bytes that are live
// before it collects (GOGC 100), and the builders' slice growth leaves
// garbage too, so a pass plans to hold at most 40% of the budget live:
// TestSealWindowMemory measured heap growth of 1.9 to 2.4 times the bytes
// held. Before a window is read, its head rows times the collection's
// sealed bytes per row, plus a builder per entity, estimate what the pass
// will hold. A window whose estimate passes that limit is split into
// ranges of entity versions planned at three quarters of it, so an
// estimate a little low does not stop a range; each range reads the whole
// head again and keeps its own entities' rows. The estimate can be low:
// in TestSealWindowMemory, ranges planned at 12.2 MiB held up to 17.3 MiB.
// A range that holds more than the limit stops before it writes anything,
// projects its size from how far into the window its read got, and runs
// again as that many ranges.
//
// Recovery's rebuild (recovery.go) reads the head through the same
// stream and the same per-entity merge.

var (
	// errAbandoned ends a maintenance pass because Close began
	// (ts-performance-phase2.md 4.7 step 3). An abandoned pass is a crash
	// with nothing lost: the next Open repeats it.
	errAbandoned = errors.New("tsstore: maintenance pass stopped: the store is closing")
	// errOverBudget stops one seal range whose held bytes passed the
	// budget, before it wrote anything.
	errOverBudget = errors.New("tsstore: seal range over the ts-seal-mem-mb budget")
)

// Tunables that tests lower. They are variables only for that reason.
var (
	// sealMemUnit is the bytes of one ts-seal-mem-mb unit.
	sealMemUnit int64 = 1 << 20
	// stopEvery is how many keys a maintenance read visits between two
	// looks at s.stop.
	stopEvery = 1024
)

// What a seal range counts besides encoded part bytes. A tscodec.Builder
// measured about 250 bytes plus 900 per column on top of its encoded
// bytes; the rest are the Go structs that hold a finished part, a row of
// the buffered path and the samples of an entity's current timestamp.
const (
	builderBytes    = 512
	builderColBytes = 1024
	partBytes       = 256
	partColBytes    = 128
	sealEntBytes    = 320
	bufRowBytes     = 32
	heldRowBytes    = 64
	heldFieldBytes  = 40
	// defaultRowBytes is the sealed bytes per row assumed for a
	// collection that has sealed nothing yet.
	defaultRowBytes = 8
	// maxEstimateCols caps the columns a collection's estimate assumes
	// per builder.
	maxEstimateCols = 32
)

// stopping reports whether Close has begun.
func (s *Store) stopping() bool {
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
}

// sealLimit is the bytes a seal range may hold live: 40% of
// ts-seal-mem-mb (see above).
func (s *Store) sealLimit() int64 {
	return max(int64(s.knobs().TSSealMemMB), 1) * sealMemUnit * 2 / 5
}

// headStream reads the head rows of one window, epochs up to a ceiling,
// in (ts, entity, cmdseq, row) order: one iterator per epoch, merged as a
// heap on the last 28 bytes of their keys.
type headStream struct {
	curs []*epochCursor
	err  error
}

type epochCursor struct {
	it  store.Iterator
	key [headKeyLen - 17]byte // t8(ts), entity, cmdseq, row
}

// openHeadStream finds the epochs of window w at or below maxGen with one
// seek each and opens an iterator per epoch. Errors show in hs.err.
func (s *Store) openHeadStream(c *Collection, w int64, maxGen uint32) *headStream {
	hs := &headStream{}
	lo, hi := layout.TSHeadWindowBounds(c.id, w, maxGen)
	probe := s.st.Iter(store.CFTS, lo, hi, store.IterOpts{})
	var gens []uint32
	for probe.SeekToFirst(); probe.Valid(); {
		k := probe.Key()
		if len(k) < 17 {
			probe.Next()
			continue
		}
		g := binary.BigEndian.Uint32(k[13:17])
		gens = append(gens, g)
		if g >= maxGen {
			break
		}
		_, next := layout.TSHeadWindowBounds(c.id, w, g)
		probe.Seek(next)
	}
	hs.err = probe.Err()
	probe.Close()
	for _, g := range gens {
		if hs.err != nil {
			break
		}
		glo := lo
		if g > 0 {
			_, glo = layout.TSHeadWindowBounds(c.id, w, g-1)
		}
		_, ghi := layout.TSHeadWindowBounds(c.id, w, g)
		cur := &epochCursor{it: s.st.Iter(store.CFTS, glo, ghi, store.IterOpts{})}
		cur.it.SeekToFirst()
		if hs.settle(cur) {
			hs.curs = append(hs.curs, cur)
		}
	}
	for i := len(hs.curs)/2 - 1; i >= 0; i-- {
		hs.down(i)
	}
	return hs
}

// settle moves cur to its next head key and copies the key's ordering
// bytes. At the end it records the iterator's error, closes it and
// returns false.
func (hs *headStream) settle(cur *epochCursor) bool {
	for ; cur.it.Valid(); cur.it.Next() {
		if k := cur.it.Key(); len(k) == headKeyLen && k[4] == layout.TSHead {
			copy(cur.key[:], k[17:])
			return true
		}
	}
	if err := cur.it.Err(); err != nil && hs.err == nil {
		hs.err = err
	}
	cur.it.Close()
	return false
}

// valid reports whether the stream has a current row. At the end, check
// hs.err: an iterator that failed ends the stream early.
func (hs *headStream) valid() bool { return hs.err == nil && len(hs.curs) > 0 }

// key and value return the current row; both stay valid until advance.
func (hs *headStream) key() []byte   { return hs.curs[0].it.Key() }
func (hs *headStream) value() []byte { return hs.curs[0].it.Value() }

func (hs *headStream) advance() {
	top := hs.curs[0]
	top.it.Next()
	if !hs.settle(top) {
		n := len(hs.curs) - 1
		hs.curs[0] = hs.curs[n]
		hs.curs[n] = nil
		hs.curs = hs.curs[:n]
	}
	if len(hs.curs) > 0 {
		hs.down(0)
	}
}

func (hs *headStream) less(i, j int) bool {
	return bytes.Compare(hs.curs[i].key[:], hs.curs[j].key[:]) < 0
}

func (hs *headStream) down(i int) {
	n := len(hs.curs)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && hs.less(r, l) {
			m = r
		}
		if !hs.less(m, i) {
			return
		}
		hs.curs[i], hs.curs[m] = hs.curs[m], hs.curs[i]
		i = m
	}
}

func (hs *headStream) close() {
	for _, cur := range hs.curs {
		cur.it.Close()
	}
	hs.curs = nil
}

// rowOrd is a head row's place among its entity's rows: (cmdseq, row).
type rowOrd struct {
	seq uint64
	row uint32
}

func (a rowOrd) less(b rowOrd) bool { return a.seq < b.seq || a.seq == b.seq && a.row < b.row }

type liveMarker struct {
	to  int64
	ord rowOrd
}

// rowSink takes the samples an entMerge keeps, in time order, each with
// the epoch of its head row.
type rowSink interface {
	emit(ts int64, gen uint32, vals []tscodec.FieldValue) error
}

// entMerge applies an entity's delete markers and, for TS.* keys,
// supersession to its head rows as they arrive in (ts, cmdseq, row)
// order, with mergeWindow's rules for a window without parts: a marker
// hides the samples in [its time, its to] that come before it in
// (cmdseq, row) order, and of the samples left at one timestamp a TS.*
// key keeps the last. The samples of the current timestamp wait until
// the time moves on, because a later marker of the same time still hides
// them.
type entMerge struct {
	cur     int64
	started bool
	marks   []liveMarker
	// TS.* keys: the sample kept at cur, nil for none, and its epoch.
	one     []tscodec.FieldValue
	oneGen  uint32
	oneBuf  [8]byte
	oneVals [1]tscodec.FieldValue
	// Collections: every sample kept at cur, their epochs and their bytes.
	held    [][]tscodec.FieldValue
	heldGen []uint32
	bytes   int
	// parse's buffer for a 12-byte TS.* sample.
	scratch [8]byte
	sVals   [1]tscodec.FieldValue
}

// at moves the merge to time ts, passing the samples kept at an earlier
// time to sink and forgetting the markers that end before ts.
func (m *entMerge) at(ts int64, sink rowSink) error {
	if m.started && ts == m.cur {
		return nil
	}
	err := m.flush(sink)
	m.cur, m.started = ts, true
	if len(m.marks) > 0 {
		m.marks = slices.DeleteFunc(m.marks, func(k liveMarker) bool { return k.to < ts })
	}
	return err
}

// hidden reports whether a marker read before hides a sample at the
// current time with order ord. Every marker in m.marks started at or
// before the current time and ends at or after it; one of the same time
// came earlier in the stream, so its order is below ord.
func (m *entMerge) hidden(ord rowOrd) bool {
	for _, k := range m.marks {
		if ord.less(k.ord) {
			return true
		}
	}
	return false
}

// parse decodes a sample row. A TS.* sample in its 12-byte form is read
// into m's buffer without allocating (fast); the values then stay valid
// until the next parse.
func (m *entMerge) parse(val []byte, redis bool) (vals []tscodec.FieldValue, fast bool, err error) {
	if redis && len(val) == 12 && val[0] == byte(tscodec.RowSample) && val[1] == 1 && val[2] == byte(valueField) && val[3] == byte(bson.TypeDouble) {
		copy(m.scratch[:], val[4:])
		m.sVals[0] = tscodec.FieldValue{Field: valueField, V: bson.RawValue{Type: bson.TypeDouble, Value: m.scratch[:]}}
		return m.sVals[:], true, nil
	}
	kind, vals, _, err := tscodec.ParseHeadRow(val, nil)
	if err == nil && kind != tscodec.RowSample {
		err = corrupt("head row of kind %d read as a sample", kind)
	}
	return vals, false, err
}

// keep records a sample of epoch gen at the current time that no marker
// hides.
func (m *entMerge) keep(vals []tscodec.FieldValue, fast, supersede bool, gen uint32) {
	switch {
	case fast:
		m.oneBuf = m.scratch
		m.oneVals[0] = tscodec.FieldValue{Field: valueField, V: bson.RawValue{Type: bson.TypeDouble, Value: m.oneBuf[:]}}
		m.one, m.oneGen = m.oneVals[:], gen
	case supersede:
		m.one, m.oneGen = vals, gen
	default:
		m.held = append(m.held, vals)
		m.heldGen = append(m.heldGen, gen)
		m.bytes += heldRowBytes
		for _, fv := range vals {
			m.bytes += heldFieldBytes + len(fv.V.Value)
		}
	}
}

// mark records a delete marker at the current time. It hides every
// sample kept at that time, since all of them came before it.
func (m *entMerge) mark(to int64, ord rowOrd) {
	m.one = nil
	clear(m.held)
	m.held, m.heldGen, m.bytes = m.held[:0], m.heldGen[:0], 0
	if to >= m.cur {
		m.marks = append(m.marks, liveMarker{to: to, ord: ord})
	}
}

// flush passes the samples kept at the current time to sink.
func (m *entMerge) flush(sink rowSink) error {
	if v := m.one; v != nil {
		m.one = nil
		if err := sink.emit(m.cur, m.oneGen, v); err != nil {
			return err
		}
	}
	for i, v := range m.held {
		m.held[i] = nil
		if err := sink.emit(m.cur, m.heldGen[i], v); err != nil {
			return err
		}
	}
	m.held, m.heldGen, m.bytes = m.held[:0], m.heldGen[:0], 0
	return nil
}

// verRange is an inclusive range of entity versions.
type verRange struct{ lo, hi uint64 }

func (r verRange) has(v uint64) bool { return v >= r.lo && v <= r.hi }

var allVersions = verRange{0, math.MaxUint64}

// sealPlan is what a window's seal knows before it reads the head.
type sealPlan struct {
	vers   []uint64        // entities the window table lists, sorted
	live   map[uint64]bool // TS.* keys: whether each of vers is live
	ranges []verRange
	est    int64
}

// planSeal estimates what sealing window w at epoch gen holds
// (ts-performance-phase2.md 4.4 step 6). When the estimate passes limit,
// it splits the window's entities into version ranges sized at
// planFill(limit), weighted by each entity's unsealed rows there.
func (s *Store) planSeal(c *Collection, w int64, gen uint32, limit int64) (*sealPlan, error) {
	var rows int64
	var ents []*Entity
	c.wmu.Lock()
	if ws := c.wins[w]; ws != nil {
		for g, n := range ws.gens {
			if g <= gen {
				rows += n
			}
		}
		ents = make([]*Entity, 0, len(ws.ents))
		for e := range ws.ents {
			ents = append(ents, e)
		}
	}
	c.wmu.Unlock()
	slices.SortFunc(ents, func(a, b *Entity) int { return cmpU64(a.Version, b.Version) })
	p := &sealPlan{vers: make([]uint64, len(ents)), ranges: []verRange{allVersions}}
	weights := make([]int64, len(ents))
	var sealedRows, sealedBytes, wsum int64
	for i, e := range ents {
		p.vers[i] = e.Version
		e.mu.Lock()
		sealedRows += max(e.sealed.rows, 0)
		sealedBytes += max(e.sealed.bytes, 0)
		if ew := e.wins[w]; ew != nil {
			weights[i] = max(ew.total(), 0)
		}
		e.mu.Unlock()
		wsum += weights[i]
	}
	if c.redis && len(p.vers) > 0 {
		live, err := s.liveVersions(c, slices.Clone(p.vers))
		if err != nil {
			return nil, err
		}
		p.live = make(map[uint64]bool, len(p.vers))
		for _, v := range p.vers {
			p.live[v] = false
		}
		for _, v := range live {
			p.live[v] = true
		}
	}
	perRow := float64(defaultRowBytes)
	if sealedRows > 0 {
		perRow = float64(sealedBytes) / float64(sealedRows)
	}
	cols := 1
	if !c.redis {
		cols = min(max(c.dict.Len(), 1), maxEstimateCols)
	}
	perEnt := int64(builderBytes + builderColBytes*cols + sealEntBytes)
	p.est = int64(float64(rows)*perRow) + int64(len(ents))*perEnt
	if p.est <= limit || len(ents) < 2 {
		return p, nil
	}
	fill := planFill(limit)
	cost := make([]int64, len(ents))
	var total int64
	for i := range ents {
		if wsum > 0 {
			cost[i] = int64(float64(weights[i])*perRow) + perEnt
		} else {
			cost[i] = p.est / int64(len(ents))
		}
		total += cost[i]
	}
	k := (p.est + fill - 1) / fill
	target := max(total/k, 1)
	p.ranges = p.ranges[:0]
	lo := uint64(0)
	var acc int64
	for i, v := range p.vers {
		if acc > 0 && acc+cost[i] > target {
			p.ranges = append(p.ranges, verRange{lo, v - 1})
			lo, acc = v, 0
		}
		acc += cost[i]
	}
	p.ranges = append(p.ranges, verRange{lo, math.MaxUint64})
	return p, nil
}

// planFill is what a planned range is sized to hold: three quarters of
// limit, so an estimate a little low does not stop the range.
func planFill(limit int64) int64 { return max(limit*3/4, 1) }

// splitRange splits r into n ranges holding equal numbers of the versions
// known in it. It returns nil when fewer than two versions are known.
func splitRange(r verRange, known []uint64, n int) []verRange {
	slices.Sort(known)
	known = slices.Compact(known)
	n = min(n, len(known))
	if n < 2 {
		return nil
	}
	out := make([]verRange, 0, n)
	lo := r.lo
	for i := 1; i < n; i++ {
		b := known[i*len(known)/n]
		out = append(out, verRange{lo, b - 1})
		lo = b
	}
	return append(out, verRange{lo, r.hi})
}

// overflow is what a seal range that passed its limit learned.
type overflow struct {
	known     []uint64 // versions known in the range
	projected int64    // bytes the whole range would hold, from how far its read got
}

// passStats is what one seal pass measured across its windows.
type passStats struct {
	peak int64 // the most bytes one range held
}

// sealWindow seals window w of c at epoch gen (design 4.6 steps 2 to 6).
func (s *Store) sealWindow(c *Collection, w int64, gen uint32, ps *passStats) (SealStats, error) {
	st := SealStats{Windows: 1}
	lo, hi := layout.TSHeadWindowBounds(c.id, w, gen)
	if w+c.spanMS <= c.xmark.Load() {
		// The window's partition is gone (design 4.6 step 2): a chunk
		// key there would never be reclaimed.
		if err := s.deleteRange(c, lo, hi, nil, true); err != nil {
			return st, err
		}
		c.scheduleCompact(w, lo, hi)
		c.finishWindow(w, gen)
		return st, nil
	}
	limit := s.sealLimit()
	plan, err := s.planSeal(c, w, gen, limit)
	if err != nil {
		return st, err
	}
	c.beginSeal(w)
	type job struct {
		r     verRange
		limit bool
	}
	queue := make([]job, 0, len(plan.ranges))
	for _, r := range plan.ranges {
		queue = append(queue, job{r: r, limit: true})
	}
	reads := 0
	for len(queue) > 0 {
		if s.stopping() {
			return st, errAbandoned
		}
		j := queue[0]
		queue = queue[1:]
		reads++
		rs, ob, err := s.sealRange(c, w, gen, j.r, limit, j.limit, plan, ps)
		if errors.Is(err, errOverBudget) {
			fill := planFill(limit)
			n := int(min((ob.projected+fill-1)/fill, int64(len(ob.known))))
			split := splitRange(j.r, ob.known, max(n, 2))
			jobs := make([]job, 0, len(split)+len(queue))
			for _, r := range split {
				jobs = append(jobs, job{r: r, limit: true})
			}
			if split == nil {
				jobs = append(jobs, job{r: j.r})
			}
			queue = append(jobs, queue...)
			continue
		}
		rs.Windows = 0
		st.add(rs)
		if err != nil {
			return st, err
		}
	}
	if reads > 1 {
		s.stats.sealSubpasses.Add(int64(reads))
	}
	hook("seal:delete", c)
	if err := s.deleteRange(c, lo, hi, nil, true); err != nil {
		return st, err
	}
	c.scheduleCompact(w, lo, hi)
	c.finishWindow(w, gen)
	return st, nil
}

// sealRange is one read of window w's head that seals the entities of r.
// With check, it stops with errOverBudget, before writing anything, once
// it holds more than limit bytes while r may still be split, and returns
// what it learned about r.
func (s *Store) sealRange(c *Collection, w int64, gen uint32, r verRange, limit int64, check bool, plan *sealPlan, ps *passStats) (st SealStats, ob *overflow, err error) {
	sp := &sealPass{s: s, c: c, w: w, gen: gen, plan: plan, ents: make(map[uint64]*sealEnt)}
	defer func() { ps.peak = max(ps.peak, sp.peak) }()
	i, _ := slices.BinarySearch(plan.vers, r.lo)
	inRange := 0
	for ; i < len(plan.vers) && plan.vers[i] <= r.hi; i++ {
		inRange++
	}
	hs := s.openHeadStream(c, w, gen)
	defer hs.close()
	n := 0
	for ; hs.valid(); hs.advance() {
		if n++; n%stopEvery == 0 && s.stopping() {
			return st, nil, errAbandoned
		}
		_, _, g, ts, ver, seq, row, _ := layout.SplitTSHeadKey(hs.key())
		if !r.has(ver) {
			continue
		}
		val := hs.value()
		if len(val) == 0 {
			continue
		}
		se := sp.ents[ver]
		if se == nil {
			if se, err = sp.resolve(ver); err != nil {
				return st, nil, err
			}
		}
		if se.skip {
			continue
		}
		if err := sp.add(se, g, ts, rowOrd{seq: seq, row: row}, val); err != nil {
			return st, nil, err
		}
		if check && sp.held > limit && (len(sp.ents) > 1 || inRange > 1) {
			ob := &overflow{}
			for v := range sp.ents {
				ob.known = append(ob.known, v)
			}
			for j, _ := slices.BinarySearch(plan.vers, r.lo); j < len(plan.vers) && plan.vers[j] <= r.hi; j++ {
				ob.known = append(ob.known, plan.vers[j])
			}
			read := min(max(ts-w+1, 1), c.spanMS)
			ob.projected = int64(float64(sp.held) * float64(c.spanMS) / float64(read))
			return st, ob, errOverBudget
		}
	}
	if hs.err != nil {
		return st, nil, hs.err
	}
	hook("seal:read", c)
	st, err = sp.commit()
	return st, nil, err
}

// sealPass is one seal range in progress.
type sealPass struct {
	s    *Store
	c    *Collection
	w    int64
	gen  uint32
	plan *sealPlan
	ents map[uint64]*sealEnt
	held int64 // bytes the range holds, estimated
	peak int64
}

func (sp *sealPass) grow(n int64) {
	sp.held += n
	sp.peak = max(sp.peak, sp.held)
}

// sealEnt is what a seal range holds of one entity.
type sealEnt struct {
	sp   *sealPass
	ver  uint64
	e    *Entity
	skip bool // a dead TS.* key or no entity record: the head delete takes its rows

	// The buffered path, for an entity with parts in the window.
	buffered bool
	maxAbs   int64
	rows     []srow
	arena    []byte

	// The streaming path.
	m     entMerge
	b     *tscodec.Builder
	est   int   // the builder's EstimatedBytes when last measured
	bytes int64 // what the builder counts in sp.held
	cols  int   // the most fields one of its samples had
	parts []builtPart
	n     int64
}

// resolve finds what entity ver is the first time a range meets one of
// its rows: whether its rows are sealed at all, and whether it already
// has parts in the window. Its sealed statistics answer the second
// question without a read unless they overlap the window, which also
// holds after a restart, when the window table cannot know.
func (sp *sealPass) resolve(ver uint64) (*sealEnt, error) {
	s, c := sp.s, sp.c
	se := &sealEnt{sp: sp, ver: ver, maxAbs: -1}
	sp.ents[ver] = se
	sp.grow(sealEntBytes)
	if c.redis {
		live, ok := sp.plan.live[ver]
		if !ok {
			l, err := s.liveVersions(c, []uint64{ver})
			if err != nil {
				return nil, err
			}
			live = len(l) == 1
		}
		if !live {
			se.skip = true
			return se, nil
		}
	}
	e, err := c.entityAt(s.st, ver)
	if err != nil {
		return nil, err
	}
	if e == nil {
		se.skip = true
		return se, nil
	}
	se.e = e
	e.mu.Lock()
	sealed := e.sealed
	e.mu.Unlock()
	if sealed.rows > 0 && sealed.first < sp.w+c.spanMS && sealed.last >= sp.w {
		hdrs, err := c.partHeaders(s.st, store.IterOpts{}, ver, sp.w, nil)
		if err != nil {
			return nil, err
		}
		if len(hdrs) > 0 {
			se.buffered, se.maxAbs = true, maxAbsorbed(hdrs)
		}
	}
	return se, nil
}

// add takes one head row of se.
func (sp *sealPass) add(se *sealEnt, gen uint32, ts int64, ord rowOrd, val []byte) error {
	if se.buffered {
		if int64(gen) <= se.maxAbs {
			return nil // already in the parts
		}
		se.rows = append(se.rows, srow{ts: ts, seq: ord.seq, row: ord.row, gen: gen, off: uint32(len(se.arena)), n: uint32(len(val)), kind: tscodec.RowKind(val[0])})
		se.arena = append(se.arena, val...)
		sp.grow(int64(bufRowBytes + len(val)))
		return nil
	}
	m := &se.m
	before := m.bytes
	err := sp.merge(se, gen, ts, ord, val)
	sp.grow(int64(m.bytes - before))
	return err
}

// merge passes one head row of a streaming entity through its entMerge.
func (sp *sealPass) merge(se *sealEnt, gen uint32, ts int64, ord rowOrd, val []byte) error {
	m := &se.m
	if err := m.at(ts, se); err != nil {
		return err
	}
	switch tscodec.RowKind(val[0]) {
	case tscodec.RowSample:
		if m.hidden(ord) {
			return nil
		}
		vals, fast, err := m.parse(val, sp.c.redis)
		if err != nil {
			return err
		}
		m.keep(vals, fast, sp.c.redis, gen)
	case tscodec.RowDelete:
		to, err := markerTo(val)
		if err != nil {
			return err
		}
		m.mark(to, ord)
	default:
		return corrupt("head row of kind %d", val[0])
	}
	return nil
}

// markerTo returns the end of a delete marker's range.
func markerTo(val []byte) (int64, error) {
	if len(val) != 9 {
		return 0, corrupt("delete marker of %d bytes", len(val))
	}
	return int64(binary.BigEndian.Uint64(val[1:])), nil
}

// emit adds one merged sample to se's current part and cuts the part
// when Builder.Full would say it is full (design 3.4).
func (se *sealEnt) emit(ts int64, _ uint32, vals []tscodec.FieldValue) error {
	sp := se.sp
	if se.b == nil {
		se.b = tscodec.NewBuilder()
		se.bytes = builderBytes + int64(se.cols)*builderColBytes
		sp.grow(se.bytes)
	}
	if len(vals) > se.cols {
		d := int64(len(vals)-se.cols) * builderColBytes
		se.cols = len(vals)
		se.bytes += d
		sp.grow(d)
	}
	se.b.Add(ts, vals)
	se.n++
	est := se.b.EstimatedBytes()
	sp.grow(int64(est - se.est))
	se.bytes += int64(est - se.est)
	se.est = est
	if se.b.Rows() >= tscodec.MaxPartRows || est >= sp.s.partCap {
		return se.cut()
	}
	return nil
}

// cut finishes se's current part at absorbed gen sp.gen. The builder
// goes with it: Reset would keep its buffers, as large as the part, for
// the whole read, and in a time-ordered read every entity cuts its parts
// at about the same moment.
func (se *sealEnt) cut() error {
	if se.b == nil || se.b.Rows() == 0 {
		return nil
	}
	h, body, err := se.b.Finish(se.sp.gen)
	if err != nil {
		return err
	}
	head := h.Append(nil)
	se.parts = append(se.parts, builtPart{hdr: h, head: head, body: body})
	se.sp.grow(int64(cap(head)+cap(body)+partBytes+partColBytes*len(h.Cols)) - se.bytes)
	se.b, se.est, se.bytes = nil, 0, 0
	return nil
}

// commit writes the parts of every entity the range read, in version
// order and in today's batches (design 4.6 step 4), checking s.stop
// between entities.
func (sp *sealPass) commit() (SealStats, error) {
	s, c := sp.s, sp.c
	var st SealStats
	vers := make([]uint64, 0, len(sp.ents))
	for v, se := range sp.ents {
		if !se.skip {
			vers = append(vers, v)
		}
	}
	slices.Sort(vers)
	b := &sealBatch{s: s, c: c, txn: s.st.Begin()}
	defer func() { b.txn.Discard() }()
	for _, ver := range vers {
		if s.stopping() {
			return st, errAbandoned
		}
		se := sp.ents[ver]
		delete(sp.ents, ver)
		var old []mpart
		var built []builtPart
		var n int64
		if se.buffered {
			if len(se.rows) == 0 {
				continue // every row is in the parts already: a repeated pass
			}
			parts, err := c.readParts(s.st, store.IterOpts{}, ver, sp.w, nil, nil)
			if err != nil {
				return st, err
			}
			if built, n, err = s.buildWindow(c, se.rows, se.arena, parts, sp.gen); err != nil {
				return st, err
			}
			if built == nil && n == 0 {
				continue
			}
			old = parts
		} else {
			if err := se.m.flush(se); err != nil {
				return st, err
			}
			if err := se.cut(); err != nil {
				return st, err
			}
			built, n = se.parts, se.n
			if len(built) == 0 {
				continue // only markers, or every sample hidden by one
			}
		}
		if err := b.add(se.e, sp.w, old, built); err != nil {
			return st, err
		}
		st.Entities++
		st.Chunks++
		st.Parts += len(built)
		st.Rows += n
		if b.full() {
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
