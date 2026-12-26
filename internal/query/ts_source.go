package query

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/nil68657/nildb/internal/doc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The time-series scan (design sections 5.1, 5.4 and 5.5). One run reads
// through one tsstore.View on the plan's reader, or on a command snapshot
// of its own when the plan reads live state, so headers, bodies and head
// rows come from one consistent state. It reads the unsealed head rows of
// the selected entities once, with View.Head, and keeps them per entity
// and window in tscodec.Appender segments. It then walks View.Headers
// partition by partition, entity by entity, window by window. A window
// without unsealed rows yields its stored parts as they are: answered
// from the header, skipped by the header's statistics, or decoded. A
// window with unsealed rows is merged with them under tsstore's rules
// (seal_merge.go): rows a part absorbed are dropped, delete markers hide
// what they cover, and for TS.* keys the last row of a timestamp wins.

// tsEnt is one entity a plan reads, with what every row of it shares.
type tsEnt struct {
	e    *tsstore.Entity
	ver  uint64
	meta bson.RawValue // the meta value its rows carry; zero when none
	lo   int64         // the lowest time read of it: max(from, Clamp)
}

// entSet is a set of entities by version; it implements tsstore.EntitySet.
type entSet map[uint64]*tsEnt

func (s entSet) Has(v uint64) bool { _, ok := s[v]; return ok }

// headWin is one entity's unsealed rows in one window: samples encoded in
// segments of at most tscodec.MaxPartRows rows, in (time, cmdseq, row)
// order, with one sequence per sample, and the window's delete markers.
type headWin struct {
	segs   []*tscodec.Appender
	seqs   []headSeq
	marks  []headMark
	dup    bool // two samples share a timestamp
	lastTS int64
}

type headMark struct {
	seq      headSeq
	from, to int64
}

// readParams are what a run's read takes from its Exec when it starts. A
// row scan reads on its own goroutine, so it must not read the Exec's
// reader or deadline, which the run's driver changes between batches.
type readParams struct {
	r        store.Reader
	mode     Mode
	bucket   *Bucket
	deadline time.Time
	stop     <-chan struct{} // closed when the run suspends or closes; nil: never
}

func (x *Exec) readParams() readParams {
	return readParams{r: x.r, mode: x.mode, bucket: x.bucket, deadline: x.deadline}
}

// errStopped ends a row scan whose run suspended or closed.
var errStopped = errors.New("query: time-series scan stopped")

// tsRead is one run's read of a time-series collection. Workers share it
// and only read it once openRead returns. Of the Exec it uses only what is
// safe from any goroutine: the block counters, the Accountant and the
// atomic row charge.
type tsRead struct {
	x     *Exec
	rp    readParams
	p     *tsPlan
	c     *tsstore.Collection
	v     *tsstore.View
	snap  *store.Snapshot // the run's own snapshot, when the plan reads live state
	r     store.Reader
	split *tsSplit
	redis bool

	from, to int64
	fields   []uint32 // the fields blocks decode; nil: every field
	headers  bool     // header answers allowed
	strStats bool     // string summaries in headers used (rewriteTSStrStats)

	accs     []accSpec // a block $group's accumulators, resolved
	cmpCols  []int     // each comparison's column in decoded blocks, -1 for none
	cmpFids  []uint32
	cmpKnown []bool

	all   int // entities before the meta filter
	ents  []*tsEnt
	set   entSet
	heads map[uint64]map[int64]*headWin
}

// openRead starts a run's read. names are the measurement fields blocks
// decode (nil: every field); accs are a block $group's accumulators;
// resume is the earliest time the run still needs (tsMinTime: all).
func (p *tsPlan) openRead(x *Exec, rp readParams, names []string, accs []accSpec, resume int64) (*tsRead, error) {
	rd := &tsRead{x: x, rp: rp, p: p, c: p.c, split: p.split, redis: p.redis,
		from: max(p.split.from, resume), to: p.split.to, headers: p.o.allows(rewriteTSHeaders),
		strStats: p.o.allows(rewriteTSStrStats)}
	r := rp.r
	if r == nil || r == store.Reader(p.e.st) {
		snap := p.e.st.Snapshot()
		if snap == nil {
			return nil, store.ErrClosed
		}
		rd.snap, r = snap, p.e.st.At(snap)
	}
	rd.r = r
	ro := tsstore.ReadOpts{Analytic: rp.mode == Analytic, AsOf: p.o.Now}
	if rp.bucket != nil || x.stats != nil {
		ro.Bucket = &byteTaker{b: rp.bucket, s: x.stats}
	}
	if !rp.deadline.IsZero() {
		ro.Deadline = max(time.Until(rp.deadline), time.Microsecond)
	}
	v, err := p.c.NewView(r, ro)
	if err != nil {
		rd.close()
		return nil, err
	}
	rd.v = v
	if err := rd.resolve(names, accs); err != nil {
		rd.close()
		return nil, err
	}
	if err := rd.loadEntities(); err != nil {
		rd.close()
		return nil, rd.readErr(err)
	}
	if rd.from <= rd.to && len(rd.ents) > 0 {
		if err := rd.loadHead(); err != nil {
			rd.close()
			return nil, rd.readErr(err)
		}
	}
	return rd, nil
}

// byteTaker charges the bytes a view reads to the run's bucket and counts
// them in its Stats.
type byteTaker struct {
	b *Bucket
	s *Stats
}

func (t *byteTaker) Take(n int) {
	if t.s != nil {
		t.s.Bytes.Add(int64(n))
	}
	t.b.Take(n)
}

// checkDeadline fails a scan whose batch deadline passed or whose run
// stopped.
func (rd *tsRead) checkDeadline() error {
	if rd.rp.stop != nil {
		select {
		case <-rd.rp.stop:
			return errStopped
		default:
		}
	}
	if !rd.rp.deadline.IsZero() && time.Now().After(rd.rp.deadline) {
		return ErrTimeout
	}
	return nil
}

// readErr is Exec.readErr with the read's own deadline.
func (rd *tsRead) readErr(err error) error {
	switch {
	case err == nil || errors.Is(err, errStopped):
		return err
	case errors.Is(err, store.ErrLeaseExpired):
		return ErrLeaseExpired
	case !rd.rp.deadline.IsZero() && (time.Now().After(rd.rp.deadline) || strings.Contains(err.Error(), "timed out")):
		return ErrTimeout
	}
	return err
}

// close releases the view and the run's own snapshot.
func (rd *tsRead) close() {
	if rd.v != nil {
		rd.v.Close()
		rd.v = nil
	}
	if rd.snap != nil {
		rd.p.e.st.Release(rd.snap)
		rd.snap = nil
	}
}

// resolve maps field names to ids and decoded column positions.
func (rd *tsRead) resolve(names []string, accs []accSpec) error {
	dict := rd.c.Fields()
	if names != nil {
		for _, c := range rd.split.cmps {
			if !slices.Contains(names, c.field) {
				names = append(names, c.field)
			}
		}
		rd.fields = []uint32{}
		for _, n := range names {
			if id, ok := dict.ID(n); ok && !slices.Contains(rd.fields, id) {
				rd.fields = append(rd.fields, id)
			}
		}
	}
	colOf := func(name string) (uint32, bool, int) {
		id, ok := dict.ID(name)
		if !ok {
			return 0, false, -1
		}
		if rd.fields == nil {
			return id, true, -1
		}
		return id, true, slices.Index(rd.fields, id)
	}
	rd.accs = slices.Clone(accs)
	for i := range rd.accs {
		if a := &rd.accs[i]; a.src == srcField {
			a.fid, a.known, a.col = colOf(a.field)
		}
	}
	for _, c := range rd.split.cmps {
		id, ok, col := colOf(c.field)
		rd.cmpFids, rd.cmpKnown, rd.cmpCols = append(rd.cmpFids, id), append(rd.cmpKnown, ok), append(rd.cmpCols, col)
	}
	return nil
}

// loadEntities lists the entities the view sees and keeps those the meta
// filter accepts, with the lowest time read of each.
func (rd *tsRead) loadEntities() error {
	ents, all, err := selectEntities(rd.v, rd.r, rd.redis, true, rd.p.tso.MetaField, rd.split.meta)
	if err != nil {
		return err
	}
	rd.all, rd.ents = all, ents
	rd.set = make(entSet, len(ents))
	for _, te := range ents {
		te.lo = max(rd.from, rd.v.Clamp(te.e))
		rd.set[te.ver] = te
	}
	return nil
}

// selectEntities returns the entities v sees that meta (nil: every one)
// accepts, in version order, with the meta values their rows carry, and
// how many v sees. A TS.* key's meta value needs its current name, which
// it reads from the version map through r; with needMeta false and no
// meta filter it builds no meta value.
func selectEntities(v *tsstore.View, r store.Reader, redis, needMeta bool, metaField string, meta *doc.Matcher) ([]*tsEnt, int, error) {
	all, err := v.Entities()
	if err != nil {
		return nil, 0, err
	}
	if !needMeta && meta == nil {
		out := make([]*tsEnt, len(all))
		for i, e := range all {
			out[i] = &tsEnt{e: e, ver: e.Version, meta: e.Meta}
		}
		return out, len(all), nil
	}
	var names [][]byte
	if redis {
		keys := make([][]byte, len(all))
		for i, e := range all {
			keys[i] = layout.VersionKey(nil, e.Version)
		}
		vals, err := r.MultiGet(store.CFMeta, keys)
		if err != nil {
			return nil, 0, err
		}
		names = make([][]byte, len(all))
		for i, val := range vals {
			if ve, err := layout.DecodeVersionEntry(val); val != nil && err == nil {
				names[i] = slices.Clone(ve.Key)
			}
		}
	}
	var out []*tsEnt
	for i, e := range all {
		te := &tsEnt{e: e, ver: e.Version, meta: e.Meta}
		if redis {
			if names[i] == nil {
				continue
			}
			te.meta = redisMeta(names[i], e.Attributes())
		}
		if meta != nil {
			ok, err := meta.Match(metaDoc(metaField, te.meta))
			if err != nil {
				return nil, 0, err
			}
			if !ok {
				continue
			}
		}
		out = append(out, te)
	}
	return out, len(all), nil
}

// metaDoc is {<metaField>: meta}, or {} when the rows carry no meta value.
func metaDoc(field string, meta bson.RawValue) bson.Raw {
	var w builder
	w.begin()
	if field != "" && meta.Type != 0 {
		w.elem(field, meta)
	}
	return w.end()
}

// redisMeta is a TS.* sample's meta value (design 3.7): {__key: <key>,
// <label name>: <label value>, ...}, names and values as strings when they
// are valid UTF-8 and as BinData subtype 0 otherwise.
func redisMeta(key []byte, a *tsstore.Attrs) bson.RawValue {
	var w builder
	w.begin()
	w.elem("__key", bytesValue(key))
	if a != nil {
		for _, l := range a.Labels {
			// A BSON name cannot hold a NUL byte (tscmd refuses such
			// labels, lead decision 2), and __key is the key's own.
			if bytes.IndexByte(l.Name, 0) < 0 && string(l.Name) != "__key" {
				w.elem(string(l.Name), bytesValue(l.Value))
			}
		}
	}
	return docV(w.end())
}

func bytesValue(b []byte) bson.RawValue {
	if utf8.Valid(b) {
		return strV(string(b))
	}
	v := make([]byte, 0, len(b)+5)
	v = append(v, byte(len(b)), byte(len(b)>>8), byte(len(b)>>16), byte(len(b)>>24), 0)
	return bson.RawValue{Type: bson.TypeBinary, Value: append(v, b...)}
}

// loadHead reads the selected entities' unsealed rows in the range.
func (rd *tsRead) loadHead() error {
	rd.heads = make(map[uint64]map[int64]*headWin)
	var keep map[uint32]bool
	if rd.fields != nil {
		keep = make(map[uint32]bool, len(rd.fields))
		for _, f := range rd.fields {
			keep[f] = true
		}
	}
	var vals []tscodec.FieldValue
	var n int64
	err := rd.v.Head(rd.set, rd.from, rd.to, func(h *tsstore.HeadRow) error {
		n++
		wins := rd.heads[h.Entity]
		if wins == nil {
			wins = make(map[int64]*headWin)
			rd.heads[h.Entity] = wins
		}
		w := rd.c.Window(h.TS)
		hw := wins[w]
		if hw == nil {
			hw = &headWin{}
			wins[w] = hw
		}
		seq := headSeq{cmdSeq: h.CmdSeq, row: h.Row, gen: h.Gen}
		if h.Kind == tscodec.RowDelete {
			hw.marks = append(hw.marks, headMark{seq: seq, from: h.TS, to: h.DeleteTo})
			return nil
		}
		vs := h.Vals
		if keep != nil {
			vals = vals[:0]
			for _, fv := range h.Vals {
				if keep[fv.Field] {
					vals = append(vals, fv)
				}
			}
			vs = vals
		}
		if k := len(hw.segs); k == 0 || hw.segs[k-1].Rows() >= tscodec.MaxPartRows {
			hw.segs = append(hw.segs, tscodec.NewAppender())
		}
		hw.segs[len(hw.segs)-1].Add(h.TS, vs)
		if len(hw.seqs) > 0 && h.TS == hw.lastTS {
			hw.dup = true
		}
		hw.lastTS = h.TS
		hw.seqs = append(hw.seqs, seq)
		return nil
	})
	rd.x.countBlocks(0, 0, 0, n)
	return err
}

// prune reports a part whose statistics rule out every row.
func (rd *tsRead) prune(h *tscodec.Header) bool {
	return len(rd.split.cmps) > 0 && pruneHeader(rd.split.cmps, rd.cmpFids, rd.cmpKnown, h, rd.strStats)
}

// unfiltered reports a part every row of which passes the measurement
// filter: the plan has none, or the block comparisons express all of it
// and the part's statistics show that each holds for every row
// (ts-performance-phase2.md 3.5). Header answers apply to such a part,
// and the block $group does not filter its rows.
func (rd *tsRead) unfiltered(h *tscodec.Header) bool {
	if rd.split.resid == nil {
		return true
	}
	return rd.split.blockOK && allPass(rd.split.cmps, rd.cmpFids, rd.cmpKnown, h, rd.strStats)
}

// tsUnit is what a scan hands its sink: one stored part answered from its
// header (blk nil), or a block of rows of one (partition, entity, window).
type tsUnit struct {
	ent  *tsEnt
	k    ukey
	num  uint16          // the stored part's number; 0 for merged rows
	hdr  *tscodec.Header // the stored part's header, or the block's own
	blk  *tscodec.Block
	base int64     // window index of blk's row 0 (scan positions)
	seqs []headSeq // per row of blk: its (cmdseq, row); nil for a stored part
	// unfiltered reports a stored part whose every row passes the block
	// comparisons (tsRead.unfiltered), so a sink need not run them.
	unfiltered bool
}

// rowSeq returns row r's cmdseq and row number for Row.ID.
func (u *tsUnit) rowSeq(r int) (uint64, uint32) {
	if u.seqs != nil {
		return u.seqs[r].cmdSeq, u.seqs[r].row
	}
	return 0, uint32(u.base + int64(r))
}

// unitSink consumes a scan's units.
type unitSink interface {
	skip(k ukey) bool                             // the run has already delivered k
	prune(h *tscodec.Header) bool                 // no row of the part can pass
	fromHeader(te *tsEnt, h *tscodec.Header) bool // take the part from its header
	header(u *tsUnit) error
	block(u *tsUnit) error
}

// tsScanner is one worker's scan state.
type tsScanner struct {
	rd   *tsRead
	blk  tscodec.Block
	mblk tscodec.Block
	b    *tscodec.Builder
	vals []tscodec.FieldValue
}

func newScanner(rd *tsRead) *tsScanner { return &tsScanner{rd: rd, b: tscodec.NewBuilder()} }

// bufPart is a stored part of a window that has unsealed rows, kept until
// the window is merged.
type bufPart struct {
	num uint16
	h   tscodec.Header
}

// run scans ents, a run of rd.ents in version order, and hands sink their
// units in (partition, entity, window) order.
func (s *tsScanner) run(ents []*tsEnt, sink unitSink) error {
	rd := s.rd
	if rd.from > rd.to || len(ents) == 0 {
		return nil
	}
	set := rd.set
	if len(ents) != len(rd.ents) {
		set = make(entSet, len(ents))
		for _, te := range ents {
			set[te.ver] = te
		}
	}
	var heads []ukey
	for _, te := range ents {
		for w := range rd.heads[te.ver] {
			heads = append(heads, ukey{part: rd.c.Partition(w), ent: te.ver, win: w})
		}
	}
	slices.SortFunc(heads, ukey.cmp)
	hi := 0
	headOnly := func(below ukey, all bool) error {
		for hi < len(heads) && (all || heads[hi].cmp(below) < 0) {
			k := heads[hi]
			hi++
			if sink.skip(k) {
				continue
			}
			if err := s.merged(set[k.ent], k, nil, rd.heads[k.ent][k.win], sink); err != nil {
				return err
			}
		}
		return nil
	}
	var cur ukey
	var curSet bool
	var curHead *headWin
	var parts []bufPart
	flush := func() error {
		if !curSet || curHead == nil {
			return nil
		}
		err := s.merged(set[cur.ent], cur, parts, curHead, sink)
		parts = parts[:0]
		curHead = nil
		return err
	}
	err := rd.v.Headers(set, rd.from, rd.to, func(ref *tsstore.ChunkRef) error {
		k := ukey{part: ref.Partition, ent: ref.Entity, win: ref.Window}
		if !curSet || k != cur {
			if err := flush(); err != nil {
				return err
			}
			if err := headOnly(k, false); err != nil {
				return err
			}
			if hi < len(heads) && heads[hi] == k {
				hi++
			}
			cur, curSet = k, true
			curHead = rd.heads[k.ent][k.win]
			if err := rd.checkDeadline(); err != nil {
				return err
			}
		}
		if sink.skip(k) {
			curHead = nil
			return nil
		}
		if curHead != nil {
			h := *ref.Header
			h.Cols = slices.Clone(h.Cols)
			parts = append(parts, bufPart{num: ref.Part, h: h})
			return nil
		}
		return s.plain(set[k.ent], k, ref, sink)
	})
	if err == nil {
		err = flush()
	}
	if err == nil {
		err = headOnly(ukey{}, true)
	}
	return rd.readErr(err)
}

// plain hands sink one stored part of a window without unsealed rows.
func (s *tsScanner) plain(te *tsEnt, k ukey, ref *tsstore.ChunkRef, sink unitSink) error {
	rd := s.rd
	h := ref.Header
	if h.MaxTime < te.lo || h.MinTime > rd.to || sink.prune(h) {
		return nil
	}
	u := tsUnit{ent: te, k: k, num: ref.Part, hdr: h}
	if h.MinTime >= te.lo && h.MaxTime <= rd.to && sink.fromHeader(te, h) {
		rd.x.countBlocks(0, 0, 1, 0)
		return sink.header(&u)
	}
	body, err := rd.v.Body(ref)
	if err != nil {
		return err
	}
	if err := tscodec.Decode(h, body, rd.fields, &s.blk); err != nil {
		return err
	}
	rd.x.countBlocks(0, 1, 0, 0)
	off := trimRows(&s.blk, te.lo, rd.to)
	if s.blk.N == 0 {
		return nil
	}
	u.blk, u.base = &s.blk, int64(ref.Part)*partStride+int64(off)
	u.unfiltered = len(rd.split.cmps) > 0 && rd.unfiltered(h)
	return sink.block(&u)
}

// mref is one row of a window being merged.
type mref struct {
	ts  int64
	b   *tscodec.Block
	r   int
	seq headSeq
}

// merged hands sink the rows of window k of te: its stored parts merged
// with its unsealed rows hw.
func (s *tsScanner) merged(te *tsEnt, k ukey, parts []bufPart, hw *headWin, sink unitSink) error {
	rd := s.rd
	maxAbs := int64(-1)
	for i := range parts {
		maxAbs = max(maxAbs, int64(parts[i].h.AbsorbedGen))
	}
	var marks []headMark
	for _, m := range hw.marks {
		if int64(m.seq.gen) > maxAbs {
			marks = append(marks, m)
		}
	}
	if len(parts) == 0 && len(marks) == 0 && !(rd.redis && hw.dup) {
		return s.headBlocks(te, k, hw, sink)
	}
	var crows []mref
	for i := range parts {
		p := &parts[i]
		body, err := rd.v.Body(&tsstore.ChunkRef{Entity: k.ent, Partition: k.part, Window: k.win, Part: p.num})
		if err != nil {
			return err
		}
		b := new(tscodec.Block)
		if err := tscodec.Decode(&p.h, body, rd.fields, b); err != nil {
			return err
		}
		rd.x.countBlocks(0, 1, 0, 0)
		for r := range b.N {
			ts := b.Time[r]
			if slices.ContainsFunc(marks, func(m headMark) bool { return m.seq.gen > p.h.AbsorbedGen && ts >= m.from && ts <= m.to }) {
				continue
			}
			crows = append(crows, mref{ts: ts, b: b, r: r, seq: headSeq{row: uint32(p.num)*partStride + uint32(r)}})
		}
	}
	var hrows []mref
	i := 0
	for _, seg := range hw.segs {
		b := new(tscodec.Block)
		if err := seg.Decode(rd.fields, b); err != nil {
			return err
		}
		for r := range b.N {
			seq := hw.seqs[i+r]
			ts := b.Time[r]
			if int64(seq.gen) <= maxAbs {
				continue
			}
			if slices.ContainsFunc(marks, func(m headMark) bool { return seq.before(m.seq) && ts >= m.from && ts <= m.to }) {
				continue
			}
			hrows = append(hrows, mref{ts: ts, b: b, r: r, seq: seq})
		}
		i += b.N
	}
	all := make([]mref, 0, len(crows)+len(hrows))
	for a, h := 0, 0; a < len(crows) || h < len(hrows); {
		if h >= len(hrows) || (a < len(crows) && crows[a].ts <= hrows[h].ts) {
			all = append(all, crows[a])
			a++
		} else {
			all = append(all, hrows[h])
			h++
		}
	}
	if rd.redis {
		out := all[:0]
		for j, m := range all {
			if j+1 < len(all) && all[j+1].ts == m.ts {
				continue
			}
			out = append(out, m)
		}
		all = out
	}
	lo, hi := 0, len(all)
	for lo < hi && all[lo].ts < te.lo {
		lo++
	}
	for hi > lo && all[hi-1].ts > rd.to {
		hi--
	}
	for start := lo; start < hi; start += tscodec.MaxPartRows {
		end := min(start+tscodec.MaxPartRows, hi)
		s.b.Reset()
		seqs := make([]headSeq, 0, end-start)
		for _, m := range all[start:end] {
			s.vals = rowVals(m.b, m.r, s.vals[:0])
			s.b.Add(m.ts, s.vals)
			seqs = append(seqs, m.seq)
		}
		h, body, err := s.b.Finish(0)
		if err != nil {
			return err
		}
		if err := tscodec.Decode(&h, body, rd.fields, &s.mblk); err != nil {
			return err
		}
		u := tsUnit{ent: te, k: k, hdr: &h, blk: &s.mblk, base: int64(start), seqs: seqs}
		if err := sink.block(&u); err != nil {
			return err
		}
	}
	return nil
}

// headBlocks hands sink the unsealed rows of a window that has no stored
// part, no marker and, for a TS.* key, no timestamp twice: its segments
// as they decode.
func (s *tsScanner) headBlocks(te *tsEnt, k ukey, hw *headWin, sink unitSink) error {
	rd := s.rd
	i := 0
	for _, seg := range hw.segs {
		if err := seg.Decode(rd.fields, &s.mblk); err != nil {
			return err
		}
		n := s.mblk.N
		seqs := hw.seqs[i : i+n]
		off := trimRows(&s.mblk, te.lo, rd.to)
		if m := s.mblk.N; m > 0 {
			h := tscodec.Header{Rows: uint32(m), MinTime: s.mblk.Time[0], MaxTime: s.mblk.Time[m-1]}
			u := tsUnit{ent: te, k: k, hdr: &h, blk: &s.mblk, base: int64(i + off), seqs: seqs[off : off+m]}
			if err := sink.block(&u); err != nil {
				return err
			}
		}
		i += n
	}
	return nil
}
