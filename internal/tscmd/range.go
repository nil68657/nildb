package tscmd

import (
	"errors"
	"math"
	"slices"
	"sort"
	"sync/atomic"

	"github.com/nil68657/nildb/internal/command"
	"github.com/nil68657/nildb/internal/resp"
	"github.com/nil68657/nildb/internal/tsagg"
	"github.com/nil68657/nildb/internal/tscodec"
	"github.com/nil68657/nildb/internal/tsstore"
)

// TS.RANGE and TS.REVRANGE key from to [LATEST] [FILTER_BY_TS ts ...]
// [FILTER_BY_VALUE min max] [COUNT n] [[ALIGN a] AGGREGATION agg[,agg...]
// bucket [BUCKETTIMESTAMP -|+|~] [EMPTY]] (design 5.7).
//
// The read starts at the retention clamp (View.Series applies it, P9).
// FILTER_BY_TS keeps every listed timestamp, where RedisTimeSeries' source
// honours the first 128 (provisional row P7). Buckets start at multiples
// of the bucket width plus ALIGN, counted from the epoch, so 7-day
// buckets start on Thursdays. A bucket that starts before 0 reports 0, as
// the go-redis ALIGN specs expect (TS.* timestamps are never negative).
// EMPTY fills the buckets between the first and the last bucket that hold
// a sample, so a range without samples replies [].
//
// A reply reads its series through a tsstore.Cursor: TS.RANGE through a
// cursor over its one key, TS.MRANGE through one cursor over every
// matching key (design 4.6 step 6).

func (h *handlers) rangeCmd(reverse bool) command.Handler {
	return func(c *command.Ctx, args [][]byte) resp.Reply {
		q, err := parseRange(args, 2, reverse, nil)
		if err != nil {
			return toReply(err)
		}
		coll, err := h.readColl(c.DB)
		if err != nil {
			return toReply(err)
		}
		e, err := h.lookup(c, coll, args[1])
		if err != nil {
			return toReply(err)
		}
		view, err := readView(c, coll, tsstore.ReadOpts{})
		if err != nil {
			return toReply(err)
		}
		defer view.Close()
		from, to := q.bounds()
		cu := view.Cursor([]*tsstore.Entity{e}, from, to)
		defer cu.Close()
		out, err := q.run(c, coll, view, cu, e)
		if err != nil {
			return toReply(err)
		}
		return reply(out)
	}
}

// keep reports whether a sample passes FILTER_BY_TS and FILTER_BY_VALUE.
func (q *rangeOpts) keep(ts int64, v float64) bool {
	if q.filterTS != nil {
		if _, ok := slices.BinarySearch(q.filterTS, ts); !ok {
			return false
		}
	}
	return !q.byValue || (v >= q.vmin && v <= q.vmax)
}

// bounds returns the range the read covers, narrowed by FILTER_BY_TS.
func (q *rangeOpts) bounds() (int64, int64) {
	from, to := q.from, q.to
	if n := len(q.filterTS); n > 0 {
		from, to = max(from, q.filterTS[0]), min(to, q.filterTS[n-1])
	}
	return from, to
}

// run returns e's samples or buckets for q, read through cu, a cursor of
// view over q.bounds() whose entities include e. LATEST reads the source
// series of e's compaction rule through view.
func (q *rangeOpts) run(c *command.Ctx, coll *tsstore.Collection, view *tsstore.View, cu *tsstore.Cursor, e *tsstore.Entity) (*rows, error) {
	var lts int64
	var lval float64
	hasLatest := false
	if q.latest {
		var err error
		if lts, lval, hasLatest, err = latestOf(c, coll, view, e); err != nil {
			return nil, err
		}
		hasLatest = hasLatest && lts >= q.from && lts <= q.to
	}
	if q.aggs == nil {
		return q.raw(cu, e, hasLatest, lts, lval)
	}
	if q.reverse && q.count > 0 {
		return q.newest(coll, cu, e, hasLatest, lts, lval)
	}
	from, to := q.bounds()
	return q.aggregate(cu, e, from, to, hasLatest, lts, lval)
}

// raw returns the samples themselves, stopping at COUNT.
func (q *rangeOpts) raw(cu *tsstore.Cursor, e *tsstore.Entity, hasLatest bool, lts int64, lval float64) (*rows, error) {
	out := &rows{width: 1}
	full := func() bool { return q.count > 0 && int64(out.len()) >= q.count }
	add := func(ts int64, v float64) {
		if q.keep(ts, v) && !full() {
			out.add(ts, v)
		}
	}
	if q.reverse && hasLatest {
		add(lts, lval)
	}
	from, to := q.bounds()
	if from <= to && !full() {
		err := cu.Series(e, from, to, q.reverse, valueFields, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
			if q.reverse {
				for i := b.N - 1; i >= 0; i-- {
					if b.Cols[0].Has(i) {
						add(b.Time[i], cellValue(&b.Cols[0], i))
					}
				}
			} else {
				for i := range b.N {
					if b.Cols[0].Has(i) {
						add(b.Time[i], cellValue(&b.Cols[0], i))
					}
				}
			}
			if full() {
				return errStop
			}
			return nil
		})
		if err != nil && !errors.Is(err, errStop) {
			return nil, err
		}
	}
	if !q.reverse && hasLatest {
		add(lts, lval)
	}
	return out, nil
}

// bucket is one aggregation bucket.
type bucket struct {
	start int64
	st    tsagg.State
}

// buckets keeps buckets ordered by start.
type buckets []bucket

// at returns the bucket starting at start, adding it.
func (bs *buckets) at(start int64) *tsagg.State {
	l := *bs
	if n := len(l); n > 0 && l[n-1].start == start {
		return &l[n-1].st
	}
	if n := len(l); n == 0 || l[n-1].start < start {
		*bs = append(l, bucket{start: start})
		return &(*bs)[n].st
	}
	i := sort.Search(len(l), func(i int) bool { return l[i].start >= start })
	if l[i].start != start {
		l = slices.Insert(l, i, bucket{start: start})
		*bs = l
	}
	return &(*bs)[i].st
}

// answerable reports whether a stored part's header can stand for its
// rows in a bucket: one double column, present in every row.
func answerable(h *tscodec.Header) bool {
	return len(h.Cols) == 1 && h.Cols[0].Field == valueFields[0] && h.Cols[0].Kind == tscodec.KindDouble &&
		h.Cols[0].Stats.Present == h.Rows && h.Rows > 0
}

// aggregate returns q's buckets over [from, to], reading forward. A
// stored part that lies inside one bucket and inside the range is
// answered from its header when no sample filter applies and tsagg
// accepts its statistics (design 5.3). LATEST's bucket is added after
// the stored rows.
func (q *rangeOpts) aggregate(cu *tsstore.Cursor, e *tsstore.Entity, from, to int64, hasLatest bool, lts int64, lval float64) (*rows, error) {
	g := tsagg.Grid{Bucket: q.bucket, Align: q.align}
	var bs buckets
	var headerOK func(*tscodec.Header) bool
	if q.filterTS == nil && !q.byValue {
		headerOK = func(h *tscodec.Header) bool {
			if !answerable(h) {
				return false
			}
			s := g.Start(h.MinTime)
			if s != g.Start(h.MaxTime) {
				return false
			}
			return bs.at(s).AddHeader(h.Cols[0].Stats, h.MinTime, h.MaxTime)
		}
	}
	if from <= to {
		err := cu.Series(e, from, to, false, valueFields, headerOK, func(_ *tscodec.Header, b *tscodec.Block) error {
			if b == nil {
				return nil // answered from the header
			}
			for i := range b.N {
				if !b.Cols[0].Has(i) {
					continue
				}
				ts, v := b.Time[i], cellValue(&b.Cols[0], i)
				if q.keep(ts, v) {
					bs.at(g.Start(ts)).Add(ts, v)
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if hasLatest && q.keep(lts, lval) {
		bs.at(g.Start(lts)).Add(lts, lval)
	}
	return q.bucketRows(bs), nil
}

// newestRowCap is how many kept rows newest holds before it gives up on
// stopping early and reads the range forward: 16 MiB of rows.
const newestRowCap = 1 << 20

// errHeld ends a reverse aggregation that holds newestRowCap rows.
var errHeld = errors.New("tscmd: reverse aggregation holds too many rows")

// newestWork is what one reverse aggregation read.
type newestWork struct {
	blocks  int  // decoded blocks taken
	headers int  // parts taken from their headers
	stopped bool // stopped before the start of the range
	forward bool // fell back to aggregate
}

// newestHook, when a test sets it, receives the work of every newest
// call. Production code never sets it.
var newestHook atomic.Pointer[func(newestWork)]

// piece is one block of rows, or one part's header, that newest keeps.
type piece struct {
	hdr *tscodec.Header // a part answered from its header; nil for rows
	ts  []int64         // kept rows, ascending
	v   []float64
}

// newest returns the COUNT newest buckets of a reverse range with
// AGGREGATION, reading as few windows as they need (design 4.6 step 5).
// It reads e backwards, newest window first. The cursor emits windows in
// that order, so once the read reaches a window older than the one it
// was in, every bucket starting in or after that window is complete; when
// COUNT of those hold a sample, the read stops. lo, the start of the
// COUNTth newest of them, bounds the reply: buckets starting at or after
// lo are complete and every bucket the reply can show starts there.
//
// The kept blocks and header answers are then added in the order a
// forward read gives them, which is the reverse of the order they came
// in, so each bucket from lo on gets the same samples and header answers
// in the same order as in aggregate, and the floating-point results are
// bit for bit the same. A header that tsagg refuses at that point would
// have been decoded in a forward read, so newest then runs aggregate from
// lo instead.
func (q *rangeOpts) newest(coll *tsstore.Collection, cu *tsstore.Cursor, e *tsstore.Entity, hasLatest bool, lts int64, lval float64) (*rows, error) {
	g := tsagg.Grid{Bucket: q.bucket, Align: q.align}
	from, to := q.bounds()
	var wk newestWork
	defer func() {
		if f := newestHook.Load(); f != nil {
			(*f)(wk)
		}
	}()

	// Bucket starts that hold a kept sample: complete counts those at or
	// after cur, the window the read is in; pending holds the others.
	seen := make(map[int64]bool)
	var pending []int64
	complete := 0
	cur, inWin, stop := int64(0), false, false
	addStart := func(s int64) {
		if seen[s] {
			return
		}
		seen[s] = true
		if inWin && s >= cur {
			complete++
		} else {
			pending = append(pending, s)
		}
	}
	// enter moves the read to window w and reports whether to stop.
	enter := func(w int64) bool {
		if inWin && w >= cur {
			return false
		}
		if inWin && int64(complete) >= q.count {
			stop = true
			return true
		}
		cur, inWin = w, true
		pending = slices.DeleteFunc(pending, func(s int64) bool {
			if s >= w {
				complete++
				return true
			}
			return false
		})
		return false
	}
	if hasLatest && q.keep(lts, lval) {
		addStart(g.Start(lts))
	}

	plain := q.filterTS == nil && !q.byValue
	var pieces []piece
	held := 0
	headerOK := func(h *tscodec.Header) bool {
		if enter(coll.Window(h.MinTime)) {
			return true // fn sees stop
		}
		if !plain || !answerable(h) {
			return false
		}
		s := g.Start(h.MinTime)
		if s != g.Start(h.MaxTime) {
			return false
		}
		hc := *h
		hc.Cols = slices.Clone(h.Cols)
		pieces = append(pieces, piece{hdr: &hc})
		addStart(s)
		wk.headers++
		return true
	}
	err := cu.Series(e, from, to, true, valueFields, headerOK, func(_ *tscodec.Header, b *tscodec.Block) error {
		if b == nil {
			if stop {
				return errStop
			}
			return nil
		}
		if enter(coll.Window(b.Time[0])) {
			return errStop
		}
		wk.blocks++
		var p piece
		for i := range b.N {
			if !b.Cols[0].Has(i) {
				continue
			}
			ts, v := b.Time[i], cellValue(&b.Cols[0], i)
			if q.keep(ts, v) {
				p.ts = append(p.ts, ts)
				p.v = append(p.v, v)
				addStart(g.Start(ts))
			}
		}
		if len(p.ts) > 0 {
			pieces = append(pieces, p)
			if held += len(p.ts); held > newestRowCap {
				return errHeld
			}
		}
		return nil
	})
	switch {
	case errors.Is(err, errHeld):
		wk.forward = true
		return q.aggregate(cu, e, from, to, hasLatest, lts, lval)
	case err != nil && !errors.Is(err, errStop):
		return nil, err
	}

	lo := int64(math.MinInt64)
	if stop {
		wk.stopped = true
		top := make([]int64, 0, complete)
		for s := range seen {
			if s >= cur {
				top = append(top, s)
			}
		}
		slices.Sort(top)
		lo = top[len(top)-int(q.count)]
	}
	var bs buckets
	for i := len(pieces) - 1; i >= 0; i-- {
		p := &pieces[i]
		if h := p.hdr; h != nil {
			s := g.Start(h.MinTime)
			if s < lo {
				continue
			}
			if !bs.at(s).AddHeader(h.Cols[0].Stats, h.MinTime, h.MaxTime) {
				wk.forward = true
				return q.aggregate(cu, e, max(from, lo), to, hasLatest && g.Start(lts) >= lo, lts, lval)
			}
			continue
		}
		for j, ts := range p.ts {
			if s := g.Start(ts); s >= lo {
				bs.at(s).Add(ts, p.v[j])
			}
		}
	}
	if hasLatest && q.keep(lts, lval) {
		if s := g.Start(lts); s >= lo {
			bs.at(s).Add(lts, lval)
		}
	}
	return q.bucketRows(bs), nil
}

// bucketRows turns buckets into reply rows: EMPTY fills, BUCKETTIMESTAMP
// stamps, the order of the command and COUNT.
func (q *rangeOpts) bucketRows(bs buckets) *rows {
	out := &rows{width: len(q.aggs)}
	vals := make([]float64, len(q.aggs))
	prevLast, havePrev := 0.0, false
	emit := func(start int64, st *tsagg.State) {
		for i, k := range q.aggs {
			if st == nil {
				vals[i] = tsagg.EmptyValue(k, prevLast, havePrev)
				continue
			}
			vals[i], _ = st.Result(k)
		}
		out.add(max(q.bucketTS.Stamp(start, q.bucket), 0), vals...)
	}
	limit := int64(math.MaxInt64)
	if q.count > 0 && !q.reverse {
		limit = q.count
	}
	for i := range bs {
		b := &bs[i]
		if q.empty && i > 0 {
			for s := bs[i-1].start + q.bucket; s < b.start && s > bs[i-1].start; s += q.bucket {
				if int64(out.len()) >= limit {
					break
				}
				emit(s, nil)
			}
		}
		if int64(out.len()) >= limit {
			break
		}
		emit(b.start, &b.st)
		if v, ok := b.st.Result(tsagg.Last); ok && !math.IsNaN(v) {
			prevLast, havePrev = v, true
		}
	}
	if q.reverse {
		out.reverse()
		if q.count > 0 && int64(out.len()) > q.count {
			out.truncate(int(q.count))
		}
	}
	return out
}

// reverse puts the rows in the opposite order.
func (r *rows) reverse() {
	slices.Reverse(r.ts)
	w := r.width
	for i, j := 0, len(r.ts)-1; i < j; i, j = i+1, j-1 {
		for k := range w {
			r.v[i*w+k], r.v[j*w+k] = r.v[j*w+k], r.v[i*w+k]
		}
	}
}

// truncate keeps the first n rows.
func (r *rows) truncate(n int) {
	r.ts = r.ts[:n]
	r.v = r.v[:n*r.width]
}
