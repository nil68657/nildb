package tsstore

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"sync"

	"github.com/nil68657/nildb/internal/keyenc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
)

// Label filters (design 9.3, 3.7). Names and values match byte-exact
// (decision A15).

// MatchOp is one label matcher's operator.
type MatchOp uint8

const (
	MatchEq      MatchOp = iota + 1 // l=v
	MatchNe                         // l!=v
	MatchIn                         // l=(a,b)
	MatchNotIn                      // l!=(a,b)
	MatchAbsent                     // l=
	MatchPresent                    // l!=
)

// Matcher is one parsed filter expression.
type Matcher struct {
	Name   []byte
	Op     MatchOp
	Values [][]byte
}

// Errors of ParseFilter; tscmd sends them after "ERR ".
var (
	ErrFilter    = errors.New("TSDB: failed parsing labels")
	ErrNoMatcher = errors.New("TSDB: please provide at least one matcher")
)

// ParseFilter parses TS.MRANGE, TS.MGET and TS.QUERYINDEX filter
// expressions: l=v, l!=v, l= (label absent), l!= (label present),
// l=(v1,v2), l!=(v1,v2). Values may be double-quoted to hold spaces or
// commas. At least one l=v or l=(...) is required.
func ParseFilter(exprs [][]byte) ([]Matcher, error) {
	out := make([]Matcher, 0, len(exprs))
	positive := false
	for _, x := range exprs {
		eq := bytes.IndexByte(x, '=')
		if eq <= 0 {
			return nil, ErrFilter
		}
		neg := x[eq-1] == '!'
		name := x[:eq]
		if neg {
			name = x[:eq-1]
		}
		if len(name) == 0 {
			return nil, ErrFilter
		}
		rest := x[eq+1:]
		m := Matcher{Name: bytes.Clone(name)}
		switch {
		case len(rest) >= 2 && rest[0] == '(' && rest[len(rest)-1] == ')':
			vals, err := splitList(rest[1 : len(rest)-1])
			if err != nil {
				return nil, err
			}
			m.Op, m.Values = MatchIn, vals
			if neg {
				m.Op = MatchNotIn
			}
		default:
			v, err := unquote(rest)
			if err != nil {
				return nil, err
			}
			switch {
			case len(v) == 0 && neg:
				m.Op = MatchPresent
			case len(v) == 0:
				m.Op = MatchAbsent
			case neg:
				m.Op, m.Values = MatchNe, [][]byte{v}
			default:
				m.Op, m.Values = MatchEq, [][]byte{v}
			}
		}
		positive = positive || m.Op == MatchEq || m.Op == MatchIn
		out = append(out, m)
	}
	if !positive {
		return nil, ErrNoMatcher
	}
	return out, nil
}

func unquote(v []byte) ([]byte, error) {
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		return bytes.Clone(v[1 : len(v)-1]), nil
	}
	if bytes.IndexByte(v, '"') >= 0 {
		return nil, ErrFilter
	}
	return bytes.Clone(v), nil
}

// splitList splits the inside of (v1,v2,...), keeping commas inside
// double quotes.
func splitList(s []byte) ([][]byte, error) {
	var out [][]byte
	start, quoted := 0, false
	for i := 0; i <= len(s); i++ {
		if i < len(s) && s[i] == '"' {
			quoted = !quoted
			continue
		}
		if i < len(s) && (s[i] != ',' || quoted) {
			continue
		}
		v, err := unquote(bytes.TrimSpace(s[start:i]))
		if err != nil {
			return nil, err
		}
		if len(v) == 0 {
			return nil, ErrFilter
		}
		out = append(out, v)
		start = i + 1
	}
	if quoted || len(out) == 0 {
		return nil, ErrFilter
	}
	return out, nil
}

// match reports whether labels satisfy m.
func (m *Matcher) match(a *Attrs) bool {
	v, ok := a.label(m.Name)
	in := func() bool {
		return ok && slices.ContainsFunc(m.Values, func(x []byte) bool { return bytes.Equal(x, v) })
	}
	switch m.Op {
	case MatchEq, MatchIn:
		return in()
	case MatchNe, MatchNotIn:
		return !in()
	case MatchAbsent:
		return !ok
	case MatchPresent:
		return ok
	}
	return false
}

func matchAll(f []Matcher, a *Attrs) bool {
	for i := range f {
		if !f[i].match(a) {
			return false
		}
	}
	return true
}

// KeyRef is one TS.* key a filter matched.
type KeyRef struct {
	Entity *Entity
	Key    []byte // current name from the version map
}

// Query returns the TS.* keys of db whose labels satisfy every matcher,
// ordered by entity version. It intersects the posting lists of the
// positive matchers, then checks each survivor against the version map
// (live, not expired at nowMS, in db) and against every matcher, so
// negative matchers run on the survivors only. A nil r, or the store
// itself, reads the lists from memory (labelIndex); any other reader, such
// as the indexed batch of EXEC, reads the label index entries through r
// (intersect), so a transaction sees its own TS.CREATE and TS.ALTER LABELS.
func (c *Collection) Query(r store.Reader, db uint8, f []Matcher, nowMS int64) ([]KeyRef, error) {
	refs, _, err := c.query(r, db, f, nowMS)
	return refs, err
}

// query is Query that also returns the work of the intersection.
func (c *Collection) query(r store.Reader, db uint8, f []Matcher, nowMS int64) ([]KeyRef, labelWork, error) {
	if r == nil {
		r = c.s.st
	}
	return c.queryPlan(r, db, f, nowMS, r == store.Reader(c.s.st))
}

// queryPlan is query with the plan chosen by the caller: the in-memory
// lists when inMemory is set, the leapfrog over r's label index entries
// otherwise. Tests and BenchmarkLabelQuery run both on the same data.
func (c *Collection) queryPlan(r store.Reader, db uint8, f []Matcher, nowMS int64, inMemory bool) ([]KeyRef, labelWork, error) {
	var w labelWork
	if !c.redis {
		return nil, w, ErrNotRedis
	}
	var vers []uint64
	var err error
	if inMemory {
		vers, err = c.labels.intersect(f, &w)
	} else {
		vers, err = c.intersect(r, f, &w)
	}
	if err != nil {
		return nil, w, err
	}
	refs, err := c.liveRefs(r, db, vers, f, nowMS)
	return refs, w, err
}

// labelWork counts what one intersection read. On the store path entries
// is the label index keys an iterator stopped on and seeks the Seek and
// SeekToFirst calls. On the in-memory path scanned is the versions copied
// from the lists of the matcher with the fewest, and probes the searches
// into the other matchers' lists.
type labelWork struct {
	entries, seeks  int
	scanned, probes int
}

// postingIter walks the label index entries of one (name, value) pair in
// version order.
type postingIter struct {
	it   store.Iterator
	plen int    // length of TSLabelPrefix(coll, name, value)
	key  []byte // the prefix, then the last seek key
	ver  uint64 // the entry it stands on, when ok
	ok   bool
	err  error
}

func (p *postingIter) first(w *labelWork) {
	w.seeks++
	p.it.SeekToFirst()
	p.settle(w)
}

// seek moves to the first entry at or above ver. It tries one Next first:
// the wanted version is often the next entry (the ten keys of a TSBS host
// have consecutive versions), and on BenchmarkLabelQuery's data a RocksDB
// Next took about 0.12 µs against 1.6 µs for a Seek.
func (p *postingIter) seek(ver uint64, w *labelWork) {
	if p.ok {
		if p.next(w); !p.ok || p.ver >= ver {
			return
		}
	}
	p.key = binary.BigEndian.AppendUint64(p.key[:p.plen], ver)
	w.seeks++
	p.it.Seek(p.key)
	p.settle(w)
}

func (p *postingIter) next(w *labelWork) {
	p.it.Next()
	p.settle(w)
}

// settle steps over keys whose value extends this pair's value with a
// NUL (they share the prefix, layout.TSLabelPrefix, and are longer) and
// reads the version of the entry it stops on.
func (p *postingIter) settle(w *labelWork) {
	for ; p.it.Valid(); p.it.Next() {
		w.entries++
		if k := p.it.Key(); len(k) == p.plen+8 {
			p.ver, p.ok = binary.BigEndian.Uint64(k[p.plen:]), true
			return
		}
	}
	p.ok, p.err = false, p.it.Err()
}

// postings is the posting list of one positive matcher: for l=(a,b), the
// merge of the lists of a and b. A min-heap of the iterators that stand on
// an entry, ordered by version, keeps a move at O(log n) iterator
// comparisons for a matcher that lists n values.
type postings struct {
	its  []postingIter
	heap []*postingIter
}

// done reports whether every iterator is past its last entry.
func (l *postings) done() bool { return len(l.heap) == 0 }

// ver is the smallest version an iterator stands on; the list must not
// be done.
func (l *postings) ver() uint64 { return l.heap[0].ver }

// push puts p on the heap when it stands on an entry. Otherwise it
// returns p's error, nil when p ran past its last entry.
func (l *postings) push(p *postingIter) error {
	if !p.ok {
		return p.err
	}
	h := append(l.heap, p)
	for i := len(h) - 1; i > 0; {
		up := (i - 1) / 2
		if h[up].ver <= h[i].ver {
			break
		}
		h[up], h[i] = h[i], h[up]
		i = up
	}
	l.heap = h
	return nil
}

// pop takes the iterator with the smallest version off the heap.
func (l *postings) pop() *postingIter {
	h := l.heap
	top := h[0]
	n := len(h) - 1
	h[0] = h[n]
	h = h[:n]
	for i := 0; ; {
		c := 2*i + 1
		if c >= n {
			break
		}
		if c+1 < n && h[c+1].ver < h[c].ver {
			c++
		}
		if h[i].ver <= h[c].ver {
			break
		}
		h[i], h[c] = h[c], h[i]
		i = c
	}
	l.heap = h
	return top
}

// first positions every iterator on its first entry.
func (l *postings) first(w *labelWork) error {
	for i := range l.its {
		p := &l.its[i]
		p.first(w)
		if err := l.push(p); err != nil {
			return err
		}
	}
	return nil
}

// seek moves every iterator below ver to its first entry at or above it.
func (l *postings) seek(ver uint64, w *labelWork) error {
	for !l.done() && l.ver() < ver {
		p := l.pop()
		p.seek(ver, w)
		if err := l.push(p); err != nil {
			return err
		}
	}
	return nil
}

// next moves past the current version.
func (l *postings) next(w *labelWork) error {
	cur := l.ver()
	for !l.done() && l.ver() == cur {
		p := l.pop()
		p.next(w)
		if err := l.push(p); err != nil {
			return err
		}
	}
	return nil
}

func (l *postings) close() {
	for i := range l.its {
		l.its[i].it.Close()
	}
}

// intersect returns, ascending, the entity versions listed under every
// positive matcher of f (l=v, l=(a,b)). It leapfrogs over the matchers'
// posting lists: kept in a cycle ordered by their current versions, the
// list at the front seeks to the version of the list at the back, which
// is the largest, and a version that every list stands on is a match.
// Each seek moves a list past at least one entry, so the intersection
// reads about as many entries as the shortest list times the number of
// positive matchers, in whatever order f gives them, without list sizes.
// The result can hold versions whose labels no longer match (a key's
// entries outlive it until the sweeper runs) and pairs that share a key
// (layout.SplitTSLabelKey); liveRefs drops them.
func (c *Collection) intersect(r store.Reader, f []Matcher, w *labelWork) ([]uint64, error) {
	var lists []*postings
	defer func() {
		for _, l := range lists {
			l.close()
		}
	}()
	for i := range f {
		m := &f[i]
		if m.Op != MatchEq && m.Op != MatchIn {
			continue
		}
		l := &postings{}
		lists = append(lists, l)
		for j, val := range m.Values {
			if slices.ContainsFunc(m.Values[:j], func(x []byte) bool { return bytes.Equal(x, val) }) {
				continue
			}
			p := layout.TSLabelPrefix(nil, c.id, m.Name, val)
			it := r.Iter(store.CFTS, p, keyenc.Next(p), store.IterOpts{FillCache: true})
			l.its = append(l.its, postingIter{it: it, plen: len(p), key: p})
		}
	}
	if len(lists) == 0 {
		return nil, ErrNoMatcher
	}
	for _, l := range lists {
		if err := l.first(w); err != nil {
			return nil, err
		}
		if l.done() {
			return nil, nil
		}
	}
	cycle := slices.Clone(lists)
	slices.SortStableFunc(cycle, func(a, b *postings) int { return cmp.Compare(a.ver(), b.ver()) })
	var out []uint64
	hi := cycle[len(cycle)-1].ver()
	for p := 0; ; p = (p + 1) % len(cycle) {
		l := cycle[p]
		var err error
		if l.ver() == hi {
			// The front of the cycle holds the smallest version and hi is
			// the largest, so every list stands on hi.
			out = append(out, hi)
			err = l.next(w)
		} else {
			err = l.seek(hi, w)
		}
		if err != nil {
			return nil, err
		}
		if l.done() {
			return out, nil
		}
		hi = l.ver()
	}
}

// labelIndex is B2 of ts-performance-phase2.md 3.4: the posting lists of
// a TS.* collection in memory, each (name, value) pair mapped to the
// ascending versions of the entities whose in-memory attributes carry it.
// Query reads it for every reader outside EXEC.
//
// It follows Entity.Attrs. CreateKey adds a key's pairs before its batch
// commits, when the entity enters the pending map, so a reader that finds
// the committed key through the version map also finds it here.
// installLocked adds every entity it installs (Open's load, commitEntity);
// a pair already listed is not added twice. The after-commit hook of
// TS.ALTER LABELS replaces the entity's pairs under one lock, at the same
// moment it swaps Attrs, so a pair the alter keeps never leaves its list.
// The sweeper takes swept entities out (remove), pruneGraves takes out a
// pending entity whose batch never committed, and clear empties the index
// when the collection is dropped.
//
// A listed version can belong to a key that is deleted, expired, or not
// committed yet. liveRefs drops it, as it drops the stale label index
// entries of the store path.
//
// mu is taken last: no other lock is acquired while it is held. The
// order is emu, then Entity.mu, then mu.
type labelIndex struct {
	mu    sync.RWMutex
	pairs map[string]map[string]*postList // name -> value -> list
}

// postList is the versions of one (name, value) pair, ascending. name and
// value are the map keys that lead to it, kept so a batch removal can
// delete a list it emptied.
type postList struct {
	name, value string
	vers        []uint64
}

// labelDel is one entity's pairs for removeAll.
type labelDel struct {
	ver    uint64
	labels []Label
}

func (x *labelIndex) add(ver uint64, labels []Label) {
	if len(labels) == 0 {
		return
	}
	x.mu.Lock()
	for _, l := range labels {
		x.addLocked(ver, l)
	}
	x.mu.Unlock()
}

// addLocked lists ver under l. Versions come from a clock that only moves
// forward, so a new key appends; an altered key's older version is
// inserted in place.
func (x *labelIndex) addLocked(ver uint64, l Label) {
	if x.pairs == nil {
		x.pairs = make(map[string]map[string]*postList)
	}
	vals := x.pairs[string(l.Name)]
	if vals == nil {
		vals = make(map[string]*postList)
		x.pairs[string(l.Name)] = vals
	}
	pl := vals[string(l.Value)]
	if pl == nil {
		pl = &postList{name: string(l.Name), value: string(l.Value)}
		vals[pl.value] = pl
	}
	if n := len(pl.vers); n == 0 || pl.vers[n-1] < ver {
		pl.vers = append(pl.vers, ver)
		return
	}
	if i, found := slices.BinarySearch(pl.vers, ver); !found {
		pl.vers = slices.Insert(pl.vers, i, ver)
	}
}

func (x *labelIndex) list(l Label) *postList {
	return x.pairs[string(l.Name)][string(l.Value)]
}

// removeLocked takes ver out of l's list.
func (x *labelIndex) removeLocked(ver uint64, l Label) {
	pl := x.list(l)
	if pl == nil {
		return
	}
	if i, found := slices.BinarySearch(pl.vers, ver); found {
		pl.vers = slices.Delete(pl.vers, i, i+1)
		x.trimLocked(pl)
	}
}

// trimLocked drops an empty list from the maps and gives back the memory
// of a list that shrank below a quarter of its capacity.
func (x *labelIndex) trimLocked(pl *postList) {
	if len(pl.vers) == 0 {
		vals := x.pairs[pl.name]
		delete(vals, pl.value)
		if len(vals) == 0 {
			delete(x.pairs, pl.name)
		}
		return
	}
	if cap(pl.vers) > 64 && len(pl.vers) < cap(pl.vers)/4 {
		pl.vers = slices.Clone(pl.vers)
	}
}

func (x *labelIndex) remove(ver uint64, labels []Label) {
	x.mu.Lock()
	for _, l := range labels {
		x.removeLocked(ver, l)
	}
	x.mu.Unlock()
}

// removeAll takes several entities out with one pass over each list they
// are on. The sweeper removes up to a batch of dead keys at a time, and a
// removal one by one would move the tail of a list of every key, such as
// measurement=cpu, once per key.
func (x *labelIndex) removeAll(dels []labelDel) {
	if len(dels) == 0 {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(dels) == 1 {
		for _, l := range dels[0].labels {
			x.removeLocked(dels[0].ver, l)
		}
		return
	}
	byList := make(map[*postList][]uint64)
	for _, d := range dels {
		for _, l := range d.labels {
			if pl := x.list(l); pl != nil {
				byList[pl] = append(byList[pl], d.ver)
			}
		}
	}
	for pl, vs := range byList {
		slices.Sort(vs)
		pl.vers = deleteSorted(pl.vers, vs)
		x.trimLocked(pl)
	}
}

// deleteSorted removes the versions of dels (ascending) from list
// (ascending) in place.
func deleteSorted(list, dels []uint64) []uint64 {
	i, _ := slices.BinarySearch(list, dels[0])
	out, j := list[:i], 0
	for _, v := range list[i:] {
		for j < len(dels) && dels[j] < v {
			j++
		}
		if j < len(dels) && dels[j] == v {
			continue
		}
		out = append(out, v)
	}
	return out
}

// replace moves ver from the pairs of from to those of to under one lock.
// A pair in both stays listed throughout.
func (x *labelIndex) replace(ver uint64, from, to []Label) {
	x.mu.Lock()
	for _, l := range to {
		if !hasPair(from, l) {
			x.addLocked(ver, l)
		}
	}
	for _, l := range from {
		if !hasPair(to, l) {
			x.removeLocked(ver, l)
		}
	}
	x.mu.Unlock()
}

func hasPair(ls []Label, l Label) bool {
	return slices.ContainsFunc(ls, func(x Label) bool {
		return bytes.Equal(x.Name, l.Name) && bytes.Equal(x.Value, l.Value)
	})
}

func (x *labelIndex) reset() {
	x.mu.Lock()
	x.pairs = nil
	x.mu.Unlock()
}

// intersect returns, ascending, the versions listed under every positive
// matcher of f, as intersect does over the label index entries. A matcher
// l=(a,b) lists the union of the lists of a and b. The matcher with the
// fewest versions gives the candidates; each other matcher, from the
// smallest up, keeps the candidates it lists, found by galloping search
// from where the previous candidate stopped. The result is a copy, so the
// lock is released before liveRefs reads the version map.
func (x *labelIndex) intersect(f []Matcher, w *labelWork) ([]uint64, error) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	var sides []postSide
	for i := range f {
		m := &f[i]
		if m.Op != MatchEq && m.Op != MatchIn {
			continue
		}
		var s postSide
		vals := x.pairs[string(m.Name)]
		for j, v := range m.Values {
			if slices.ContainsFunc(m.Values[:j], func(y []byte) bool { return bytes.Equal(y, v) }) {
				continue
			}
			if pl := vals[string(v)]; pl != nil {
				s.lists = append(s.lists, pl.vers)
				s.size += len(pl.vers)
			}
		}
		sides = append(sides, s)
	}
	if len(sides) == 0 {
		return nil, ErrNoMatcher
	}
	slices.SortStableFunc(sides, func(a, b postSide) int { return cmp.Compare(a.size, b.size) })
	if sides[0].size == 0 {
		return nil, nil
	}
	cand := union(sides[0].lists)
	w.scanned += len(cand)
	for _, s := range sides[1:] {
		if cand = s.keep(cand, w); len(cand) == 0 {
			return nil, nil
		}
	}
	return cand, nil
}

// postSide is the lists of one positive matcher, one per distinct value it
// names and holds an entry for.
type postSide struct {
	lists [][]uint64
	size  int
}

// keep filters cand (ascending) in place to the versions s lists. With
// several lists and more candidates times lists than s holds versions, it
// searches their union instead of each list.
func (s postSide) keep(cand []uint64, w *labelWork) []uint64 {
	lists := s.lists
	if len(lists) > 1 && len(cand)*len(lists) > s.size {
		lists = [][]uint64{union(lists)}
	}
	pos := make([]int, len(lists))
	out := cand[:0]
	for _, v := range cand {
		for k, l := range lists {
			w.probes++
			pos[k] = seekGE(l, pos[k], v)
			if pos[k] < len(l) && l[pos[k]] == v {
				out = append(out, v)
				break
			}
		}
	}
	return out
}

// union returns a new ascending list of the versions of lists, each once.
func union(lists [][]uint64) []uint64 {
	if len(lists) == 1 {
		return slices.Clone(lists[0])
	}
	n := 0
	for _, l := range lists {
		n += len(l)
	}
	out := make([]uint64, 0, n)
	for _, l := range lists {
		out = append(out, l...)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// seekGE returns the first index at or after i whose version is at least
// v: it doubles its step from i until it passes v, then binary-searches the
// last step, so a search that moves d places costs O(log d).
func seekGE(l []uint64, i int, v uint64) int {
	if i >= len(l) || l[i] >= v {
		return i
	}
	lo, step := i, 1 // l[lo] < v
	hi := lo + step
	for hi < len(l) && l[hi] < v {
		lo, step = hi, step*2
		hi = lo + step
	}
	hi = min(hi, len(l))
	j, _ := slices.BinarySearch(l[lo+1:hi], v)
	return lo + 1 + j
}

// liveRefs keeps the versions that are live TS.* keys of db and satisfy
// f, with their current names.
func (c *Collection) liveRefs(r store.Reader, db uint8, vers []uint64, f []Matcher, nowMS int64) ([]KeyRef, error) {
	keys := make([][]byte, len(vers))
	for i, v := range vers {
		keys[i] = layout.VersionKey(nil, v)
	}
	vals, err := r.MultiGet(store.CFMeta, keys)
	if err != nil {
		return nil, err
	}
	var out []KeyRef
	for i, ver := range vers {
		if vals[i] == nil {
			continue
		}
		ve, err := layout.DecodeVersionEntry(vals[i])
		if err != nil || ve.DB != db || ve.Expired(nowMS) {
			continue
		}
		e, err := c.entityAt(r, ver)
		if err != nil {
			return nil, err
		}
		if e == nil {
			continue
		}
		attrs, err := c.attrsAt(r, e)
		if err != nil {
			return nil, err
		}
		if !matchAll(f, attrs) {
			continue
		}
		out = append(out, KeyRef{Entity: e, Key: bytes.Clone(ve.Key)})
	}
	return out, nil
}

// attrsAt returns e's attributes as r sees them: through the record
// inside a transaction, from memory otherwise.
func (c *Collection) attrsAt(r store.Reader, e *Entity) (*Attrs, error) {
	if !isTxn(r) {
		if a := e.Attributes(); a != nil {
			return a, nil
		}
	}
	v, ok, err := r.Get(store.CFTS, layout.TSEntityKey(nil, c.id, e.Version))
	if err != nil || !ok {
		return &Attrs{}, err
	}
	rec, err := decodeEntity(v, true)
	if err != nil {
		return nil, err
	}
	return rec.attrs, nil
}

// allRefs returns every live TS.* key of db.
func (c *Collection) allRefs(r store.Reader, db uint8, nowMS int64) ([]KeyRef, error) {
	ents := c.entities()
	vers := make([]uint64, len(ents))
	for i, e := range ents {
		vers[i] = e.Version
	}
	return c.liveRefs(r, db, vers, nil, nowMS)
}

// LabelNames returns the label names of the keys f matches (every key
// when f is empty), sorted and unique.
func (c *Collection) LabelNames(r store.Reader, db uint8, f []Matcher, nowMS int64) ([][]byte, error) {
	refs, err := c.refs(r, db, f, nowMS)
	if err != nil {
		return nil, err
	}
	set := make(map[string]bool)
	for _, ref := range refs {
		a, err := c.attrsAt(r, ref.Entity)
		if err != nil {
			return nil, err
		}
		for _, l := range a.Labels {
			set[string(l.Name)] = true
		}
	}
	return sortedSet(set), nil
}

// LabelValues returns the values label name takes among the keys f
// matches (every key when f is empty), sorted and unique.
func (c *Collection) LabelValues(r store.Reader, db uint8, name []byte, f []Matcher, nowMS int64) ([][]byte, error) {
	refs, err := c.refs(r, db, f, nowMS)
	if err != nil {
		return nil, err
	}
	set := make(map[string]bool)
	for _, ref := range refs {
		a, err := c.attrsAt(r, ref.Entity)
		if err != nil {
			return nil, err
		}
		if v, ok := a.label(name); ok {
			set[string(v)] = true
		}
	}
	return sortedSet(set), nil
}

func (c *Collection) refs(r store.Reader, db uint8, f []Matcher, nowMS int64) ([]KeyRef, error) {
	if !c.redis {
		return nil, ErrNotRedis
	}
	if r == nil {
		r = c.s.st
	}
	if len(f) == 0 {
		return c.allRefs(r, db, nowMS)
	}
	return c.Query(r, db, f, nowMS)
}

func sortedSet(set map[string]bool) [][]byte {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, strings.Compare)
	out := make([][]byte, len(keys))
	for i, k := range keys {
		out[i] = []byte(k)
	}
	return out
}
