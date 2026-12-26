//go:build nilengine

package store

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nil68657/nildb/internal/nilengine"
)

// errReadOnly is what writes return on a store opened read-only over a Rust
// engine, which has no read-only open of its own.
var errReadOnly = errors.New("store: opened read-only")

// errTimedOut ends an iterator whose IterOpts.Deadline passed; query's
// readErr maps "timed out" to ErrTimeout, as it does RocksDB's TimedOut.
var errTimedOut = errors.New("store: iterator deadline passed: operation timed out")

// nilKV is one of the Rust engines through internal/nilengine: the LSM
// tree, the B+ tree or pgheap. Engine column family n is cfNames[n]. One
// cache and one memtable budget serve all nine families.
//
// A read-only open of a directory written before CFTS existed opens the
// eight older families, and nf is 8: calls on CFTS then answer as an empty
// family would and never reach the engine, which has no family 8.
type nilKV struct {
	db       *nilengine.DB
	kind     nilengine.Kind
	readOnly bool
	nf       int // families the engine opened: cfNames[:nf]
	// canceled is the store's CancelReads flag, handed to every iterator.
	// bind sets it; the iterators of Open's own reads run before that and
	// close before Open returns.
	canceled *atomic.Bool
}

// engineAvailable reports whether this build has the named engine: this
// one, built with the nilengine tag, has all four.
func engineAvailable(string) error { return nil }

func openNil(cfg Config, readOnly bool) (kv, error) {
	var kind nilengine.Kind
	switch cfg.Engine {
	case EngineLSM:
		kind = nilengine.LSM
	case EngineBTree:
		kind = nilengine.BTree
	case EnginePgHeap:
		kind = nilengine.PgHeap
	default:
		return nil, checkEngine(cfg.Engine)
	}
	opts := fmt.Sprintf("cache_bytes=%d;write_buffer_size=%d", cfg.BlockCacheBytes, cfg.WriteBufferBytes)
	names := openNames()
	if readOnly {
		opts += ";create_if_missing=false"
		names = cfNames[:]
	}
	db, err := nilengine.Open(kind, cfg.Dir, names, opts)
	if readOnly && errors.Is(err, nilengine.ErrNotFound) {
		// create_if_missing=false refuses a family the directory lacks; a
		// directory from before time series has the eight older ones.
		names = cfNames[:CFTS]
		db, err = nilengine.Open(kind, cfg.Dir, names, opts)
	}
	if err != nil {
		return nil, fmt.Errorf("store: open %s with engine %s: %w", cfg.Dir, cfg.Engine, err)
	}
	return &nilKV{db: db, kind: kind, readOnly: readOnly, nf: len(names)}, nil
}

// missing reports whether the open did not find cf.
func (k *nilKV) missing(cf CF) bool { return int(cf) >= k.nf && int(cf) < NumCFs }

func (k *nilKV) name() string    { return k.kind.String() }
func (k *nilKV) version() string { return nilengine.Version() }

func snapOf(s kvSnap) *nilengine.Snapshot {
	if s == nil {
		return nil
	}
	return s.(*nilengine.Snapshot)
}

func (k *nilKV) get(s kvSnap, cf CF, key []byte) ([]byte, bool, error) {
	checkCF(cf)
	if k.missing(cf) {
		return nil, false, nil
	}
	return k.db.GetAt(snapOf(s), int(cf), key)
}

func (k *nilKV) getPinned(s kvSnap, cf CF, key []byte) (pinned, error) {
	v, ok, err := k.get(s, cf, key)
	if err != nil {
		return nil, err
	}
	return &goPinned{v: v, ok: ok}, nil
}

func (k *nilKV) multiGet(s kvSnap, cf CF, keys [][]byte) ([][]byte, error) {
	checkCF(cf)
	if k.missing(cf) {
		return make([][]byte, len(keys)), nil
	}
	return k.db.MultiGet(snapOf(s), int(cf), keys)
}

// prefixLen is the prefix RocksDB's extractor gives cf, which
// PrefixSameAsStart keeps an iterator inside.
func prefixLen(cf CF) int {
	switch cf {
	case CFSub, CFZScore:
		return 8
	case CFGeo:
		return 12
	}
	return 0
}

func (k *nilKV) iter(s kvSnap, cf CF, lo, hi []byte, o IterOpts) Iterator {
	checkCF(cf)
	if k.missing(cf) {
		return &failedIter{}
	}
	it, err := k.db.NewIterator(int(cf), nilengine.IterOptions{
		Snapshot: snapOf(s), Lower: lo, Upper: hi, FillCache: o.FillCache,
	})
	if err != nil {
		return &failedIter{err: err}
	}
	ni := &nilIter{it: it, canceled: k.canceled}
	if o.Deadline > 0 {
		ni.deadline = time.Now().Add(o.Deadline)
	}
	if o.PrefixSameAsStart {
		ni.plen = prefixLen(cf)
	}
	return ni
}

// nilIter is a Rust engine iterator with what the engines lack: the
// store's CancelReads flag and IterOpts.Deadline, both checked on the
// first move and every cancelMoves-th move after it, and PrefixSameAsStart
// as a check that the key keeps the prefix of the last seek target.
type nilIter struct {
	it       *nilengine.Iterator
	canceled *atomic.Bool
	deadline time.Time
	moves    int
	err      error
	plen     int
	prefix   []byte
	closed   bool
	stopped  bool // err is set or the iterator is closed: no move reaches the engine
}

// move counts one move and reports whether it may go to the engine. A move
// that finds reads canceled or the deadline passed sets the iterator's
// error and does not reach the engine, and neither does any later one.
// The checks sit in their own method so that move inlines.
func (i *nilIter) move() bool {
	if i.stopped {
		return false
	}
	i.moves++
	if i.moves%cancelMoves != 1 {
		return true
	}
	return i.check()
}

// check sets ErrShutdown after CancelReads, or the deadline error once
// IterOpts.Deadline has passed, and reports whether neither happened.
func (i *nilIter) check() bool {
	switch {
	case i.canceled != nil && i.canceled.Load():
		i.err = ErrShutdown
	case !i.deadline.IsZero() && time.Now().After(i.deadline):
		i.err = errTimedOut
	default:
		return true
	}
	i.stopped = true
	return false
}

func (i *nilIter) target(k []byte) {
	if i.plen == 0 {
		return
	}
	if len(k) >= i.plen {
		i.prefix = append(i.prefix[:0], k[:i.plen]...)
	} else {
		i.prefix = nil
	}
}

func (i *nilIter) Seek(k []byte) {
	if i.move() {
		i.target(k)
		i.it.Seek(k)
	}
}

func (i *nilIter) SeekForPrev(k []byte) {
	if i.move() {
		i.target(k)
		i.it.SeekForPrev(k)
	}
}

func (i *nilIter) SeekToFirst() {
	if i.move() {
		i.prefix = nil
		i.it.SeekToFirst()
	}
}

func (i *nilIter) SeekToLast() {
	if i.move() {
		i.prefix = nil
		i.it.SeekToLast()
	}
}

func (i *nilIter) Valid() bool {
	if i.stopped || !i.it.Valid() {
		return false
	}
	return i.prefix == nil || bytes.HasPrefix(i.it.Key(), i.prefix)
}

func (i *nilIter) Next() {
	if i.Valid() && i.move() {
		i.it.Next()
	}
}

func (i *nilIter) Prev() {
	if i.Valid() && i.move() {
		i.it.Prev()
	}
}

func (i *nilIter) Key() []byte {
	if !i.Valid() {
		return nil
	}
	return i.it.Key()
}

func (i *nilIter) Value() []byte {
	if !i.Valid() {
		return nil
	}
	return i.it.Value()
}

func (i *nilIter) Err() error {
	if i.err != nil || i.closed {
		return i.err
	}
	return i.it.Err()
}

// Close frees the engine iterator; it is idempotent, and Err keeps
// returning ErrShutdown or a deadline error after it.
func (i *nilIter) Close() {
	i.closed, i.stopped = true, true
	i.it.Close()
}

// nilBatch is an engine write batch. A write to a family the open did not
// find is left out and fails the batch; the engine itself would apply
// nothing to an unknown family and report no error.
type nilBatch struct {
	k   *nilKV
	b   *nilengine.Batch
	err error
}

func (k *nilKV) newBatch() kvBatch { return &nilBatch{k: k, b: nilengine.NewBatch()} }

// skip checks cf and reports whether it is missing, recording the batch's
// error.
func (b *nilBatch) skip(cf CF) bool {
	checkCF(cf)
	if !b.k.missing(cf) {
		return false
	}
	if b.err == nil {
		b.err = errMissingCF(cf)
	}
	return true
}

func (b *nilBatch) put(cf CF, key, val []byte) {
	if !b.skip(cf) {
		b.b.Put(int(cf), key, val)
	}
}

func (b *nilBatch) delete(cf CF, key []byte) {
	if !b.skip(cf) {
		b.b.Delete(int(cf), key)
	}
}

func (b *nilBatch) merge(cf CF, key, op []byte) {
	if !b.skip(cf) {
		b.b.Merge(int(cf), key, op)
	}
}

func (b *nilBatch) deleteRange(cf CF, lo, hi []byte) {
	if !b.skip(cf) {
		b.b.DeleteRange(int(cf), lo, hi)
	}
}

func (b *nilBatch) destroy() { b.b.Destroy() }

func (k *nilKV) write(b kvBatch, sync bool) error {
	if k.readOnly {
		return errReadOnly
	}
	nb := b.(*nilBatch)
	if nb.err != nil {
		return nb.err
	}
	return k.db.Write(nb.b, sync)
}

func (k *nilKV) beginIndexed(s *Store) Txn { return newOverlayTxn(s) }

func (k *nilKV) snapshot() (kvSnap, uint64, error) {
	sn, err := k.db.NewSnapshot()
	if err != nil {
		return nil, 0, err
	}
	return sn, sn.Seq(), nil
}

func (k *nilKV) release(s kvSnap) { snapOf(s).Release() }

func (k *nilKV) property(cf CF, name string) (string, bool) {
	checkCF(cf)
	if k.missing(cf) {
		return "", false
	}
	return k.db.Property(int(cf), name)
}

func (k *nilKV) intProperty(cf CF, name string) (uint64, bool) {
	v, ok := k.property(cf, name)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(v, 10, 64)
	return n, err == nil
}

func (k *nilKV) approxSizes(cf CF, ranges [][2][]byte) ([]uint64, error) {
	checkCF(cf)
	if k.missing(cf) {
		return make([]uint64, len(ranges)), nil
	}
	return k.db.ApproximateSizes(int(cf), ranges)
}

func (k *nilKV) compact(cf CF, lo, hi []byte) error {
	checkCF(cf)
	if k.readOnly {
		return errReadOnly
	}
	if k.missing(cf) {
		return nil // nothing to compact
	}
	return k.db.CompactRange(int(cf), lo, hi)
}

func (k *nilKV) flush(cf CF) error {
	checkCF(cf)
	if k.readOnly {
		return errReadOnly
	}
	if k.missing(cf) {
		return errMissingCF(cf)
	}
	return k.db.Flush()
}

func (k *nilKV) flushWAL(sync bool) error    { return k.db.FlushWAL(sync) }
func (k *nilKV) checkpoint(dir string) error { return k.db.Checkpoint(dir) }
func (k *nilKV) latestSeq() uint64           { return k.db.LatestSeq() }

// stats joins the nil.stats text of every family; the engines keep their
// counters without being asked. On pgheap it adds what holds VACUUM back:
// the oldest registered xmin and the number of registered snapshots.
func (k *nilKV) stats() (string, bool) {
	var b strings.Builder
	for cf := range CF(k.nf) {
		if v, ok := k.db.Property(int(cf), "nil.stats"); ok {
			b.WriteString(v)
		}
	}
	if k.kind == nilengine.PgHeap {
		xmin, _ := k.db.Property(0, "nil.pgheap.oldest-xmin")
		snaps, _ := k.db.Property(0, "nil.pgheap.registered-snapshots")
		fmt.Fprintf(&b, "oldest xmin %s, registered snapshots %s\n", xmin, snaps)
	}
	return b.String(), true
}

func (k *nilKV) handle(cf CF) any { return int(cf) }

func (k *nilKV) shimActive() (bool, error) {
	return false, fmt.Errorf("engine %s has no rate limiter", k.name())
}

func (k *nilKV) sweeps() bool    { return !k.readOnly }
func (k *nilKV) bind(s *Store)   { k.canceled = &s.canceled }
func (k *nilKV) stopBackground() {}
func (k *nilKV) close() error    { return k.db.Close() }
