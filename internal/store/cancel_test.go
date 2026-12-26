package store

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/layout"
)

// cancelKeyCount is how many keys the CancelReads tests write: enough that
// an iterator advanced 200 moves still has more than cancelMoves left.
const cancelKeyCount = 300

func cancelKey(i int) []byte { return fmt.Appendf(nil, "k%03d", i) }

// putCancelKeys writes k000 to k299 into CFDoc.
func putCancelKeys(t *testing.T, s *Store) {
	t.Helper()
	txn := s.Begin()
	for i := range cancelKeyCount {
		txn.Put(CFDoc, cancelKey(i), []byte("v"))
	}
	commit(t, txn)
}

type namedReader struct {
	name string
	r    Reader
}

// cancelReaders returns one reader of each kind over s. The indexed
// transactions hold a write, so their reads take the write batch path:
// "indexed, write outside" holds a CFDoc key past the scanned range,
// "indexed, write inside" one inside it.
func cancelReaders(t *testing.T, s *Store) []namedReader {
	t.Helper()
	snap := s.Snapshot()
	t.Cleanup(func() { s.Release(snap) })
	lease, err := s.Lease("cancel-test", time.Minute)
	if err != nil {
		t.Fatalf("Lease: %v", err)
	}
	t.Cleanup(func() { s.Release(lease) })
	plain := s.Begin()
	idle := s.BeginIndexed()
	outside := s.BeginIndexed()
	outside.Put(CFDoc, []byte("z"), []byte("w"))
	inside := s.BeginIndexed()
	inside.Put(CFDoc, []byte("k150x"), []byte("w"))
	t.Cleanup(func() {
		for _, txn := range []Txn{plain, idle, outside, inside} {
			txn.Discard()
		}
	})
	return []namedReader{
		{"live", s},
		{"snapshot", s.At(snap)},
		{"lease", s.At(lease)},
		{"Begin", plain},
		{"indexed, no write", idle},
		{"indexed, write outside", outside},
		{"indexed, write inside", inside},
	}
}

// batchGets reports whether a reader's point reads go through an indexed
// transaction's write batch on RocksDB, which CancelReads does not stop.
func batchGets(name string) bool {
	return TestEngine() == EngineRocksDB && strings.HasPrefix(name, "indexed, write")
}

func TestCancelReadsPointReads(t *testing.T) {
	s := openTest(t, nil)
	putCancelKeys(t, s)
	readers := cancelReaders(t, s)
	for _, nr := range readers {
		if v, ok, err := nr.r.Get(CFDoc, cancelKey(7)); err != nil || !ok || string(v) != "v" {
			t.Fatalf("%s: Get before CancelReads = %q, %v, %v", nr.name, v, ok, err)
		}
	}
	s.CancelReads()
	s.CancelReads() // a second call changes nothing
	for _, nr := range readers {
		if batchGets(nr.name) {
			continue
		}
		if _, _, err := nr.r.Get(CFDoc, cancelKey(7)); err != ErrShutdown {
			t.Errorf("%s: Get error = %v, want ErrShutdown", nr.name, err)
		}
		called := false
		ok, err := nr.r.GetPinned(CFDoc, cancelKey(7), func([]byte) error { called = true; return nil })
		if err != ErrShutdown || ok || called {
			t.Errorf("%s: GetPinned = %v, %v (fn called %v), want ErrShutdown without fn", nr.name, ok, err, called)
		}
		vals, err := nr.r.MultiGet(CFDoc, [][]byte{cancelKey(1), cancelKey(2)})
		if err != ErrShutdown || vals != nil {
			t.Errorf("%s: MultiGet = %q, %v, want ErrShutdown", nr.name, vals, err)
		}
	}
}

// TestCancelReadsOverlayKeys checks that an overlay transaction (the
// Rust engines' BeginIndexed) still answers from its own writes, which
// need no engine read, and fails the keys it must read.
func TestCancelReadsOverlayKeys(t *testing.T) {
	rustOnly(t, "BeginIndexed is the overlay transaction")
	s := openTest(t, nil)
	putCancelKeys(t, s)
	txn := s.BeginIndexed()
	defer txn.Discard()
	txn.Put(CFDoc, []byte("own"), []byte("w"))
	s.CancelReads()
	if v, ok, err := txn.Get(CFDoc, []byte("own")); err != nil || !ok || string(v) != "w" {
		t.Fatalf("Get of the transaction's own key = %q, %v, %v; want w", v, ok, err)
	}
	if _, _, err := txn.Get(CFDoc, cancelKey(3)); err != ErrShutdown {
		t.Fatalf("Get of a committed key = %v, want ErrShutdown", err)
	}
	if _, err := txn.MultiGet(CFDoc, [][]byte{[]byte("own"), cancelKey(3)}); err != ErrShutdown {
		t.Fatalf("MultiGet = %v, want ErrShutdown", err)
	}
}

func TestCancelReadsNewIterators(t *testing.T) {
	s := openTest(t, nil)
	putCancelKeys(t, s)
	readers := cancelReaders(t, s)
	s.CancelReads()
	moves := []struct {
		name string
		do   func(Iterator)
	}{
		{"SeekToFirst", func(it Iterator) { it.SeekToFirst() }},
		{"SeekToLast", func(it Iterator) { it.SeekToLast() }},
		{"Seek", func(it Iterator) { it.Seek(cancelKey(10)) }},
		{"SeekForPrev", func(it Iterator) { it.SeekForPrev(cancelKey(10)) }},
	}
	for _, nr := range readers {
		for _, m := range moves {
			it := nr.r.Iter(CFDoc, []byte("k"), []byte("l"), IterOpts{FillCache: true})
			m.do(it)
			if it.Valid() {
				t.Errorf("%s: %s after CancelReads: valid at %q", nr.name, m.name, it.Key())
			}
			if err := it.Err(); err != ErrShutdown {
				t.Errorf("%s: %s after CancelReads: Err = %v, want ErrShutdown", nr.name, m.name, err)
			}
			it.Next()
			if it.Valid() {
				t.Errorf("%s: %s then Next: valid", nr.name, m.name)
			}
			it.Close()
			if err := it.Err(); err != ErrShutdown {
				t.Errorf("%s: %s, Err after Close = %v, want ErrShutdown", nr.name, m.name, err)
			}
		}
	}
}

// TestCancelReadsOpenIterators opens iterators of every reader kind, in
// both directions, at several move counts, then cancels and counts the
// moves each takes to turn invalid. An iterator reads the flag on moves 1,
// 65, 129, ..., so one that had made m moves stops after
// cancelMoves - (m-1)%cancelMoves more.
func TestCancelReadsOpenIterators(t *testing.T) {
	s := openTest(t, nil)
	putCancelKeys(t, s)
	readers := cancelReaders(t, s)
	type open struct {
		name   string
		it     Iterator
		fwd    bool
		want   int // moves after CancelReads until invalid
		approx bool
	}
	var its []open
	for _, nr := range readers {
		for _, fwd := range []bool{true, false} {
			for _, before := range []int{0, 1, 62, 63, 64, 100, 200} {
				it := nr.r.Iter(CFDoc, []byte("k"), []byte("l"), IterOpts{FillCache: true})
				if fwd {
					it.SeekToFirst()
				} else {
					it.SeekToLast()
				}
				for range before {
					if fwd {
						it.Next()
					} else {
						it.Prev()
					}
				}
				if !it.Valid() {
					t.Fatalf("%s: invalid after %d moves before CancelReads: %v", nr.name, before, it.Err())
				}
				m := 1 + before
				its = append(its, open{
					name: fmt.Sprintf("%s, forward %v, %d moves", nr.name, fwd, m),
					it:   it, fwd: fwd,
					want: cancelMoves - (m-1)%cancelMoves,
					// The overlay iterator stays on its own key for a move
					// without moving the engine iterator under it.
					approx: nr.name == "indexed, write inside" && TestEngine() != EngineRocksDB,
				})
			}
		}
	}
	s.CancelReads()
	for _, o := range its {
		n := 0
		for o.it.Valid() && n <= 2*cancelMoves {
			if o.fwd {
				o.it.Next()
			} else {
				o.it.Prev()
			}
			n++
		}
		switch {
		case o.it.Valid():
			t.Errorf("%s: still valid %d moves after CancelReads", o.name, n)
		case o.approx && (n < o.want || n > o.want+1):
			t.Errorf("%s: invalid after %d moves, want %d or %d", o.name, n, o.want, o.want+1)
		case !o.approx && n != o.want:
			t.Errorf("%s: invalid after %d moves, want %d", o.name, n, o.want)
		}
		if err := o.it.Err(); err != ErrShutdown {
			t.Errorf("%s: Err = %v, want ErrShutdown", o.name, err)
		}
		o.it.Seek(cancelKey(0))
		if o.it.Valid() || o.it.Err() != ErrShutdown {
			t.Errorf("%s: Seek after the cancel: valid %v, Err %v", o.name, o.it.Valid(), o.it.Err())
		}
		o.it.Close()
		if err := o.it.Err(); err != ErrShutdown {
			t.Errorf("%s: Err after Close = %v, want ErrShutdown", o.name, err)
		}
	}
}

// TestCancelReadsCommitsRun checks that writes keep working after
// CancelReads, so a writer holding locks can finish, and that they are
// durable across Close and a reopen.
func TestCancelReadsCommitsRun(t *testing.T) {
	if testing.Short() {
		t.Skip("opens the engine")
	}
	cfg := testConfig(t, nil)
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	putCancelKeys(t, s)
	lk := []LockKey{{Kind: LockDoc, NS: 1, Key: []byte("a")}}
	unlock := s.Lock(lk)
	s.CancelReads()

	txn := s.Begin()
	txn.Put(CFDoc, []byte("b"), []byte("2"))
	txn.Delete(CFDoc, cancelKey(0))
	if err := txn.DeleteRange(CFDoc, cancelKey(100), cancelKey(200)); err != nil {
		t.Fatal(err)
	}
	commit(t, txn)
	itx := s.BeginIndexed()
	itx.Put(CFDoc, []byte("c"), []byte("3"))
	commit(t, itx)
	unlock()
	done := make(chan struct{})
	go func() { s.Lock(lk)(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the lock was not free after unlock")
	}
	if _, _, err := s.Get(CFDoc, []byte("b")); err != ErrShutdown {
		t.Fatalf("Get after the commits = %v, want ErrShutdown", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close after CancelReads: %v", err)
	}
	if _, _, err := s.Get(CFDoc, []byte("b")); err != ErrClosed {
		t.Fatalf("Get after Close = %v, want ErrClosed", err)
	}
	if err := s.Iter(CFDoc, nil, nil, IterOpts{}).Err(); err != ErrClosed {
		t.Fatalf("Iter after Close: Err = %v, want ErrClosed", err)
	}
	s.CancelReads() // after Close: no effect, no panic

	s, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	wantValue(t, s, CFDoc, []byte("b"), []byte("2"))
	wantValue(t, s, CFDoc, []byte("c"), []byte("3"))
	wantAbsent(t, s, CFDoc, cancelKey(0))
	wantAbsent(t, s, CFDoc, cancelKey(150))
	wantValue(t, s, CFDoc, cancelKey(250), []byte("v"))
}

// TestCancelReadsLayoutLevel checks that LayoutLevel still reads the
// marker after CancelReads. The marker here rises in a batch after the
// store cached level 1; a level stuck at 1 would let the catalog write
// nildb-layout-2 over nildb-layout-3.
func TestCancelReadsLayoutLevel(t *testing.T) {
	s := openTest(t, nil)
	if got := s.LayoutLevel(); got != 1 {
		t.Fatalf("LayoutLevel of a new store = %d, want 1", got)
	}
	txn := s.Begin()
	txn.Put(CFDefault, layout.LayoutMarkerKey, []byte(layout.LayoutMarker3))
	commit(t, txn)
	s.CancelReads()
	if _, _, err := s.Get(CFDefault, layout.LayoutMarkerKey); err != ErrShutdown {
		t.Fatalf("Get of the marker = %v, want ErrShutdown", err)
	}
	if got := s.LayoutLevel(); got != 3 {
		t.Fatalf("LayoutLevel after CancelReads = %d, want 3", got)
	}
	if got := s.LayoutMarker(); got != layout.LayoutMarker3 {
		t.Fatalf("LayoutMarker = %q, want %q", got, layout.LayoutMarker3)
	}
}

// TestCancelReadsConcurrent runs readers and writers while CancelReads
// lands: every reader stops with ErrShutdown, and the writers keep
// committing after it. make test-race runs it under the race detector.
func TestCancelReadsConcurrent(t *testing.T) {
	s := openTest(t, nil)
	putCancelKeys(t, s)
	const readers = 8
	var (
		started sync.WaitGroup
		wg      sync.WaitGroup
		errs    = make([]error, readers)
		commits atomic.Int64
		stop    = make(chan struct{})
		werr    = make(chan error, 2)
	)
	started.Add(readers)
	for r := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			first := true
			for {
				err := func() error {
					// Reader 0 keeps one iterator open and wraps around, so
					// the cancel reaches it between moves; the others open
					// a new iterator per scan.
					it := s.Iter(CFDoc, []byte("k"), []byte("l"), IterOpts{FillCache: true})
					defer it.Close()
					laps := 1
					if r == 0 {
						laps = 1 << 30
					}
					for lap := 0; lap < laps; lap++ {
						for it.SeekToFirst(); it.Valid(); it.Next() {
						}
						if err := it.Err(); err != nil {
							return err
						}
						if first {
							first = false
							started.Done()
						}
					}
					return nil
				}()
				if err == nil {
					_, _, err = s.Get(CFDoc, cancelKey(r))
				}
				if err == nil {
					_, err = s.MultiGet(CFDoc, [][]byte{cancelKey(r), cancelKey(r + 1)})
				}
				if err != nil {
					errs[r] = err
					if first {
						started.Done()
					}
					return
				}
			}
		}()
	}
	for w := range 2 {
		go func() {
			for n := 0; ; n++ {
				select {
				case <-stop:
					werr <- nil
					return
				default:
				}
				txn := s.Begin()
				txn.Put(CFDoc, fmt.Appendf(nil, "w%d-%d", w, n), []byte("x"))
				if err := txn.Commit(); err != nil {
					werr <- err
					return
				}
				commits.Add(1)
			}
		}()
	}
	started.Wait()
	s.CancelReads()
	at := commits.Load()

	stopped := make(chan struct{})
	go func() { wg.Wait(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(30 * time.Second):
		t.Fatal("readers still running 30 s after CancelReads")
	}
	for r, err := range errs {
		if err != ErrShutdown {
			t.Errorf("reader %d stopped with %v, want ErrShutdown", r, err)
		}
	}
	deadline := time.Now().Add(30 * time.Second)
	for commits.Load() < at+20 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(stop)
	for range 2 {
		if err := <-werr; err != nil {
			t.Errorf("writer: %v", err)
		}
	}
	if n := commits.Load() - at; n < 20 {
		t.Errorf("%d commits after CancelReads, want at least 20", n)
	}
}

// TestNilIterDeadline checks the Go deadline of the Rust engines'
// iterators, which shares its move counter with CancelReads.
func TestNilIterDeadline(t *testing.T) {
	rustOnly(t, "RocksDB checks Deadline itself")
	s := openTest(t, nil)
	putCancelKeys(t, s)
	it := s.Iter(CFDoc, nil, nil, IterOpts{Deadline: time.Nanosecond})
	time.Sleep(time.Millisecond)
	it.SeekToFirst()
	if it.Valid() || it.Err() == nil || !strings.Contains(it.Err().Error(), "timed out") {
		t.Fatalf("past the deadline: valid %v, Err %v; want a timed out error", it.Valid(), it.Err())
	}
	it.Close()

	it = s.Iter(CFDoc, nil, nil, IterOpts{Deadline: time.Nanosecond})
	defer it.Close()
	time.Sleep(time.Millisecond)
	s.CancelReads()
	it.SeekToFirst()
	if it.Valid() || it.Err() != ErrShutdown {
		t.Fatalf("canceled and past the deadline: valid %v, Err %v; want ErrShutdown", it.Valid(), it.Err())
	}
}

// BenchmarkIterScan times one Next over a 10,000-key CFDoc range in the
// block cache, the move that CancelReads' counter is added to.
func BenchmarkIterScan(b *testing.B) {
	s := openTest(b, nil)
	txn := s.Begin()
	for i := range 10000 {
		txn.Put(CFDoc, fmt.Appendf(nil, "k%05d", i), []byte("v"))
	}
	if err := txn.Commit(); err != nil {
		b.Fatal(err)
	}
	it := s.Iter(CFDoc, []byte("k"), []byte("l"), IterOpts{FillCache: true})
	defer it.Close()
	it.SeekToFirst()
	b.ResetTimer()
	for range b.N {
		if !it.Valid() {
			it.SeekToFirst()
		}
		it.Next()
	}
}
