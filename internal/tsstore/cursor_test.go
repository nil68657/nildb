package tsstore

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/tscodec"
)

// blockLine is what the cursor tests compare of one block Series emits:
// a header answer, or the block's rows.
func blockLine(h *tscodec.Header, b *tscodec.Block) string {
	if b == nil {
		return fmt.Sprintf("header [%d, %d] %d", h.MinTime, h.MaxTime, h.Rows)
	}
	s := fmt.Sprintf("rows %d:", b.N)
	for i := range b.N {
		s += fmt.Sprintf(" %d=%v", b.Time[i], columnFloat(&b.Cols[0], i))
	}
	return s
}

type seriesRead func(e *Entity, from, to int64, reverse bool, fields []uint32, headerOK func(*tscodec.Header) bool, fn func(*tscodec.Header, *tscodec.Block) error) error

// readLines reads one series through read: forward with header answers
// for whole parts, and in reverse.
func readLines(t *testing.T, read seriesRead, e *Entity, from, to int64) []string {
	t.Helper()
	var out []string
	add := func(h *tscodec.Header, b *tscodec.Block) error {
		out = append(out, blockLine(h, b))
		return nil
	}
	fields := []uint32{valueField}
	if err := read(e, from, to, false, fields, func(*tscodec.Header) bool { return true }, add); err != nil {
		t.Fatal(err)
	}
	out = append(out, "reverse")
	if err := read(e, from, to, true, fields, nil, add); err != nil {
		t.Fatal(err)
	}
	return out
}

// cursorData writes n keys with sealed parts in two partitions, unsealed
// rows in two windows of two epochs, and a marker over sealed and
// unsealed rows of one key. Every third key's tail is evicted.
func cursorData(e *env, n int) ([]*Entity, int64) {
	e.t.Helper()
	c := e.redis()
	w := e.windowStart(c)
	p2 := c.Partition(w) + c.partMS
	keys := make([]string, n)
	for k := range keys {
		keys[k] = fmt.Sprintf("c%02d", k)
	}
	add := func(from int64, steps int, gap int64) {
		for i := range steps {
			for k, key := range keys {
				e.mustAdd(key, from+int64(i)*gap+int64(k), float64(i*100+k))
			}
		}
	}
	add(w, 30, 120_000)
	add(p2, 30, 120_000)
	e.seal(c)
	add(p2+3*c.spanMS, 20, 60_000)
	e.bumpEpoch(c)
	add(p2+3*c.spanMS+1_500_000, 20, 60_000)
	add(p2+4*c.spanMS, 10, 60_000)
	e.del(keys[4], p2+1_000_000, p2+3*c.spanMS+600_000)
	var ents []*Entity
	for i, key := range keys {
		ent := e.key(key)
		if i%3 == 0 {
			e.evictTail(ent)
		}
		ents = append(ents, ent)
	}
	return ents, w
}

// TestCursorReadsLikeSeries: reading many series through one cursor gives
// what a View.Series of each gives, forward with header answers and in
// reverse, in version order and backwards, on an OLTP view with some
// tails evicted, on a reader view and on a lease taken before a seal.
func TestCursorReadsLikeSeries(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	ents, w := cursorData(e, 12)
	ranges := [][2]int64{{minTime, maxTime}, {w + 1_000_000, c.Partition(w) + c.partMS + 4*c.spanMS + 100_000}}
	check := func(what string, v *View) {
		t.Helper()
		want := map[uint64][][]string{}
		for _, ent := range ents {
			for _, r := range ranges {
				want[ent.Version] = append(want[ent.Version], readLines(t, v.Series, ent, r[0], r[1]))
			}
		}
		for ri, r := range ranges {
			for _, order := range []string{"forward", "backward"} {
				list := slices.Clone(ents)
				if order == "backward" {
					slices.Reverse(list)
				}
				cu := v.Cursor(list, r[0], r[1])
				for _, ent := range list {
					got := readLines(t, cu.Series, ent, r[0], r[1])
					if fmt.Sprint(got) != fmt.Sprint(want[ent.Version][ri]) {
						t.Errorf("%s, %s, range %d, entity %d:\n got %v\nwant %v", what, order, ri, ent.Version, got, want[ent.Version][ri])
					}
				}
				cu.Close()
			}
		}
	}
	oltp, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	defer oltp.Close()
	check("oltp", oltp)
	rv, err := c.NewView(e.st, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rv.Close()
	check("reader", rv)
	lease := e.st.Snapshot()
	defer e.st.Release(lease)
	e.seal(c)
	lv, err := c.NewView(e.st.At(lease), ReadOpts{Analytic: true, AsOf: lease.Created})
	if err != nil {
		t.Fatal(err)
	}
	defer lv.Close()
	check("lease before a seal", lv)
}

// TestCursorSharesHeaderIterators: one cursor opens one header iterator
// per partition, needs no seek between entities whose headers follow each
// other, and reopens an iterator for an entity below the previous one.
func TestCursorSharesHeaderIterators(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	ents, _ := sealedKeys(e, 30)
	v, err := c.NewView(nil, ReadOpts{Analytic: true})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	read := func(list []*Entity) readWork {
		t.Helper()
		var work []readWork
		work = workOf(collectWork(func() {
			cu := v.Cursor(list, minTime, maxTime)
			defer cu.Close()
			for _, ent := range list {
				if err := cu.Series(ent, minTime, maxTime, false, nil, func(*tscodec.Header) bool { return true }, func(*tscodec.Header, *tscodec.Block) error { return nil }); err != nil {
					t.Fatal(err)
				}
			}
		}), "cursor")
		if len(work) != 1 {
			t.Fatalf("%d cursor reports", len(work))
		}
		return work[0]
	}
	fw := read(ents)
	if fw.iters != 2 || fw.seeks != 2 || fw.keys != 30*5 {
		t.Errorf("forward over 30 keys in 2 partitions: %+v, want 2 iterators, 2 seeks, 150 headers", fw)
	}
	back := slices.Clone(ents)
	slices.Reverse(back)
	bw := read(back)
	if bw.iters != 2*30 || bw.keys != 30*5 {
		t.Errorf("backward over 30 keys: %+v, want an iterator per key and partition", bw)
	}
}

var errEnough = errors.New("enough")

// TestCursorReverseStopsEarly: a reverse read that stops at its first
// block reads the headers of the newest partition only.
func TestCursorReverseStopsEarly(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	ents, _ := sealedKeys(e, 10)
	ent := ents[3]
	v, err := c.NewView(nil, ReadOpts{})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	read := func(stop bool) (blocks int, wk readWork) {
		t.Helper()
		work := workOf(collectWork(func() {
			err := v.Series(ent, minTime, maxTime, true, nil, nil, func(*tscodec.Header, *tscodec.Block) error {
				blocks++
				if stop {
					return errEnough
				}
				return nil
			})
			if !errors.Is(err, errEnough) && err != nil {
				t.Fatal(err)
			}
		}), "cursor")
		if len(work) != 1 {
			t.Fatalf("%d cursor reports", len(work))
		}
		return blocks, work[0]
	}
	all, full := read(false)
	one, early := read(true)
	if all != 5 || one != 1 {
		t.Fatalf("%d blocks in all, %d before the stop", all, one)
	}
	if full.iters != 2 || early.iters != 1 || early.keys != 2 {
		t.Errorf("reverse read: %+v in full, %+v when it stops at the first block; want both partitions, then the newest alone", full, early)
	}
}

// TestCursorHeadPass: when more than 16 of a cursor's entities lack a
// complete tail, their head rows come from one pass over the head, and
// the reads match per-series reads; with nildb.ts-cache-mb too small for
// their head rows each skip-scans instead.
func TestCursorHeadPass(t *testing.T) {
	for _, small := range []bool{false, true} {
		t.Run(fmt.Sprintf("small cache %v", small), func(t *testing.T) {
			e := newEnvCfg(t, func(cfg *config.Config) {
				if small {
					cfg.TSCacheMB = 1
				}
			})
			c := e.redis()
			// 60 keys of 50 head rows: 3,000 rows at 128 bytes pass a
			// quarter of 1 MiB.
			ents, _ := cursorData(e, 60)
			for _, ent := range ents {
				e.evictTail(ent)
			}
			for _, mode := range []string{"oltp", "reader"} {
				var v *View
				var err error
				if mode == "oltp" {
					v, err = c.NewView(nil, ReadOpts{})
				} else {
					v, err = c.NewView(e.st, ReadOpts{Analytic: true})
				}
				if err != nil {
					t.Fatal(err)
				}
				want := map[uint64][]string{}
				for _, ent := range ents {
					want[ent.Version] = readLines(t, v.Series, ent, minTime, maxTime)
				}
				work := collectWork(func() {
					cu := v.Cursor(ents, minTime, maxTime)
					defer cu.Close()
					for _, ent := range ents {
						if got := readLines(t, cu.Series, ent, minTime, maxTime); fmt.Sprint(got) != fmt.Sprint(want[ent.Version]) {
							t.Errorf("%s, entity %d:\n got %v\nwant %v", mode, ent.Version, got, want[ent.Version])
						}
					}
				})
				passes, heads := len(workOf(work, "pass")), len(workOf(work, "head"))
				switch {
				case !small && (passes != 1 || heads != len(ents)):
					// Each entity's reverse read comes after its forward
					// read used its pass rows, so it skip-scans.
					t.Errorf("%s: %d passes and %d skip-scans, want one pass and one skip-scan per entity", mode, passes, heads)
				case small && (passes != 0 || heads != 2*len(ents)):
					t.Errorf("%s with a small cache: %d passes and %d skip-scans, want two skip-scans per entity", mode, passes, heads)
				}
				v.Close()
			}
		})
	}
}
