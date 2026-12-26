package tsstore

import (
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/config"
	"github.com/nil68657/nildb/internal/keyenc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
)

// BenchmarkLabelQuery times Collection.Query over 40,000 TS.* keys with
// 12 labels each, the label shape the RedisTimeSeries fork of TSBS loads
// at scale 4,000, for the fork's three filter shapes
// (ts-performance-phase2.md 3.4 and 4.1). The store has the server's
// default block cache (512 MiB) and its memtables are flushed before the
// timing, so the label entries come from SST blocks in the cache, as on a
// server after its load; with the 8 MiB cache of the other tests the
// 64 KiB blocks of the ts family keep falling out of it. Each shape runs
// five plans:
//   - "leapfrog": Query over the store's label index entries (queryPlan
//     without the in-memory lists), the path of readers inside EXEC;
//   - "intersect": the leapfrog alone, without the version-map and label
//     checks of liveRefs;
//   - "b2": Query as tscmd calls it outside EXEC (a nil reader), which
//     intersects the in-memory lists (B2, labelIndex) and then runs
//     liveRefs;
//   - "b2-intersect": the in-memory intersection alone;
//   - "phase1": the plan Query had before the leapfrog (scanQuery).
//
// Besides ns/op each run reports the keys (or versions, for the two
// intersections) it returned, and per query the label index entries and
// seeks of the store plans, or the versions copied and the searches of
// the in-memory ones.
//
// Section 3.4 built B2 because a leapfrog query here took more than
// 100 µs: cpu-max-all-8 took about 198 µs on 2026-10-21. Section 3.7
// keeps B2 when "b2" is at least 20% faster than "leapfrog" on two of the
// three shapes and the lists hold at most 16 MiB. The in-memory plans
// report as lists-MiB the heap of a copy of the lists built from the
// loaded keys (TestLabelIndexMemory asserts the bound).
func BenchmarkLabelQuery(b *testing.B) {
	e := newServerCacheEnv(b)
	c := e.redis()
	const hosts = 4000
	loadTSBSKeys(e, hosts)
	for _, cf := range []store.CF{store.CFMeta, store.CFTS} {
		if err := e.st.Flush(cf); err != nil {
			b.Fatal(err)
		}
	}
	host := func(rng *rand.Rand) string { return "host_" + strconv.Itoa(rng.IntN(hosts)) }
	shapes := []struct {
		name  string
		exprs func(rng *rand.Rand) []string
	}{
		{"single-groupby-1-1-1", func(rng *rand.Rand) []string {
			return []string{"measurement=cpu", "fieldname=usage_user", "hostname=" + host(rng)}
		}},
		{"cpu-max-all-1", func(rng *rand.Rand) []string {
			return []string{"measurement=cpu", "hostname=" + host(rng)}
		}},
		{"cpu-max-all-8", func(rng *rand.Rand) []string {
			hs := make([]string, 8)
			for i := range hs {
				hs[i] = host(rng)
			}
			return []string{"measurement=cpu", "hostname=(" + strings.Join(hs, ",") + ")"}
		}},
	}
	heap := labelIndexHeap(func() *labelIndex {
		x := &labelIndex{}
		for _, ent := range c.entities() {
			x.add(ent.Version, ent.Attributes().Labels)
		}
		return x
	})
	plans := []struct {
		name string
		mem  bool // reads the in-memory lists
		run  func(f []Matcher) (int, labelWork, error)
	}{
		{"leapfrog", false, func(f []Matcher) (int, labelWork, error) {
			refs, w, err := c.queryPlan(e.st, 0, f, e.nowMS(), false)
			return len(refs), w, err
		}},
		{"intersect", false, func(f []Matcher) (int, labelWork, error) {
			var w labelWork
			vers, err := c.intersect(e.st, f, &w)
			return len(vers), w, err
		}},
		{"b2", true, func(f []Matcher) (int, labelWork, error) {
			refs, w, err := c.query(nil, 0, f, e.nowMS())
			return len(refs), w, err
		}},
		{"b2-intersect", true, func(f []Matcher) (int, labelWork, error) {
			var w labelWork
			vers, err := c.labels.intersect(f, &w)
			return len(vers), w, err
		}},
		{"phase1", false, func(f []Matcher) (int, labelWork, error) {
			refs, w, err := c.scanQuery(nil, 0, f, e.nowMS())
			return len(refs), w, err
		}},
	}
	for _, sh := range shapes {
		// Draw the hosts before timing, the same draws for every plan.
		rng := rand.New(rand.NewPCG(4, 1))
		filters := make([][]Matcher, 256)
		for i := range filters {
			var exprs [][]byte
			for _, x := range sh.exprs(rng) {
				exprs = append(exprs, []byte(x))
			}
			f, err := ParseFilter(exprs)
			if err != nil {
				b.Fatal(err)
			}
			filters[i] = f
		}
		for _, p := range plans {
			b.Run(sh.name+"/"+p.name, func(b *testing.B) {
				var work labelWork
				keys, i := 0, 0
				for b.Loop() {
					n, w, err := p.run(filters[i%len(filters)])
					if err != nil {
						b.Fatal(err)
					}
					if n == 0 {
						b.Fatalf("%v matched no key", filters[i%len(filters)])
					}
					work.entries += w.entries
					work.seeks += w.seeks
					work.scanned += w.scanned
					work.probes += w.probes
					keys += n
					i++
				}
				n := float64(b.N)
				if p.mem {
					b.ReportMetric(float64(work.scanned)/n, "scanned/op")
					b.ReportMetric(float64(work.probes)/n, "probes/op")
					b.ReportMetric(float64(heap)/(1<<20), "lists-MiB")
				} else {
					b.ReportMetric(float64(work.entries)/n, "entries/op")
					b.ReportMetric(float64(work.seeks)/n, "seeks/op")
				}
				b.ReportMetric(float64(keys)/n, "keys/op")
			})
		}
	}
}

// newServerCacheEnv is newEnv with the block caches of a server's default
// configuration.
func newServerCacheEnv(b *testing.B) *env {
	b.Helper()
	clock := &config.OffsetClock{}
	e := &env{t: b, dir: b.TempDir(), fsync: store.FsyncNo, clock: clock, cfg: quietConfig(clock)}
	sc := storeConfig(e.dir, e.fsync, clock)
	def := config.Default()
	sc.BlockCacheBytes, sc.AnalyticsCacheBytes = def.BlockCacheBytes(), def.AnalyticsCacheBytes()
	st, err := store.Open(sc)
	if err != nil {
		b.Fatalf("store.Open: %v", err)
	}
	e.openOn(st)
	b.Cleanup(e.close)
	return e
}

// scanQuery is the plan Query had in phase 1, kept as the benchmark's
// baseline: it reads every label index entry of the positive matcher
// with the fewest listed values, the first one on a tie, and checks each
// candidate with liveRefs.
func (c *Collection) scanQuery(r store.Reader, db uint8, f []Matcher, nowMS int64) ([]KeyRef, labelWork, error) {
	var w labelWork
	if r == nil {
		r = c.s.st
	}
	var pick *Matcher
	for i := range f {
		m := &f[i]
		if (m.Op == MatchEq || m.Op == MatchIn) && (pick == nil || len(m.Values) < len(pick.Values)) {
			pick = m
		}
	}
	if pick == nil {
		return nil, w, ErrNoMatcher
	}
	seen := make(map[uint64]bool)
	var vers []uint64
	for _, val := range pick.Values {
		p := layout.TSLabelPrefix(nil, c.id, pick.Name, val)
		it := r.Iter(store.CFTS, p, keyenc.Next(p), store.IterOpts{FillCache: true})
		w.seeks++
		for it.SeekToFirst(); it.Valid(); it.Next() {
			w.entries++
			k := it.Key()
			if len(k) != len(p)+8 {
				continue
			}
			if ver := binary.BigEndian.Uint64(k[len(p):]); !seen[ver] {
				seen[ver] = true
				vers = append(vers, ver)
			}
		}
		err := it.Err()
		it.Close()
		if err != nil {
			return nil, w, err
		}
	}
	slices.Sort(vers)
	refs, err := c.liveRefs(r, db, vers, f, nowMS)
	return refs, w, err
}
