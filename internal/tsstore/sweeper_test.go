package tsstore

import (
	"testing"

	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
)

// entityKeys counts the E, T, L, R and r records of version ver.
func (e *env) entityKeys(c *Collection, ver uint64, labels []Label) int {
	e.t.Helper()
	n := 0
	for _, k := range [][]byte{layout.TSEntityKey(nil, c.id, ver), layout.TSStatsKey(nil, c.id, ver), layout.TSRuleDstKey(nil, c.id, ver)} {
		if _, ok, _ := e.st.Get(store.CFTS, k); ok {
			n++
		}
	}
	for _, k := range keyLabelKeys(c.id, ver, labels) {
		if _, ok, _ := e.st.Get(store.CFTS, k); ok {
			n++
		}
	}
	return n
}

func TestSweepRetentionParts(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	e.create("r", Attrs{Dup: DupLast, Retention: 3600_000})
	for i := range 360 {
		e.mustAdd("r", w+int64(i)*60_000, float64(i))
	}
	e.seal(c)
	ent := e.key("r")
	before := e.series(c, ent, minTime, maxTime)
	if n := len(e.headersOf(c, ent.Version)); n != 6 {
		t.Fatalf("%d parts, want 6", n)
	}
	st, err := e.ts.Sweep(c.Coll)
	if err != nil {
		t.Fatal(err)
	}
	// last = w + 359 min; bound = w + 299 min: parts of hours 0 to 3 end
	// below it, the fifth (hour 4, up to minute 299) does not.
	if st.Chunks != 4 {
		t.Fatalf("Sweep = %+v, want 4 parts", st)
	}
	if n := len(e.headersOf(c, ent.Version)); n != 2 {
		t.Fatalf("%d parts left, want 2", n)
	}
	if got := e.series(c, ent, minTime, maxTime); !samplesEqual(got, before) {
		t.Fatalf("the sweep changed the clamped series: %d samples, before %d", len(got), len(before))
	}
	if in := ent.Info(); in.SealedParts != 2 || in.SealedRows != 120 || in.First != w+240*60_000 {
		t.Errorf("Info after the sweep %+v", in)
	}
	e.reopen()
	c = e.redis()
	if in := e.key("r").Info(); in.SealedParts != 2 || in.SealedRows != 120 {
		t.Errorf("Info after reopen %+v", in)
	}
}

func TestSweepDeadKeys(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	w := e.windowStart(c)
	labels := []Label{{Name: []byte("host"), Value: []byte("a")}, {Name: []byte("dc"), Value: []byte("x")}}
	for _, k := range []string{"del", "exp", "f1", "keep"} {
		e.create(k, Attrs{Dup: DupLast, Labels: labels})
		for i := range 10 {
			e.mustAdd(k, w+int64(i)*1000, float64(i))
		}
	}
	vers := map[string]uint64{}
	for _, k := range []string{"del", "exp", "f1", "keep"} {
		vers[k] = e.key(k).Version
	}
	src, dst := e.key("del"), e.key("keep")
	if err := e.run(keyLocks(c, "del", "keep"), func(wc *WriteCtx) error {
		c.PutRule(wc, Rule{Src: src.Version, Dst: dst.Version, Agg: 1, Bucket: 1000, Current: minTime})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	e.seal(c)
	e.mustAdd("del", w+20_000, 1) // an unsealed head row of a key about to die
	e.redisDel(0, "del")
	e.redisExpire(0, "exp", e.nowMS()-1)
	st, err := e.ts.Sweep(c.Coll)
	if err != nil {
		t.Fatal(err)
	}
	if st.Entities != 2 || st.Labels != 4 || st.Chunks != 2 {
		t.Fatalf("Sweep = %+v", st)
	}
	for _, k := range []string{"del", "exp"} {
		if n := e.entityKeys(c, vers[k], labels); n != 0 {
			t.Errorf("%s: %d records left", k, n)
		}
		if len(e.headersOf(c, vers[k])) != 0 {
			t.Errorf("%s: parts left", k)
		}
		if c.entity(vers[k]) != nil {
			t.Errorf("%s: entity still cached", k)
		}
	}
	if rules, _ := c.scanRules(e.st, vers["del"]); len(rules) != 0 {
		t.Errorf("rules of a dead source left: %v", rules)
	}
	if n := e.entityKeys(c, vers["keep"], labels); n != 4 {
		t.Errorf("keep: %d records, want E, T and two labels", n)
	}
	e.seal(c)
	if n := e.headRows(c); n != 0 {
		t.Errorf("%d head rows of the dead key after a seal", n)
	}

	e.redisFlushDB(0)
	if st, err := e.ts.Sweep(c.Coll); err != nil || st.Entities != 2 {
		t.Fatalf("Sweep after FLUSHDB = %+v, %v", st, err)
	}
	lo, hi := layout.TSCollBounds(c.id)
	if n := e.tsKeys(lo, hi); n != 1 {
		t.Errorf("%d ts keys after FLUSHDB and a sweep, want the epoch alone", n)
	}
	f, _ := ParseFilter([][]byte{[]byte("host=a")})
	if refs, _ := c.Query(e.st, 0, f, e.nowMS()); len(refs) != 0 {
		t.Errorf("Query after FLUSHDB: %v", refs)
	}
}
