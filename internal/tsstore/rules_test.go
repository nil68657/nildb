package tsstore

import (
	"math"
	"testing"
)

func TestRuleRecords(t *testing.T) {
	e := newEnv(t)
	c := e.redis()
	src, dst, other := e.create("src", Attrs{}), e.create("dst", Attrs{}), e.create("other", Attrs{})
	if rules, err := c.Rules(e.st, src); err != nil || len(rules) != 0 {
		t.Fatalf("Rules before any rule = %v, %v", rules, err)
	}
	rule := Rule{Src: src.Version, Dst: dst.Version, Agg: 2, Bucket: 60_000, Align: 5, Current: math.MinInt64}
	if err := e.run(keyLocks(c, "src", "dst"), func(w *WriteCtx) error {
		c.PutRule(w, rule)
		c.PutRule(w, Rule{Src: src.Version, Dst: other.Version, Agg: 1, Bucket: 1000, Current: math.MinInt64})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rules, err := c.Rules(e.st, src)
	if err != nil || len(rules) != 2 || rules[0] != rule {
		t.Fatalf("Rules = %+v, %v", rules, err)
	}
	if got, ok, err := c.SourceOf(e.st, dst); err != nil || !ok || got != rule {
		t.Fatalf("SourceOf = %+v %v %v", got, ok, err)
	}
	if _, ok, _ := c.SourceOf(e.st, src); ok {
		t.Error("the source has a source")
	}
	// Moving Current rewrites the record.
	rule.Current = 120_000
	if err := e.run(keyLocks(c, "src"), func(w *WriteCtx) error { c.PutRule(w, rule); return nil }); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := c.SourceOf(e.st, dst); got.Current != 120_000 {
		t.Errorf("Current = %d after PutRule", got.Current)
	}
	var deleted bool
	if err := e.run(keyLocks(c, "src", "dst"), func(w *WriteCtx) error {
		var err error
		deleted, err = c.DeleteRule(w, src.Version, dst.Version)
		return err
	}); err != nil || !deleted {
		t.Fatalf("DeleteRule = %v, %v", deleted, err)
	}
	if err := e.run(keyLocks(c, "src", "dst"), func(w *WriteCtx) error {
		var err error
		deleted, err = c.DeleteRule(w, src.Version, dst.Version)
		return err
	}); err != nil || deleted {
		t.Fatalf("second DeleteRule = %v, %v", deleted, err)
	}
	if _, ok, _ := c.SourceOf(e.st, dst); ok {
		t.Error("SourceOf after DeleteRule")
	}
	if rules, _ := c.Rules(e.st, src); len(rules) != 1 || rules[0].Dst != other.Version {
		t.Errorf("Rules after DeleteRule = %+v", rules)
	}
	e.reopen()
	c = e.redis()
	if rules, _ := c.Rules(e.st, e.key("src")); len(rules) != 1 {
		t.Errorf("Rules after reopen = %+v", rules)
	}
	if !e.key("other").isDest.Load() {
		t.Error("the destination flag was not reloaded")
	}
	// The TS.ADD page applies IGNORE only to a series that is not a
	// compaction destination.
	e.mustAdd("other", 1000, 5)
	if res, err := e.add("other", 1000, 5, DupLast); err != nil || res.Ignored {
		t.Errorf("a rule destination ignored a sample: %+v %v", res, err)
	}
}
