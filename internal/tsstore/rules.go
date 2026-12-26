package tsstore

import (
	"encoding/binary"

	"github.com/nil68657/nildb/internal/keyenc"
	"github.com/nil68657/nildb/internal/layout"
	"github.com/nil68657/nildb/internal/store"
)

// Compaction rules (design 3.8). tsstore keeps the records; tscmd runs
// them: on TS.ADD to a source it reads Rules, aggregates the closed
// bucket with tsagg, writes the destination with AddSample and moves
// Current with PutRule.
//
//	| coll | 'R' | src (8) | dst (8) |  ->  | aggregator (1) | bucket ms (8) | align ms (8) | current bucket start (8) |
//	| coll | 'r' | dst (8) |            ->  | src (8) |

// Rule is one TS.CREATERULE.
type Rule struct {
	Src, Dst uint64
	Agg      uint8 // tsagg.Kind
	Bucket   int64
	Align    int64
	Current  int64 // start of the open bucket; math.MinInt64 before the first sample
}

func encodeRule(r Rule) []byte {
	b := []byte{r.Agg}
	b = binary.BigEndian.AppendUint64(b, uint64(r.Bucket))
	b = binary.BigEndian.AppendUint64(b, uint64(r.Align))
	return binary.BigEndian.AppendUint64(b, uint64(r.Current))
}

func decodeRule(src, dst uint64, v []byte) (Rule, error) {
	if len(v) != 25 {
		return Rule{}, corrupt("rule of %d bytes", len(v))
	}
	return Rule{
		Src: src, Dst: dst, Agg: v[0],
		Bucket:  int64(binary.BigEndian.Uint64(v[1:])),
		Align:   int64(binary.BigEndian.Uint64(v[9:])),
		Current: int64(binary.BigEndian.Uint64(v[17:])),
	}, nil
}

// Rules returns the rules whose source is src, ordered by destination.
func (c *Collection) Rules(r store.Reader, src *Entity) ([]Rule, error) {
	if r == nil {
		r = c.s.st
	}
	if !isTxn(r) && !src.hasRules.Load() {
		return nil, nil
	}
	return c.scanRules(r, src.Version)
}

// scanRules reads the rules whose source is src through r.
func (c *Collection) scanRules(r store.Reader, src uint64) ([]Rule, error) {
	p := layout.TSRuleKey(nil, c.id, src, 0)[:13]
	it := r.Iter(store.CFTS, p, keyenc.Next(p), store.IterOpts{FillCache: true})
	defer it.Close()
	var out []Rule
	for it.SeekToFirst(); it.Valid(); it.Next() {
		k := it.Key()
		if len(k) != 21 {
			continue
		}
		rule, err := decodeRule(src, binary.BigEndian.Uint64(k[13:]), it.Value())
		if err != nil {
			return nil, err
		}
		out = append(out, rule)
	}
	return out, it.Err()
}

// SourceOf returns the rule that writes into dst.
func (c *Collection) SourceOf(r store.Reader, dst *Entity) (Rule, bool, error) {
	if r == nil {
		r = c.s.st
	}
	if !isTxn(r) && !dst.isDest.Load() {
		return Rule{}, false, nil
	}
	v, ok, err := r.Get(store.CFTS, layout.TSRuleDstKey(nil, c.id, dst.Version))
	if err != nil || !ok {
		return Rule{}, false, err
	}
	if len(v) != 8 {
		return Rule{}, false, corrupt("rule source of %d bytes", len(v))
	}
	src := binary.BigEndian.Uint64(v)
	rv, ok, err := r.Get(store.CFTS, layout.TSRuleKey(nil, c.id, src, dst.Version))
	if err != nil || !ok {
		return Rule{}, false, err
	}
	rule, err := decodeRule(src, dst.Version, rv)
	return rule, err == nil, err
}

// PutRule writes rule, creating it or moving its Current.
func (c *Collection) PutRule(w *WriteCtx, rule Rule) {
	defer w.flushNoHooks()
	w.Txn.Put(store.CFTS, layout.TSRuleKey(nil, c.id, rule.Src, rule.Dst), encodeRule(rule))
	w.Txn.Put(store.CFTS, layout.TSRuleDstKey(nil, c.id, rule.Dst), binary.BigEndian.AppendUint64(nil, rule.Src))
	w.addFn(c.s, func() {
		if e := c.entity(rule.Src); e != nil {
			e.hasRules.Store(true)
		}
		if e := c.entity(rule.Dst); e != nil {
			e.isDest.Store(true)
		}
	})
}

// DeleteRule removes the rule from src to dst and reports whether it
// existed.
func (c *Collection) DeleteRule(w *WriteCtx, src, dst uint64) (bool, error) {
	defer w.flushNoHooks()
	r := w.reader(c.s)
	_, ok, err := r.Get(store.CFTS, layout.TSRuleKey(nil, c.id, src, dst))
	if err != nil || !ok {
		return false, err
	}
	w.Txn.Delete(store.CFTS, layout.TSRuleKey(nil, c.id, src, dst))
	w.Txn.Delete(store.CFTS, layout.TSRuleDstKey(nil, c.id, dst))
	w.addFn(c.s, func() {
		if e := c.entity(dst); e != nil {
			e.isDest.Store(false)
		}
		if e := c.entity(src); e != nil {
			rules, err := c.scanRules(c.s.st, src)
			e.hasRules.Store(err != nil || len(rules) > 0)
		}
	})
	return true, nil
}
