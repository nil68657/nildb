package tsstore

import (
	"cmp"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/nil68657/nildb/internal/catalog"
	"github.com/nil68657/nildb/internal/store"
	"github.com/nil68657/nildb/internal/tscodec"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// modelKey is the property test's model of one TS.* key: its samples.
type modelKey struct {
	vals map[int64]float64
}

func (m *modelKey) sorted(from, to int64) []sample {
	var out []sample
	for ts, v := range m.vals {
		if ts >= from && ts <= to {
			out = append(out, sample{ts, v})
		}
	}
	slices.SortFunc(out, func(a, b sample) int { return cmp.Compare(a.ts, b.ts) })
	return out
}

func (m *modelKey) last() (int64, bool) {
	var last int64
	ok := false
	for ts := range m.vals {
		if !ok || ts > last {
			last, ok = ts, true
		}
	}
	return last, ok
}

// modelEnt is the model of one collection entity: rows in insertion
// order, which at equal times is (cmdseq, row) order.
type modelEnt struct {
	rows []sample
}

func (m *modelEnt) sorted(from, to int64) []sample {
	var out []sample
	for _, r := range m.rows {
		if r.ts >= from && r.ts <= to {
			out = append(out, r)
		}
	}
	slices.SortStableFunc(out, func(a, b sample) int { return cmp.Compare(a.ts, b.ts) })
	return out
}

// TestPropertyTailsHeadAndModel runs random writes, late rows,
// duplicates under every policy, delete markers, seals and reopens on a
// TS.* collection and an ordinary time-series collection. After every
// operation Series through tails equals Series through a head scan on
// the same snapshot, and both equal the model. The clock moves at least
// 3 s per operation, so cmdseq values cross the 2^21 µs boundary at
// which a packed cmdseq << 32 | row would wrap.
func TestPropertyTailsHeadAndModel(t *testing.T) {
	e := newEnv(t)
	seed := uint64(11)
	if v, err := strconv.ParseUint(os.Getenv("TSSTORE_SEED"), 10, 64); err == nil {
		seed = v
	}
	rng := rand.New(rand.NewPCG(seed, 7))
	ops := 300
	if testing.Short() || raceEnabled {
		ops = 120
	}
	if v, err := strconv.Atoi(os.Getenv("TSSTORE_OPS")); err == nil {
		ops = v
	}
	c := e.redis()
	coll := e.collection("prop.m", catalog.TimeSeriesOptions{TimeField: "t", MetaField: "m", SpanSeconds: 600})
	vField := func() uint32 { id, _ := coll.Fields().ID("v"); return id }

	keys := []string{"a", "b", "c"}
	model := map[string]*modelKey{}
	for _, k := range keys {
		model[k] = &modelKey{vals: map[int64]float64{}}
		e.create(k, Attrs{Dup: DupLast})
	}
	metas := []bson.D{
		{{Key: "host", Value: "h1"}, {Key: "dc", Value: "x"}},
		{{Key: "host", Value: "h2"}, {Key: "dc", Value: "x"}},
		{{Key: "host", Value: "h3"}},
	}
	cm := make([]*modelEnt, len(metas))
	for i := range cm {
		cm[i] = &modelEnt{}
	}
	base := e.nowMS()
	clockTS := base
	next := func() int64 {
		clockTS += int64(rng.IntN(90_000) + 1)
		return clockTS
	}
	policies := []DupPolicy{0, DupBlock, DupFirst, DupLast, DupMin, DupMax, DupSum}
	collEnt := func(i int) *Entity {
		d := metas[i]
		if rng.IntN(2) == 0 {
			d = slices.Clone(d)
			slices.Reverse(d) // field order must not matter
		}
		meta, _ := bson.Marshal(d)
		cv, _ := canonValue(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: meta})
		canon := canonBytes(cv)
		coll.emu.RLock()
		defer coll.emu.RUnlock()
		for _, x := range coll.byHash[metaHash(canon)] {
			return x
		}
		return nil
	}

	var trace []string
	check := func(op int, what string) {
		t.Helper()
		trace = append(trace, fmt.Sprintf("%d %s", op, what))
		defer func() {
			if t.Failed() {
				for _, l := range trace {
					t.Log(l)
				}
			}
		}()
		v, err := c.NewView(nil, ReadOpts{})
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			ent := e.key(k)
			v.forceHead = false
			tail := readSamples(t, v, ent, minTime, maxTime)
			v.forceHead = true
			head := readSamples(t, v, ent, minTime, maxTime)
			want := model[k].sorted(minTime, maxTime)
			if !samplesEqual(tail, head) || !samplesEqual(tail, want) {
				t.Fatalf("op %d (%s) key %s:\n tail %v\n head %v\n want %v", op, what, k, tail, head, want)
			}
			if last, ok := model[k].last(); ok {
				if ts, val, has := ent.Last(); !has || ts != last || !sameFloat(val, model[k].vals[last]) {
					t.Fatalf("op %d (%s) key %s: Last = %d %v %v, want %d %v", op, what, k, ts, val, has, last, model[k].vals[last])
				}
			}
		}
		v.Close()
		cv, err := coll.NewView(nil, ReadOpts{})
		if err != nil {
			t.Fatal(err)
		}
		defer cv.Close()
		for i := range metas {
			ent := collEnt(i)
			if ent == nil {
				if len(cm[i].rows) != 0 {
					t.Fatalf("op %d: entity %d missing", op, i)
				}
				continue
			}
			read := func(force bool) []sample {
				cv.forceHead = force
				var out []sample
				f := vField()
				if err := cv.Series(ent, minTime, maxTime, false, []uint32{f}, nil, func(_ *tscodec.Header, b *tscodec.Block) error {
					for r := range b.N {
						out = append(out, sample{b.Time[r], columnFloat(&b.Cols[0], r)})
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				return out
			}
			tail, head := read(false), read(true)
			want := cm[i].sorted(minTime, maxTime)
			if !samplesEqual(tail, head) || !samplesEqual(tail, want) {
				t.Fatalf("op %d (%s) entity %d:\n tail %v\n head %v\n want %v", op, what, i, tail, head, want)
			}
		}
	}

	for op := range ops {
		e.advance(3*time.Second + time.Duration(rng.IntN(2000))*time.Millisecond)
		var what string
		switch r := rng.IntN(100); {
		case r < 40: // in-order or late TS.ADD
			k := keys[rng.IntN(len(keys))]
			ts := next()
			if rng.IntN(4) == 0 {
				ts -= int64(rng.IntN(3 * 3600_000))
			}
			if rng.IntN(5) == 0 {
				if l, ok := model[k].last(); ok {
					ts = l - int64(rng.IntN(3))*30_000 // likely an existing timestamp
				}
			}
			val := float64(rng.IntN(100))
			pol := policies[rng.IntN(len(policies))]
			what = fmt.Sprintf("add %s %d %v %v", k, ts, val, pol)
			_, err := e.add(k, ts, val, pol)
			old, exists := model[k].vals[ts]
			eff := pol
			if eff == 0 {
				eff = DupLast
			}
			switch {
			case !exists:
				if err != nil {
					t.Fatalf("op %d %s: %v", op, what, err)
				}
				model[k].vals[ts] = val
			case eff == DupBlock:
				if !errors.Is(err, ErrDuplicate) {
					t.Fatalf("op %d %s: err %v, want ErrDuplicate", op, what, err)
				}
			default:
				if err != nil {
					t.Fatalf("op %d %s: %v", op, what, err)
				}
				switch eff {
				case DupLast:
					model[k].vals[ts] = val
				case DupMin:
					model[k].vals[ts] = min(old, val)
				case DupMax:
					model[k].vals[ts] = max(old, val)
				case DupSum:
					model[k].vals[ts] = old + val
				}
			}
		case r < 65: // DOC.INSERT, possibly late or at an existing time
			i := rng.IntN(len(metas))
			ts := next()
			if rng.IntN(4) == 0 {
				ts -= int64(rng.IntN(3 * 3600_000))
			}
			if rng.IntN(5) == 0 && len(cm[i].rows) > 0 {
				ts = cm[i].rows[rng.IntN(len(cm[i].rows))].ts
			}
			val := float64(rng.IntN(1000))
			d := slices.Clone(metas[i])
			if rng.IntN(2) == 0 {
				slices.Reverse(d)
			}
			what = fmt.Sprintf("insert %d %d %v", i, ts, val)
			e.insert(coll, mkDoc(t, bson.D{{Key: "t", Value: dateMS(ts)}, {Key: "m", Value: d}, {Key: "v", Value: val}}))
			cm[i].rows = append(cm[i].rows, sample{ts, val})
		case r < 75: // TS.DEL
			k := keys[rng.IntN(len(keys))]
			from := base + int64(rng.IntN(int(clockTS-base+1)))
			to := from + int64(rng.IntN(1800_000))
			what = fmt.Sprintf("del %s %d %d", k, from, to)
			n := e.del(k, from, to)
			want := int64(len(model[k].sorted(from, to)))
			if n != want {
				t.Fatalf("op %d %s: deleted %d, want %d", op, what, n, want)
			}
			for ts := range model[k].vals {
				if ts >= from && ts <= to {
					delete(model[k].vals, ts)
				}
			}
		case r < 82: // DOC.DELETE of one entity's range
			i := rng.IntN(len(metas))
			ent := collEnt(i)
			if ent == nil {
				continue
			}
			from := base + int64(rng.IntN(int(clockTS-base+1)))
			to := from + int64(rng.IntN(1800_000))
			what = fmt.Sprintf("docdel %d %d %d", i, from, to)
			var n int64
			if err := e.run([]store.LockKey{catalog.CollLock(coll.id, true)}, func(w *WriteCtx) error {
				var err error
				n, err = coll.DeleteRange(w, ent, from, to)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if want := int64(len(cm[i].sorted(from, to))); n != want {
				t.Fatalf("op %d %s: deleted %d, want %d", op, what, n, want)
			}
			cm[i].rows = slices.DeleteFunc(cm[i].rows, func(s sample) bool { return s.ts >= from && s.ts <= to })
		case r < 92: // a seal pass: the due windows, or every window
			open := rng.IntN(3) == 0
			what = fmt.Sprintf("seal open=%v", open)
			for _, x := range []*Collection{c, coll} {
				if _, err := e.ts.Seal(x.Coll, open); err != nil {
					t.Fatal(err)
				}
			}
		case r < 96:
			what = "reopen"
			e.reopen()
			c = e.redis()
			cc, _ := e.cat.Resolve("prop.m")
			coll, _ = e.ts.Collection(cc)
		default:
			what = "evict tails"
			for _, x := range []*Collection{c, coll} {
				for _, ent := range x.entities() {
					ent.mu.Lock()
					n := ent.dropTailLocked()
					ent.mu.Unlock()
					e.ts.cache.grew(-n)
				}
			}
		}
		check(op, what)
	}
}

func sameFloat(a, b float64) bool { return a == b || a != a && b != b }

func samplesEqual(a, b []sample) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ts != b[i].ts || !sameFloat(a[i].v, b[i].v) {
			return false
		}
	}
	return true
}
