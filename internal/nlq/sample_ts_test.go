package nlq

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/nil68657/nildb/internal/doc"
)

// fakeNilDB answers the commands Sample sends from canned rows, in RESP2
// or RESP3 shapes as go-redis decodes them, and records every command.
type fakeNilDB struct {
	resp3 bool
	sent  [][]string
	stats map[string][]any // DOC.STATS pairs per namespace
	find  func(ns string, args []string) []string
}

func (f *fakeNilDB) pairs(kv []any) any {
	if !f.resp3 {
		return kv
	}
	m := make(map[any]any, len(kv)/2)
	for i := 0; i < len(kv); i += 2 {
		v := kv[i+1]
		if sub, ok := v.([]any); ok && len(sub)%2 == 0 && len(sub) > 0 {
			if _, isKey := sub[0].(string); isKey {
				v = f.pairs(sub)
			}
		}
		m[kv[i]] = v
	}
	return m
}

func (f *fakeNilDB) do(_ context.Context, args ...any) (any, error) {
	strs := make([]string, len(args))
	for i, a := range args {
		strs[i] = fmt.Sprint(a)
	}
	f.sent = append(f.sent, strs)
	switch strs[0] {
	case "DOC.COLLECTIONS":
		return []any{"tsbs.cpu", "tsbs.hosts"}, nil
	case "DOC.STATS":
		return f.pairs(f.stats[strs[1]]), nil
	case "DOC.INDEXES":
		return []any{}, nil
	case "DOC.ALIAS":
		return f.pairs([]any{}), nil
	case "DOC.FIND":
		rows := make([]any, 0)
		for _, r := range f.find(strs[1], strs) {
			rows = append(rows, r)
		}
		if f.resp3 {
			return map[any]any{"cursor": map[any]any{"id": int64(0), "ns": strs[1], "firstBatch": rows}}, nil
		}
		return []any{int64(0), strs[1], rows}, nil
	}
	return nil, fmt.Errorf("unexpected command %v", strs)
}

// finds returns the DOC.FIND commands sent for ns.
func (f *fakeNilDB) finds(ns string) [][]string {
	var out [][]string
	for _, c := range f.sent {
		if c[0] == "DOC.FIND" && c[1] == ns {
			out = append(out, c)
		}
	}
	return out
}

func TestSampleTimeSeries(t *testing.T) {
	const watermark = int64(1_760_000_000_000)
	d := func(ms int64) string { return fmt.Sprintf(`{"$date":{"$numberLong":"%d"}}`, ms) }
	// Rows as DOC.FIND returns them: no _id, and each holds only some
	// of the measurement fields.
	r1 := `{"time":` + d(watermark-7200000) + `,"tags":{"hostname":"host_0"},"usage_user":{"$numberInt":"1"}}`
	r2 := `{"time":` + d(watermark-7200000) + `,"tags":{"hostname":"host_0"},"usage_system":{"$numberInt":"2"}}`
	r3 := `{"time":` + d(watermark-1000) + `,"tags":{"hostname":"host_1"},"usage_user":{"$numberInt":"3"}}`
	r4 := `{"time":` + d(watermark) + `,"tags":{"hostname":"host_1"},"usage_idle":{"$numberDouble":"4.5"}}`
	h1 := `{"_id":{"$numberInt":"1"},"name":"a"}`
	h2 := `{"_id":{"$numberInt":"2"},"region":"b"}`
	for _, resp3 := range []bool{false, true} {
		t.Run(fmt.Sprintf("resp3=%v", resp3), func(t *testing.T) {
			f := &fakeNilDB{resp3: resp3, stats: map[string][]any{
				"tsbs.cpu": {"ns", "tsbs.cpu", "count", int64(1000), "size", int64(0), "nindexes", int64(0),
					"indexSizes", []any{}, "created_ms", int64(1),
					"timeseries", []any{"timeField", "time", "metaField", "tags", "granularity", "seconds",
						"bucketSpanSeconds", int64(3600), "partitionSeconds", int64(86400), "expireAfterSeconds", nil,
						"entities", int64(2), "parts", int64(3), "headRows", int64(4), "watermark", watermark}},
				"tsbs.hosts": {"ns", "tsbs.hosts", "count", int64(2), "size", int64(0), "nindexes", int64(1),
					"indexSizes", []any{}, "created_ms", int64(1)},
			}}
			f.find = func(ns string, args []string) []string {
				if ns == "tsbs.hosts" {
					return []string{h1, h2}
				}
				if args[2] == "{}" {
					return []string{r1, r2, r3}
				}
				return []string{r3, r4} // the recent window repeats r3
			}
			s, err := Sample(context.Background(), f.do, "tsbs", SampleOptions{PerEnd: 5})
			if err != nil {
				t.Fatal(err)
			}

			cpu := f.finds("tsbs.cpu")
			if len(cpu) != 2 {
				t.Fatalf("DOC.FIND tsbs.cpu sent %d times: %v", len(cpu), cpu)
			}
			for _, c := range cpu {
				if slices.Contains(c, "SORT") {
					t.Errorf("a time-series read has SORT: %v", c)
				}
				if !slices.Equal(c[3:], []string{"LIMIT", "-5", "BATCH", "5"}) {
					t.Errorf("read options %v", c[3:])
				}
			}
			if cpu[0][2] != "{}" {
				t.Errorf("first read filter %s", cpu[0][2])
			}
			filter, err := doc.ParseEJSON([]byte(cpu[1][2]))
			if err != nil {
				t.Fatalf("second read filter %s: %v", cpu[1][2], err)
			}
			gte, err := filter.LookupErr("time", "$gte")
			if ms, ok := gte.DateTimeOK(); err != nil || !ok || ms != watermark-3600000 {
				t.Errorf("second read filter %s, want time >= watermark - 3600 s", cpu[1][2])
			}
			if keys, _ := filter.Elements(); len(keys) != 1 {
				t.Errorf("second read filter %s names more than the time field", cpu[1][2])
			}

			tb := s.Table("cpu")
			if tb == nil {
				t.Fatalf("no cpu table: %s", s.DDL())
			}
			if tb.Count != 1000 || tb.Sampled != 4 {
				t.Errorf("cpu: count %d, sampled %d; want 1000 and 4 (r1 to r4, r3 once)", tb.Count, tb.Sampled)
			}
			var paths []string
			for _, c := range tb.Columns {
				paths = append(paths, c.Path)
			}
			if want := []string{"tags.hostname", "time", "usage_idle", "usage_system", "usage_user"}; !slices.Equal(paths, want) {
				t.Errorf("cpu columns %v, want %v", paths, want)
			}

			hosts := f.finds("tsbs.hosts")
			if len(hosts) != 2 || !slices.Equal(hosts[0][2:5], []string{"{}", "SORT", `{"_id": 1}`}) || !slices.Equal(hosts[1][2:5], []string{"{}", "SORT", `{"_id": -1}`}) {
				t.Errorf("ordinary collection reads %v", hosts)
			}
			ht := s.Table("hosts")
			if ht == nil || ht.Sampled != 2 || ht.Columns[0].Path != "_id" {
				t.Errorf("hosts table %+v", ht)
			}
		})
	}
}

// TestSampleTimeSeriesKeepsSameIDRows: rows of a time-series collection
// that carry the same client _id are different rows and are all kept.
func TestSampleTimeSeriesKeepsSameIDRows(t *testing.T) {
	f := &fakeNilDB{resp3: true, stats: map[string][]any{
		"tsbs.cpu":   {"count", int64(2), "timeseries", []any{"timeField", "t", "bucketSpanSeconds", int64(60), "watermark", int64(0)}},
		"tsbs.hosts": {"count", int64(0)},
	}}
	f.find = func(ns string, args []string) []string {
		if ns == "tsbs.hosts" {
			return nil
		}
		return []string{`{"_id":"x","t":{"$date":{"$numberLong":"1"}}}`, `{"_id":"x","t":{"$date":{"$numberLong":"2"}}}`}
	}
	s, err := Sample(context.Background(), f.do, "tsbs", SampleOptions{PerEnd: 2})
	if err != nil {
		t.Fatal(err)
	}
	if tb := s.Table("cpu"); tb == nil || tb.Sampled != 2 {
		t.Fatalf("cpu table %+v", tb)
	}
	if got := f.finds("tsbs.cpu")[1][2]; !strings.Contains(got, `"$numberLong": "-60000"`) {
		t.Errorf("second read filter %s, want t >= -60000 ms", got)
	}
}
