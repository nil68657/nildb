package tscodec

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// columnStats builds one part of vals in field 1 and returns that column's
// stats after a header round trip.
func columnStats(t *testing.T, vals ...bson.RawValue) Stats {
	t.Helper()
	var rows []testRow
	for i, v := range vals {
		rows = append(rows, testRow{int64(i), []FieldValue{fv(1, v)}})
	}
	h, _ := buildPart(t, rows)
	return roundTripHeader(t, h).Cols[0].Stats
}

func TestStatsNeumaier(t *testing.T) {
	// L6 F52: 1e16, 1, 1, -1e16 sums to 2; a plain sum gives 0.
	s := columnStats(t, rvDouble(1e16), rvDouble(1), rvDouble(1), rvDouble(-1e16))
	if got := s.FSum + s.FComp; got != 2 {
		t.Fatalf("FSum %v + FComp %v = %v, want 2", s.FSum, s.FComp, got)
	}
	if s.FMin != -1e16 || s.FMax != 1e16 || s.FFirst != 1e16 || s.FLast != -1e16 || s.FSumSq != 2e32+2 {
		t.Fatalf("stats %+v", s)
	}
}

func TestStatsNaN(t *testing.T) {
	nan := math.NaN()
	s := columnStats(t, rvDouble(nan), rvDouble(3), rvDouble(nan), rvDouble(-1), rvDouble(nan))
	if s.Present != 5 || s.NaN != 3 || s.FMin != -1 || s.FMax != 3 || s.FSum+s.FComp != 2 || s.FSumSq != 10 {
		t.Fatalf("stats %+v", s)
	}
	if !math.IsNaN(s.FFirst) || !math.IsNaN(s.FLast) {
		t.Fatalf("first %v last %v, want the NaNs of the first and last rows", s.FFirst, s.FLast)
	}
	s = columnStats(t, rvDouble(nan), rvDouble(math.Float64frombits(0x7ff8000000000001)))
	if s.NaN != 2 || !math.IsNaN(s.FMin) || !math.IsNaN(s.FMax) || s.FSum != 0 || s.FComp != 0 {
		t.Fatalf("all-NaN stats %+v", s)
	}
}

func TestStatsIntOverflow(t *testing.T) {
	cases := []struct {
		vals     []int64
		sum      int64
		overflow bool
	}{
		{[]int64{1, 2, 3}, 6, false},
		{[]int64{math.MaxInt64, 1}, math.MinInt64, true},
		{[]int64{math.MaxInt64, 1, -1}, math.MaxInt64, false},
		{[]int64{math.MinInt64, -1}, math.MaxInt64, true},
		{[]int64{math.MinInt64, math.MinInt64, math.MaxInt64, math.MaxInt64, 1}, -1, false},
		{[]int64{math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64}, -4, true},
	}
	for _, c := range cases {
		var vals []bson.RawValue
		for _, v := range c.vals {
			vals = append(vals, rvInt64(v))
		}
		s := columnStats(t, vals...)
		if s.ISum != c.sum || s.IOverflow != c.overflow {
			t.Errorf("%v: sum %d overflow %v, want %d %v", c.vals, s.ISum, s.IOverflow, c.sum, c.overflow)
		}
	}
}

func TestStatsIntKinds(t *testing.T) {
	s := columnStats(t, rvInt32(5), rvInt32(-7), rvInt32(2))
	if s.IMin != -7 || s.IMax != 5 || s.ISum != 0 || s.IFirst != 5 || s.ILast != 2 || s.Present != 3 {
		t.Fatalf("int32 stats %+v", s)
	}
	s = columnStats(t, rvDate(m7Start), rvDate(m7Start+10_000))
	if s.IMin != m7Start || s.IMax != m7Start+10_000 || s.IFirst != m7Start || s.ILast != m7Start+10_000 {
		t.Fatalf("date stats %+v", s)
	}
	// Bools and mixed kinds carry only Present; strings carry Present and
	// a summary (TestStrStats).
	for _, vals := range [][]bson.RawValue{
		{rvBool(true), rvBool(false)},
		{rvInt32(1), rvInt64(2)},
	} {
		s := columnStats(t, vals...)
		if !reflect.DeepEqual(s, Stats{Present: uint32(len(vals))}) {
			t.Errorf("%v: stats %+v", vals[0].Type, s)
		}
	}
	s = columnStats(t, rvString("a"), rvString("b"))
	s.Str = StrStats{}
	if !reflect.DeepEqual(s, Stats{Present: 2}) {
		t.Errorf("string stats %+v", s)
	}
}

// strSummary builds one part of the strings vals in field 1, with a row
// that lacks the field after every value when gaps is set, and returns
// that column's summary after a header round trip.
func strSummary(t *testing.T, gaps bool, vals ...string) (StrStats, Header) {
	t.Helper()
	var rows []testRow
	for i, v := range vals {
		rows = append(rows, testRow{int64(2 * i), []FieldValue{fv(1, rvString(v))}})
		if gaps {
			rows = append(rows, testRow{int64(2*i + 1), []FieldValue{fv(2, rvInt64(1))}})
		}
	}
	h, _ := buildPart(t, rows)
	if h.Flags&FlagStrStats == 0 {
		t.Fatalf("%q: header without FlagStrStats", vals)
	}
	got := roundTripHeader(t, h)
	if !reflect.DeepEqual(got.Cols, h.Cols) {
		t.Fatalf("%q: columns %+v after the round trip, want %+v", vals, got.Cols, h.Cols)
	}
	return got.Cols[0].Stats.Str, got
}

func strVals(s *StrStats) []string {
	var out []string
	for i := range int(s.N) {
		out = append(out, string(s.Val(i)))
	}
	return out
}

func TestStrStats(t *testing.T) {
	long := func(c byte, n int) string { return strings.Repeat(string(c), n) }
	cases := []struct {
		name     string
		vals     []string
		distinct uint8
		want     []string
		cut      uint8
	}{
		{"one value", []string{"cpu", "cpu", "cpu"}, 1, []string{"cpu"}, 0},
		{"empty string", []string{"", ""}, 1, []string{""}, 0},
		{"four values sorted", []string{"d", "b", "a", "c", "b"}, 4, []string{"a", "b", "c", "d"}, 0},
		{"five values", []string{"e", "b", "a", "d", "c"}, 5, []string{"a", "e"}, 0},
		{"many values", []string{"m", "z", "a", "q", "r", "s", "b"}, 5, []string{"a", "z"}, 0},
		{"64 bytes is exact", []string{long('x', 64), "a"}, 2, []string{"a", long('x', 64)}, 0},
		{"long maximum", []string{long('x', 65), "a"}, 2, []string{"a", long('x', 64)}, 2},
		{"long minimum", []string{long('a', 70), "b"}, 2, []string{long('a', 64), "b"}, 1},
		{"one long value", []string{long('q', 100), long('q', 100)}, 1, []string{long('q', 64), long('q', 64)}, 3},
		{"long value inside", []string{"a", long('m', 80), "z"}, 3, []string{"a", "z"}, 0},
		{"cut maximum ties the minimum", []string{long('x', 64), long('x', 64) + "y"}, 2, []string{long('x', 64), long('x', 64)}, 2},
	}
	for _, c := range cases {
		for _, gaps := range []bool{false, true} {
			s, h := strSummary(t, gaps, c.vals...)
			if s.Distinct != c.distinct || s.Cut != c.cut || !slices.Equal(strVals(&s), c.want) {
				t.Errorf("%s (gaps %v): distinct %d, values %q, cut %d; want %d, %q, %d",
					c.name, gaps, s.Distinct, strVals(&s), s.Cut, c.distinct, c.want, c.cut)
			}
			exact := int(c.distinct) == len(c.want) && c.cut == 0
			if s.Exact() != exact {
				t.Errorf("%s: Exact() = %v", c.name, s.Exact())
			}
			lo, loCut := s.Min()
			hi, hiCut := s.Max()
			if string(lo) != c.want[0] || loCut != (c.cut&1 != 0) || string(hi) != c.want[len(c.want)-1] || hiCut != (c.cut&2 != 0) {
				t.Errorf("%s: Min %q %v, Max %q %v", c.name, lo, loCut, hi, hiCut)
			}
			if gaps && h.Cols[0].Stats.Present != uint32(len(c.vals)) {
				t.Errorf("%s: present %d", c.name, h.Cols[0].Stats.Present)
			}
		}
	}
	// A string column that turns into KindBSON has no summary, and a part
	// without a KindString column keeps the phase 1 format.
	h, _ := buildPart(t, []testRow{{1, []FieldValue{fv(1, rvString("a"))}}, {2, []FieldValue{fv(1, rvInt32(3))}}})
	if h.Flags&FlagStrStats != 0 || h.Cols[0].Kind != KindBSON || h.Cols[0].Stats.Str.N != 0 {
		t.Errorf("mixed column: flags %v, kind %v, summary %+v", h.Flags, h.Cols[0].Kind, h.Cols[0].Stats.Str)
	}
}

// TestStrStatsNoSummary: a header with a KindString column and no
// FlagStrStats, as phase 1 wrote it, parses with an empty summary.
func TestStrStatsNoSummary(t *testing.T) {
	h, _ := buildPart(t, []testRow{{1, []FieldValue{fv(1, rvString("a"))}}, {2, []FieldValue{fv(1, rvString("b"))}}})
	h.Flags &^= FlagStrStats
	enc := h.Append(nil)
	got := roundTripHeader(t, h)
	if got.Flags != 0 || got.Cols[0].Stats.Str.N != 0 || got.Cols[0].Stats.Present != 2 {
		t.Fatalf("phase 1 header parsed as %+v", got)
	}
	_, hiCut := got.Cols[0].Stats.Str.Max()
	if lo, loCut := got.Cols[0].Stats.Str.Min(); lo != nil || !loCut || !hiCut {
		t.Fatalf("Min and Max of no summary: %q %v %v", lo, loCut, hiCut)
	}
	if string(got.Append(nil)) != string(enc) {
		t.Fatal("phase 1 header does not round-trip")
	}
}

func TestStrStatsCorrupt(t *testing.T) {
	// A header of 6 rows with one string column: | field 1 | kind | enc |
	// present | NaN | then the summary.
	atPresent := func(present byte, sum []byte) []byte {
		b := (&Header{Flags: FlagStrStats, Rows: 6, MaxTime: 5}).Append(nil)
		b[headerFixed] = 1
		b = append(b, 1, byte(KindString), byte(EncString), present, 0)
		return append(b, sum...)
	}
	at := func(sum []byte) []byte { return atPresent(6, sum) }
	l64 := append([]byte{64}, bytes.Repeat([]byte{'x'}, 64)...)
	cat := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	good := map[string][]byte{
		"exact two":        {2, 2, 1, 'a', 1, 'b', 0},
		"inexact many":     {5, 2, 1, 'a', 1, 'z', 0},
		"one long value":   cat([]byte{1, 2}, l64, l64, []byte{3}),
		"cut maximum":      cat([]byte{2, 2, 1, 'a'}, l64, []byte{2}),
		"empty one value":  {1, 1, 0, 0},
		"inexact equal ok": {3, 2, 1, 'a', 1, 'a', 0},
	}
	for name, sum := range good {
		var h Header
		if err := ParseHeader(at(sum), &h); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	bad := map[string][]byte{
		"distinct 0":             {0, 0, 0},
		"distinct 6":             {6, 2, 1, 'a', 1, 'b', 0},
		"k 3 of 5":               {5, 3, 1, 'a', 1, 'b', 1, 'c', 0},
		"k 1 of 2":               {2, 1, 1, 'a', 0},
		"exact out of order":     {2, 2, 1, 'b', 1, 'a', 0},
		"exact repeated":         {2, 2, 1, 'a', 1, 'a', 0},
		"inexact out of order":   {5, 2, 1, 'z', 1, 'a', 0},
		"value of 65 bytes":      cat([]byte{1, 1, 65}, bytes.Repeat([]byte{'x'}, 65), []byte{0}),
		"cut short minimum":      {5, 2, 1, 'a', 1, 'z', 1},
		"cut short maximum":      {5, 2, 1, 'a', 1, 'z', 2},
		"cut byte 4":             {5, 2, 1, 'a', 1, 'z', 4},
		"cut exact one value":    cat([]byte{1, 1}, l64, []byte{1}),
		"one long value uncut":   cat([]byte{1, 2}, l64, l64, []byte{0}),
		"one long value unequal": cat([]byte{1, 2}, l64, []byte{64}, bytes.Repeat([]byte{'y'}, 64), []byte{3}),
		"no cut byte":            {1, 1, 1, 'a'},
		"short value":            {1, 1, 5, 'a', 0},
		"trailing byte":          {1, 1, 1, 'a', 0, 0},
	}
	for name, sum := range bad {
		var h Header
		if err := ParseHeader(at(sum), &h); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	var h Header
	if err := ParseHeader(atPresent(1, []byte{2, 2, 1, 'a', 1, 'b', 0}), &h); !errors.Is(err, ErrCorrupt) {
		t.Errorf("two distinct values in one present row: %v", err)
	}
	// Without FlagStrStats the same bytes are a trailing summary.
	b := at([]byte{1, 1, 1, 'a', 0})
	b[1] = 0
	if err := ParseHeader(b, &h); !errors.Is(err, ErrCorrupt) {
		t.Errorf("summary without FlagStrStats: %v", err)
	}
}

// BenchmarkBuilderStrStats times a TSBS cpu part (10 integral double
// fields and a constant measurement string, 360 rows) and a part with a
// high-cardinality string column, with and without string summaries.
// The keep rule of ts-performance-phase2.md 3.7 allows the seal 3%; the
// Builder is part of a seal pass, so its cost bounds the seal's.
func BenchmarkBuilderStrStats(b *testing.B) {
	shapes := map[string]func(i int) []FieldValue{
		"tsbs": func(i int) []FieldValue {
			vals := []FieldValue{fv(1, rvString("cpu"))}
			for f := range 10 {
				vals = append(vals, fv(uint32(2+f), rvDouble(float64((i*7+f*13)%100))))
			}
			return vals
		},
		"distinct": func(i int) []FieldValue {
			return []FieldValue{fv(1, rvString(fmt.Sprintf("host-%06d.example", i)))}
		},
	}
	for _, name := range []string{"tsbs", "distinct"} {
		rows := make([]testRow, 360)
		for i := range rows {
			rows[i] = testRow{int64(i) * 10_000, shapes[name](i)}
		}
		for _, off := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/summaries=%v", name, !off), func(b *testing.B) {
				bl := NewBuilder()
				bl.noStrStats = off
				for b.Loop() {
					bl.Reset()
					for _, r := range rows {
						bl.Add(r.ts, r.vals)
					}
					if _, _, err := bl.Finish(1); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestStatsFirstLastWithPresence(t *testing.T) {
	rows := []testRow{
		{1, []FieldValue{fv(2, rvInt64(10))}},
		{2, []FieldValue{fv(1, rvDouble(4)), fv(2, rvInt64(20))}},
		{3, []FieldValue{fv(1, rvDouble(6))}},
		{4, []FieldValue{fv(2, rvInt64(5))}},
	}
	h, _ := buildPart(t, rows)
	d, i := h.Cols[0].Stats, h.Cols[1].Stats
	if d.Present != 2 || d.FFirst != 4 || d.FLast != 6 || i.Present != 3 || i.IFirst != 10 || i.ILast != 5 || i.IMin != 5 {
		t.Fatalf("double %+v int %+v", d, i)
	}
}
