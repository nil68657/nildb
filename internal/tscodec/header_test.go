package tscodec

import (
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

func TestHeaderRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(25, 26))
	for range 100 {
		h, _ := buildPart(t, randomRows(r, 1+r.IntN(500)))
		h.Flags |= FlagMerged
		got := Header{Cols: make([]ColumnHeader, 0, 1)}
		if err := ParseHeader(h.Append(nil), &got); err != nil {
			t.Fatal(err)
		}
		// NaN != NaN, so compare the encoded forms as well as the values.
		if string(got.Append(nil)) != string(h.Append(nil)) {
			t.Fatal("header round trip differs")
		}
		for _, c := range h.Cols {
			p, ok := got.Col(c.Field)
			if !ok || p.Field != c.Field || p.Kind != c.Kind || p.Enc != c.Enc {
				t.Fatalf("Col(%d) = %+v %v", c.Field, p, ok)
			}
		}
		if _, ok := got.Col(1000); ok {
			t.Fatal("Col found a field the part lacks")
		}
	}
}

func TestHeaderReusesCols(t *testing.T) {
	h, _ := buildPart(t, goldenRows)
	enc := h.Append(nil)
	got := Header{Cols: make([]ColumnHeader, 0, 4)}
	p := &got.Cols[:1][0]
	if err := ParseHeader(enc, &got); err != nil {
		t.Fatal(err)
	}
	if &got.Cols[0] != p {
		t.Fatal("ParseHeader allocated new columns")
	}
	if !reflect.DeepEqual(got.Cols, h.Cols) {
		t.Fatalf("columns %+v, want %+v", got.Cols, h.Cols)
	}
}

func TestHeaderCorrupt(t *testing.T) {
	h, _ := buildPart(t, goldenRows)
	enc := h.Append(nil)
	var got Header
	for n := range len(enc) {
		if err := ParseHeader(enc[:n], &got); !errors.Is(err, ErrCorrupt) || len(got.Cols) != 0 {
			t.Fatalf("%d of %d bytes: %v, %d columns", n, len(enc), err, len(got.Cols))
		}
	}
	mutate := map[string]func(b []byte) []byte{
		"trailing byte":  func(b []byte) []byte { return append(b, 0) },
		"format 2":       func(b []byte) []byte { b[0] = 2; return b },
		"unknown flag":   func(b []byte) []byte { b[1] = 0x80; return b },
		"flag 1 << 3":    func(b []byte) []byte { b[1] |= 0x08; return b },
		"rows 0":         func(b []byte) []byte { binary.BigEndian.PutUint32(b[6:], 0); return b },
		"rows 4097":      func(b []byte) []byte { binary.BigEndian.PutUint32(b[6:], MaxPartRows+1); return b },
		"min after max":  func(b []byte) []byte { binary.BigEndian.PutUint64(b[10:], math.MaxInt64); return b },
		"column count 9": func(b []byte) []byte { b[headerFixed] = 9; return b },
		"field 0":        func(b []byte) []byte { b[headerFixed+1] = 0; return b },
		"kind 0":         func(b []byte) []byte { b[headerFixed+2] = 0; return b },
		"double as EncInt": func(b []byte) []byte {
			b[headerFixed+3] = byte(EncInt)
			return b
		},
		"present 0": func(b []byte) []byte { b[headerFixed+4] = 0; return b },
		"present 4": func(b []byte) []byte { b[headerFixed+4] = 4; return b },
		"NaN 4":     func(b []byte) []byte { b[headerFixed+5] = 4; return b },
	}
	for name, f := range mutate {
		b := f(append([]byte(nil), enc...))
		if err := ParseHeader(b, &got); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Fields out of order, NaN on an int column, an overflow byte of 2.
	bad := []Header{
		{Rows: 1, Cols: []ColumnHeader{{Field: 2, Kind: KindInt64, Enc: EncInt, Stats: Stats{Present: 1}}, {Field: 1, Kind: KindInt64, Enc: EncInt, Stats: Stats{Present: 1}}}},
		{Rows: 1, Cols: []ColumnHeader{{Field: 1, Kind: KindInt64, Enc: EncInt, Stats: Stats{Present: 1, NaN: 1}}}},
		{Rows: 2, MaxTime: 1, Cols: []ColumnHeader{{Field: 1, Kind: KindBool, Enc: EncString, Stats: Stats{Present: 1}}}},
	}
	for i, h := range bad {
		if err := ParseHeader(h.Append(nil), &got); !errors.Is(err, ErrCorrupt) {
			t.Errorf("bad header %d: %v", i, err)
		}
	}
	ov := Header{Rows: 1, Cols: []ColumnHeader{{Field: 1, Kind: KindInt64, Enc: EncInt, Stats: Stats{Present: 1, IOverflow: true}}}}
	b := ov.Append(nil)
	b[len(b)-3] = 2 // the overflow byte: | ... | sum | overflow | first | last |
	if err := ParseHeader(b, &got); !errors.Is(err, ErrCorrupt) {
		t.Errorf("overflow byte 2: %v", err)
	}
}

// TestHeaderStrStatsOwnBytes: a column header copied out of a parsed
// header keeps its string summary after the source bytes change and the
// header is parsed into again, which is how tsstore's readers keep the
// headers of earlier parts while their iterators move on.
func TestHeaderStrStatsOwnBytes(t *testing.T) {
	part := func(vals ...string) []byte {
		var rows []testRow
		for i, v := range vals {
			rows = append(rows, testRow{int64(i), []FieldValue{fv(1, rvString(v))}})
		}
		h, _ := buildPart(t, rows)
		return h.Append(nil)
	}
	src := part("alpha", "beta")
	var h Header
	if err := ParseHeader(src, &h); err != nil {
		t.Fatal(err)
	}
	kept := slices.Clone(h.Cols)
	for i := range src {
		src[i] = 0xEE
	}
	if err := ParseHeader(part("gamma", "delta", "x"), &h); err != nil {
		t.Fatal(err)
	}
	if got := strVals(&kept[0].Stats.Str); !slices.Equal(got, []string{"alpha", "beta"}) {
		t.Fatalf("kept summary %q", got)
	}
	if got := strVals(&h.Cols[0].Stats.Str); !slices.Equal(got, []string{"delta", "gamma", "x"}) {
		t.Fatalf("new summary %q", got)
	}
}

// TestHeaderSizeStrStats: TSBS's measurement field, the same short
// string in every row, adds 7 summary bytes to its column header: distinct
// 1, one value of 3 bytes, the cut byte.
func TestHeaderSizeStrStats(t *testing.T) {
	rows := make([]testRow, 360)
	for i := range rows {
		rows[i] = testRow{m7Start + int64(i)*m7Step, []FieldValue{fv(1, rvString("cpu")), fv(2, rvDouble(float64(i%7)))}}
	}
	h, _ := buildPart(t, rows)
	with := len(h.Append(nil))
	h.Flags &^= FlagStrStats
	if d := with - len(h.Append(nil)); d != 7 {
		t.Fatalf("the summary takes %d bytes, want 7", d)
	}
}

func TestHeaderSize(t *testing.T) {
	// An hourly single-field double header (design §10.3): 35 fixed bytes
	// and a 62-byte column header for 360 rows.
	rows := make([]testRow, 360)
	for i := range rows {
		rows[i] = testRow{m7Start + int64(i)*m7Step, []FieldValue{fv(1, rvDouble(float64(i%7)+0.5))}}
	}
	h, _ := buildPart(t, rows)
	if n := len(h.Append(nil)); n != 35+62 {
		t.Fatalf("header is %d bytes, want 97", n)
	}
}
