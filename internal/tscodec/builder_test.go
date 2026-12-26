package tscodec

import (
	"encoding/hex"
	"errors"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// goldenRows is the 3-row, 2-field part of TestBuilderGolden: field 1 is a
// non-integral double in every row, field 2 an int64 missing from row 1.
var goldenRows = []testRow{
	{1000, []FieldValue{fv(1, rvDouble(1.5)), fv(2, rvInt64(7))}},
	{2000, []FieldValue{fv(1, rvDouble(2.25))}},
	{3000, []FieldValue{fv(1, rvDouble(2.25)), fv(2, rvInt64(9))}},
}

// The golden bytes were worked out by hand from design §3.3 and §3.4:
//
//	body:   01 format | 03 columns | 07 15 25 end offsets 7, 21, 37
//	time:   01 EncTime | 00 every row | d00f zv(1000) | d00f zv(1000) | 00 one 0 bit, padded
//	field1: 03 EncFloat | 00 | 3ff8000000000000 1.5
//	        c277ffa0 = 1 1 00001 001110 11111111111101 (2.25: new window, 1 leading
//	        zero, 14 significant bits) then 0 (2.25 again) and 4 pad bits
//	field2: 02 EncInt | 01 runs | 03 runs: 01 01 01 | 0e zv(7) | 01 word |
//	        04000000000000f0 selector 15 holding zigzag(2) = 4
const goldenBody = "010307152501" + "00d00fd00f00" +
	"0300" + "3ff8000000000000" + "c277ffa0" +
	"020103010101" + "0e01" + "04000000000000f0"

// The golden header, worked out the same way:
//
//	header: 01 | 00 flags | 00000005 gen | 00000003 rows | 1000 | 3000 | 0000002a body length |
//	        CRC-32C | 02 columns
//	col 1:  01 field | 03 double | 03 EncFloat | 03 present | 00 NaN |
//	        min 1.5, max 2.25, sum 6, compensation 0, sum of squares 12.375, first 1.5, last 2.25 (f64 LE)
//	col 2:  02 field | 02 int64 | 02 EncInt | 02 present | 00 NaN |
//	        0e min 7 | 12 max 9 | 20 sum 16 | 00 no overflow | 0e first 7 | 12 last 9
const goldenHeaderHead = "01" + "00" + "00000005" + "00000003" + "00000000000003e8" + "0000000000000bb8" + "0000002a"

const goldenHeaderCols = "02" +
	"0103030300" + "000000000000f83f" + "0000000000000240" + "0000000000001840" + "0000000000000000" +
	"0000000000c02840" + "000000000000f83f" + "0000000000000240" +
	"0202020200" + "0e" + "12" + "20" + "00" + "0e" + "12"

func TestBuilderGolden(t *testing.T) {
	b := NewBuilder()
	for _, r := range goldenRows {
		b.Add(r.ts, r.vals)
	}
	h, body, err := b.Finish(5)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(body); got != goldenBody {
		t.Errorf("body\n got %s\nwant %s", got, goldenBody)
	}
	want, _ := hex.DecodeString(goldenBody)
	crc := crc32.Checksum(want, crc32.MakeTable(crc32.Castagnoli))
	wantHeader := goldenHeaderHead + hex.EncodeToString([]byte{byte(crc >> 24), byte(crc >> 16), byte(crc >> 8), byte(crc)}) + goldenHeaderCols
	if got := hex.EncodeToString(h.Append(nil)); got != wantHeader {
		t.Errorf("header\n got %s\nwant %s", got, wantHeader)
	}
	if len(want) != 42 {
		t.Errorf("golden body is %d bytes, the derivation says 42", len(want))
	}
	var blk Block
	if err := Decode(&h, body, nil, &blk); err != nil {
		t.Fatal(err)
	}
	checkBlock(t, &blk, rowsBlock(goldenRows, nil))
}

func TestBuilderEncodingChoice(t *testing.T) {
	ints := func(vs ...int64) []bson.RawValue {
		var out []bson.RawValue
		for _, v := range vs {
			out = append(out, rvInt64(v))
		}
		return out
	}
	dbls := func(vs ...float64) []bson.RawValue {
		var out []bson.RawValue
		for _, v := range vs {
			out = append(out, rvDouble(v))
		}
		return out
	}
	cases := []struct {
		name string
		vals []bson.RawValue
		kind Kind
		enc  Encoding
	}{
		{"integral doubles", dbls(3, 4, 4, 5, -7), KindDouble, EncFloatInt},
		{"non-integral doubles", dbls(3, 4.5, 4), KindDouble, EncFloat},
		{"integral then not", dbls(1, 2, 3, 3.25, 4), KindDouble, EncFloat},
		{"negative zero", dbls(1, math.Copysign(0, -1), 2), KindDouble, EncFloat},
		{"NaN", dbls(1, math.NaN(), 2), KindDouble, EncFloat},
		{"one repeated double", dbls(2.5, 2.5, 2.5), KindDouble, EncConst},
		{"one double", dbls(2.5), KindDouble, EncFloat},
		{"int64s", ints(1, 2, 3), KindInt64, EncInt},
		{"one int64", ints(9), KindInt64, EncInt},
		{"one repeated int64", ints(9, 9), KindInt64, EncConst},
		{"int32 with int64", []bson.RawValue{rvInt32(1), rvInt64(2), rvInt32(3)}, KindBSON, EncBSON},
		{"int32s", []bson.RawValue{rvInt32(1), rvInt32(-2)}, KindInt32, EncInt},
		{"dates", []bson.RawValue{rvDate(1), rvDate(-2)}, KindDate, EncInt},
		{"bools", []bson.RawValue{rvBool(true), rvBool(false), rvBool(true)}, KindBool, EncBool},
		{"strings", []bson.RawValue{rvString("a"), rvString("b"), rvString("a")}, KindString, EncString},
		{"one repeated string", []bson.RawValue{rvString("x"), rvString("x")}, KindString, EncConst},
		{"ObjectIds", []bson.RawValue{rvOID(1), rvOID(2)}, KindBSON, EncBSON},
		{"one repeated ObjectId", []bson.RawValue{rvOID(1), rvOID(1)}, KindBSON, EncConst},
		{"double then string", []bson.RawValue{rvDouble(1), rvDouble(2.5), rvString("s")}, KindBSON, EncBSON},
		{"nulls", []bson.RawValue{rvNull(), rvNull()}, KindBSON, EncConst},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var rows []testRow
			for i, v := range tc.vals {
				rows = append(rows, testRow{int64(i) * 10, []FieldValue{fv(4, v)}})
			}
			h, body := buildPart(t, rows)
			if len(h.Cols) != 1 || h.Cols[0].Kind != tc.kind || h.Cols[0].Enc != tc.enc {
				t.Fatalf("columns %+v, want kind %v encoding %v", h.Cols, tc.kind, tc.enc)
			}
			h = roundTripHeader(t, h)
			var blk Block
			if err := Decode(&h, body, nil, &blk); err != nil {
				t.Fatal(err)
			}
			checkBlock(t, &blk, rowsBlock(rows, nil))
		})
	}
}

func TestBuilderRowCap(t *testing.T) {
	b := NewBuilder()
	row := []FieldValue{fv(1, rvDouble(42))}
	for i := range MaxPartRows {
		if b.Full(60 << 10) {
			t.Fatalf("Full at %d rows", i)
		}
		b.Add(int64(i), row)
	}
	if !b.Full(60<<10) || b.Rows() != MaxPartRows {
		t.Fatalf("Full = false at %d rows", b.Rows())
	}
	if est := b.EstimatedBytes(); est > 1024 {
		t.Errorf("a constant 1 ms series estimates %d bytes for 4096 rows; it is far below the cap", est)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Add on a full builder did not panic")
			}
		}()
		b.Add(MaxPartRows, row)
	}()
	h, body, err := b.Finish(0)
	if err != nil {
		t.Fatal(err)
	}
	if h.Rows != MaxPartRows || h.Cols[0].Enc != EncConst {
		t.Fatalf("rows %d encoding %v", h.Rows, h.Cols[0].Enc)
	}
	var blk Block
	if err := Decode(&h, body, nil, &blk); err != nil || blk.N != MaxPartRows {
		t.Fatalf("Decode: %v, %d rows", err, blk.N)
	}
}

func TestBuilderErrors(t *testing.T) {
	cases := []struct {
		name string
		rows []testRow
		want error
	}{
		{"no rows", nil, errEmpty},
		{"out of order", []testRow{{2, nil}, {1, nil}}, errUnordered},
		{"field 0", []testRow{{1, []FieldValue{fv(0, rvInt64(1))}}}, errTimeField},
		{"field twice", []testRow{{1, []FieldValue{fv(3, rvInt64(1)), fv(3, rvInt64(2))}}}, errDupField},
		{"short double", []testRow{{1, []FieldValue{fv(3, bson.RawValue{Type: bson.TypeDouble, Value: []byte{1}})}}}, errBadValue},
		{"bad string", []testRow{{1, []FieldValue{fv(3, bson.RawValue{Type: bson.TypeString, Value: []byte{9, 0, 0, 0, 'a', 0}})}}}, errBadValue},
		{"bool 2", []testRow{{1, []FieldValue{fv(3, bson.RawValue{Type: bson.TypeBoolean, Value: []byte{2}})}}}, errBadValue},
	}
	for _, tc := range cases {
		b := NewBuilder()
		for _, r := range tc.rows {
			b.Add(r.ts, r.vals)
		}
		if _, _, err := b.Finish(0); !errors.Is(err, tc.want) {
			t.Errorf("%s: Finish error %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestBuilderDuplicateTimes(t *testing.T) {
	rows := []testRow{
		{5, []FieldValue{fv(1, rvInt64(1))}},
		{5, []FieldValue{fv(1, rvInt64(2))}},
		{6, []FieldValue{fv(1, rvInt64(3))}},
	}
	h, body := buildPart(t, rows)
	if h.Flags != FlagDuplicates {
		t.Fatalf("flags %v, want FlagDuplicates", h.Flags)
	}
	var blk Block
	if err := Decode(&h, body, nil, &blk); err != nil {
		t.Fatal(err)
	}
	checkBlock(t, &blk, rowsBlock(rows, nil))
	h, _ = buildPart(t, rows[1:])
	if h.Flags != 0 {
		t.Fatalf("flags %v without equal times", h.Flags)
	}
}

func TestBuilderResetMatchesFresh(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	reused := NewBuilder()
	for range 20 {
		rows := randomRows(r, 1+r.IntN(300))
		reused.Reset()
		for _, row := range rows {
			reused.Add(row.ts, row.vals)
		}
		h1, b1, err := reused.Finish(1)
		if err != nil {
			t.Fatal(err)
		}
		h2, b2 := buildPart(t, rows)
		h2.AbsorbedGen = 1
		if string(b1) != string(b2) || string(h1.Append(nil)) != string(h2.Append(nil)) {
			t.Fatal("a reset builder encodes differently from a new one")
		}
	}
}

func TestBuilderEstimatedBytes(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	for range 50 {
		rows := randomRows(r, 1+r.IntN(1000))
		b := NewBuilder()
		for _, row := range rows {
			b.Add(row.ts, row.vals)
		}
		_, body, err := b.Finish(0)
		if err != nil {
			t.Fatal(err)
		}
		est := b.EstimatedBytes()
		// Pending simple8b values cost at most a few words per column.
		slack := 32 * (1 + len(rows[0].vals) + 8)
		if d := est - len(body); d > slack || d < -slack {
			t.Errorf("estimate %d for a %d-byte body", est, len(body))
		}
	}
}

// randomRows returns time-ordered rows over fields 1 to 8 with random
// presence and kinds, some fields mixing kinds.
func randomRows(r *rand.Rand, n int) []testRow {
	rows := make([]testRow, n)
	ts := r.Int64N(1<<40) - 1<<39
	walk := r.Int64N(100)
	for i := range rows {
		ts += r.Int64N(3) * r.Int64N(20000)
		walk += r.Int64N(5) - 2
		var vals []FieldValue
		if r.IntN(10) > 0 {
			vals = append(vals, fv(1, rvDouble(float64(walk))))
		}
		if r.IntN(3) > 0 {
			vals = append(vals, fv(2, rvInt64(walk*1000+r.Int64N(10))))
		}
		if r.IntN(2) == 0 {
			vals = append(vals, fv(3, rvDouble(r.NormFloat64())))
		}
		if r.IntN(4) == 0 {
			vals = append(vals, fv(4, rvBool(r.IntN(2) == 0)))
		}
		if r.IntN(3) == 0 {
			vals = append(vals, fv(5, rvString(strings.Repeat("ab", r.IntN(4)))))
		}
		if r.IntN(5) == 0 {
			if r.IntN(2) == 0 {
				vals = append(vals, fv(6, rvInt32(int32(r.Uint32()))))
			} else {
				vals = append(vals, fv(6, rvInt64(r.Int64())))
			}
		}
		if r.IntN(6) == 0 {
			vals = append(vals, fv(7, rvOID(byte(r.IntN(3)))))
		}
		if i%7 == 3 {
			vals = append(vals, fv(8, rvDate(ts)))
		}
		rows[i] = testRow{ts, vals}
	}
	return rows
}
