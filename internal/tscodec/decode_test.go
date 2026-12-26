package tscodec

import (
	"errors"
	"math/rand/v2"
	"testing"
)

func TestDecodeFieldSubset(t *testing.T) {
	rows := []testRow{
		{10, []FieldValue{fv(1, rvInt64(1)), fv(3, rvString("a")), fv(5, rvDouble(0.5))}},
		{20, []FieldValue{fv(1, rvInt64(2)), fv(5, rvDouble(1.5))}},
		{30, []FieldValue{fv(1, rvInt64(4)), fv(3, rvString("b")), fv(5, rvDouble(2.5))}},
	}
	h, body := buildPart(t, rows)
	fields := []uint32{5, 1, 99}
	var b Block
	if err := Decode(&h, body, fields, &b); err != nil {
		t.Fatal(err)
	}
	if len(b.Cols) != 3 || b.Cols[0].Field != 5 || b.Cols[1].Field != 1 || b.Cols[2].Field != 99 {
		t.Fatalf("columns %+v, want fields 5, 1, 99 in that order", b.Cols)
	}
	if b.Cols[2].Kind != 0 || b.Cols[2].Present == nil || b.Cols[2].Present.Count(3) != 0 {
		t.Fatalf("missing field 99 decoded as %+v", b.Cols[2])
	}
	checkBlock(t, &b, rowsBlock(rows, fields))
	if err := Decode(&h, body, []uint32{}, &b); err != nil || len(b.Cols) != 0 || b.N != 3 {
		t.Fatalf("empty field list: %v, %d columns, %d rows", err, len(b.Cols), b.N)
	}
}

func TestDecodePresenceRuns(t *testing.T) {
	patterns := []string{"x..", "..x", ".x.", "x.x.x", "....x", "x....", "xx..xx..", ".xxxxxxxxxxxxxxxx"}
	for _, p := range patterns {
		for _, v := range []func(i int) FieldValue{
			func(i int) FieldValue { return fv(2, rvInt64(int64(i*i))) },
			func(i int) FieldValue { return fv(2, rvDouble(float64(i)/3)) },
			func(i int) FieldValue { return fv(2, rvBool(i%3 == 0)) },
			func(i int) FieldValue { return fv(2, rvString(string(rune('a'+i)))) },
			func(i int) FieldValue { return fv(2, rvOID(byte(i))) },
			func(i int) FieldValue { return fv(2, rvInt32(7)) },
		} {
			var rows []testRow
			for i, c := range p {
				vals := []FieldValue{fv(1, rvInt64(int64(i)))}
				if c == 'x' {
					vals = append(vals, v(i))
				}
				rows = append(rows, testRow{int64(i), vals})
			}
			h, body := buildPart(t, rows)
			h = roundTripHeader(t, h)
			var b Block
			if err := Decode(&h, body, nil, &b); err != nil {
				t.Fatalf("%s: %v", p, err)
			}
			checkBlock(t, &b, rowsBlock(rows, nil))
		}
	}
}

func TestDecodeTruncatedBody(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	for range 10 {
		h, body := buildPart(t, randomRows(r, 50))
		var b Block
		for n := range len(body) {
			short := body[:n]
			if err := Decode(&h, short, nil, &b); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Decode of %d of %d bytes: %v", n, len(body), err)
			}
			// Past the length and CRC checks too.
			if err := decodeBody(&h, short, nil, &b); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("decodeBody of %d of %d bytes: %v", n, len(body), err)
			}
			if b.N != 0 || len(b.Cols) != 0 {
				t.Fatal("a failed Decode left rows in the block")
			}
		}
		long := append(append([]byte(nil), body...), 0)
		if err := decodeBody(&h, long, nil, &b); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("decodeBody with a trailing byte: %v", err)
		}
	}
}

func TestDecodeChecksCRC(t *testing.T) {
	h, body := buildPart(t, goldenRows)
	var b Block
	for i := range body {
		bad := append([]byte(nil), body...)
		bad[i] ^= 0x10
		if err := Decode(&h, bad, nil, &b); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flipped bit in byte %d: %v", i, err)
		}
	}
}

func TestDecodeRowCap(t *testing.T) {
	h, body := buildPart(t, goldenRows)
	h.Rows = MaxPartRows + 1
	var b Block
	if err := Decode(&h, body, nil, &b); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Decode of a part claiming %d rows: %v", h.Rows, err)
	}
	var parsed Header
	if err := ParseHeader(h.Append(nil), &parsed); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ParseHeader of a part claiming %d rows: %v", h.Rows, err)
	}
	h.Rows = 0
	if err := Decode(&h, body, nil, &b); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Decode of a part claiming 0 rows: %v", err)
	}
}

func TestDecodeRandomParts(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	var b Block
	for range 200 {
		rows := randomRows(r, 1+r.IntN(MaxPartRows/4))
		h, body := buildPart(t, rows)
		h = roundTripHeader(t, h)
		if err := Decode(&h, body, nil, &b); err != nil {
			t.Fatal(err)
		}
		checkBlock(t, &b, rowsBlock(rows, nil))
		var fields []uint32
		for f := uint32(0); f <= 9; f++ {
			if r.IntN(2) == 0 {
				fields = append(fields, f)
			}
		}
		if fields == nil {
			fields = []uint32{}
		}
		if err := Decode(&h, body, fields, &b); err != nil {
			t.Fatal(err)
		}
		checkBlock(t, &b, rowsBlock(rows, fields))
	}
}

func TestDecodeRefusesTamperedHeader(t *testing.T) {
	rows := []testRow{
		{1, []FieldValue{fv(1, rvInt64(1)), fv(2, rvString("a"))}},
		{2, []FieldValue{fv(1, rvInt64(2))}},
	}
	h, body := buildPart(t, rows)
	tamper := []func(h *Header){
		func(h *Header) { h.Cols[0].Stats.Present = 1 },
		func(h *Header) { h.Cols[1].Stats.Present = 2 },
		func(h *Header) { h.Cols[0].Enc = EncFloatInt },
		func(h *Header) { h.Cols[0].Kind = KindDate; h.Cols[0].Enc = EncInt; h.Cols[1].Kind = KindBSON },
		func(h *Header) { h.MinTime = 0 },
		func(h *Header) { h.MaxTime = 3 },
		func(h *Header) { h.Rows = 3 },
		func(h *Header) { h.Cols = h.Cols[:1] },
	}
	for i, f := range tamper {
		th := h
		th.Cols = append([]ColumnHeader(nil), h.Cols...)
		f(&th)
		var b Block
		if err := Decode(&th, body, nil, &b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("tamper %d: Decode returned %v", i, err)
		}
	}
}
