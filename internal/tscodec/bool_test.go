package tscodec

import (
	"math/rand/v2"
	"testing"
)

func TestBoolColumn(t *testing.T) {
	r := rand.New(rand.NewPCG(21, 22))
	for _, n := range []int{1, 7, 8, 9, 64, 65, 1000} {
		var rows []testRow
		for i := range n {
			var vals []FieldValue
			if r.IntN(5) > 0 {
				vals = append(vals, fv(3, rvBool(r.IntN(2) == 0)))
			}
			rows = append(rows, testRow{int64(i), vals})
		}
		rows[0].vals = []FieldValue{fv(3, rvBool(true))}
		if n > 1 {
			rows[1].vals = []FieldValue{fv(3, rvBool(false))}
		}
		h, body := buildPart(t, rows)
		if h.Cols[0].Kind != KindBool || n > 1 && h.Cols[0].Enc != EncBool {
			t.Fatalf("%d rows: kind %v encoding %v", n, h.Cols[0].Kind, h.Cols[0].Enc)
		}
		var b Block
		if err := Decode(&h, body, nil, &b); err != nil {
			t.Fatal(err)
		}
		checkBlock(t, &b, rowsBlock(rows, nil))
	}
}

func TestBoolEncoding(t *testing.T) {
	var e boolEnc
	for _, v := range []bool{true, false, true, true, false, false, false, false, true} {
		e.add(v)
	}
	// LSB first: 1,0,1,1,0,0,0,0 then 1.
	if got := e.appendTo(nil); len(got) != 2 || got[0] != 0b0000_1101 || got[1] != 0b1 {
		t.Fatalf("bitmap %08b", got)
	}
	if !checkBools(e.b, 9) || checkBools(e.b, 17) || checkBools(e.b, 8) {
		t.Fatal("checkBools")
	}
}
