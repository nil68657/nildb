package tscodec

import (
	"errors"
	"math"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestConstColumns(t *testing.T) {
	for _, v := range []bson.RawValue{
		rvDouble(42.5), rvDouble(math.NaN()), rvDouble(math.Copysign(0, -1)), rvInt64(-3), rvInt32(3),
		rvDate(m7Start), rvBool(true), rvBool(false), rvString("eu-west-1"), rvOID(7), rvNull(),
	} {
		var rows []testRow
		for i := range 300 {
			var vals []FieldValue
			if i%100 != 2 {
				vals = []FieldValue{fv(6, v)}
			}
			rows = append(rows, testRow{int64(i) * 1000, vals})
		}
		h, body := buildPart(t, rows)
		if h.Cols[0].Enc != EncConst || h.Cols[0].Kind != kindOf(v.Type) {
			t.Fatalf("%v %x: kind %v encoding %v", v.Type, v.Value, h.Cols[0].Kind, h.Cols[0].Enc)
		}
		h = roundTripHeader(t, h)
		var b Block
		if err := Decode(&h, body, nil, &b); err != nil {
			t.Fatal(err)
		}
		checkBlock(t, &b, rowsBlock(rows, nil))
		// The column blob is | enc | presence and runs | type | length | value |.
		if len(body) > 80+len(v.Value) {
			t.Errorf("%v: %d body bytes for a constant column", v.Type, len(body))
		}
	}
}

func TestConstNeedsSameBytes(t *testing.T) {
	rows := []testRow{
		{1, []FieldValue{fv(1, rvDouble(0))}},
		{2, []FieldValue{fv(1, rvDouble(math.Copysign(0, -1)))}},
	}
	h, _ := buildPart(t, rows)
	if h.Cols[0].Enc == EncConst {
		t.Fatal("0 and -0 encoded as one constant")
	}
}

func TestParseConst(t *testing.T) {
	src := appendTypedValue(nil, bson.TypeInt32, rvInt32(5).Value)
	if v, err := parseConst(src, KindInt32); err != nil || v.Type != bson.TypeInt32 {
		t.Fatalf("parseConst: %v %v", v, err)
	}
	for _, k := range []Kind{KindInt64, KindDouble, KindBSON} {
		if _, err := parseConst(src, k); !errors.Is(err, ErrCorrupt) {
			t.Errorf("int32 constant in a %v column: %v", k, err)
		}
	}
	if _, err := parseConst(append(src, 0), KindInt32); !errors.Is(err, ErrCorrupt) {
		t.Error("trailing byte accepted")
	}
	if _, err := parseConst(src[:len(src)-1], KindInt32); !errors.Is(err, ErrCorrupt) {
		t.Error("short value accepted")
	}
}
