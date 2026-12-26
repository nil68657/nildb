package tscodec

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestHeadRowGoldenTSSample(t *testing.T) {
	// | 0x00 sample | 0x01 field | 0x01 field id 1 (value) | 0x01 double | 1.5 LE |
	const want = "00010101000000000000f83f"
	got := AppendHeadRow(nil, []FieldValue{fv(1, rvDouble(1.5))})
	if hex.EncodeToString(got) != want || len(got) != 12 {
		t.Fatalf("TS.* head row %x (%d bytes), want %s (12 bytes)", got, len(got), want)
	}
	kind, vals, _, err := ParseHeadRow(got, nil)
	if err != nil || kind != RowSample || len(vals) != 1 || vals[0].Field != 1 ||
		vals[0].V.Type != bson.TypeDouble || !bytes.Equal(vals[0].V.Value, rvDouble(1.5).Value) {
		t.Fatalf("ParseHeadRow: %v %v %+v", err, kind, vals)
	}
}

func TestHeadRowRoundTrip(t *testing.T) {
	vals := []FieldValue{
		fv(1, rvDouble(math.Copysign(0, -1))),
		fv(2, rvInt32(math.MinInt32)),
		fv(3, rvInt64(math.MaxInt64)),
		fv(4, rvDate(-62135596800000)),
		fv(5, rvBool(true)),
		fv(6, rvString("")),
		fv(7, rvString("tag\x00value")),
		fv(8, rvOID(0xab)),
		fv(9, rvNull()),
		fv(10, rvDoc(t, bson.D{{Key: "a", Value: int32(1)}, {Key: "b", Value: bson.D{{Key: "c", Value: "d"}}}})),
		fv(11, rvArray(t, 1, "x", 2.5)),
		fv(1<<32-1, rvBool(false)),
	}
	row := AppendHeadRow([]byte("prefix"), vals)
	if string(row[:6]) != "prefix" {
		t.Fatal("AppendHeadRow overwrote dst")
	}
	buf := make([]FieldValue, 0, 3)
	kind, out, _, err := ParseHeadRow(row[6:], buf)
	if err != nil || kind != RowSample || len(out) != len(vals) {
		t.Fatalf("ParseHeadRow: %v %v, %d values", err, kind, len(out))
	}
	for i := range vals {
		if out[i].Field != vals[i].Field || out[i].V.Type != vals[i].V.Type || !bytes.Equal(out[i].V.Value, vals[i].V.Value) {
			t.Errorf("value %d = %+v, want %+v", i, out[i], vals[i])
		}
	}
	// The values are copies.
	clear(row)
	if out[5].V.Value[0] != 1 {
		t.Error("parsed values share memory with the input")
	}
	empty := AppendHeadRow(nil, nil)
	if kind, out, _, err := ParseHeadRow(empty, nil); err != nil || kind != RowSample || len(out) != 0 {
		t.Fatalf("empty sample: %v %v %d", err, kind, len(out))
	}
}

func TestHeadRowDeleteMarker(t *testing.T) {
	for _, to := range []int64{0, -1, math.MaxInt64, math.MinInt64, 1700000000000} {
		m := AppendDeleteMarker(nil, to)
		if len(m) != 9 || m[0] != byte(RowDelete) {
			t.Fatalf("marker %x", m)
		}
		kind, out, got, err := ParseHeadRow(m, make([]FieldValue, 4))
		if err != nil || kind != RowDelete || len(out) != 0 || got != to {
			t.Fatalf("ParseHeadRow(marker %d) = %v %d %v", to, kind, got, err)
		}
	}
	if hex.EncodeToString(AppendDeleteMarker(nil, 0x0102030405060708)) != "010102030405060708" {
		t.Fatal("marker is not 0x01 and a big-endian int64")
	}
}

func TestHeadRowCorrupt(t *testing.T) {
	good := AppendHeadRow(nil, []FieldValue{fv(1, rvDouble(1)), fv(2, rvString("ab")), fv(3, rvDoc(t, bson.D{{Key: "k", Value: 1}}))})
	for n := range len(good) {
		if _, _, _, err := ParseHeadRow(good[:n], nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("prefix of %d bytes: %v", n, err)
		}
	}
	cases := map[string][]byte{
		"trailing byte":   append(AppendHeadRow(nil, []FieldValue{fv(1, rvBool(true))}), 0),
		"bool 2":          {0x00, 0x01, 0x01, byte(bson.TypeBoolean), 2},
		"field id 0":      {0x00, 0x01, 0x00, byte(bson.TypeBoolean), 1},
		"int32 overflow":  {0x00, 0x01, 0x01, byte(bson.TypeInt32), 0x80, 0x80, 0x80, 0x80, 0x10},
		"unknown kind":    {0x02},
		"short marker":    {0x01, 0, 0},
		"long marker":     append(AppendDeleteMarker(nil, 1), 0),
		"unknown type":    {0x00, 0x01, 0x01, 0x42, 0x00},
		"bad ObjectId":    {0x00, 0x01, 0x01, byte(bson.TypeObjectID), 0x02, 1, 2},
		"bad document":    {0x00, 0x01, 0x01, byte(bson.TypeEmbeddedDocument), 0x05, 5, 0, 0, 0, 1},
		"count too large": {0x00, 0x05, 0x01, byte(bson.TypeBoolean), 1},
		"empty":           {},
	}
	for name, b := range cases {
		if _, out, _, err := ParseHeadRow(b, make([]FieldValue, 0, 2)); !errors.Is(err, ErrCorrupt) || len(out) != 0 {
			t.Errorf("%s: %v, %d values", name, err, len(out))
		}
	}
}

func TestAppendHeadRowPanicsOnMalformedValue(t *testing.T) {
	for _, v := range []bson.RawValue{
		{Type: bson.TypeDouble, Value: []byte{1, 2}},
		{Type: bson.TypeInt32, Value: []byte{1}},
		{Type: bson.TypeString, Value: []byte{3, 0, 0, 0, 'a', 0}},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("no panic for %v %x", v.Type, v.Value)
				}
			}()
			AppendHeadRow(nil, []FieldValue{fv(1, v)})
		}()
	}
}
