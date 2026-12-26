package tscodec

import (
	"encoding/binary"
	"errors"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestBSONColumn(t *testing.T) {
	doc := rvDoc(t, bson.D{{Key: "x", Value: int32(1)}, {Key: "nested", Value: bson.D{{Key: "y", Value: bson.A{1, "two"}}}}})
	vals := []bson.RawValue{
		rvOID(1), rvNull(), doc, rvArray(t, 1, 2), rvInt32(5), rvInt64(5), rvDouble(5), rvString("s"),
		rvBool(true), rvDate(5), {Type: bson.TypeDecimal128, Value: make([]byte, 16)},
		{Type: bson.TypeTimestamp, Value: make([]byte, 8)}, {Type: bson.TypeMinKey, Value: []byte{}},
	}
	var rows []testRow
	for i, v := range vals {
		rows = append(rows, testRow{int64(i), []FieldValue{fv(9, v)}})
		rows = append(rows, testRow{int64(i), nil})
	}
	h, body := buildPart(t, rows)
	if h.Cols[0].Kind != KindBSON || h.Cols[0].Enc != EncBSON {
		t.Fatalf("kind %v encoding %v", h.Cols[0].Kind, h.Cols[0].Enc)
	}
	var b Block
	if err := Decode(&h, body, nil, &b); err != nil {
		t.Fatal(err)
	}
	checkBlock(t, &b, rowsBlock(rows, nil))
}

func TestValidValue(t *testing.T) {
	good := []bson.RawValue{
		rvDoc(t, bson.D{}), rvDoc(t, bson.D{{Key: "a", Value: bson.D{{Key: "b", Value: bson.A{bson.D{}}}}}}),
		rvString(""), rvNull(), rvOID(0),
		{Type: bson.TypeBinary, Value: []byte{2, 0, 0, 0, 0, 'h', 'i'}},
		{Type: bson.TypeRegex, Value: []byte{'a', 0, 'i', 0}},
		{Type: bson.TypeJavaScript, Value: rvString("f()").Value},
		{Type: bson.TypeDBPointer, Value: append(rvString("ns").Value, make([]byte, 12)...)},
	}
	cws := binary.LittleEndian.AppendUint32(nil, 0)
	cws = append(cws, rvString("x").Value...)
	cws = append(cws, rvDoc(t, bson.D{}).Value...)
	binary.LittleEndian.PutUint32(cws, uint32(len(cws)))
	good = append(good, bson.RawValue{Type: bson.TypeCodeWithScope, Value: cws})
	for _, v := range good {
		if !validValue(v.Type, v.Value) {
			t.Errorf("validValue(%v, %x) = false", v.Type, v.Value)
		}
	}
	nested := rvDoc(t, bson.D{{Key: "a", Value: bson.D{{Key: "b", Value: "c"}}}}).Value
	brokenNested := append([]byte(nil), nested...)
	brokenNested[len(brokenNested)-3] = 'x' // the inner string's NUL
	deep := []byte{5, 0, 0, 0, 0}
	for range maxDepth + 1 {
		inner := deep
		deep = binary.LittleEndian.AppendUint32(nil, uint32(4+1+2+len(inner)+1))
		deep = append(deep, byte(bson.TypeEmbeddedDocument), 'k', 0)
		deep = append(deep, inner...)
		deep = append(deep, 0)
	}
	bad := []bson.RawValue{
		{Type: bson.TypeDouble, Value: make([]byte, 7)},
		{Type: bson.TypeInt32, Value: make([]byte, 8)},
		{Type: bson.TypeBoolean, Value: []byte{2}},
		{Type: bson.TypeNull, Value: []byte{0}},
		{Type: bson.TypeString, Value: []byte{2, 0, 0, 0, 'a', 'b'}},
		{Type: bson.TypeString, Value: []byte{9, 0, 0, 0, 'a', 0}},
		{Type: bson.TypeString, Value: []byte{0xff, 0xff, 0xff, 0xff, 0}},
		{Type: bson.TypeEmbeddedDocument, Value: []byte{6, 0, 0, 0, 0}},
		{Type: bson.TypeEmbeddedDocument, Value: brokenNested},
		{Type: bson.TypeEmbeddedDocument, Value: deep},
		{Type: bson.TypeArray, Value: []byte{5, 0, 0, 0}},
		{Type: bson.TypeRegex, Value: []byte{'a', 0, 'i'}},
		{Type: 0x00, Value: nil},
		{Type: 0x20, Value: nil},
	}
	for _, v := range bad {
		if validValue(v.Type, v.Value) {
			t.Errorf("validValue(%v, %x) = true", v.Type, v.Value)
		}
	}
}

func TestParseBSONValuesCorrupt(t *testing.T) {
	var e bsonEnc
	e.add(bson.TypeObjectID, make([]byte, 12))
	e.add(bson.TypeNull, nil)
	src := e.appendTo(nil)
	var arena []byte
	if out, err := parseBSONValues(nil, src, 2, &arena); err != nil || len(out) != 2 {
		t.Fatalf("parseBSONValues: %v", err)
	}
	for n := range len(src) {
		if _, err := parseBSONValues(nil, src[:n], 2, &arena); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%d of %d bytes: %v", n, len(src), err)
		}
	}
	if _, err := parseBSONValues(nil, src, 1, &arena); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("one value too few: %v", err)
	}
	if _, err := parseBSONValues(nil, src, 1<<30, &arena); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("huge count: %v", err)
	}
}
