package tscodec

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Value constructors shared by the package's tests.

func rvInt32(v int32) bson.RawValue {
	return bson.RawValue{Type: bson.TypeInt32, Value: binary.LittleEndian.AppendUint32(nil, uint32(v))}
}

func rvInt64(v int64) bson.RawValue {
	return bson.RawValue{Type: bson.TypeInt64, Value: binary.LittleEndian.AppendUint64(nil, uint64(v))}
}

func rvDate(ms int64) bson.RawValue {
	return bson.RawValue{Type: bson.TypeDateTime, Value: binary.LittleEndian.AppendUint64(nil, uint64(ms))}
}

func rvDouble(f float64) bson.RawValue {
	return bson.RawValue{Type: bson.TypeDouble, Value: binary.LittleEndian.AppendUint64(nil, math.Float64bits(f))}
}

func rvBool(b bool) bson.RawValue {
	v := byte(0)
	if b {
		v = 1
	}
	return bson.RawValue{Type: bson.TypeBoolean, Value: []byte{v}}
}

func rvString(s string) bson.RawValue {
	v := binary.LittleEndian.AppendUint32(nil, uint32(len(s)+1))
	v = append(v, s...)
	return bson.RawValue{Type: bson.TypeString, Value: append(v, 0)}
}

func rvNull() bson.RawValue { return bson.RawValue{Type: bson.TypeNull, Value: []byte{}} }

func rvOID(b byte) bson.RawValue {
	v := bytes.Repeat([]byte{b}, 12)
	return bson.RawValue{Type: bson.TypeObjectID, Value: v}
}

func rvDoc(t *testing.T, d bson.D) bson.RawValue {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: b}
}

func rvArray(t *testing.T, vals ...any) bson.RawValue {
	t.Helper()
	typ, b, err := bson.MarshalValue(bson.A(vals))
	if err != nil {
		t.Fatal(err)
	}
	return bson.RawValue{Type: typ, Value: b}
}

func fv(field uint32, v bson.RawValue) FieldValue { return FieldValue{Field: field, V: v} }

// testRow is one row for builders and appenders.
type testRow struct {
	ts   int64
	vals []FieldValue
}

// buildPart runs rows through a Builder.
func buildPart(t testing.TB, rows []testRow) (Header, []byte) {
	t.Helper()
	b := NewBuilder()
	for _, r := range rows {
		b.Add(r.ts, r.vals)
	}
	h, body, err := b.Finish(7)
	if err != nil {
		t.Fatal(err)
	}
	return h, body
}

// roundTripHeader appends h and parses it back, as a stored part would be.
func roundTripHeader(t testing.TB, h Header) Header {
	t.Helper()
	var out Header
	if err := ParseHeader(h.Append(nil), &out); err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}
	return out
}

// checkBlock reports how got differs from want, cell by cell, and checks
// the Column invariants on got.
func checkBlock(t testing.TB, got, want *Block) {
	t.Helper()
	if got.N != want.N {
		t.Fatalf("N = %d, want %d", got.N, want.N)
	}
	if len(got.Time) != got.N {
		t.Fatalf("len(Time) = %d, want %d", len(got.Time), got.N)
	}
	for i := range got.N {
		if got.Time[i] != want.Time[i] {
			t.Fatalf("Time[%d] = %d, want %d", i, got.Time[i], want.Time[i])
		}
	}
	if len(got.Cols) != len(want.Cols) {
		t.Fatalf("%d columns, want %d", len(got.Cols), len(want.Cols))
	}
	for ci := range got.Cols {
		g, w := &got.Cols[ci], &want.Cols[ci]
		if g.Field != w.Field || g.Kind != w.Kind {
			t.Fatalf("column %d is field %d kind %v, want field %d kind %v", ci, g.Field, g.Kind, w.Field, w.Kind)
		}
		checkColumn(t, g, got.N)
		for r := range got.N {
			gv, wv := got.Value(ci, r), want.Value(ci, r)
			if gv.Type != wv.Type || !bytes.Equal(gv.Value, wv.Value) {
				t.Fatalf("field %d row %d = %v %x, want %v %x", g.Field, r, gv.Type, gv.Value, wv.Type, wv.Value)
			}
		}
	}
}

// checkColumn checks the invariants Column's comment states.
func checkColumn(t testing.TB, c *Column, n int) {
	t.Helper()
	if c.Kind == 0 {
		if c.Present == nil || c.Present.Count(n) != 0 {
			t.Fatalf("field %d: Kind 0 column needs an empty non-nil Present", c.Field)
		}
		return
	}
	if c.Present != nil && c.Present.Count(n) == n {
		t.Fatalf("field %d: Present set although every row is present", c.Field)
	}
	set := 0
	for _, l := range []int{len(c.Ints), len(c.Floats), len(c.Strs), len(c.Raw)} {
		if l != 0 {
			set++
			if l != n {
				t.Fatalf("field %d: value slice has %d entries, want %d", c.Field, l, n)
			}
		}
	}
	if c.Bools != nil {
		set++
	}
	if set != 1 {
		t.Fatalf("field %d kind %v: %d value slices set", c.Field, c.Kind, set)
	}
}

// rowsBlock is the block a reader expects for rows: each field's kind is
// the one kind of its values, or KindBSON.
func rowsBlock(rows []testRow, fields []uint32) *Block {
	b := &Block{N: len(rows)}
	for _, r := range rows {
		b.Time = append(b.Time, r.ts)
	}
	if fields == nil {
		seen := map[uint32]bool{}
		for _, r := range rows {
			for _, v := range r.vals {
				if !seen[v.Field] {
					seen[v.Field] = true
					fields = append(fields, v.Field)
				}
			}
		}
		sortU32(fields)
	}
	for _, f := range fields {
		cells := make([]bson.RawValue, len(rows))
		for i, r := range rows {
			for _, v := range r.vals {
				if v.Field == f {
					cells[i] = v.V
				}
			}
		}
		fillColumn(b.nextCol(), f, cells, b)
	}
	return b
}

func sortU32(s []uint32) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func TestBlockValueEveryKind(t *testing.T) {
	rows := []testRow{
		{1, []FieldValue{fv(1, rvInt32(-5)), fv(2, rvInt64(1<<40)), fv(3, rvDate(-1)), fv(4, rvDouble(2.5)),
			fv(5, rvBool(true)), fv(6, rvString("héllo")), fv(7, rvOID(9))}},
		{2, []FieldValue{fv(1, rvInt32(6)), fv(4, rvDouble(math.Inf(-1))), fv(5, rvBool(false)), fv(6, rvString(""))}},
	}
	h, body := buildPart(t, rows)
	var b Block
	if err := Decode(&h, body, nil, &b); err != nil {
		t.Fatal(err)
	}
	checkBlock(t, &b, rowsBlock(rows, nil))
	for ci := range b.Cols {
		for r, row := range rows {
			want := bson.RawValue{}
			for _, v := range row.vals {
				if v.Field == b.Cols[ci].Field {
					want = v.V
				}
			}
			got := b.Value(ci, r)
			if got.Type != want.Type || !bytes.Equal(got.Value, want.Value) {
				t.Errorf("Value(%d, %d) = %v %x, want %v %x", ci, r, got.Type, got.Value, want.Type, want.Value)
			}
		}
	}
	if v := b.Value(0, 5); v.Type != 0 {
		t.Errorf("Value past N = %v, want zero", v)
	}
}

func TestBlockResetKeepsMemory(t *testing.T) {
	rows := []testRow{{1, []FieldValue{fv(1, rvInt64(1))}}, {2, []FieldValue{fv(1, rvInt64(2))}}}
	h, body := buildPart(t, rows)
	var b Block
	if err := Decode(&h, body, nil, &b); err != nil {
		t.Fatal(err)
	}
	ints := &b.Cols[0].Ints[0]
	b.Reset()
	if b.N != 0 || len(b.Time) != 0 || len(b.Cols) != 0 || b.Sel != nil {
		t.Fatalf("Reset left %+v", b)
	}
	if err := Decode(&h, body, nil, &b); err != nil {
		t.Fatal(err)
	}
	if &b.Cols[0].Ints[0] != ints {
		t.Error("second Decode did not reuse the column's memory")
	}
}
