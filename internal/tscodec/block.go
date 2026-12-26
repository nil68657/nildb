package tscodec

import (
	"encoding/binary"
	"math"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Column holds one field's decoded values. Present is nil when every row
// has the field. Exactly one value slice is set, by Kind, and it has one
// entry per row of the block, indexed by row; an absent row holds the zero
// value (0, false, nil or an empty RawValue). Kind 0 marks a field the part
// does not have: Present is then a non-nil bitmap with no bit set and no
// value slice is set.
type Column struct {
	Field   uint32
	Kind    Kind
	Present Bitmap
	Ints    []int64 // KindInt32, KindInt64, KindDate
	Floats  []float64
	Bools   Bitmap
	Strs    [][]byte
	Raw     []bson.RawValue
}

// Has reports whether row has a value.
func (c *Column) Has(row int) bool {
	return c.Kind != 0 && (c.Present == nil || c.Present.Get(row))
}

// Block is one decoded chunk part: rows in time order. Its slices, and the
// bytes its strings and raw values point to, stay valid until the next
// Decode into it or its next Reset.
type Block struct {
	N    int
	Time []int64
	Cols []Column
	Sel  []uint16 // selected rows after a filter; nil means all; N <= MaxPartRows

	arena    []byte   // bytes of Strs and Raw values
	iscratch []int64  // integer scratch: string codes, EncFloatInt values
	runs     []uint32 // presence runs of the column being decoded
	ends     []int    // body offset table
}

// Value returns the BSON form of one cell, or a zero RawValue when the row
// lacks the field. A KindBSON value shares memory with the block; other
// kinds are encoded into new bytes.
func (b *Block) Value(col, row int) bson.RawValue {
	c := &b.Cols[col]
	if row < 0 || row >= b.N || !c.Has(row) {
		return bson.RawValue{}
	}
	if c.Kind == KindBSON {
		return c.Raw[row]
	}
	t, v := appendCell(nil, c, row)
	return bson.RawValue{Type: t, Value: v}
}

// Reset empties b and keeps its memory for the next Decode.
func (b *Block) Reset() {
	b.N = 0
	b.Time = b.Time[:0]
	b.Cols = b.Cols[:0]
	b.Sel = nil
	b.arena = b.arena[:0]
}

// nextCol appends a column to b, reusing the memory of the column that last
// sat in that position.
func (b *Block) nextCol() *Column {
	if len(b.Cols) < cap(b.Cols) {
		b.Cols = b.Cols[:len(b.Cols)+1]
	} else {
		b.Cols = append(b.Cols, Column{})
	}
	return &b.Cols[len(b.Cols)-1]
}

// appendCell appends the BSON bytes of a present cell to dst and returns
// its type and dst.
func appendCell(dst []byte, c *Column, row int) (bson.Type, []byte) {
	switch c.Kind {
	case KindInt32:
		return bson.TypeInt32, binary.LittleEndian.AppendUint32(dst, uint32(int32(c.Ints[row])))
	case KindInt64:
		return bson.TypeInt64, binary.LittleEndian.AppendUint64(dst, uint64(c.Ints[row]))
	case KindDate:
		return bson.TypeDateTime, binary.LittleEndian.AppendUint64(dst, uint64(c.Ints[row]))
	case KindDouble:
		return bson.TypeDouble, binary.LittleEndian.AppendUint64(dst, math.Float64bits(c.Floats[row]))
	case KindBool:
		if c.Bools.Get(row) {
			return bson.TypeBoolean, append(dst, 1)
		}
		return bson.TypeBoolean, append(dst, 0)
	case KindString:
		s := c.Strs[row]
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)+1))
		dst = append(dst, s...)
		return bson.TypeString, append(dst, 0)
	case KindBSON:
		return c.Raw[row].Type, append(dst, c.Raw[row].Value...)
	}
	return 0, dst
}

// fillColumn sets c to the column of field whose row i holds cells[i]; a
// cell with Type 0 is absent. The kind is the one kind of all present
// cells, or KindBSON when they differ, as the Builder decides it. Strings
// and raw values are copied into b's arena.
func fillColumn(c *Column, field uint32, cells []bson.RawValue, b *Block) {
	n := len(cells)
	kind, present := Kind(0), 0
	for _, v := range cells {
		if v.Type == 0 {
			continue
		}
		if k := kindOf(v.Type); present == 0 {
			kind = k
		} else if k != kind {
			kind = KindBSON
		}
		present++
	}
	old := *c
	*c = Column{Field: field, Kind: kind}
	if present < n {
		c.Present = zeroBitmap(old.Present, n)
		for i, v := range cells {
			if v.Type != 0 {
				c.Present.Set(i)
			}
		}
	}
	if present == 0 {
		c.Kind = 0
		return
	}
	switch {
	case intKind(kind):
		c.Ints = slices.Grow(old.Ints[:0], n)[:n]
		for i, v := range cells {
			switch v.Type {
			case 0:
				c.Ints[i] = 0
			case bson.TypeInt32:
				c.Ints[i] = int64(int32(binary.LittleEndian.Uint32(v.Value)))
			default:
				c.Ints[i] = int64(binary.LittleEndian.Uint64(v.Value))
			}
		}
	case kind == KindDouble:
		c.Floats = slices.Grow(old.Floats[:0], n)[:n]
		for i, v := range cells {
			c.Floats[i] = 0
			if v.Type != 0 {
				c.Floats[i] = math.Float64frombits(binary.LittleEndian.Uint64(v.Value))
			}
		}
	case kind == KindBool:
		c.Bools = zeroBitmap(old.Bools, n)
		for i, v := range cells {
			if v.Type != 0 && v.Value[0] == 1 {
				c.Bools.Set(i)
			}
		}
	case kind == KindString:
		c.Strs = slices.Grow(old.Strs[:0], n)[:n]
		for i, v := range cells {
			c.Strs[i] = nil
			if v.Type != 0 {
				s := copyValue(v, &b.arena).Value
				c.Strs[i] = s[4 : len(s)-1]
			}
		}
	default:
		c.Raw = slices.Grow(old.Raw[:0], n)[:n]
		for i, v := range cells {
			c.Raw[i] = bson.RawValue{}
			if v.Type != 0 {
				c.Raw[i] = copyValue(v, &b.arena)
			}
		}
	}
}
