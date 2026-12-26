package tscodec

import (
	"encoding/binary"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Head-row value layout (design §3.5):
//
//	sample:  | 0x00 (1) | field count (uv) | field ... |
//	field:   | field id (uv) | BSON type (1) | payload |
//	payload: double: f64 LE (8); int32, int64, date: zv; bool: 1 byte;
//	         string: | length (uv) | bytes |; anything else: | length (uv) | raw BSON value |
//	marker:  | 0x01 (1) | to: int64 BE (8) |
//
// The time is the head key's ts. A TS.* sample is
// | 0x00 | 0x01 | 0x01 | 0x01 | f64 |, 12 bytes (field 1 is value).

// RowKind is the first byte of a head-row value.
type RowKind uint8

const (
	RowSample RowKind = 0
	RowDelete RowKind = 1
)

// AppendHeadRow appends a sample row holding vals to dst. The caller passes
// well-formed values: AppendHeadRow panics on a double, int32, int64, Date,
// bool or string whose bytes have the wrong length, and writes other types
// as given.
func AppendHeadRow(dst []byte, vals []FieldValue) []byte {
	dst = append(dst, byte(RowSample))
	dst = binary.AppendUvarint(dst, uint64(len(vals)))
	for _, fv := range vals {
		v := fv.V
		dst = binary.AppendUvarint(dst, uint64(fv.Field))
		dst = append(dst, byte(v.Type))
		switch v.Type {
		case bson.TypeDouble:
			mustLen(v, 8)
			dst = append(dst, v.Value...)
		case bson.TypeInt32:
			mustLen(v, 4)
			dst = binary.AppendVarint(dst, int64(int32(binary.LittleEndian.Uint32(v.Value))))
		case bson.TypeInt64, bson.TypeDateTime:
			mustLen(v, 8)
			dst = binary.AppendVarint(dst, int64(binary.LittleEndian.Uint64(v.Value)))
		case bson.TypeBoolean:
			mustLen(v, 1)
			dst = append(dst, v.Value[0])
		case bson.TypeString:
			if !validString(v.Value) {
				panic("tscodec: AppendHeadRow: malformed string value")
			}
			s := v.Value[4 : len(v.Value)-1]
			dst = binary.AppendUvarint(dst, uint64(len(s)))
			dst = append(dst, s...)
		default:
			dst = binary.AppendUvarint(dst, uint64(len(v.Value)))
			dst = append(dst, v.Value...)
		}
	}
	return dst
}

func mustLen(v bson.RawValue, n int) {
	if len(v.Value) != n {
		panic("tscodec: AppendHeadRow: malformed " + v.Type.String() + " value")
	}
}

// AppendDeleteMarker appends a delete marker hiding the entity's older rows
// with times from the head key's ts to toMS, both included.
func AppendDeleteMarker(dst []byte, toMS int64) []byte {
	dst = append(dst, byte(RowDelete))
	return binary.BigEndian.AppendUint64(dst, uint64(toMS))
}

// ParseHeadRow decodes a head-row value. For a sample it appends the fields
// to vals[:0] and returns them as out; for a marker out is vals[:0] and
// toMS is the marker's end. The values in out are copies, so b may be
// reused. It returns ErrCorrupt for anything AppendHeadRow and
// AppendDeleteMarker do not write, field id 0, and values that do not
// validate as BSON.
func ParseHeadRow(b []byte, vals []FieldValue) (kind RowKind, out []FieldValue, toMS int64, err error) {
	arena := make([]byte, 0, 4*len(b))
	kind, out, toMS, _, err = parseHeadRow(b, vals, arena)
	return kind, out, toMS, err
}

// parseHeadRow is ParseHeadRow appending value bytes to arena.
func parseHeadRow(b []byte, vals []FieldValue, arena []byte) (RowKind, []FieldValue, int64, []byte, error) {
	out := vals[:0]
	if len(b) == 0 {
		return 0, out, 0, arena, ErrCorrupt
	}
	switch RowKind(b[0]) {
	case RowDelete:
		if len(b) != 9 {
			return 0, out, 0, arena, ErrCorrupt
		}
		return RowDelete, out, int64(binary.BigEndian.Uint64(b[1:])), arena, nil
	case RowSample:
	default:
		return 0, out, 0, arena, ErrCorrupt
	}
	cnt, k := binary.Uvarint(b[1:])
	// A field takes at least three bytes.
	if k <= 0 || cnt > uint64(len(b)-1-k)/3 {
		return 0, out, 0, arena, ErrCorrupt
	}
	src := b[1+k:]
	for range cnt {
		field, k := binary.Uvarint(src)
		if k <= 0 || field == 0 || field > math.MaxUint32 || len(src) < k+2 {
			return 0, out[:0], 0, arena, ErrCorrupt
		}
		t := bson.Type(src[k])
		src = src[k+1:]
		start := len(arena)
		switch t {
		case bson.TypeDouble:
			if len(src) < 8 {
				return 0, out[:0], 0, arena, ErrCorrupt
			}
			arena = append(arena, src[:8]...)
			src = src[8:]
		case bson.TypeInt32, bson.TypeInt64, bson.TypeDateTime:
			v, k := binary.Varint(src)
			if k <= 0 {
				return 0, out[:0], 0, arena, ErrCorrupt
			}
			src = src[k:]
			if t == bson.TypeInt32 {
				if v != int64(int32(v)) {
					return 0, out[:0], 0, arena, ErrCorrupt
				}
				arena = binary.LittleEndian.AppendUint32(arena, uint32(v))
			} else {
				arena = binary.LittleEndian.AppendUint64(arena, uint64(v))
			}
		case bson.TypeBoolean:
			if len(src) == 0 || src[0] > 1 {
				return 0, out[:0], 0, arena, ErrCorrupt
			}
			arena = append(arena, src[0])
			src = src[1:]
		default:
			l, k := binary.Uvarint(src)
			if k <= 0 || l > uint64(len(src)-k) {
				return 0, out[:0], 0, arena, ErrCorrupt
			}
			v := src[k : k+int(l)]
			src = src[k+int(l):]
			if t == bson.TypeString {
				if l >= math.MaxInt32 {
					return 0, out[:0], 0, arena, ErrCorrupt
				}
				arena = binary.LittleEndian.AppendUint32(arena, uint32(l+1))
				arena = append(arena, v...)
				arena = append(arena, 0)
			} else {
				if !validValue(t, v) {
					return 0, out[:0], 0, arena, ErrCorrupt
				}
				arena = append(arena, v...)
			}
		}
		out = append(out, FieldValue{Field: uint32(field), V: bson.RawValue{Type: t, Value: arena[start:len(arena):len(arena)]}})
	}
	if len(src) != 0 {
		return 0, out[:0], 0, arena, ErrCorrupt
	}
	return RowSample, out, 0, arena, nil
}
