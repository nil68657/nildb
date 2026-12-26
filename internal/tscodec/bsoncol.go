package tscodec

import (
	"bytes"
	"encoding/binary"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// EncBSON layout: per present row | BSON type (1) | length (uv) | value
// bytes |, the value bytes being the BSON encoding of the value without a
// type byte or field name.

// bsonEnc encodes raw BSON values one at a time.
type bsonEnc struct {
	n int
	b []byte
}

func (e *bsonEnc) reset() {
	e.n = 0
	e.b = e.b[:0]
}

func (e *bsonEnc) add(t bson.Type, v []byte) {
	e.b = appendTypedValue(e.b, t, v)
	e.n++
}

func (e *bsonEnc) size() int { return len(e.b) }

func (e *bsonEnc) appendTo(dst []byte) []byte { return append(dst, e.b...) }

// appendTypedValue appends | type (1) | length (uv) | bytes |.
func appendTypedValue(dst []byte, t bson.Type, v []byte) []byte {
	dst = append(dst, byte(t))
	dst = binary.AppendUvarint(dst, uint64(len(v)))
	return append(dst, v...)
}

// readTypedValue reads one | type | length | bytes | from src and checks
// the bytes with validValue. The value aliases src.
func readTypedValue(src []byte) (bson.RawValue, []byte, error) {
	if len(src) < 2 {
		return bson.RawValue{}, src, ErrCorrupt
	}
	t := bson.Type(src[0])
	l, k := binary.Uvarint(src[1:])
	if k <= 0 || l > uint64(len(src)-1-k) {
		return bson.RawValue{}, src, ErrCorrupt
	}
	v := src[1+k : 1+k+int(l)]
	if !validValue(t, v) {
		return bson.RawValue{}, src, ErrCorrupt
	}
	return bson.RawValue{Type: t, Value: v}, src[1+k+int(l):], nil
}

// parseBSONValues decodes the EncBSON form of n values, copying each value
// into *arena.
func parseBSONValues(out []bson.RawValue, src []byte, n int, arena *[]byte) ([]bson.RawValue, error) {
	// Each value takes at least two bytes.
	if n < 0 || n > len(src)/2 {
		return out, ErrCorrupt
	}
	for range n {
		v, rest, err := readTypedValue(src)
		if err != nil {
			return out, err
		}
		out = append(out, copyValue(v, arena))
		src = rest
	}
	if len(src) != 0 {
		return out, ErrCorrupt
	}
	return out, nil
}

// copyValue copies v's bytes into *arena.
func copyValue(v bson.RawValue, arena *[]byte) bson.RawValue {
	start := len(*arena)
	*arena = append(*arena, v.Value...)
	return bson.RawValue{Type: v.Type, Value: (*arena)[start:len(*arena):len(*arena)]}
}

// maxDepth bounds document nesting in validValue. MongoDB allows 100
// levels; the bound keeps a crafted input from recursing without limit.
const maxDepth = 200

// validValue reports whether v is exactly one well-formed BSON value of
// type t: the length its type implies equals len(v), strings end in NUL,
// booleans are 0 or 1, and documents and arrays hold well-formed elements
// at every level.
func validValue(t bson.Type, v []byte) bool { return validValueDepth(t, v, 0) }

func validValueDepth(t bson.Type, v []byte, depth int) bool {
	switch t {
	case bson.TypeDouble, bson.TypeInt64, bson.TypeDateTime, bson.TypeTimestamp:
		return len(v) == 8
	case bson.TypeInt32:
		return len(v) == 4
	case bson.TypeBoolean:
		return len(v) == 1 && v[0] <= 1
	case bson.TypeNull, bson.TypeUndefined, bson.TypeMinKey, bson.TypeMaxKey:
		return len(v) == 0
	case bson.TypeObjectID:
		return len(v) == 12
	case bson.TypeDecimal128:
		return len(v) == 16
	case bson.TypeString, bson.TypeJavaScript, bson.TypeSymbol:
		return validString(v)
	case bson.TypeEmbeddedDocument, bson.TypeArray:
		return validDoc(v, depth)
	case bson.TypeCodeWithScope:
		// | total int32 | string | document |
		if len(v) < 14 || int64(int32(binary.LittleEndian.Uint32(v))) != int64(len(v)) {
			return false
		}
		sl := int64(int32(binary.LittleEndian.Uint32(v[4:])))
		if sl < 1 || 8+sl > int64(len(v)) {
			return false
		}
		return validString(v[4:8+sl]) && validDoc(v[8+sl:], depth)
	case bson.TypeDBPointer:
		// | string | ObjectId (12) |
		return len(v) >= 17 && validString(v[:len(v)-12])
	case bson.TypeBinary, bson.TypeRegex:
		val, rest, ok := bsoncore.ReadValue(v, bsoncore.Type(t))
		return ok && len(rest) == 0 && len(val.Data) == len(v)
	}
	return false
}

// validString checks a BSON string: int32 length including the NUL, the
// bytes, the NUL.
func validString(v []byte) bool {
	return len(v) >= 5 && int64(int32(binary.LittleEndian.Uint32(v)))+4 == int64(len(v)) && v[len(v)-1] == 0
}

// validDoc checks a BSON document or array: int32 length, elements of
// | type | cstring key | value |, a NUL.
func validDoc(v []byte, depth int) bool {
	if depth >= maxDepth || len(v) < 5 || int64(int32(binary.LittleEndian.Uint32(v))) != int64(len(v)) || v[len(v)-1] != 0 {
		return false
	}
	body := v[4 : len(v)-1]
	for len(body) > 0 {
		t := bson.Type(body[0])
		k := bytes.IndexByte(body[1:], 0)
		if k < 0 {
			return false
		}
		rest := body[2+k:]
		val, _, ok := bsoncore.ReadValue(rest, bsoncore.Type(t))
		if !ok || !validValueDepth(t, val.Data, depth+1) {
			return false
		}
		body = rest[len(val.Data):]
	}
	return true
}
