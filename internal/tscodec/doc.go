// Package tscodec encodes time-series columns: the chunk header (design
// §3.3) and chunk body (§3.4) of docs/design/aliasing-and-timeseries.md,
// the head-row values of §3.5, the Builder that the sealer fills one part at
// a time, the Appender that holds one segment of an entity's unsealed tail,
// and the decoded Block that the block executor reads. It imports no other
// NilDB package, so every engine stores the same bytes.
//
// The Builder picks one encoding per column per part:
//
//	EncTime      time column: delta-of-delta in Prometheus' bucket widths (time.go)
//	EncInt       int32, int64, Date: first value, then simple8b words of zigzag deltas (int.go)
//	EncFloatInt  doubles that all have an exact int64 form, through EncInt (floatint.go)
//	EncFloat     other doubles: Prometheus XOR (xor.go)
//	EncBool      bitmap (bool.go)
//	EncString    dictionary plus EncInt over the codes (string.go)
//	EncBSON      raw BSON values, for mixed kinds and every other type (bsoncol.go)
//	EncConst     one value, when two or more present rows hold the same bytes (const.go)
//
// Copied code: bstream.go, time.go and xor.go come from Prometheus
// tsdb/chunkenc (Apache-2.0; LICENSE-prometheus.txt, NOTICE-prometheus.txt),
// which took them from go-tsz (BSD-2-Clause; NOTICE-go-tsz.txt). simple8b.go
// comes from jwilder/encoding (MIT; LICENSE-jwilder-encoding.txt). Each of
// those files starts with a header naming its source, its licence and NilDB's
// changes.
//
// Two details go past the design's tables:
//
//   - Simple8b selectors 0 and 1 hold runs of 240 and 120 zeros. jwilder's
//     hold runs of ones; here the packed values are zigzag deltas, and 0 (an
//     unchanged value) is the common one.
//   - EncInt stores the deltas as zigzag varints when one of them needs more
//     than 60 bits after zigzag, which simple8b cannot hold. The word count
//     is then 0 although two or more values follow, which a simple8b body
//     never has.
//
// Decoders return ErrCorrupt for input they cannot account for exactly:
// short or trailing bytes, more than MaxPartRows rows, a kind and encoding
// that do not pair, BSON bytes that do not validate. They do not panic on
// any input, and a decoder given a count n refuses it before allocating when
// the source is too short to hold n values.
package tscodec

import (
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// FormatVersion is the first byte of every header and body.
const FormatVersion = 1

// MaxPartRows bounds the rows of one chunk part and one tail segment
// (decision A10), so Block.Sel indexes fit a uint16 and a decoded block's
// size is bounded for the per-worker scratch charge.
const MaxPartRows = 4096

// ErrCorrupt reports bytes that no encoder in this package writes.
var ErrCorrupt = errors.New("tscodec: corrupt data")

// Encoding is the first byte of a column blob in a body and the encoding
// byte of a column header.
type Encoding uint8

const (
	EncTime     Encoding = 0x01 // delta-of-delta, Prometheus bucket widths
	EncInt      Encoding = 0x02 // first value, then simple8b words of zigzag(delta)
	EncFloat    Encoding = 0x03 // Prometheus XOR
	EncFloatInt Encoding = 0x04 // integral float64 values through EncInt
	EncBool     Encoding = 0x05 // bitmap
	EncString   Encoding = 0x06 // dictionary plus simple8b codes
	EncBSON     Encoding = 0x07 // raw BSON values
	EncConst    Encoding = 0x08 // one value for every present row
)

// String returns the constant's name without the Enc prefix.
func (e Encoding) String() string {
	switch e {
	case EncTime:
		return "time"
	case EncInt:
		return "int"
	case EncFloat:
		return "float"
	case EncFloatInt:
		return "floatint"
	case EncBool:
		return "bool"
	case EncString:
		return "string"
	case EncBSON:
		return "bson"
	case EncConst:
		return "const"
	}
	return "invalid"
}

// Kind is the value type of one column in one part. A field whose present
// values in a part all have one of the first six types gets that kind; any
// other type, or a mixture of types (int32 with int64 included), is
// KindBSON, so every stored value comes back with its exact BSON type.
type Kind uint8

const (
	KindInt32 Kind = iota + 1
	KindInt64
	KindDouble
	KindDate
	KindBool
	KindString
	KindBSON // mixed kinds, objects, arrays, ObjectIds, anything else
)

// String returns the kind's lowercase name.
func (k Kind) String() string {
	switch k {
	case KindInt32:
		return "int32"
	case KindInt64:
		return "int64"
	case KindDouble:
		return "double"
	case KindDate:
		return "date"
	case KindBool:
		return "bool"
	case KindString:
		return "string"
	case KindBSON:
		return "bson"
	}
	return "none"
}

// kindOf maps a BSON type to the kind a column of only that type gets.
func kindOf(t bson.Type) Kind {
	switch t {
	case bson.TypeInt32:
		return KindInt32
	case bson.TypeInt64:
		return KindInt64
	case bson.TypeDouble:
		return KindDouble
	case bson.TypeDateTime:
		return KindDate
	case bson.TypeBoolean:
		return KindBool
	case bson.TypeString:
		return KindString
	}
	return KindBSON
}

// validKindEnc reports whether a column header may pair k with e.
func validKindEnc(k Kind, e Encoding) bool {
	if e == EncConst {
		return k >= KindInt32 && k <= KindBSON
	}
	switch k {
	case KindInt32, KindInt64, KindDate:
		return e == EncInt
	case KindDouble:
		return e == EncFloat || e == EncFloatInt
	case KindBool:
		return e == EncBool
	case KindString:
		return e == EncString
	case KindBSON:
		return e == EncBSON
	}
	return false
}

// intKind reports whether k stores its values in Column.Ints.
func intKind(k Kind) bool { return k == KindInt32 || k == KindInt64 || k == KindDate }

// FieldValue is one measurement field of one row. Field 0 is the time
// column and never appears in a FieldValue.
type FieldValue struct {
	Field uint32
	V     bson.RawValue
}
