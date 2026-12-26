package sqlfront

import (
	"math"
	"strconv"
	"strings"

	"github.com/nil68657/nildb/internal/nlq"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Row converts one result document to SQLite-shaped values in Columns
// order (design section 8.12): dates as nlq.DateText, booleans as 1 or 0,
// ObjectIds as hex, integers as int64, doubles as float64, strings as
// string, arrays as the JSON text nlq.Cell stores in the SQLite copy, and
// null, missing, documents and other kinds as nil. These are the values
// the SQLite copy holds for the same data, so rows compare equal.
func (t *Translation) Row(d bson.Raw) []any {
	out := make([]any, len(t.Fields))
	for i, f := range t.Fields {
		v, err := d.LookupErr(strings.Split(f, ".")...)
		if err != nil {
			continue
		}
		out[i] = sqlValue(v)
	}
	return out
}

func sqlValue(v bson.RawValue) any {
	switch v.Type {
	case bson.TypeString:
		return v.StringValue()
	case bson.TypeInt32:
		return int64(v.Int32())
	case bson.TypeInt64:
		return v.Int64()
	case bson.TypeDouble:
		f := v.Double()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil
		}
		return f
	case bson.TypeDecimal128:
		f, err := strconv.ParseFloat(v.Decimal128().String(), 64)
		if err != nil {
			return nil
		}
		return f
	case bson.TypeBoolean:
		if v.Boolean() {
			return int64(1)
		}
		return int64(0)
	case bson.TypeDateTime:
		return nlq.DateText(v.DateTime())
	case bson.TypeObjectID:
		return v.ObjectID().Hex()
	case bson.TypeArray:
		lit := nlq.Cell(v)
		if lit == "NULL" {
			return nil
		}
		return strings.ReplaceAll(lit[1:len(lit)-1], "''", "'")
	}
	return nil
}
