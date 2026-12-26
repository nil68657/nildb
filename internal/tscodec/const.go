package tscodec

import "go.mongodb.org/mongo-driver/v2/bson"

// EncConst layout: | BSON type (1) | length (uv) | value bytes |, once. Every
// present row of the column holds that value. The Builder picks it when two
// or more present rows hold the same type and the same bytes, so a NaN, a
// -0 and a +0 are only constant with themselves.

// parseConst reads the one value of an EncConst column of kind k and checks
// that its type gives that kind. The value aliases src.
func parseConst(src []byte, k Kind) (bson.RawValue, error) {
	v, rest, err := readTypedValue(src)
	if err != nil {
		return v, err
	}
	if len(rest) != 0 || kindOf(v.Type) != k {
		return bson.RawValue{}, ErrCorrupt
	}
	return v, nil
}
