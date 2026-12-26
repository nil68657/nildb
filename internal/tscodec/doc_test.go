package tscodec_test

import (
	"encoding/binary"
	"fmt"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/nil68657/nildb/internal/tscodec"
)

func double(f float64) bson.RawValue {
	return bson.RawValue{Type: bson.TypeDouble, Value: binary.LittleEndian.AppendUint64(nil, math.Float64bits(f))}
}

// The sealer's loop: add rows in time order, close a part when Full
// reports true, store the header and body, decode them later.
func Example() {
	b := tscodec.NewBuilder()
	for i := range 6 {
		b.Add(int64(i)*10_000, []tscodec.FieldValue{{Field: 1, V: double(float64(40 + i%3))}})
		if b.Full(60 << 10) {
			break
		}
	}
	h, body, err := b.Finish(1)
	if err != nil {
		panic(err)
	}
	stored := h.Append(nil)

	var parsed tscodec.Header
	if err := tscodec.ParseHeader(stored, &parsed); err != nil {
		panic(err)
	}
	col, _ := parsed.Col(1)
	fmt.Println(parsed.Rows, col.Kind, col.Enc, col.Stats.FMax)

	var blk tscodec.Block
	if err := tscodec.Decode(&parsed, body, []uint32{1}, &blk); err != nil {
		panic(err)
	}
	fmt.Println(blk.Time[5], blk.Cols[0].Floats)
	// Output:
	// 6 double floatint 42
	// 50000 [40 41 42 40 41 42]
}
