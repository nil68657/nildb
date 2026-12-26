package tscodec

import (
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// shuffleLate moves about a tenth of rows back by up to 60 places, as late
// samples arrive.
func shuffleLate(r *rand.Rand, rows []testRow) []testRow {
	out := slices.Clone(rows)
	for i := range out {
		if r.IntN(10) == 0 {
			j := max(0, i-1-r.IntN(60))
			row := out[i]
			copy(out[j+1:i+1], out[j:i])
			out[j] = row
		}
	}
	return out
}

// builderBlock decodes rows, stably sorted by time, through a Builder.
func builderBlock(t *testing.T, arrival []testRow, fields []uint32) *Block {
	t.Helper()
	sorted := slices.Clone(arrival)
	slices.SortStableFunc(sorted, func(a, b testRow) int {
		switch {
		case a.ts < b.ts:
			return -1
		case a.ts > b.ts:
			return 1
		}
		return 0
	})
	h, body := buildPart(t, sorted)
	var b Block
	if err := Decode(&h, body, fields, &b); err != nil {
		t.Fatal(err)
	}
	return &b
}

func TestAppenderMatchesBuilder(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	for i := range 150 {
		rows := randomRows(r, 1+r.IntN(1500))
		if i%3 != 0 {
			rows = shuffleLate(r, rows)
		}
		a := NewAppender()
		for _, row := range rows {
			a.Add(row.ts, row.vals)
		}
		if a.Rows() != len(rows) {
			t.Fatalf("Rows = %d, want %d", a.Rows(), len(rows))
		}
		var got Block
		if err := a.Decode(nil, &got); err != nil {
			t.Fatal(err)
		}
		checkBlock(t, &got, builderBlock(t, rows, nil))

		fields := []uint32{8, 2, 42, 5}
		if err := a.Decode(fields, &got); err != nil {
			t.Fatal(err)
		}
		checkBlock(t, &got, builderBlock(t, rows, fields))
	}
}

func TestAppenderLateRowChangesKind(t *testing.T) {
	// The encoded rows hold int64s; a late row brings an int32, so the
	// merged column becomes KindBSON, as a Builder over all rows decides.
	rows := []testRow{
		{10, []FieldValue{fv(1, rvInt64(1))}},
		{30, []FieldValue{fv(1, rvInt64(3))}},
		{20, []FieldValue{fv(1, rvInt32(2)), fv(2, rvString("late"))}},
		{30, []FieldValue{fv(1, rvInt64(4))}},
		{25, []FieldValue{fv(2, rvString("later"))}},
	}
	a := NewAppender()
	for _, row := range rows {
		a.Add(row.ts, row.vals)
	}
	var got Block
	if err := a.Decode(nil, &got); err != nil {
		t.Fatal(err)
	}
	want := builderBlock(t, rows, nil)
	checkBlock(t, &got, want)
	if got.Cols[0].Kind != KindBSON || got.Cols[1].Kind != KindString {
		t.Fatalf("kinds %v %v", got.Cols[0].Kind, got.Cols[1].Kind)
	}
	if !slices.Equal(got.Time, []int64{10, 20, 25, 30, 30}) {
		t.Fatalf("times %v", got.Time)
	}
}

func TestAppenderRowCap(t *testing.T) {
	a := NewAppender()
	row := []FieldValue{fv(1, rvDouble(1))}
	for i := range MaxPartRows {
		if a.Full(60 << 10) {
			t.Fatalf("Full at %d rows", i)
		}
		ts := int64(i)
		if i%100 == 99 {
			ts = int64(i - 50) // late
		}
		a.Add(ts, row)
	}
	if !a.Full(60 << 10) {
		t.Fatal("Full = false at MaxPartRows")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Add on a full appender did not panic")
			}
		}()
		a.Add(1<<40, row)
	}()
	var b Block
	if err := a.Decode(nil, &b); err != nil || b.N != MaxPartRows {
		t.Fatalf("Decode: %v, %d rows", err, b.N)
	}
}

func TestAppenderBytes(t *testing.T) {
	a := NewAppender()
	if a.Bytes() != 0 || a.Rows() != 0 {
		t.Fatalf("empty appender: %d bytes, %d rows", a.Bytes(), a.Rows())
	}
	var b Block
	if err := a.Decode(nil, &b); err != nil || b.N != 0 {
		t.Fatalf("Decode of an empty appender: %v, %d rows", err, b.N)
	}
	walk := int64(50)
	r := rand.New(rand.NewPCG(13, 14))
	for i := range 360 {
		walk = min(100, max(0, walk+r.Int64N(3)-1))
		a.Add(int64(i)*10_000, []FieldValue{fv(1, rvDouble(float64(walk)))})
	}
	// An hour of a 10 s TS.* series: about 1 to 2 bytes per sample (L11 M7).
	if bytes := a.Bytes(); bytes > 2*360 || bytes < 100 {
		t.Fatalf("%d bytes for 360 samples", bytes)
	}
	before := a.Bytes()
	a.Add(5, []FieldValue{fv(1, rvDouble(3))})
	if a.Bytes() <= before {
		t.Fatal("a side-list row added no bytes")
	}
}

func TestAppenderErrors(t *testing.T) {
	bad := bson.RawValue{Type: bson.TypeInt32, Value: []byte{1}}
	cases := []struct {
		name string
		rows []testRow
		want error
	}{
		{"bad value", []testRow{{1, []FieldValue{fv(1, bad)}}}, errBadValue},
		{"bad late value", []testRow{{2, nil}, {1, []FieldValue{fv(1, bad)}}}, errBadValue},
		{"field 0 late", []testRow{{2, nil}, {1, []FieldValue{fv(0, rvInt64(1))}}}, errTimeField},
		{"field twice late", []testRow{{2, nil}, {1, []FieldValue{fv(1, rvInt64(1)), fv(1, rvInt64(1))}}}, errDupField},
	}
	for _, tc := range cases {
		a := NewAppender()
		for _, row := range tc.rows {
			a.Add(row.ts, row.vals)
		}
		var b Block
		if err := a.Decode(nil, &b); !errors.Is(err, tc.want) {
			t.Errorf("%s: Decode error %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestAppenderConcurrentDecode(t *testing.T) {
	r := rand.New(rand.NewPCG(15, 16))
	rows := shuffleLate(r, randomRows(r, 1000))
	a := NewAppender()
	for _, row := range rows {
		a.Add(row.ts, row.vals)
	}
	want := builderBlock(t, rows, nil)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			var b Block
			for range 5 {
				if err := a.Decode(nil, &b); err != nil {
					errs <- err
					return
				}
				if b.N != want.N {
					errs <- errors.New("row count differs")
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
