package tscodec

import (
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
)

func TestStringColumn(t *testing.T) {
	r := rand.New(rand.NewPCG(23, 24))
	words := []string{"", "a", "tag\x00value", "héllo", strings.Repeat("x", 300), "host_1", "host_2"}
	var rows []testRow
	for i := range 2000 {
		var vals []FieldValue
		if r.IntN(4) > 0 {
			vals = append(vals, fv(2, rvString(words[r.IntN(len(words))])))
		}
		rows = append(rows, testRow{int64(i), vals})
	}
	rows[0].vals = []FieldValue{fv(2, rvString("first"))}
	h, body := buildPart(t, rows)
	if h.Cols[0].Kind != KindString || h.Cols[0].Enc != EncString {
		t.Fatalf("kind %v encoding %v", h.Cols[0].Kind, h.Cols[0].Enc)
	}
	var b Block
	if err := Decode(&h, body, nil, &b); err != nil {
		t.Fatal(err)
	}
	checkBlock(t, &b, rowsBlock(rows, nil))
}

func TestStringCodesOutOfRange(t *testing.T) {
	// Dictionary of one entry, then EncInt codes 0 and 1.
	src := binary.AppendUvarint(nil, 1)
	src = append(src, 1, 'a')
	src = AppendInts(src, []int64{0, 1})
	var arena []byte
	if _, _, err := parseStrings(nil, src, 2, &arena, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("code 1 of a 1-entry dictionary: %v", err)
	}
	ok := binary.AppendUvarint(nil, 2)
	ok = append(ok, 1, 'a', 0)
	ok = AppendInts(ok, []int64{1, 0, 1})
	out, _, err := parseStrings(nil, ok, 3, &arena, nil)
	if err != nil || len(out) != 3 || string(out[0]) != "" || string(out[1]) != "a" {
		t.Fatalf("parseStrings: %v %q", err, out)
	}
	huge := binary.AppendUvarint(nil, 1<<40)
	if _, _, err := parseStrings(nil, huge, 1, &arena, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("dictionary larger than its input: %v", err)
	}
}
