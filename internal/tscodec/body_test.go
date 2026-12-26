package tscodec

import (
	"math/rand/v2"
	"testing"
)

func TestPresenceEncoding(t *testing.T) {
	r := rand.New(rand.NewPCG(27, 28))
	for range 500 {
		rows := 1 + r.IntN(300)
		var e colEnc
		present := 0
		density := r.IntN(10)
		for row := range rows {
			if r.IntN(10) < density || present == 0 && row == rows-1 {
				if err := e.add(row, rvInt64(int64(row))); err != nil {
					t.Fatal(err)
				}
				present++
			}
		}
		enc := e.appendPresence(nil, rows)
		if len(enc) != e.presenceSize(rows) {
			t.Fatalf("presenceSize %d for %d bytes", e.presenceSize(rows), len(enc))
		}
		got, runs, rest, err := parsePresence(enc, rows, nil)
		if err != nil || got != present || len(rest) != 0 {
			t.Fatalf("parsePresence: %v, %d present (want %d), %d bytes left", err, got, present, len(rest))
		}
		if (runs == nil) != (present == rows) {
			t.Fatalf("runs %v with %d of %d rows present", runs, present, rows)
		}
	}
}

func TestPresenceCorrupt(t *testing.T) {
	cases := map[string][]byte{
		"empty":            {},
		"presence 2":       {0x02},
		"one run":          {0x01, 0x01, 0x03},
		"runs past rows":   {0x01, 0x02, 0x02, 0x02},
		"runs short":       {0x01, 0x02, 0x01, 0x01},
		"zero middle run":  {0x01, 0x03, 0x01, 0x00, 0x02},
		"all present":      {0x01, 0x02, 0x03, 0x00},
		"none present":     {0x01, 0x02, 0x00, 0x03},
		"run count too hi": {0x01, 0x09},
	}
	for name, b := range cases {
		if _, _, _, err := parsePresence(b, 3, nil); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if p, runs, _, err := parsePresence([]byte{0x01, 0x03, 0x00, 0x01, 0x02}, 3, nil); err != nil || p != 2 || len(runs) != 3 {
		t.Fatalf("a leading absent run: %v %d %v", err, p, runs)
	}
}

func TestBodyEstimateTracksRows(t *testing.T) {
	// EstimatedBytes after each row stays close to the real body, so a
	// part cut at Full(980) for the B+ tree lands near 980 bytes.
	r := rand.New(rand.NewPCG(29, 30))
	walks, ts := m7Data()
	for _, cap := range []int{980, 1900} {
		b := NewBuilder()
		host := r.IntN(len(walks) - 10)
		vals := make([]FieldValue, 10)
		for i := range ts {
			for f := range vals {
				vals[f] = fv(uint32(f+1), rvInt64(walks[host+f][i]))
			}
			b.Add(ts[i], vals)
			if b.Full(cap) {
				break
			}
		}
		_, body, err := b.Finish(0)
		if err != nil {
			t.Fatal(err)
		}
		if len(body) < cap*9/10 || len(body) > cap+150 {
			t.Errorf("cap %d: part of %d rows is %d bytes", cap, b.Rows(), len(body))
		}
	}
}
