package layout

import (
	"bytes"
	"encoding/hex"
	"math"
	"slices"
	"testing"

	"github.com/nil68657/nildb/internal/keyenc"
	kt "github.com/nil68657/nildb/internal/keyenc/keyenctest"
)

const (
	tsColl    uint32 = 0x01020304
	tsEntity  uint64 = 0x1112131415161718
	tsCmdSeq  uint64 = 0x2122232425262728
	tsDay     int64  = 86_400_000 // t8 8000000005265c00
	tsWindow  int64  = 90_000_000 // a day and an hour; t8 80000000055d4a80
	tsSample  int64  = 90_000_123 // t8 80000000055d4afb
	tsVersion uint64 = 0x3132333435363738
)

func hx(b []byte) string { return hex.EncodeToString(b) }

// TestTSGoldens pins the byte layout of every ts key family (design
// section 3.2). Hex strings are split at field boundaries.
func TestTSGoldens(t *testing.T) {
	cases := []struct {
		name string
		got  []byte
		want string
	}{
		{"t8 0", AppendTime(nil, 0), "8000000000000000"},
		{"t8 1", AppendTime(nil, 1), "8000000000000001"},
		{"t8 -1", AppendTime(nil, -1), "7fffffffffffffff"},
		{"t8 min", AppendTime(nil, math.MinInt64), "0000000000000000"},
		{"t8 max", AppendTime(nil, math.MaxInt64), "ffffffffffffffff"},
		{"t8 day", AppendTime([]byte{0xAB}, tsDay), "ab" + "8000000005265c00"},
		{"chunk header", TSChunkKey(nil, tsColl, tsDay, ChunkHeader, tsEntity, tsWindow, 0x0102),
			"01020304" + "43" + "8000000005265c00" + "68" + "1112131415161718" + "80000000055d4a80" + "0102"},
		{"chunk body", TSChunkKey(nil, tsColl, tsDay, ChunkBody, tsEntity, tsWindow, 0),
			"01020304" + "43" + "8000000005265c00" + "62" + "1112131415161718" + "80000000055d4a80" + "0000"},
		{"head", TSHeadKey(nil, tsColl, tsWindow, 7, tsSample, tsEntity, tsCmdSeq, 9),
			"01020304" + "57" + "80000000055d4a80" + "00000007" + "80000000055d4afb" + "1112131415161718" + "2122232425262728" + "00000009"},
		{"entity", TSEntityKey(nil, tsColl, tsVersion), "01020304" + "45" + "3132333435363738"},
		{"meta", TSMetaKey(nil, tsColl, 0xa1a2a3a4a5a6a7a8), "01020304" + "4d" + "a1a2a3a4a5a6a7a8"},
		{"field", TSFieldKey(nil, tsColl, 42), "01020304" + "46" + "0000002a"},
		{"label", TSLabelKey(nil, tsColl, []byte("region"), []byte("eu"), tsVersion),
			"01020304" + "4c" + "726567696f6e00" + "657500" + "3132333435363738"},
		{"label with NUL", TSLabelKey(nil, tsColl, []byte("a\x00"), []byte("\x00b"), tsVersion),
			"01020304" + "4c" + "6100ff00" + "00ff6200" + "3132333435363738"},
		{"label prefix of a name", TSLabelPrefix(nil, tsColl, []byte("region"), nil), "01020304" + "4c" + "726567696f6e00"},
		{"label prefix of a pair", TSLabelPrefix(nil, tsColl, []byte("region"), []byte("eu")), "01020304" + "4c" + "726567696f6e00" + "657500"},
		{"label prefix of an empty value", TSLabelPrefix(nil, tsColl, []byte("a"), []byte{}), "01020304" + "4c" + "6100" + "00"},
		{"rule", TSRuleKey(nil, tsColl, tsEntity, tsVersion), "01020304" + "52" + "1112131415161718" + "3132333435363738"},
		{"rule dst", TSRuleDstKey(nil, tsColl, tsVersion), "01020304" + "72" + "3132333435363738"},
		{"epoch", TSEpochKey(tsColl), "01020304" + "53"},
		{"stats", TSStatsKey(nil, tsColl, tsVersion), "01020304" + "54" + "3132333435363738"},
		{"dropped", TSDroppedKey(tsColl), "01020304" + "58"},
		{"appends to dst", TSEntityKey([]byte{0xAB}, 5, 1), "ab" + "00000005" + "45" + "0000000000000001"},
	}
	for _, c := range cases {
		if got := hx(c.got); got != c.want {
			t.Errorf("%s = %s, want %s", c.name, got, c.want)
		}
	}
	if n := len(TSChunkKey(nil, tsColl, -tsDay, ChunkBody, 1, -tsWindow, 3)); n != 32 {
		t.Errorf("chunk key is %d bytes, want 32", n)
	}
	if n := len(TSHeadKey(nil, tsColl, -tsWindow, 1, -tsSample, 1, 1, 1)); n != 45 {
		t.Errorf("head key is %d bytes, want 45", n)
	}
}

func TestTSBoundsGoldens(t *testing.T) {
	cases := []struct {
		name   string
		lo, hi []byte
		wantLo string
		wantHi string
	}{
		{"coll", nil, nil, "01020304", "01020305"},
		{"partition", nil, nil, "01020304" + "43" + "8000000005265c00", "01020304" + "43" + "8000000005265c01"},
		{"headers", nil, nil, "01020304" + "43" + "8000000005265c00" + "68", "01020304" + "43" + "8000000005265c00" + "69"},
		{"entity chunks", nil, nil,
			"01020304" + "43" + "8000000005265c00" + "62" + "1112131415161718" + "80000000055d4a80",
			"01020304" + "43" + "8000000005265c00" + "62" + "1112131415161718" + "8000000005943901"},
		{"head window", nil, nil, "01020304" + "57" + "80000000055d4a80" + "00000000", "01020304" + "57" + "80000000055d4a80" + "00000006"},
		{"head window, every gen", nil, nil, "01020304" + "57" + "80000000055d4a80" + "00000000", "01020304" + "57" + "80000000055d4a81"},
		{"head", nil, nil, "01020304" + "57", "01020304" + "58"},
	}
	cases[0].lo, cases[0].hi = TSCollBounds(tsColl)
	cases[1].lo, cases[1].hi = TSPartitionBounds(tsColl, tsDay)
	cases[2].lo, cases[2].hi = TSHeaderBounds(tsColl, tsDay)
	cases[3].lo, cases[3].hi = TSEntityChunkBounds(tsColl, tsDay, ChunkBody, tsEntity, tsWindow, tsWindow+3_600_000)
	cases[4].lo, cases[4].hi = TSHeadWindowBounds(tsColl, tsWindow, 5)
	cases[5].lo, cases[5].hi = TSHeadWindowBounds(tsColl, tsWindow, math.MaxUint32)
	cases[6].lo, cases[6].hi = TSHeadBounds(tsColl)
	for _, c := range cases {
		if hx(c.lo) != c.wantLo || hx(c.hi) != c.wantHi {
			t.Errorf("%s = [%x, %x), want [%s, %s)", c.name, c.lo, c.hi, c.wantLo, c.wantHi)
		}
	}
	if lo, hi := TSCollBounds(math.MaxUint32); hx(lo) != "ffffffff" || hi != nil {
		t.Errorf("TSCollBounds(MaxUint32) = [%x, %x), want [ffffffff, nil)", lo, hi)
	}
	if lo, hi := TSEntityChunkBounds(tsColl, tsDay, ChunkHeader, tsEntity, tsWindow, tsWindow-1); !bytes.Equal(lo, hi) {
		t.Errorf("TSEntityChunkBounds with to < from = [%x, %x), want an empty range", lo, hi)
	}
}

func in(k, lo, hi []byte) bool {
	return bytes.Compare(k, lo) >= 0 && (hi == nil || bytes.Compare(k, hi) < 0)
}

// TestTSBoundsContain checks each range against keys just inside and just
// outside it, across the epoch.
func TestTSBoundsContain(t *testing.T) {
	const span = 3_600_000
	for _, part := range []int64{-2 * tsDay, -tsDay, 0, tsDay} {
		win := part + span
		inPart := [][]byte{
			TSChunkKey(nil, tsColl, part, ChunkHeader, 0, part, 0),
			TSChunkKey(nil, tsColl, part, ChunkBody, math.MaxUint64, part+tsDay-span, math.MaxUint16),
		}
		outPart := [][]byte{
			TSChunkKey(nil, tsColl, part-tsDay, ChunkBody, math.MaxUint64, part-span, math.MaxUint16),
			TSChunkKey(nil, tsColl, part+tsDay, ChunkHeader, 0, part+tsDay, 0),
			TSChunkKey(nil, tsColl+1, part, ChunkHeader, 0, part, 0),
			TSHeadKey(nil, tsColl, part, 0, part, 0, 0, 0),
			TSEntityKey(nil, tsColl, 0),
		}
		lo, hi := TSPartitionBounds(tsColl, part)
		for _, k := range inPart {
			if !in(k, lo, hi) {
				t.Errorf("partition %d does not hold %x", part, k)
			}
		}
		for _, k := range outPart {
			if in(k, lo, hi) {
				t.Errorf("partition %d holds %x", part, k)
			}
		}

		lo, hi = TSHeaderBounds(tsColl, part)
		if !in(inPart[0], lo, hi) || in(inPart[1], lo, hi) {
			t.Errorf("headers of partition %d: header in %v, body in %v", part, in(inPart[0], lo, hi), in(inPart[1], lo, hi))
		}

		lo, hi = TSEntityChunkBounds(tsColl, part, ChunkBody, tsEntity, win, win+span)
		for _, k := range [][]byte{
			TSChunkKey(nil, tsColl, part, ChunkBody, tsEntity, win, 0),
			TSChunkKey(nil, tsColl, part, ChunkBody, tsEntity, win+span, math.MaxUint16),
		} {
			if !in(k, lo, hi) {
				t.Errorf("entity range of partition %d does not hold %x", part, k)
			}
		}
		for _, k := range [][]byte{
			TSChunkKey(nil, tsColl, part, ChunkBody, tsEntity, win-span, math.MaxUint16),
			TSChunkKey(nil, tsColl, part, ChunkBody, tsEntity, win+2*span, 0),
			TSChunkKey(nil, tsColl, part, ChunkHeader, tsEntity, win, 0),
			TSChunkKey(nil, tsColl, part, ChunkBody, tsEntity+1, win, 0),
			TSChunkKey(nil, tsColl, part, ChunkBody, tsEntity-1, win+span, math.MaxUint16),
		} {
			if in(k, lo, hi) {
				t.Errorf("entity range of partition %d holds %x", part, k)
			}
		}

		lo, hi = TSHeadWindowBounds(tsColl, win, 3)
		for gen, want := range []bool{true, true, true, true, false} {
			k := TSHeadKey(nil, tsColl, win, uint32(gen), win+span-1, math.MaxUint64, math.MaxUint64, math.MaxUint32)
			if in(k, lo, hi) != want {
				t.Errorf("window %d gens 0..3 holds gen %d: %v", win, gen, !want)
			}
		}
		for _, k := range [][]byte{
			TSHeadKey(nil, tsColl, win-span, 0, win-1, 0, 0, 0),
			TSHeadKey(nil, tsColl, win+span, 0, win+span, 0, 0, 0),
			TSChunkKey(nil, tsColl, part, ChunkHeader, 0, win, 0),
		} {
			if in(k, lo, hi) {
				t.Errorf("window %d holds %x", win, k)
			}
		}
		lo, hi = TSHeadWindowBounds(tsColl, win, math.MaxUint32)
		if k := TSHeadKey(nil, tsColl, win, math.MaxUint32, win, 0, 0, 0); !in(k, lo, hi) {
			t.Errorf("window %d, every gen, does not hold gen MaxUint32", win)
		}
		if k := TSHeadKey(nil, tsColl, win+span, 0, win+span, 0, 0, 0); in(k, lo, hi) {
			t.Errorf("window %d, every gen, holds the next window", win)
		}
	}

	lo, hi := TSCollBounds(tsColl)
	head, headHi := TSHeadBounds(tsColl)
	for _, k := range [][]byte{
		TSChunkKey(nil, tsColl, math.MinInt64, ChunkHeader, 0, math.MinInt64, 0),
		TSHeadKey(nil, tsColl, math.MaxInt64, math.MaxUint32, math.MaxInt64, math.MaxUint64, math.MaxUint64, math.MaxUint32),
		TSLabelKey(nil, tsColl, []byte("\xff"), []byte("\xff"), math.MaxUint64),
		TSRuleDstKey(nil, tsColl, math.MaxUint64), TSEpochKey(tsColl), TSDroppedKey(tsColl),
	} {
		if !in(k, lo, hi) {
			t.Errorf("collection range does not hold %x", k)
		}
		isHead := k[4] == TSHead
		if in(k, head, headHi) != isHead {
			t.Errorf("head range holds %x: %v", k, !isHead)
		}
	}
	if in(TSEpochKey(tsColl+1), lo, hi) || in(TSDroppedKey(tsColl-1), lo, hi) {
		t.Error("collection range holds a neighbour's key")
	}
}

// TestTSTimeOrder checks that t8 sorts as time does, 1969 before 1970, and
// that a head window spanning the epoch keeps its rows in time order.
func TestTSTimeOrder(t *testing.T) {
	times := []int64{math.MinInt64, -31_536_000_000, -86_400_000, -1, 0, 1, 86_400_000, 1_790_000_000_000, math.MaxInt64}
	for i := 1; i < len(times); i++ {
		a, b := AppendTime(nil, times[i-1]), AppendTime(nil, times[i])
		if bytes.Compare(a, b) >= 0 {
			t.Errorf("t8(%d) = %x does not sort before t8(%d) = %x", times[i-1], a, times[i], b)
		}
	}
	var keys [][]byte
	for _, ts := range []int64{1_800_000, -1, 0, -1_800_000, 1} {
		keys = append(keys, TSHeadKey(nil, tsColl, -1_800_000, 0, ts, tsEntity, tsCmdSeq, 0))
	}
	slices.SortFunc(keys, bytes.Compare)
	var got []int64
	for _, k := range keys {
		_, _, _, ts, _, _, _, ok := SplitTSHeadKey(k)
		if !ok {
			t.Fatalf("SplitTSHeadKey(%x) failed", k)
		}
		got = append(got, ts)
	}
	if want := []int64{-1_800_000, -1, 0, 1, 1_800_000}; !slices.Equal(got, want) {
		t.Errorf("head keys sort to times %v, want %v", got, want)
	}
}

// TestAppendTime checks that t8 is the payload of a keyenc Date and not
// keyenc's number encoding.
func TestAppendTime(t *testing.T) {
	for _, ms := range []int64{math.MinInt64, -1, 0, 1, 5, tsSample, math.MaxInt64} {
		got := AppendTime(nil, ms)
		if len(got) != 8 {
			t.Errorf("AppendTime(%d) is %d bytes", ms, len(got))
		}
		date, err := keyenc.Encode(nil, kt.Date(ms))
		if err != nil {
			t.Fatal(err)
		}
		if date[0] != keyenc.TDate || !bytes.Equal(date[1:], got) {
			t.Errorf("AppendTime(%d) = %x, keyenc Date = %x", ms, got, date)
		}
		if n := keyenc.AppendInt64(nil, ms); n[0] != keyenc.TNumber || bytes.Equal(n, got) {
			t.Errorf("AppendTime(%d) = %x matches keyenc.AppendInt64 = %x", ms, got, n)
		}
		if back := readTime(got); back != ms {
			t.Errorf("readTime(AppendTime(%d)) = %d", ms, back)
		}
	}
}

func TestTSSplitRoundTrips(t *testing.T) {
	for _, c := range []struct {
		part, win int64
		kind      byte
		ent       uint64
		p         uint16
	}{
		{tsDay, tsWindow, ChunkHeader, tsEntity, 0x0102},
		{-tsDay, -tsDay + 3_600_000, ChunkBody, 1, 0},
		{math.MinInt64, math.MaxInt64, ChunkBody, math.MaxUint64, math.MaxUint16},
	} {
		coll, part, kind, ent, win, p, ok := SplitTSChunkKey(TSChunkKey(nil, tsColl, c.part, c.kind, c.ent, c.win, c.p))
		if !ok || coll != tsColl || part != c.part || kind != c.kind || ent != c.ent || win != c.win || p != c.p {
			t.Errorf("SplitTSChunkKey round trip of %+v = %d %d %c %d %d %d %v", c, coll, part, kind, ent, win, p, ok)
		}
	}
	chunk := TSChunkKey(nil, tsColl, tsDay, ChunkHeader, tsEntity, tsWindow, 1)
	for name, bad := range map[string][]byte{
		"short":     chunk[:31],
		"long":      append(slices.Clone(chunk), 0),
		"other tag": append(append(slices.Clone(chunk[:4]), TSHead), chunk[5:]...),
		"bad kind":  append(append(slices.Clone(chunk[:13]), 'x'), chunk[14:]...),
	} {
		if _, _, _, _, _, _, ok := SplitTSChunkKey(bad); ok {
			t.Errorf("SplitTSChunkKey accepted a %s key %x", name, bad)
		}
	}

	head := TSHeadKey(nil, tsColl, -tsWindow, math.MaxUint32, -tsSample, tsEntity, tsCmdSeq, 7)
	coll, win, gen, ts, ent, seq, row, ok := SplitTSHeadKey(head)
	if !ok || coll != tsColl || win != -tsWindow || gen != math.MaxUint32 || ts != -tsSample || ent != tsEntity || seq != tsCmdSeq || row != 7 {
		t.Errorf("SplitTSHeadKey round trip = %d %d %d %d %d %d %d %v", coll, win, gen, ts, ent, seq, row, ok)
	}
	for name, bad := range map[string][]byte{
		"short":     head[:44],
		"long":      append(slices.Clone(head), 0),
		"other tag": append(append(slices.Clone(head[:4]), TSChunk), head[5:]...),
	} {
		if _, _, _, _, _, _, _, ok := SplitTSHeadKey(bad); ok {
			t.Errorf("SplitTSHeadKey accepted a %s key %x", name, bad)
		}
	}
}

// TestTSLabelKeys checks that label names and values come back exactly,
// that "a" and "a\x00" get different keys, and the one documented case in
// which two pairs share a key.
func TestTSLabelKeys(t *testing.T) {
	strs := []string{"", "a", "a\x00", "a\x00b", "\x00", "\x00\x00", "\xff", "\xff\x00", "x\xffy", "region"}
	seen := map[string][2]string{}
	for _, n := range strs {
		for _, v := range strs {
			k := TSLabelKey(nil, tsColl, []byte(n), []byte(v), tsVersion)
			coll, name, value, ver, ok := SplitTSLabelKey(k)
			if !ok || coll != tsColl || ver != tsVersion {
				t.Errorf("SplitTSLabelKey(%q, %q) = %d %v %v", n, v, coll, ver, ok)
				continue
			}
			collides := bytes.IndexByte([]byte(n), 0) >= 0 && len(v) > 0 && v[0] == 0xFF
			if !collides {
				if string(name) != n || string(value) != v {
					t.Errorf("SplitTSLabelKey of (%q, %q) = (%q, %q)", n, v, name, value)
				}
				if prev, dup := seen[string(k)]; dup {
					t.Errorf("(%q, %q) and (%q, %q) share key %x", prev[0], prev[1], n, v, k)
				}
				seen[string(k)] = [2]string{n, v}
				continue
			}
			// A NUL in the name and a value starting with 0xFF: the parse
			// ends the name at its first NUL, and that pair has this key.
			short := TSLabelKey(nil, tsColl, name, value, tsVersion)
			if len(name) >= len(n) || !bytes.Equal(short, k) {
				t.Errorf("(%q, %q) parsed as (%q, %q), whose key is %x, not %x", n, v, name, value, short, k)
			}
		}
	}

	a := TSLabelKey(nil, tsColl, []byte("a"), []byte("x"), tsVersion)
	aNul := TSLabelKey(nil, tsColl, []byte("a\x00"), []byte("x"), tsVersion)
	if bytes.Equal(a, aNul) {
		t.Fatal(`"a" and "a\x00" share a label key`)
	}
	pair := TSLabelPrefix(nil, tsColl, []byte("a"), []byte("x"))
	if !bytes.HasPrefix(a, pair) || bytes.HasPrefix(aNul, pair) {
		t.Errorf(`prefix of ("a", "x") = %x: matches %x %v, %x %v`, pair, a, bytes.HasPrefix(a, pair), aNul, bytes.HasPrefix(aNul, pair))
	}
	nul := TSLabelPrefix(nil, tsColl, []byte("a\x00"), nil)
	if !bytes.HasPrefix(aNul, nul) || bytes.HasPrefix(a, nul) {
		t.Errorf(`prefix of "a\x00" = %x: matches %x %v, %x %v`, nul, aNul, bytes.HasPrefix(aNul, nul), a, bytes.HasPrefix(a, nul))
	}
	// The name-only prefix of "a" is a byte prefix of "a\x00"'s keys too;
	// SplitTSLabelKey tells them apart.
	if _, name, _, _, _ := SplitTSLabelKey(aNul); string(name) != "a\x00" {
		t.Errorf(`SplitTSLabelKey of the "a\x00" key gives name %q`, name)
	}

	for name, bad := range map[string][]byte{
		"short":           TSLabelKey(nil, tsColl, nil, nil, tsVersion)[:14],
		"other tag":       append(append(TSEntityKey(nil, tsColl, 0)[:4], TSMeta), TSLabelKey(nil, tsColl, nil, nil, tsVersion)[5:]...),
		"no terminator":   append(append(tsPrefix(nil, tsColl, TSLabel), 'a', 0, 'b'), make([]byte, 8)...),
		"one string":      append(append(tsPrefix(nil, tsColl, TSLabel), 'a', 0), make([]byte, 8)...),
		"three strings":   append(append(tsPrefix(nil, tsColl, TSLabel), 'a', 0, 'b', 0, 'c', 0), make([]byte, 8)...),
		"double zero":     append(append(tsPrefix(nil, tsColl, TSLabel), 'a', 0, 0, 0), make([]byte, 8)...),
		"trailing escape": append(append(tsPrefix(nil, tsColl, TSLabel), 'a', 0, 0xFF), make([]byte, 8)...),
	} {
		if _, _, _, _, ok := SplitTSLabelKey(bad); ok {
			t.Errorf("SplitTSLabelKey accepted a key with %s: %x", name, bad)
		}
	}
}
