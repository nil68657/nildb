package tscodec

import (
	"encoding/binary"
	"math"
	"slices"
)

// Chunk header layout (design §3.3), integers big-endian:
//
//	| format = 0x01 (1) | flags (1) | absorbed gen (4) | rows (4) |
//	| min time int64 (8) | max time int64 (8) | body length (4) | body CRC-32C (4) |
//	| column count (uv) | column header ... |
//
//	column header:
//	| field id (uv) | kind (1) | encoding (1) | present (uv) | NaN count (uv) | stats |
//
// Stats are | min (zv) | max (zv) | sum (zv) | overflow (1) | first (zv) |
// last (zv) | for KindInt32, KindInt64 and KindDate, seven float64 LE
// values (min, max, sum, compensation, sum of squares, first, last) for
// KindDouble, the string summary of StrStats for KindString when the
// header has FlagStrStats, and nothing otherwise. The time column is field
// 0 and has no column header; min time and max time stand for it. Column
// headers are in increasing field-id order.

// headerFixed is the length of the header before the column count.
const headerFixed = 34

// ColumnHeader describes one measurement column of a part.
type ColumnHeader struct {
	Field uint32
	Kind  Kind
	Enc   Encoding
	Stats Stats
}

// HeaderFlags mark properties of a part's rows.
type HeaderFlags uint8

const (
	FlagDuplicates HeaderFlags = 1 << iota // two rows share a timestamp
	FlagMerged                             // late rows were merged in
	// FlagStrStats marks a header whose KindString columns carry a
	// StrStats summary (ts-performance-phase2.md 3.5). A phase 1 binary
	// knows only the two flags above and refuses such a header as
	// corrupt, so the seal batch that stores the first one raises the
	// store to nildb-layout-3.
	FlagStrStats
)

const knownFlags = FlagDuplicates | FlagMerged | FlagStrStats

// Header is the chunk header of one part. Builder.Finish sets every field
// except FlagMerged, which the sealer sets when it merged late rows into
// earlier parts.
type Header struct {
	Flags            HeaderFlags
	AbsorbedGen      uint32
	Rows             uint32
	MinTime, MaxTime int64
	BodyLen, BodyCRC uint32 // CRC-32C of the body
	Cols             []ColumnHeader
}

// Append appends the encoded header to dst.
func (h *Header) Append(dst []byte) []byte {
	dst = append(dst, FormatVersion, byte(h.Flags))
	dst = binary.BigEndian.AppendUint32(dst, h.AbsorbedGen)
	dst = binary.BigEndian.AppendUint32(dst, h.Rows)
	dst = binary.BigEndian.AppendUint64(dst, uint64(h.MinTime))
	dst = binary.BigEndian.AppendUint64(dst, uint64(h.MaxTime))
	dst = binary.BigEndian.AppendUint32(dst, h.BodyLen)
	dst = binary.BigEndian.AppendUint32(dst, h.BodyCRC)
	dst = binary.AppendUvarint(dst, uint64(len(h.Cols)))
	for i := range h.Cols {
		c := &h.Cols[i]
		dst = binary.AppendUvarint(dst, uint64(c.Field))
		dst = append(dst, byte(c.Kind), byte(c.Enc))
		dst = binary.AppendUvarint(dst, uint64(c.Stats.Present))
		dst = binary.AppendUvarint(dst, uint64(c.Stats.NaN))
		dst = appendStats(dst, c.Kind, &c.Stats)
		if c.Kind == KindString && h.Flags&FlagStrStats != 0 {
			dst = appendStrStats(dst, &c.Stats.Str)
		}
	}
	return dst
}

// ParseHeader decodes b into h, reusing h.Cols. It returns ErrCorrupt when
// b is not exactly one header, when Rows is 0 or above MaxPartRows, and
// when the columns are out of field-id order, pair a kind with an
// encoding the Builder never writes, or carry a string summary that
// parseStrStats refuses. On error h holds no columns.
//
// h keeps nothing of b. The values of a string summary are copied into a
// new buffer for each column, so a header copied out of h, as the
// readers in tsstore do before they move their iterators, stays valid
// after h is parsed into again.
func ParseHeader(b []byte, h *Header) error {
	cols := h.Cols[:0]
	*h = Header{Cols: cols}
	if err := parseHeader(b, h); err != nil {
		h.Cols = h.Cols[:0]
		return err
	}
	return nil
}

func parseHeader(b []byte, h *Header) error {
	if len(b) < headerFixed || b[0] != FormatVersion {
		return ErrCorrupt
	}
	h.Flags = HeaderFlags(b[1])
	h.AbsorbedGen = binary.BigEndian.Uint32(b[2:])
	h.Rows = binary.BigEndian.Uint32(b[6:])
	h.MinTime = int64(binary.BigEndian.Uint64(b[10:]))
	h.MaxTime = int64(binary.BigEndian.Uint64(b[18:]))
	h.BodyLen = binary.BigEndian.Uint32(b[26:])
	h.BodyCRC = binary.BigEndian.Uint32(b[30:])
	if h.Flags&^knownFlags != 0 || h.Rows == 0 || h.Rows > MaxPartRows ||
		h.MinTime > h.MaxTime || h.Rows == 1 && h.MinTime != h.MaxTime {
		return ErrCorrupt
	}
	src := b[headerFixed:]
	n, k := binary.Uvarint(src)
	// A column header takes at least five bytes.
	if k <= 0 || n > uint64(len(src)-k)/5 {
		return ErrCorrupt
	}
	src = src[k:]
	h.Cols = slices.Grow(h.Cols, int(n))
	prev := uint64(0)
	for range n {
		var c ColumnHeader
		field, k := binary.Uvarint(src)
		if k <= 0 || field <= prev || field > math.MaxUint32 || len(src) < k+2 {
			return ErrCorrupt
		}
		prev = field
		c.Field = uint32(field)
		c.Kind, c.Enc = Kind(src[k]), Encoding(src[k+1])
		if !validKindEnc(c.Kind, c.Enc) {
			return ErrCorrupt
		}
		src = src[k+2:]
		present, k := binary.Uvarint(src)
		if k <= 0 || present == 0 || present > uint64(h.Rows) {
			return ErrCorrupt
		}
		src = src[k:]
		nan, k := binary.Uvarint(src)
		if k <= 0 || nan > present || nan != 0 && c.Kind != KindDouble {
			return ErrCorrupt
		}
		src = src[k:]
		c.Stats.Present, c.Stats.NaN = uint32(present), uint32(nan)
		var err error
		if src, err = parseStats(src, c.Kind, &c.Stats); err != nil {
			return err
		}
		if c.Kind == KindString && h.Flags&FlagStrStats != 0 {
			if src, err = parseStrStats(src, c.Stats.Present, &c.Stats.Str); err != nil {
				return err
			}
		}
		h.Cols = append(h.Cols, c)
	}
	if len(src) != 0 {
		return ErrCorrupt
	}
	return nil
}

// Col returns the column header of field, found by binary search over the
// field-ordered Cols.
func (h *Header) Col(field uint32) (*ColumnHeader, bool) {
	i, ok := h.colIndex(field)
	if !ok {
		return nil, false
	}
	return &h.Cols[i], true
}

func (h *Header) colIndex(field uint32) (int, bool) {
	return slices.BinarySearchFunc(h.Cols, field, func(c ColumnHeader, f uint32) int {
		switch {
		case c.Field < f:
			return -1
		case c.Field > f:
			return 1
		}
		return 0
	})
}
