package tscodec

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Decode decodes the fields named (nil means all) of one part into dst;
// ErrCorrupt when h.Rows > MaxPartRows.
//
// With fields nil, dst.Cols holds every column of the part in field-id
// order. Otherwise it holds one column per entry of fields, in that order,
// and a field the part lacks gets a Kind 0 column. The time column is
// always decoded into dst.Time. Decode checks the body's length and CRC
// against h and every value it decodes; columns it skips are covered by the
// CRC only. On error dst is empty.
func Decode(h *Header, body []byte, fields []uint32, dst *Block) error {
	if h.Rows == 0 || h.Rows > MaxPartRows ||
		uint64(len(body)) != uint64(h.BodyLen) || crc32.Checksum(body, castagnoli) != h.BodyCRC {
		dst.Reset()
		return ErrCorrupt
	}
	return decodeBody(h, body, fields, dst)
}

// decodeBody is Decode without the length and CRC checks, for bodies this
// package built itself.
func decodeBody(h *Header, body []byte, fields []uint32, dst *Block) error {
	dst.Reset()
	if err := decodeInto(h, body, fields, dst); err != nil {
		dst.Reset()
		return err
	}
	return nil
}

func decodeInto(h *Header, body []byte, fields []uint32, b *Block) error {
	rows := int(h.Rows)
	if rows == 0 || rows > MaxPartRows || len(body) < 2 || body[0] != FormatVersion {
		return ErrCorrupt
	}
	n, k := binary.Uvarint(body[1:])
	if k <= 0 || n != uint64(1+len(h.Cols)) {
		return ErrCorrupt
	}
	src := body[1+k:]
	// Every offset takes at least one byte.
	if n > uint64(len(src)) {
		return ErrCorrupt
	}
	b.ends = b.ends[:0]
	prev := uint64(0)
	for range n {
		e, k := binary.Uvarint(src)
		// A column blob takes at least two bytes.
		if k <= 0 || e < prev+2 {
			return ErrCorrupt
		}
		b.ends = append(b.ends, int(min(e, math.MaxInt32)))
		prev = e
		src = src[k:]
	}
	if prev != uint64(len(src)) {
		return ErrCorrupt
	}
	blob := func(i int) []byte {
		lo := 0
		if i > 0 {
			lo = b.ends[i-1]
		}
		return src[lo:b.ends[i]]
	}

	tb := blob(0)
	if Encoding(tb[0]) != EncTime || tb[1] != 0x00 {
		return ErrCorrupt
	}
	var err error
	if b.Time, err = DecodeTimes(b.Time[:0], tb[2:], rows); err != nil {
		return err
	}
	if b.Time[0] != h.MinTime || b.Time[rows-1] != h.MaxTime {
		return ErrCorrupt
	}
	for i := 1; i < rows; i++ {
		if b.Time[i] < b.Time[i-1] {
			return ErrCorrupt
		}
	}
	b.N = rows

	if fields == nil {
		for i := range h.Cols {
			if err := decodeColumn(blob(i+1), &h.Cols[i], rows, b.nextCol(), b); err != nil {
				return err
			}
		}
		return nil
	}
	for _, f := range fields {
		c := b.nextCol()
		i, ok := h.colIndex(f)
		if !ok {
			*c = Column{Field: f, Present: zeroBitmap(c.Present, rows)}
			continue
		}
		if err := decodeColumn(blob(i+1), &h.Cols[i], rows, c, b); err != nil {
			return err
		}
	}
	return nil
}

// decodeColumn decodes one column blob into c.
func decodeColumn(blob []byte, ch *ColumnHeader, rows int, c *Column, b *Block) error {
	if Encoding(blob[0]) != ch.Enc || !validKindEnc(ch.Kind, ch.Enc) {
		return ErrCorrupt
	}
	present, runs, src, err := parsePresence(blob[1:], rows, b.runs[:0])
	if runs != nil {
		b.runs = runs
	}
	if err != nil {
		return err
	}
	if present != int(ch.Stats.Present) {
		return ErrCorrupt
	}
	old := *c
	*c = Column{Field: ch.Field, Kind: ch.Kind}
	switch {
	case intKind(c.Kind):
		c.Ints = old.Ints[:0]
	case c.Kind == KindDouble:
		c.Floats = old.Floats[:0]
	case c.Kind == KindBool:
		c.Bools = old.Bools[:0]
	case c.Kind == KindString:
		c.Strs = old.Strs[:0]
	case c.Kind == KindBSON:
		c.Raw = old.Raw[:0]
	}
	if err := decodeDense(c, ch.Enc, src, present, rows, b); err != nil {
		return err
	}
	if runs == nil {
		return nil
	}
	c.Present = zeroBitmap(old.Present, rows)
	row := 0
	for i, l := range runs {
		if i%2 == 0 {
			c.Present.setRange(row, row+int(l))
		}
		row += int(l)
	}
	switch {
	case intKind(c.Kind):
		c.Ints = c.Ints[:rows]
		scatter(c.Ints, present, runs)
	case c.Kind == KindDouble:
		c.Floats = c.Floats[:rows]
		scatter(c.Floats, present, runs)
	case c.Kind == KindBool:
		c.Bools = scatterBits(c.Bools, rows, runs)
	case c.Kind == KindString:
		c.Strs = c.Strs[:rows]
		scatter(c.Strs, present, runs)
	case c.Kind == KindBSON:
		c.Raw = c.Raw[:rows]
		scatter(c.Raw, present, runs)
	}
	return nil
}

// parsePresence reads the presence byte and runs. runs is nil when every
// row is present.
func parsePresence(src []byte, rows int, runs []uint32) (int, []uint32, []byte, error) {
	if len(src) == 0 {
		return 0, runs, src, ErrCorrupt
	}
	switch src[0] {
	case 0x00:
		return rows, nil, src[1:], nil
	case 0x01:
	default:
		return 0, runs, src, ErrCorrupt
	}
	src = src[1:]
	cnt, k := binary.Uvarint(src)
	if k <= 0 || cnt < 2 || cnt > uint64(rows)+1 {
		return 0, runs, src, ErrCorrupt
	}
	src = src[k:]
	total, present := 0, 0
	for i := range int(cnt) {
		l, k := binary.Uvarint(src)
		if k <= 0 || l > uint64(rows-total) || i > 0 && l == 0 {
			return 0, runs, src, ErrCorrupt
		}
		src = src[k:]
		runs = append(runs, uint32(l))
		total += int(l)
		if i%2 == 0 {
			present += int(l)
		}
	}
	if total != rows || present == 0 || present == rows {
		return 0, runs, src, ErrCorrupt
	}
	return present, runs, src, nil
}

// decodeDense decodes n values of c.Kind into the first n entries of c's
// value slice, giving the slice room for rows entries.
func decodeDense(c *Column, enc Encoding, src []byte, n, rows int, b *Block) error {
	var cv bson.RawValue
	if enc == EncConst {
		var err error
		if cv, err = parseConst(src, c.Kind); err != nil {
			return err
		}
	}
	var err error
	switch {
	case intKind(c.Kind):
		c.Ints = slices.Grow(c.Ints[:0], rows)
		if enc == EncConst {
			v := int64(int32(binary.LittleEndian.Uint32(cv.Value)))
			if c.Kind != KindInt32 {
				v = int64(binary.LittleEndian.Uint64(cv.Value))
			}
			c.Ints = c.Ints[:n]
			for i := range c.Ints {
				c.Ints[i] = v
			}
		} else {
			c.Ints, err = DecodeInts(c.Ints, src, n)
		}
	case c.Kind == KindDouble:
		c.Floats = slices.Grow(c.Floats[:0], rows)
		switch enc {
		case EncConst:
			v := math.Float64frombits(binary.LittleEndian.Uint64(cv.Value))
			c.Floats = c.Floats[:n]
			for i := range c.Floats {
				c.Floats[i] = v
			}
		case EncFloat:
			c.Floats, err = DecodeFloats(c.Floats, src, n)
		case EncFloatInt:
			c.Floats, b.iscratch, err = decodeFloatInts(c.Floats, src, n, b.iscratch)
		}
	case c.Kind == KindBool:
		c.Bools = zeroBitmap(c.Bools, rows)
		if enc == EncConst {
			if cv.Value[0] == 1 {
				c.Bools.setRange(0, n)
			}
			return nil
		}
		if !checkBools(src, n) {
			return ErrCorrupt
		}
		for i := range n {
			if boolAt(src, i) {
				c.Bools.Set(i)
			}
		}
	case c.Kind == KindString:
		c.Strs = slices.Grow(c.Strs[:0], rows)
		if enc == EncConst {
			s := copyValue(cv, &b.arena).Value
			s = s[4 : len(s)-1]
			c.Strs = c.Strs[:n]
			for i := range c.Strs {
				c.Strs[i] = s
			}
		} else {
			c.Strs, b.iscratch, err = parseStrings(c.Strs, src, n, &b.arena, b.iscratch)
		}
	case c.Kind == KindBSON:
		c.Raw = slices.Grow(c.Raw[:0], rows)
		if enc == EncConst {
			v := copyValue(cv, &b.arena)
			c.Raw = c.Raw[:n]
			for i := range c.Raw {
				c.Raw[i] = v
			}
		} else {
			c.Raw, err = parseBSONValues(c.Raw, src, n, &b.arena)
		}
	default:
		return ErrCorrupt
	}
	return err
}

// scatter moves the first present entries of s, one per present row, to
// their rows and zeroes the absent rows. s has one entry per row.
func scatter[T any](s []T, present int, runs []uint32) {
	row, dense := len(s), present
	for i := len(runs) - 1; i >= 0; i-- {
		l := int(runs[i])
		if i%2 == 0 {
			copy(s[row-l:row], s[dense-l:dense])
			dense -= l
		} else {
			clear(s[row-l : row])
		}
		row -= l
	}
}

// scatterBits moves bit i of dense, the value of present row i, to that
// row's bit.
func scatterBits(dense Bitmap, rows int, runs []uint32) Bitmap {
	out := make(Bitmap, (rows+63)>>6)
	row, d := 0, 0
	for i, l := range runs {
		if i%2 == 0 {
			for j := range int(l) {
				if dense.Get(d + j) {
					out.Set(row + j)
				}
			}
			d += int(l)
		}
		row += int(l)
	}
	return out
}
