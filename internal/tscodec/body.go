package tscodec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Chunk body layout (design §3.4):
//
//	| format = 0x01 (1) | column count n (uv) | end offset of column i (uv) x n |
//	| column 0 | ... | column n-1 |
//
//	column blob:
//	| encoding (1) | presence (1): 0x00 every row, 0x01 run lengths |
//	| [ run count (uv) | run lengths (uv) ..., starting with a present run ] |
//	| values |
//
// End offsets count from the first byte after the offset table, so column
// i is bytes end(i-1) to end(i) of the column area, with end(-1) = 0, and
// the last end offset is the column area's length. Column 0 is the time
// column (EncTime, presence 0x00); the others follow in field-id order and
// match the header's column headers one to one.
//
// Presence runs alternate present and absent, start with a present run
// that is 0 when the first row lacks the field, and sum to the part's rows.
// Only the first run may be 0. Presence 0x01 appears only when at least one
// row lacks the field. The values hold one entry per present row.

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var (
	errTimeField = errors.New("tscodec: field 0 is the time column")
	errDupField  = errors.New("tscodec: field given twice in one row")
	errBadValue  = errors.New("tscodec: malformed BSON value")
	errUnordered = errors.New("tscodec: rows out of time order")
	errEmpty     = errors.New("tscodec: no rows")
)

// colEnc encodes one measurement column of a part or tail segment, one
// value at a time, with the encoders of its current kind.
type colEnc struct {
	field   uint32
	kind    Kind
	present int
	// runs are the presence runs over rows 0 to covered-1, alternating
	// present and absent and starting with a present run.
	runs     []uint32
	covered  int
	runBytes int // uvarint bytes of every run but the last

	ints    intEnc   // KindInt32, KindInt64, KindDate; KindDouble until a value is not integral
	flts    floatEnc // KindDouble once fltMode is set
	fltMode bool
	bools   boolEnc
	strs    strEnc
	raw     bsonEnc

	// cOK reports that every value so far is (cType, cVal).
	cType bson.Type
	cVal  []byte
	cOK   bool

	stats bool
	st    statsAcc
}

func (e *colEnc) reset() {
	e.field, e.kind, e.present = 0, 0, 0
	e.runs = e.runs[:0]
	e.covered, e.runBytes = 0, 0
	e.ints.reset()
	e.flts.reset()
	e.fltMode = false
	e.bools.reset()
	e.strs.reset()
	e.raw.reset()
	e.cType, e.cVal, e.cOK = 0, e.cVal[:0], false
	e.stats = false
	e.st = statsAcc{}
}

// add encodes v as the value of row, which must be past every row added
// before.
func (e *colEnc) add(row int, v bson.RawValue) error {
	if !validValue(v.Type, v.Value) {
		return errBadValue
	}
	if row < e.covered {
		return errDupField
	}
	k := kindOf(v.Type)
	if e.present == 0 {
		e.kind = k
	} else if k != e.kind && e.kind != KindBSON {
		e.toBSON()
	}
	switch e.kind {
	case KindInt32:
		e.ints.add(int64(int32(binary.LittleEndian.Uint32(v.Value))))
	case KindInt64, KindDate:
		e.ints.add(int64(binary.LittleEndian.Uint64(v.Value)))
	case KindDouble:
		e.addDouble(math.Float64frombits(binary.LittleEndian.Uint64(v.Value)))
	case KindBool:
		e.bools.add(v.Value[0] == 1)
	case KindString:
		e.strs.add(v.Value[4 : len(v.Value)-1])
	case KindBSON:
		e.raw.add(v.Type, v.Value)
	}
	if e.present == 0 {
		e.cType, e.cVal, e.cOK = v.Type, append(e.cVal[:0], v.Value...), true
	} else if e.cOK && (v.Type != e.cType || !bytes.Equal(v.Value, e.cVal)) {
		e.cOK = false
	}
	if e.stats {
		switch v.Type {
		case bson.TypeInt32:
			e.st.addInt(int64(int32(binary.LittleEndian.Uint32(v.Value))))
		case bson.TypeInt64, bson.TypeDateTime:
			e.st.addInt(int64(binary.LittleEndian.Uint64(v.Value)))
		case bson.TypeDouble:
			e.st.addFloat(math.Float64frombits(binary.LittleEndian.Uint64(v.Value)))
		}
	}
	if gap := row - e.covered; gap > 0 {
		e.addRun(false, gap)
	}
	e.addRun(true, 1)
	e.covered = row + 1
	e.present++
	return nil
}

func (e *colEnc) addDouble(f float64) {
	if !e.fltMode {
		if isIntegral(f) {
			e.ints.add(int64(f))
			return
		}
		for _, v := range e.ints.values(nil) {
			e.flts.add(float64(v))
		}
		e.ints.reset()
		e.fltMode = true
	}
	e.flts.add(f)
}

// toBSON re-encodes the values added so far as raw BSON, for a column
// whose values now mix kinds.
func (e *colEnc) toBSON() {
	var b Block
	var c Column
	c.Kind = e.kind
	enc := e.typedEnc()
	if err := decodeDense(&c, enc, e.appendTypedValues(nil), e.present, e.present, &b); err != nil {
		panic("tscodec: colEnc cannot decode its own bytes")
	}
	var cell []byte
	for i := range e.present {
		var t bson.Type
		t, cell = appendCell(cell[:0], &c, i)
		e.raw.add(t, cell)
	}
	e.ints.reset()
	e.flts.reset()
	e.fltMode = false
	e.bools.reset()
	e.strs.reset()
	e.kind = KindBSON
}

func (e *colEnc) addRun(present bool, n int) {
	if len(e.runs) == 0 {
		e.runs = append(e.runs, 0)
	}
	last := len(e.runs) - 1
	if (last%2 == 0) == present {
		e.runs[last] += uint32(n)
		return
	}
	e.runBytes += uvarintLen(uint64(e.runs[last]))
	e.runs = append(e.runs, uint32(n))
}

// typedEnc is the encoding of the column's typed encoder, ignoring EncConst.
func (e *colEnc) typedEnc() Encoding {
	switch e.kind {
	case KindInt32, KindInt64, KindDate:
		return EncInt
	case KindDouble:
		if e.fltMode {
			return EncFloat
		}
		return EncFloatInt
	case KindBool:
		return EncBool
	case KindString:
		return EncString
	}
	return EncBSON
}

// enc is the encoding the column's blob uses.
func (e *colEnc) enc() Encoding {
	if e.present >= 2 && e.cOK {
		return EncConst
	}
	return e.typedEnc()
}

func (e *colEnc) appendTypedValues(dst []byte) []byte {
	switch e.typedEnc() {
	case EncInt, EncFloatInt:
		return e.ints.appendTo(dst)
	case EncFloat:
		return e.flts.appendTo(dst)
	case EncBool:
		return e.bools.appendTo(dst)
	case EncString:
		return e.strs.appendTo(dst)
	}
	return e.raw.appendTo(dst)
}

func (e *colEnc) valuesSize() int {
	if e.enc() == EncConst {
		return 1 + uvarintLen(uint64(len(e.cVal))) + len(e.cVal)
	}
	switch e.typedEnc() {
	case EncInt, EncFloatInt:
		return e.ints.size()
	case EncFloat:
		return e.flts.size()
	case EncBool:
		return e.bools.size()
	case EncString:
		return e.strs.size()
	}
	return e.raw.size()
}

// presenceSize is the length of the presence byte and runs for a part of
// rows rows.
func (e *colEnc) presenceSize(rows int) int {
	if e.present == rows {
		return 1
	}
	cnt := len(e.runs)
	last := uint64(e.runs[cnt-1])
	tail := uvarintLen(last)
	if gap := uint64(rows - e.covered); gap > 0 {
		if cnt%2 == 1 {
			cnt++
			tail += uvarintLen(gap)
		} else {
			tail = uvarintLen(last + gap)
		}
	}
	return 1 + uvarintLen(uint64(cnt)) + e.runBytes + tail
}

func (e *colEnc) appendPresence(dst []byte, rows int) []byte {
	if e.present == rows {
		return append(dst, 0x00)
	}
	dst = append(dst, 0x01)
	cnt := len(e.runs)
	gap := uint32(rows - e.covered)
	extra := gap > 0 && cnt%2 == 1
	if extra {
		cnt++
	}
	dst = binary.AppendUvarint(dst, uint64(cnt))
	for i, r := range e.runs {
		if i == len(e.runs)-1 && gap > 0 && !extra {
			r += gap
		}
		dst = binary.AppendUvarint(dst, uint64(r))
	}
	if extra {
		dst = binary.AppendUvarint(dst, uint64(gap))
	}
	return dst
}

func (e *colEnc) blobSize(rows int) int {
	return 1 + e.presenceSize(rows) + e.valuesSize()
}

func (e *colEnc) appendBlob(dst []byte, rows int) []byte {
	enc := e.enc()
	dst = append(dst, byte(enc))
	dst = e.appendPresence(dst, rows)
	if enc == EncConst {
		return appendTypedValue(dst, e.cType, e.cVal)
	}
	return e.appendTypedValues(dst)
}

// colSet is the time column and measurement columns of one part or tail
// segment, as the Builder and the Appender fill them.
type colSet struct {
	rows            int
	time            timeEnc
	cols            []*colEnc // in field-id order
	free            []*colEnc
	firstTS, lastTS int64
	dup, unordered  bool
	err             error
	stats           bool
}

func (s *colSet) reset() {
	for _, c := range s.cols {
		c.reset()
		s.free = append(s.free, c)
	}
	s.cols = s.cols[:0]
	s.rows = 0
	s.time.reset()
	s.firstTS, s.lastTS = 0, 0
	s.dup, s.unordered = false, false
	s.err = nil
}

func (s *colSet) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

func (s *colSet) add(ts int64, vals []FieldValue) {
	if s.rows == 0 {
		s.firstTS = ts
	} else if ts < s.lastTS {
		s.unordered = true
	} else if ts == s.lastTS {
		s.dup = true
	}
	s.time.add(ts)
	for i := range vals {
		fv := &vals[i]
		if fv.Field == 0 {
			s.fail(errTimeField)
			continue
		}
		if err := s.col(fv.Field, i).add(s.rows, fv.V); err != nil {
			s.fail(err)
		}
	}
	s.rows++
	s.lastTS = ts
}

// col returns the encoder of field, creating it on first use. hint is
// where the field would sit if every row carried the same fields in the
// same order.
func (s *colSet) col(field uint32, hint int) *colEnc {
	if hint < len(s.cols) && s.cols[hint].field == field {
		return s.cols[hint]
	}
	i, ok := slices.BinarySearchFunc(s.cols, field, func(c *colEnc, f uint32) int {
		switch {
		case c.field < f:
			return -1
		case c.field > f:
			return 1
		}
		return 0
	})
	if ok {
		return s.cols[i]
	}
	var c *colEnc
	if n := len(s.free); n > 0 {
		c, s.free = s.free[n-1], s.free[:n-1]
	} else {
		c = new(colEnc)
	}
	c.field, c.stats = field, s.stats
	s.cols = slices.Insert(s.cols, i, c)
	return c
}

// bodySize estimates the body length: exact except for simple8b values
// not yet packed into words.
func (s *colSet) bodySize() int {
	if s.rows == 0 {
		return 0
	}
	end := 2 + s.time.size()
	offs := uvarintLen(uint64(end))
	for _, c := range s.cols {
		end += c.blobSize(s.rows)
		offs += uvarintLen(uint64(end))
	}
	return 1 + uvarintLen(uint64(1+len(s.cols))) + offs + end
}

// appendBody appends the body to dst, using scratch for the column area.
// It does not change s.
func (s *colSet) appendBody(dst, scratch []byte) ([]byte, []byte) {
	scratch = append(scratch[:0], byte(EncTime), 0x00)
	scratch = s.time.appendTo(scratch)
	ends := make([]int, 0, 1+len(s.cols))
	ends = append(ends, len(scratch))
	for _, c := range s.cols {
		scratch = c.appendBlob(scratch, s.rows)
		ends = append(ends, len(scratch))
	}
	dst = append(dst, FormatVersion)
	dst = binary.AppendUvarint(dst, uint64(len(ends)))
	for _, e := range ends {
		dst = binary.AppendUvarint(dst, uint64(e))
	}
	return append(dst, scratch...), scratch
}

// colHeaders appends one column header per measurement column to dst.
// Without stats they hold only Present.
func (s *colSet) colHeaders(dst []ColumnHeader) []ColumnHeader {
	for _, c := range s.cols {
		ch := ColumnHeader{Field: c.field, Kind: c.kind, Enc: c.enc()}
		if c.stats {
			ch.Stats = c.st.result(c.kind, c.present)
		} else {
			ch.Stats.Present = uint32(c.present)
		}
		dst = append(dst, ch)
	}
	return dst
}
