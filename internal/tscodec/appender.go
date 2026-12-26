package tscodec

import (
	"slices"
	"sort"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// Appender is a growing, append-only encoded column set: one segment of
// the in-memory tail. Rows older than its last row go to a sorted side
// list. A tail starts a new segment once Full reports true.
//
// Rows at or after the last encoded row are encoded with the chunk codecs
// as they arrive. An older row is kept in its head-row form (section 3.5)
// in the side list, ordered by time and, among equal times, by arrival.
// Add cannot fail: a malformed BSON value, field 0 or a field given twice
// in one row makes every later Decode return an error.
//
// Decode does not change the appender, so concurrent Decode calls are safe
// while no Add runs.
type Appender struct {
	s        colSet
	side     []sideRow
	sideSize int
}

type sideRow struct {
	ts  int64
	row []byte // AppendHeadRow form of the row's values
}

// NewAppender returns an empty Appender.
func NewAppender() *Appender { return &Appender{} }

// Add appends one row. It panics when the segment already holds
// MaxPartRows rows. The appender copies what it keeps of vals.
func (a *Appender) Add(ts int64, vals []FieldValue) {
	if a.Rows() >= MaxPartRows {
		panic("tscodec: Add on a full Appender")
	}
	if a.s.rows > 0 && ts < a.s.lastTS {
		a.addSide(ts, vals)
		return
	}
	a.s.add(ts, vals)
}

func (a *Appender) addSide(ts int64, vals []FieldValue) {
	keep := make([]FieldValue, 0, len(vals))
	for i, fv := range vals {
		switch {
		case fv.Field == 0:
			a.s.fail(errTimeField)
			continue
		case !validValue(fv.V.Type, fv.V.Value):
			a.s.fail(errBadValue)
			continue
		case slices.ContainsFunc(vals[:i], func(p FieldValue) bool { return p.Field == fv.Field }):
			a.s.fail(errDupField)
			continue
		}
		keep = append(keep, fv)
	}
	row := AppendHeadRow(nil, keep)
	i := sort.Search(len(a.side), func(i int) bool { return a.side[i].ts > ts })
	a.side = slices.Insert(a.side, i, sideRow{ts: ts, row: row})
	a.sideSize += 8 + len(row)
}

// Rows returns the number of rows added, side list included.
func (a *Appender) Rows() int { return a.s.rows + len(a.side) }

// Bytes returns the encoded size of the segment: the body Decode would
// build from the encoded rows, plus the side list's times and head rows.
func (a *Appender) Bytes() int { return a.s.bodySize() + a.sideSize }

// Full reports Rows() == MaxPartRows or Bytes() >= byteCap.
func (a *Appender) Full(byteCap int) bool {
	return a.Rows() >= MaxPartRows || a.Bytes() >= byteCap
}

// Decode decodes the fields named (nil means all) of every row, merged
// with the side list, in time order, into dst. Its columns follow Decode's
// rules and match what Builder and Decode give for the same rows in the
// same order: the kind of a column is the one kind of all its present
// values, or KindBSON.
func (a *Appender) Decode(fields []uint32, dst *Block) error {
	if a.s.err != nil {
		dst.Reset()
		return a.s.err
	}
	if a.s.rows == 0 {
		dst.Reset()
		return nil
	}
	h := Header{
		Rows:    uint32(a.s.rows),
		MinTime: a.s.firstTS,
		MaxTime: a.s.lastTS,
		Cols:    a.s.colHeaders(nil),
	}
	body, _ := a.s.appendBody(nil, nil)
	if len(a.side) == 0 {
		return decodeBody(&h, body, fields, dst)
	}
	var enc Block
	if err := decodeBody(&h, body, fields, &enc); err != nil {
		dst.Reset()
		return err
	}
	return a.merge(&enc, fields, dst)
}

// merge writes the rows of enc and of the side list into dst in time
// order, encoded rows first among equal times.
func (a *Appender) merge(enc *Block, fields []uint32, dst *Block) error {
	type parsed struct {
		ts   int64
		vals []FieldValue
	}
	var arena []byte
	side := make([]parsed, len(a.side))
	for i, r := range a.side {
		var err error
		var kind RowKind
		kind, side[i].vals, _, arena, err = parseHeadRow(r.row, nil, arena)
		if err != nil || kind != RowSample {
			dst.Reset()
			return ErrCorrupt
		}
		side[i].ts = r.ts
	}

	list := fields
	if list == nil {
		for _, c := range enc.Cols {
			list = append(list, c.Field)
		}
		for _, r := range side {
			for _, fv := range r.vals {
				list = append(list, fv.Field)
			}
		}
		slices.Sort(list)
		list = slices.Compact(list)
	}

	n := enc.N + len(side)
	// order[m] >= 0 is row order[m] of enc; < 0 is side row -order[m]-1.
	order := make([]int32, 0, n)
	for i, j := 0, 0; i < enc.N || j < len(side); {
		if j == len(side) || i < enc.N && enc.Time[i] <= side[j].ts {
			order = append(order, int32(i))
			i++
		} else {
			order = append(order, int32(-j-1))
			j++
		}
	}
	dst.Reset()
	dst.N = n
	dst.Time = slices.Grow(dst.Time[:0], n)[:n]
	for m, o := range order {
		if o >= 0 {
			dst.Time[m] = enc.Time[o]
		} else {
			dst.Time[m] = side[-o-1].ts
		}
	}

	cells := make([]bson.RawValue, n)
	var cellArena []byte
	for k, f := range list {
		var ec *Column
		if fields != nil {
			ec = &enc.Cols[k]
		} else if i, ok := slices.BinarySearchFunc(enc.Cols, f, func(c Column, f uint32) int {
			return int(int64(c.Field) - int64(f))
		}); ok {
			ec = &enc.Cols[i]
		}
		for m, o := range order {
			cells[m] = bson.RawValue{}
			if o >= 0 {
				if ec != nil && ec.Has(int(o)) {
					start := len(cellArena)
					var t bson.Type
					t, cellArena = appendCell(cellArena, ec, int(o))
					cells[m] = bson.RawValue{Type: t, Value: cellArena[start:len(cellArena):len(cellArena)]}
				}
				continue
			}
			for _, fv := range side[-o-1].vals {
				if fv.Field == f {
					cells[m] = fv.V
					break
				}
			}
		}
		fillColumn(dst.nextCol(), f, cells, dst)
	}
	return nil
}
