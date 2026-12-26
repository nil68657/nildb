package tscodec

import "hash/crc32"

// Builder encodes rows that arrive in time order into one chunk part.
//
// Per column it picks the encoding of the doc.go table from the values of
// the whole part: EncConst when two or more present rows hold the same
// bytes, otherwise the kind's encoding, with EncFloatInt for a double
// column only while every value is integral. A column whose values change
// type becomes KindBSON and is re-encoded at that row. Rows with equal
// times keep the order they were added in and set FlagDuplicates.
//
// Add cannot fail. A malformed BSON value, field 0 in vals, a field given
// twice in one row, or a row older than the one before it makes Finish
// return an error.
//
// Each KindString column gets a StrStats summary in its header, and a
// header with one sets FlagStrStats (ts-performance-phase2.md 3.5). A
// part without a KindString column keeps the phase 1 header format.
type Builder struct {
	s       colSet
	scratch []byte
	// noStrStats leaves string summaries out, for the benchmark that
	// times the Builder with and without them.
	noStrStats bool
}

// NewBuilder returns an empty Builder.
func NewBuilder() *Builder {
	b := &Builder{}
	b.s.stats = true
	return b
}

// Add appends one row. It panics when the builder already holds
// MaxPartRows rows. The builder copies what it keeps of vals.
func (b *Builder) Add(ts int64, vals []FieldValue) {
	if b.s.rows >= MaxPartRows {
		panic("tscodec: Add on a full Builder")
	}
	b.s.add(ts, vals)
}

// Rows returns the number of rows added.
func (b *Builder) Rows() int { return b.s.rows }

// EstimatedBytes estimates the body Finish would return now. It counts
// every encoded byte and estimates the simple8b words of values not yet
// packed, so it is within a few words per column of the real length.
func (b *Builder) EstimatedBytes() int { return b.s.bodySize() }

// Full reports Rows() == MaxPartRows or EstimatedBytes() >= byteCap.
func (b *Builder) Full(byteCap int) bool {
	return b.s.rows >= MaxPartRows || b.s.bodySize() >= byteCap
}

// Finish returns the part's header and body. The header has every field
// set except FlagMerged; the sealer adds that flag when it merged late
// rows. Finish leaves the builder as it is; call Reset before the next part.
// The string summaries in the header own their bytes.
func (b *Builder) Finish(absorbedGen uint32) (Header, []byte, error) {
	s := &b.s
	switch {
	case s.err != nil:
		return Header{}, nil, s.err
	case s.rows == 0:
		return Header{}, nil, errEmpty
	case s.unordered:
		return Header{}, nil, errUnordered
	}
	var body []byte
	body, b.scratch = s.appendBody(nil, b.scratch)
	h := Header{
		AbsorbedGen: absorbedGen,
		Rows:        uint32(s.rows),
		MinTime:     s.firstTS,
		MaxTime:     s.lastTS,
		BodyLen:     uint32(len(body)),
		BodyCRC:     crc32.Checksum(body, castagnoli),
		Cols:        s.colHeaders(nil),
	}
	if s.dup {
		h.Flags |= FlagDuplicates
	}
	if !b.noStrStats {
		// colHeaders returns one column header per entry of s.cols, in
		// the same order.
		for i, c := range s.cols {
			if c.kind == KindString && c.stats {
				h.Cols[i].Stats.Str = c.strs.summary()
				h.Flags |= FlagStrStats
			}
		}
	}
	return h, body, nil
}

// Reset empties the builder and keeps its memory.
func (b *Builder) Reset() { b.s.reset() }
