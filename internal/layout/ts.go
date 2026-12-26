package layout

import (
	"encoding/binary"
	"math"

	"github.com/nil68657/nildb/internal/keyenc"
)

// Keys of the ts column family (aliasing-and-timeseries.md section 3.2).
// Every key starts with the collection's 4-byte coll_id and a one-byte
// record tag, so [coll_id, coll_id+1) holds a collection's whole state and
// DOC.DROP removes it with one range delete. t8(ms) is AppendTime, esc(s)
// is keyenc.AppendEscaped, and every other integer is big-endian.
//
//	C  | coll (4) | 'C' | t8(partition) | kind 'h' or 'b' | entity version (8) | t8(window) | part (2) |  32 bytes
//	E  | coll | 'E' | entity version (8) |
//	F  | coll | 'F' | field id (4) |
//	L  | coll | 'L' | esc(label name) | esc(label value) | entity version (8) |
//	M  | coll | 'M' | xxhash64(canonical meta) (8) |
//	R  | coll | 'R' | src version (8) | dst version (8) |
//	S  | coll | 'S' |
//	T  | coll | 'T' | entity version (8) |
//	W  | coll | 'W' | t8(window) | gen (4) | t8(ts) | entity version (8) | cmdseq (8) | row (4) |  45 bytes
//	X  | coll | 'X' |
//	r  | coll | 'r' | dst version (8) |
//
// Partition and window starts are millisecond times; the span divides the
// partition, so a window never crosses a partition.

// Record tags in the ts column family, the byte after coll_id.
const (
	TSChunk   byte = 'C' // chunk headers and bodies
	TSEntity  byte = 'E' // entity records
	TSField   byte = 'F' // field dictionary
	TSLabel   byte = 'L' // label index
	TSMeta    byte = 'M' // canonical meta to entity versions
	TSRule    byte = 'R' // compaction rules by source
	TSEpoch   byte = 'S' // the collection's head epoch
	TSStats   byte = 'T' // sealed statistics
	TSHead    byte = 'W' // head rows
	TSDropped byte = 'X' // retention's dropped-through mark (section 4.8)
	TSRuleDst byte = 'r' // compaction rules by destination

	ChunkHeader byte = 'h' // the kind byte of a chunk header key
	ChunkBody   byte = 'b' // the kind byte of a chunk body key
)

// Key sizes of the fixed-width families.
const (
	tsChunkKeyLen = 4 + 1 + 8 + 1 + 8 + 8 + 2
	tsHeadKeyLen  = 4 + 1 + 8 + 4 + 8 + 8 + 8 + 4
)

// AppendTime appends t8(ms): binary.BigEndian.AppendUint64(dst,
// keyenc.SortableInt64(ms)), 8 bytes, the payload keyenc writes after a
// Date's TDate byte. Bytewise order equals time order on both sides of the
// epoch. It is not keyenc.AppendInt64, which writes a type byte, a class
// byte and a SortableDouble payload.
func AppendTime(dst []byte, ms int64) []byte {
	return binary.BigEndian.AppendUint64(dst, keyenc.SortableInt64(ms))
}

// readTime decodes the t8 at the start of b.
func readTime(b []byte) int64 {
	return keyenc.FromSortableInt64(binary.BigEndian.Uint64(b))
}

// tsPrefix appends | coll | tag |.
func tsPrefix(dst []byte, coll uint32, tag byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, coll)
	return append(dst, tag)
}

// prefixBounds returns [p, keyenc.Next(p)). Every p here holds a tag byte,
// which is never 0xFF, so the upper bound is never nil.
func prefixBounds(p []byte) (lo, hi []byte) { return p, keyenc.Next(p) }

// TSCollBounds returns [lo, hi) holding every ts key of one collection: lo
// is the coll_id, hi the coll_id plus one, and nil (no upper bound) for
// math.MaxUint32.
func TSCollBounds(coll uint32) (lo, hi []byte) { return IDBounds(coll) }

// TSChunkKey appends the 32-byte key of one chunk part: a header for kind
// ChunkHeader, a body for ChunkBody.
func TSChunkKey(dst []byte, coll uint32, partition int64, kind byte, entity uint64, window int64, part uint16) []byte {
	dst = tsPrefix(dst, coll, TSChunk)
	dst = AppendTime(dst, partition)
	dst = append(dst, kind)
	dst = binary.BigEndian.AppendUint64(dst, entity)
	dst = AppendTime(dst, window)
	return binary.BigEndian.AppendUint16(dst, part)
}

// SplitTSChunkKey parses a chunk key. ok is false unless k is 32 bytes
// with tag TSChunk and kind ChunkHeader or ChunkBody.
func SplitTSChunkKey(k []byte) (coll uint32, partition int64, kind byte, entity uint64, window int64, part uint16, ok bool) {
	if len(k) != tsChunkKeyLen || k[4] != TSChunk || (k[13] != ChunkHeader && k[13] != ChunkBody) {
		return 0, 0, 0, 0, 0, 0, false
	}
	return binary.BigEndian.Uint32(k), readTime(k[5:]), k[13], binary.BigEndian.Uint64(k[14:]),
		readTime(k[22:]), binary.BigEndian.Uint16(k[30:]), true
}

// TSPartitionBounds returns [lo, hi) holding the headers and bodies of one
// partition, which retention deletes with one range delete.
func TSPartitionBounds(coll uint32, partition int64) (lo, hi []byte) {
	return prefixBounds(AppendTime(tsPrefix(nil, coll, TSChunk), partition))
}

// TSHeaderBounds returns [lo, hi) holding the headers of one partition,
// every entity and window, without the bodies.
func TSHeaderBounds(coll uint32, partition int64) (lo, hi []byte) {
	p := AppendTime(tsPrefix(nil, coll, TSChunk), partition)
	return prefixBounds(append(p, ChunkHeader))
}

// TSEntityChunkBounds returns [lo, hi) holding every part of kind for one
// entity in one partition, for windows fromWindow through toWindow, both
// included. The range is empty when toWindow < fromWindow.
func TSEntityChunkBounds(coll uint32, partition int64, kind byte, entity uint64, fromWindow, toWindow int64) (lo, hi []byte) {
	base := AppendTime(tsPrefix(nil, coll, TSChunk), partition)
	base = append(base, kind)
	base = binary.BigEndian.AppendUint64(base, entity)
	lo = AppendTime(base, fromWindow)
	if toWindow < fromWindow {
		return lo, lo
	}
	return lo, keyenc.Next(AppendTime(base[:len(base):len(base)], toWindow))
}

// TSHeadKey appends the 45-byte key of one head row. Rows of a window sort
// by gen (the epoch), then time, entity, cmdseq and row; cmdseq and row
// together order the rows of one timestamp and are compared as a pair,
// never packed into one integer.
func TSHeadKey(dst []byte, coll uint32, window int64, gen uint32, ts int64, entity, cmdSeq uint64, row uint32) []byte {
	dst = tsPrefix(dst, coll, TSHead)
	dst = AppendTime(dst, window)
	dst = binary.BigEndian.AppendUint32(dst, gen)
	dst = AppendTime(dst, ts)
	dst = binary.BigEndian.AppendUint64(dst, entity)
	dst = binary.BigEndian.AppendUint64(dst, cmdSeq)
	return binary.BigEndian.AppendUint32(dst, row)
}

// SplitTSHeadKey parses a head key. ok is false unless k is 45 bytes with
// tag TSHead.
func SplitTSHeadKey(k []byte) (coll uint32, window int64, gen uint32, ts int64, entity, cmdSeq uint64, row uint32, ok bool) {
	if len(k) != tsHeadKeyLen || k[4] != TSHead {
		return 0, 0, 0, 0, 0, 0, 0, false
	}
	return binary.BigEndian.Uint32(k), readTime(k[5:]), binary.BigEndian.Uint32(k[13:]), readTime(k[17:]),
		binary.BigEndian.Uint64(k[25:]), binary.BigEndian.Uint64(k[33:]), binary.BigEndian.Uint32(k[41:]), true
}

// TSHeadWindowBounds returns [lo, hi) holding the head rows of one window
// with gens 0 through maxGen, the range the sealer reads and then deletes.
func TSHeadWindowBounds(coll uint32, window int64, maxGen uint32) (lo, hi []byte) {
	base := AppendTime(tsPrefix(nil, coll, TSHead), window)
	lo = binary.BigEndian.AppendUint32(base[:len(base):len(base)], 0)
	if maxGen == math.MaxUint32 {
		return lo, keyenc.Next(base)
	}
	return lo, binary.BigEndian.AppendUint32(base[:len(base):len(base)], maxGen+1)
}

// TSHeadBounds returns [lo, hi) holding every head row of a collection.
func TSHeadBounds(coll uint32) (lo, hi []byte) {
	return prefixBounds(tsPrefix(nil, coll, TSHead))
}

// TSEntityKey appends the key of an entity record.
func TSEntityKey(dst []byte, coll uint32, version uint64) []byte {
	return binary.BigEndian.AppendUint64(tsPrefix(dst, coll, TSEntity), version)
}

// TSMetaKey appends the key that lists the entity versions whose canonical
// meta hashes to hash.
func TSMetaKey(dst []byte, coll uint32, hash uint64) []byte {
	return binary.BigEndian.AppendUint64(tsPrefix(dst, coll, TSMeta), hash)
}

// TSFieldKey appends the key of one field-dictionary record.
func TSFieldKey(dst []byte, coll uint32, id uint32) []byte {
	return binary.BigEndian.AppendUint32(tsPrefix(dst, coll, TSField), id)
}

// TSLabelKey appends the label index key of one (name, value) pair of an
// entity. Names and values match byte-exact.
func TSLabelKey(dst []byte, coll uint32, name, value []byte, version uint64) []byte {
	dst = TSLabelPrefix(dst, coll, name, value)
	return binary.BigEndian.AppendUint64(dst, version)
}

// TSLabelPrefix appends the prefix of the label index keys for name and
// value, or, when value is nil, for every value of name. An empty value
// that is not nil selects the empty value: esc(name) 0x00.
//
// A scan of [prefix, keyenc.Next(prefix)) also meets keys whose name
// extends name with a NUL byte (esc writes it as 0x00 0xFF) and, for a
// value prefix, keys whose value extends value the same way. Callers keep
// a key only when SplitTSLabelKey gives back their name (and value).
func TSLabelPrefix(dst []byte, coll uint32, name []byte, value []byte) []byte {
	dst = tsPrefix(dst, coll, TSLabel)
	dst = keyenc.AppendEscaped(dst, name)
	if value != nil {
		dst = keyenc.AppendEscaped(dst, value)
	}
	return dst
}

// SplitTSLabelKey parses a label key; name and value are new slices. The
// entity version is the last 8 bytes, and the bytes between the tag and
// the version hold esc(name) esc(value). A 0x00 0xFF pair in that region
// is a NUL inside name, or the end of name followed by a value that starts
// with 0xFF; the parse takes the first end of name after which the rest is
// exactly one escaped value. Two pairs share a key only when the second
// value starts with 0xFF and the first contains a NUL, for example
// ("a", "\xff\x00") and ("a\x00", "\xff"); the parse returns the shorter
// name.
func SplitTSLabelKey(k []byte) (coll uint32, name, value []byte, version uint64, ok bool) {
	// coll, tag, two terminators and the version.
	if len(k) < 4+1+2+8 || k[4] != TSLabel {
		return 0, nil, nil, 0, false
	}
	region := k[5 : len(k)-8]
	for i := 0; i < len(region); i++ {
		if region[i] != 0 {
			continue
		}
		if v, ok := unescape(region[i+1:]); ok {
			n, _ := unescape(region[:i+1])
			return binary.BigEndian.Uint32(k), n, v, binary.BigEndian.Uint64(k[len(k)-8:]), true
		}
		if i+1 < len(region) && region[i+1] == 0xFF {
			i++ // a NUL inside name; keep looking for its end
			continue
		}
		break // name ends here, and the rest is not one escaped value
	}
	return 0, nil, nil, 0, false
}

// unescape decodes b when it is exactly one escaped string: bytes other
// than 0x00, or 0x00 0xFF for a NUL, then a final 0x00.
func unescape(b []byte) ([]byte, bool) {
	if len(b) == 0 || b[len(b)-1] != 0 {
		return nil, false
	}
	out := make([]byte, 0, len(b)-1)
	for i := 0; i < len(b)-1; i++ {
		if b[i] != 0 {
			out = append(out, b[i])
			continue
		}
		if b[i+1] != 0xFF {
			return nil, false
		}
		out = append(out, 0)
		i++
	}
	return out, true
}

// TSRuleKey appends the key of the compaction rule from src to dst2.
func TSRuleKey(dst []byte, coll uint32, src, dst2 uint64) []byte {
	dst = binary.BigEndian.AppendUint64(tsPrefix(dst, coll, TSRule), src)
	return binary.BigEndian.AppendUint64(dst, dst2)
}

// TSRuleDstKey appends the key that names the source of the rule writing
// into dstVersion.
func TSRuleDstKey(dst []byte, coll uint32, dstVersion uint64) []byte {
	return binary.BigEndian.AppendUint64(tsPrefix(dst, coll, TSRuleDst), dstVersion)
}

// TSEpochKey returns the key of the collection's head epoch.
func TSEpochKey(coll uint32) []byte { return tsPrefix(nil, coll, TSEpoch) }

// TSStatsKey appends the key of an entity's sealed statistics.
func TSStatsKey(dst []byte, coll uint32, version uint64) []byte {
	return binary.BigEndian.AppendUint64(tsPrefix(dst, coll, TSStats), version)
}

// TSDroppedKey returns the key of the collection's dropped-through mark,
// the end of the newest partition retention has dropped.
func TSDroppedKey(coll uint32) []byte { return tsPrefix(nil, coll, TSDropped) }
