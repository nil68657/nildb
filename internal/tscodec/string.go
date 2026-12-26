package tscodec

import (
	"bytes"
	"encoding/binary"
	"slices"
)

// EncString layout:
//
//	| dictionary size (uv) | entries: | length (uv) | bytes | ... | EncInt over code ids |
//
// Entries are the distinct strings in order of first appearance; the code
// id of a present row is its string's index in the dictionary. The bytes
// are the string without BSON's length prefix and NUL terminator.

// strEnc encodes strings one at a time.
type strEnc struct {
	ids   map[string]uint32
	dict  []byte // encoded entries
	codes intEnc
}

func (e *strEnc) reset() {
	clear(e.ids)
	e.dict = e.dict[:0]
	e.codes.reset()
}

func (e *strEnc) add(s []byte) {
	if e.ids == nil {
		e.ids = make(map[string]uint32)
	}
	id, ok := e.ids[string(s)]
	if !ok {
		id = uint32(len(e.ids))
		e.ids[string(s)] = id
		e.dict = binary.AppendUvarint(e.dict, uint64(len(s)))
		e.dict = append(e.dict, s...)
	}
	e.codes.add(int64(id))
}

func (e *strEnc) size() int {
	return uvarintLen(uint64(len(e.ids))) + len(e.dict) + e.codes.size()
}

func (e *strEnc) appendTo(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(e.ids)))
	dst = append(dst, e.dict...)
	return e.codes.appendTo(dst)
}

// summary returns the StrStats of the strings added so far. The
// dictionary already holds each distinct string once, so the summary
// costs one pass over it when the part is finished and nothing per row.
func (e *strEnc) summary() StrStats {
	n := len(e.ids)
	exact := n <= MaxStrStatValues
	var list [MaxStrStatValues][]byte
	var lo, hi []byte
	src := e.dict
	for i := 0; len(src) > 0; i++ {
		l, k := binary.Uvarint(src)
		v := src[k : k+int(l)]
		src = src[k+int(l):]
		if len(v) > MaxStrStatBytes {
			exact = false
		}
		if exact {
			list[i] = v
		}
		if i == 0 || bytes.Compare(v, lo) < 0 {
			lo = v
		}
		if i == 0 || bytes.Compare(v, hi) > 0 {
			hi = v
		}
	}
	if exact {
		vals := list[:n]
		slices.SortFunc(vals, bytes.Compare)
		return newStrStats(n, vals, 0)
	}
	var cut uint8
	if len(lo) > MaxStrStatBytes {
		lo, cut = lo[:MaxStrStatBytes], cut|1
	}
	if len(hi) > MaxStrStatBytes {
		hi, cut = hi[:MaxStrStatBytes], cut|2
	}
	return newStrStats(min(n, MaxStrStatValues+1), [][]byte{lo, hi}, cut)
}

// parseStrings decodes the EncString form of n values. Each string is
// copied once into *arena, and out gets n slices of it. codes is scratch
// for the code ids.
func parseStrings(out [][]byte, src []byte, n int, arena *[]byte, codes []int64) ([][]byte, []int64, error) {
	size, k := binary.Uvarint(src)
	// Each entry takes at least one byte.
	if k <= 0 || size > uint64(len(src)-k) {
		return out, codes, ErrCorrupt
	}
	src = src[k:]
	dict := make([][]byte, 0, size)
	for range size {
		l, k := binary.Uvarint(src)
		if k <= 0 || l > uint64(len(src)-k) {
			return out, codes, ErrCorrupt
		}
		start := len(*arena)
		*arena = append(*arena, src[k:k+int(l)]...)
		dict = append(dict, (*arena)[start:len(*arena):len(*arena)])
		src = src[k+int(l):]
	}
	codes, err := DecodeInts(codes[:0], src, n)
	if err != nil {
		return out, codes, err
	}
	for _, c := range codes {
		if c < 0 || uint64(c) >= size {
			return out, codes, ErrCorrupt
		}
		out = append(out, dict[c])
	}
	return out, codes, nil
}
