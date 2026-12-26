package tzdb

import (
	"errors"
	"fmt"
	"hash/crc32"
	"sort"
	"strings"
)

// A reader for zip archives whose entries are all stored without
// compression, which is how Go's lib/time/mkzip.go writes zoneinfo.zip.
// archive/zip would do the same job, but on this Mac `go run` of a program
// importing it fails through a bad Go module-index entry (design A26,
// L8 section 1), so tzdb reads the central directory itself.

const (
	sigEOCD    = 0x06054b50 // end of central directory
	sigCentral = 0x02014b50 // central directory file header
	sigLocal   = 0x04034b50 // local file header
	eocdLen    = 22
	centralLen = 46
	localLen   = 30
)

var errZip = errors.New("tzdb: malformed zoneinfo.zip")

// entry is one stored file: its name and where its bytes sit in the zip.
type entry struct {
	name     string
	off, n   int
	crc      uint32
	verified bool
}

// zipIndex is the parsed central directory: entries sorted by name, a
// map from the ASCII-lowercased name to the entry, and every pair of
// names that lowercase to the same key (none in tzdata 2026c).
type zipIndex struct {
	entries    []entry
	byLower    map[string]int
	collisions [][2]string
}

func parseZip(z string) (*zipIndex, error) {
	if len(z) < eocdLen {
		return nil, errZip
	}
	// The end record sits at the end of the archive, before a comment of
	// at most 65535 bytes.
	eocd := -1
	for i := len(z) - eocdLen; i >= 0 && i >= len(z)-eocdLen-0xffff; i-- {
		if u32(z, i) == sigEOCD {
			eocd = i
			break
		}
	}
	if eocd < 0 {
		return nil, fmt.Errorf("%w: no end of central directory", errZip)
	}
	count := int(u16(z, eocd+10))
	size := int(u32(z, eocd+12))
	off := int(u32(z, eocd+16))
	if off+size > eocd || count == 0xffff || off == 0xffffffff {
		return nil, fmt.Errorf("%w: central directory out of bounds", errZip)
	}
	idx := &zipIndex{byLower: make(map[string]int, count)}
	p := off
	for range count {
		if p+centralLen > eocd || u32(z, p) != sigCentral {
			return nil, fmt.Errorf("%w: bad central directory entry at %d", errZip, p)
		}
		method := u16(z, p+10)
		crc := u32(z, p+16)
		csize := int(u32(z, p+20))
		usize := int(u32(z, p+24))
		nameLen := int(u16(z, p+28))
		extraLen := int(u16(z, p+30))
		commentLen := int(u16(z, p+32))
		local := int(u32(z, p+42))
		if p+centralLen+nameLen > eocd {
			return nil, fmt.Errorf("%w: entry name out of bounds", errZip)
		}
		name := z[p+centralLen : p+centralLen+nameLen]
		p += centralLen + nameLen + extraLen + commentLen
		if strings.HasSuffix(name, "/") {
			continue
		}
		if method != 0 || csize != usize {
			return nil, fmt.Errorf("%w: %s is compressed", errZip, name)
		}
		if local+localLen > off || u32(z, local) != sigLocal {
			return nil, fmt.Errorf("%w: bad local header for %s", errZip, name)
		}
		data := local + localLen + int(u16(z, local+26)) + int(u16(z, local+28))
		if data+csize > off {
			return nil, fmt.Errorf("%w: data of %s out of bounds", errZip, name)
		}
		idx.entries = append(idx.entries, entry{name: name, off: data, n: csize, crc: crc})
	}
	sort.Slice(idx.entries, func(i, j int) bool { return idx.entries[i].name < idx.entries[j].name })
	for i, e := range idx.entries {
		key := lowerASCII(e.name)
		if j, dup := idx.byLower[key]; dup {
			idx.collisions = append(idx.collisions, [2]string{idx.entries[j].name, e.name})
			continue
		}
		idx.byLower[key] = i
	}
	return idx, nil
}

// data returns the bytes of entry i, checking its CRC-32 the first time.
// Callers serialise through the zone cache, so the verified flag needs no
// lock of its own.
func (x *zipIndex) data(z string, i int) ([]byte, error) {
	e := &x.entries[i]
	b := []byte(z[e.off : e.off+e.n])
	if !e.verified {
		if crc32.ChecksumIEEE(b) != e.crc {
			return nil, fmt.Errorf("%w: CRC mismatch for %s", errZip, e.name)
		}
		e.verified = true
	}
	return b, nil
}

func u16(z string, i int) uint16 { return uint16(z[i]) | uint16(z[i+1])<<8 }
func u32(z string, i int) uint32 { return uint32(u16(z, i)) | uint32(u16(z, i+2))<<16 }

func lowerASCII(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; 'A' <= c && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if c := b[j]; 'A' <= c && c <= 'Z' {
					b[j] = c + 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}
