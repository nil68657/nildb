package tsstore

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/cespare/xxhash/v2"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Canonical meta (design 3.6, decision A34): the meta field's value with
// object fields sorted bytewise at every nesting level, arrays in order
// and scalars as their BSON bytes. It serves identity only: two documents
// whose meta values differ only in field order belong to one entity, and
// rows read back with the sorted form (row P10 of design 1.3).

// canonValue returns the canonical form of v.
func canonValue(v bson.RawValue) (bson.RawValue, error) {
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		d, err := canonDoc(v.Value)
		if err != nil {
			return bson.RawValue{}, err
		}
		return bson.RawValue{Type: v.Type, Value: d}, nil
	case bson.TypeArray:
		a, err := canonArray(v.Value)
		if err != nil {
			return bson.RawValue{}, err
		}
		return bson.RawValue{Type: v.Type, Value: a}, nil
	}
	return bson.RawValue{Type: v.Type, Value: slices.Clone(v.Value)}, nil
}

type canonElem struct {
	key string
	v   bson.RawValue
}

func canonDoc(doc []byte) ([]byte, error) {
	elems, err := bsoncore.Document(doc).Elements()
	if err != nil {
		return nil, fmt.Errorf("tsstore: meta value: %w", err)
	}
	out := make([]canonElem, 0, len(elems))
	for _, e := range elems {
		cv, err := canonValue(bson.RawValue{Type: bson.Type(e.Value().Type), Value: e.Value().Data})
		if err != nil {
			return nil, err
		}
		out = append(out, canonElem{key: e.Key(), v: cv})
	}
	slices.SortStableFunc(out, func(a, b canonElem) int { return bytes.Compare([]byte(a.key), []byte(b.key)) })
	idx, d := bsoncore.AppendDocumentStart(nil)
	for _, e := range out {
		d = bsoncore.AppendValueElement(d, e.key, bsoncore.Value{Type: bsoncore.Type(e.v.Type), Data: e.v.Value})
	}
	d, _ = bsoncore.AppendDocumentEnd(d, idx)
	return d, nil
}

func canonArray(arr []byte) ([]byte, error) {
	vals, err := bsoncore.Array(arr).Values()
	if err != nil {
		return nil, fmt.Errorf("tsstore: meta value: %w", err)
	}
	idx, d := bsoncore.AppendArrayStart(nil)
	for i, v := range vals {
		cv, err := canonValue(bson.RawValue{Type: bson.Type(v.Type), Value: v.Data})
		if err != nil {
			return nil, err
		}
		d = bsoncore.AppendValueElement(d, itoa(i), bsoncore.Value{Type: bsoncore.Type(cv.Type), Data: cv.Value})
	}
	d, _ = bsoncore.AppendArrayEnd(d, idx)
	return d, nil
}

// canonBytes returns the identity bytes of a canonical meta value: its
// BSON type byte, then its bytes. An absent meta value gives nil.
func canonBytes(v bson.RawValue) []byte {
	if v.Type == 0 {
		return nil
	}
	b := make([]byte, 0, 1+len(v.Value))
	b = append(b, byte(v.Type))
	return append(b, v.Value...)
}

// rawKey is the map key of meta bytes as received.
func rawKey(v bson.RawValue) string {
	if v.Type == 0 {
		return ""
	}
	b := make([]byte, 0, 1+len(v.Value))
	b = append(b, byte(v.Type))
	return string(append(b, v.Value...))
}

func metaHash(canon []byte) uint64 { return xxhash.Sum64(canon) }

// M records list the entity versions whose canonical meta hashes to the
// key's hash: | version (8) | length (4) | canonical meta bytes | ...

func appendMetaEntry(dst []byte, version uint64, canon []byte) []byte {
	dst = binary.BigEndian.AppendUint64(dst, version)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(canon)))
	return append(dst, canon...)
}

// findMetaEntry returns the version recorded for canon in an M value.
func findMetaEntry(v, canon []byte) (uint64, bool, error) {
	for len(v) > 0 {
		if len(v) < 12 {
			return 0, false, corrupt("meta record")
		}
		ver := binary.BigEndian.Uint64(v)
		n := int(binary.BigEndian.Uint32(v[8:]))
		if len(v) < 12+n {
			return 0, false, corrupt("meta record entry")
		}
		if bytes.Equal(v[12:12+n], canon) {
			return ver, true, nil
		}
		v = v[12+n:]
	}
	return 0, false, nil
}
