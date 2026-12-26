package catalog

import (
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/nil68657/nildb/internal/geo"
	"github.com/nil68657/nildb/internal/layout"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Record values (architecture.md section 3):
//
//	'c' | ns         -> {coll_id: int64, created_ms: int64, timeseries: {
//	                      kind: "collection"|"redis", timeField: string,
//	                      metaField: string, granularity: string,
//	                      bucketSpanSeconds: int64, partitionSeconds: int64,
//	                      expireAfterSeconds: int64},
//	                      aliases: {<name>: <path>, ...}}
//	'i' | coll | name -> {idx_id: int64, kind: string, keys: {f: 1|-1|"2dsphere"},
//	                      unique: bool, sparse: bool, expireAfterSeconds: int64,
//	                      s2: {coarsest: int32, finest: int32, maxCells: int32},
//	                      state: "building"|"ready", multikey: bool}
//
// Ids are stored as int64 so the whole uint32 range fits. timeseries is
// present only on time-series collections (design section 3.9) and holds
// the filled-in options; metaField and granularity are "" when unset.
// aliases is present only on a collection with at least one alias, in ADD
// order (server-aliases.md 3.1), and only in a store whose layout marker
// is layout.LayoutMarker3.

func corrupt(format string, a ...any) error {
	return fmt.Errorf("catalog: %w: %s", layout.ErrCorrupt, fmt.Sprintf(format, a...))
}

func mustMarshal(d bson.D) []byte {
	b, err := bson.Marshal(d)
	if err != nil {
		panic(err) // plain scalars and nested bson.D always marshal
	}
	return b
}

func encodeCollection(c *Collection) []byte { return encodeRecord(c, c.Aliases()) }

// encodeRecord encodes c's record with the alias set aliases, which
// AddAlias and DropAlias publish only after the record commits.
func encodeRecord(c *Collection, aliases *Aliases) []byte {
	d := bson.D{
		{Key: "coll_id", Value: int64(c.ID)},
		{Key: "created_ms", Value: c.Created},
	}
	if ts := c.ts; ts != nil {
		d = append(d, bson.E{Key: "timeseries", Value: bson.D{
			{Key: "kind", Value: kindName(ts.Kind)},
			{Key: "timeField", Value: ts.TimeField},
			{Key: "metaField", Value: ts.MetaField},
			{Key: "granularity", Value: ts.Granularity},
			{Key: "bucketSpanSeconds", Value: ts.SpanSeconds},
			{Key: "partitionSeconds", Value: ts.PartitionSeconds},
			{Key: "expireAfterSeconds", Value: ts.ExpireAfterSeconds},
		}})
	}
	if aliases.Len() > 0 {
		ad := make(bson.D, 0, aliases.Len())
		for _, a := range aliases.list {
			ad = append(ad, bson.E{Key: a.Name, Value: a.Path})
		}
		d = append(d, bson.E{Key: "aliases", Value: ad})
	}
	return mustMarshal(d)
}

func decodeCollection(ns string, v []byte) (*Collection, error) {
	raw := bson.Raw(v)
	if err := raw.Validate(); err != nil {
		return nil, corrupt("collection %q: %v", ns, err)
	}
	id, ok := raw.Lookup("coll_id").AsInt64OK()
	if !ok || id <= 0 || id >= math.MaxUint32 {
		return nil, corrupt("collection %q: bad coll_id", ns)
	}
	created, _ := raw.Lookup("created_ms").AsInt64OK()
	coll := &Collection{ID: uint32(id), NS: ns, Created: created}
	if tv, err := raw.LookupErr("timeseries"); err == nil {
		ts, err := decodeTimeSeries(tv)
		if err != nil {
			return nil, corrupt("collection %q: timeseries: %v", ns, err)
		}
		coll.ts = ts
	} else if !errors.Is(err, bsoncore.ErrElementNotFound) {
		return nil, corrupt("collection %q: %v", ns, err)
	}
	if av, err := raw.LookupErr("aliases"); err == nil {
		set, err := decodeAliases(av)
		if err != nil {
			return nil, corrupt("collection %q: aliases: %v", ns, err)
		}
		coll.aliases.Store(set)
	} else if !errors.Is(err, bsoncore.ErrElementNotFound) {
		return nil, corrupt("collection %q: %v", ns, err)
	}
	return coll, nil
}

// decodeAliases parses the aliases sub-document of a collection record. It
// refuses what no AddAlias writes: an empty or oversized set, a name or
// path that breaks server-aliases.md 2.1, two names that fold alike, and a
// path whose first field folds to an alias name.
func decodeAliases(v bson.RawValue) (*Aliases, error) {
	d, ok := v.DocumentOK()
	if !ok {
		return nil, fmt.Errorf("not a document")
	}
	elems, err := d.Elements()
	if err != nil {
		return nil, err
	}
	switch {
	case len(elems) == 0:
		return nil, fmt.Errorf("empty")
	case len(elems) > MaxAliases:
		return nil, fmt.Errorf("%d aliases, more than %d", len(elems), MaxAliases)
	}
	list := make([]Alias, 0, len(elems))
	seen := make(map[string]string, len(elems))
	for _, e := range elems {
		name := e.Key()
		if !validAliasName(name) || foldASCII(name) == "_id" {
			return nil, fmt.Errorf("bad alias name %q", name)
		}
		path, ok := e.Value().StringValueOK()
		if !ok {
			return nil, fmt.Errorf("alias %q is %s, not a string", name, e.Value().Type)
		}
		if !validAliasPath(path) {
			return nil, fmt.Errorf("alias %q has a bad path %q", name, path)
		}
		if prev, dup := seen[foldASCII(name)]; dup {
			return nil, fmt.Errorf("aliases %q and %q fold alike", prev, name)
		}
		seen[foldASCII(name)] = name
		list = append(list, Alias{Name: name, Path: path})
	}
	for _, a := range list {
		if other, ok := seen[foldASCII(firstField(a.Path))]; ok {
			return nil, fmt.Errorf("the path %q of alias %q starts with alias %q", a.Path, a.Name, other)
		}
	}
	return newAliases(list), nil
}

// decodeTimeSeries parses the timeseries sub-document of a collection
// record. It accepts only filled-in options that ValidateTimeSeries
// accepts.
func decodeTimeSeries(v bson.RawValue) (*TimeSeriesOptions, error) {
	d, ok := v.DocumentOK()
	if !ok {
		return nil, fmt.Errorf("not a document")
	}
	str := func(key string, required bool) (string, error) {
		e, err := d.LookupErr(key)
		if err != nil {
			if !required && errors.Is(err, bsoncore.ErrElementNotFound) {
				return "", nil
			}
			return "", fmt.Errorf("%s: %v", key, err)
		}
		s, ok := e.StringValueOK()
		if !ok {
			return "", fmt.Errorf("%s is %s, not a string", key, e.Type)
		}
		return s, nil
	}
	num := func(key string) (int64, error) {
		e, err := d.LookupErr(key)
		if err != nil {
			return 0, fmt.Errorf("%s: %v", key, err)
		}
		n, ok := e.AsInt64OK()
		if !ok {
			return 0, fmt.Errorf("%s is %s, not an integer", key, e.Type)
		}
		return n, nil
	}
	var o TimeSeriesOptions
	ks, err := str("kind", true)
	if err != nil {
		return nil, err
	}
	if o.Kind, ok = parseKind(ks); !ok {
		return nil, fmt.Errorf("unknown kind %q", ks)
	}
	if o.TimeField, err = str("timeField", true); err != nil {
		return nil, err
	}
	if o.MetaField, err = str("metaField", false); err != nil {
		return nil, err
	}
	if o.Granularity, err = str("granularity", false); err != nil {
		return nil, err
	}
	if o.SpanSeconds, err = num("bucketSpanSeconds"); err != nil {
		return nil, err
	}
	if o.PartitionSeconds, err = num("partitionSeconds"); err != nil {
		return nil, err
	}
	if o.ExpireAfterSeconds, err = num("expireAfterSeconds"); err != nil {
		return nil, err
	}
	if err := ValidateTimeSeries(o); err != nil {
		return nil, err
	}
	if o.SpanSeconds == 0 || o.PartitionSeconds == 0 {
		return nil, fmt.Errorf("span %d s, partition %d s", o.SpanSeconds, o.PartitionSeconds)
	}
	return &o, nil
}

func encodeIndex(ix *Index) []byte {
	keys := make(bson.D, 0, len(ix.Keys))
	for _, k := range ix.Keys {
		var v any = int32(1)
		switch {
		case ix.Kind != Btree:
			v = ix.Kind.String()
		case k.Desc:
			v = int32(-1)
		}
		keys = append(keys, bson.E{Key: k.Field, Value: v})
	}
	return mustMarshal(bson.D{
		{Key: "idx_id", Value: int64(ix.ID)},
		{Key: "kind", Value: ix.Kind.String()},
		{Key: "keys", Value: keys},
		{Key: "unique", Value: ix.Unique},
		{Key: "sparse", Value: ix.Sparse},
		{Key: "expireAfterSeconds", Value: ix.ExpireAfter},
		{Key: "s2", Value: bson.D{
			{Key: "coarsest", Value: int32(ix.S2.Coarsest)},
			{Key: "finest", Value: int32(ix.S2.Finest)},
			{Key: "maxCells", Value: int32(ix.S2.MaxCells)},
		}},
		{Key: "state", Value: ix.State.String()},
		{Key: "multikey", Value: ix.Multikey()},
	})
}

func decodeIndex(name string, v []byte) (*Index, error) {
	raw := bson.Raw(v)
	if err := raw.Validate(); err != nil {
		return nil, corrupt("index %q: %v", name, err)
	}
	bad := func(what string) error { return corrupt("index %q: bad %s", name, what) }
	id, ok := raw.Lookup("idx_id").AsInt64OK()
	if !ok || id <= 0 || id >= math.MaxUint32 {
		return nil, bad("idx_id")
	}
	ks, _ := raw.Lookup("kind").StringValueOK()
	kind, ok := ParseIndexKind(ks)
	if !ok {
		return nil, bad("kind")
	}
	ix := &Index{ID: uint32(id), Name: name, Kind: kind, ExpireAfter: NoExpire, multikey: new(atomic.Bool)}
	keys, ok := raw.Lookup("keys").DocumentOK()
	if !ok {
		return nil, bad("keys")
	}
	elems, err := keys.Elements()
	if err != nil || len(elems) == 0 {
		return nil, bad("keys")
	}
	for _, e := range elems {
		k := Key{Field: e.Key()}
		if kind == Btree {
			n, ok := e.Value().AsInt64OK()
			if !ok || (n != 1 && n != -1) {
				return nil, bad("key direction")
			}
			k.Desc = n == -1
		}
		ix.Keys = append(ix.Keys, k)
	}
	ix.Unique, _ = raw.Lookup("unique").BooleanOK()
	ix.Sparse, _ = raw.Lookup("sparse").BooleanOK()
	if ttl, ok := raw.Lookup("expireAfterSeconds").AsInt64OK(); ok {
		ix.ExpireAfter = ttl
	}
	if s2, ok := raw.Lookup("s2").DocumentOK(); ok {
		get := func(k string) int {
			n, _ := s2.Lookup(k).AsInt64OK()
			return int(n)
		}
		ix.S2 = geo.Params{Coarsest: get("coarsest"), Finest: get("finest"), MaxCells: get("maxCells")}
	}
	switch st, _ := raw.Lookup("state").StringValueOK(); st {
	case "ready":
		ix.State = Ready
	case "building":
		ix.State = Building
	default:
		return nil, bad("state")
	}
	if mk, _ := raw.Lookup("multikey").BooleanOK(); mk {
		ix.multikey.Store(true)
	}
	return ix, nil
}
