# Server-side field aliases

Written 2026-10-21 for phase 2 decision 1 in [phase2-decisions-2026-10-21.md](phase2-decisions-2026-10-21.md): Arka picked "server-side", read as reading B of `docs/research/findings/11-aliasing-and-time-series.md` (doc 11). A collection keeps friendly names for stored field paths, every `DOC.*` and `NIL.*` command accepts them, and the server resolves them once per command, when it compiles a filter, projection, sort, pipeline, update or index spec, never per document. Alias lookup ignores ASCII letter case; stored field names stay byte-exact, because folding at runtime costs 17 to 20% per lookup (doc 11 §2).

This file builds on doc 11 §4c, `tmp/research-11/field-aliases-docdb.md` (L4), `tmp/research-11/code-query-aliasing.md` (L1) and `tmp/research-11/gap-6.md` (L14), and on the code at branch `nc_nildb_feature_20261005_b1` as read on 2026-10-21. It replaces design G1's "the server keeps no field aliases" (`aliasing-and-timeseries.md` §1.1, now amended). The SQL front end of that design stays as built: it still binds every name to a stored path in `internal/sqlfront`.

Section 13 records decision 2 (zone data). Section 14 is the task list.

**Status, 2026-10-30.** AL1 to AL5 were built on 2026-10-21. AL1 to AL4 passed their gates. AL5 passed its gate once; its rerun at 22:42 failed in two `tsstore` tests that T4 and T5 owned (`TestReadOnlyOpenWritesNothing`, `TestNewestParts`), which those tasks changed before their own gates passed at 23:41 and 23:42. The same rerun, with those two skipped, met two failures that passed on the next run (`tmp/build-notes/phase2-AL5.md`): `TestRecoveryOutOfOrderAndEmptiedWindows` once on the B+ tree and `TestStreamingSealMatchesBufferedBuild/over_budget` once in the full pgheap run, both T5 tests. The AL5 gate has not run since. At 23:56:57 that night T10's interrupted run edited `internal/tsstore/collection.go`, an AL5 file, before that rerun; section 12 records how the order is repaired. AL6, AL7 and AL8 are not built. Where an engineer's notes (`tmp/build-notes/phase2-AL1.md` to `phase2-AL5.md`) recorded a deviation or a reading of this file, the sections below now describe the code as built, and the W3 rule of 4.6 was narrowed for AL6 so that a write whose filter resolves the same way under the new alias set goes through.

## 1. Decisions taken here

| # | Decision | Reason |
| --- | --- | --- |
| S1 | Resolution rewrites the command's BSON arguments (filter, sort, projection, hint key, pipeline, distinct field, index keys) into stored paths before anything else reads them. The compilers and the per-document code do not change. | Several places read raw filters and pipelines after parsing: `cmddoc` `idEquality` picks the lock set from a raw `_id` filter, the time-series delete splitter and `query/ts_split.go` look for the time and meta fields by name, `optimize` reads `filterPaths`, and the covered and lastpoint rewrites read raw specs. A resolver passed only into `doc.Compile` and `compileExpr` would leave all of these looking at alias names. |
| S2 | An alias names the first field of a path. `addr.zip` resolves through alias `addr` to `<target>.zip`; a later component is never an alias. | Lets an alias stand for a sub-document, and keeps the lookup to one map probe per path (L4 implication 2). |
| S3 | Alias names are 1 to 64 ASCII letters, digits and underscores, not starting with a digit. Lookup folds ASCII `A`-`Z` only. | ASCII folding is SQLite's rule (`sqlite3StrICmp`, doc 11 §4a), so the server and the SQL binder agree on what matches. Such names render unquoted in the nlq DDL and cannot contain `.`, `$` or NUL, which have path meaning in BSON paths. Targets may hold any valid path, non-ASCII included. |
| S4 | No stored top-level field may fold to an alias name. `DOC.ALIAS ADD` scans the collection and refuses when one does; afterwards writes that would create one are refused. | Removes shadowing: a filter on `city` never has to choose between an alias and a stored `City`, so no per-document check and no `$getField` escape are needed (L14 implication 4). |
| S5 | Update operator paths that start with an alias are refused in v1. Inserted and replacement documents keep stored names and are checked, not translated. | As Elasticsearch does (L14 B2). Translating writes can come later without breaking a client; the reverse would break one (L14 implication 5). |
| S6 | `DOC.CREATEINDEX` resolves alias keys and stores the real path, in the record and in the default index name. | Index maintenance (`docstore/entries.go` `btreeEntries`) and the planner match exact paths (L14 B17). |
| S7 | Inclusion and exclusion projections keep stored names in the output. An alias name appears in output only when a pipeline computes a field under that name (`{$project: {city: "$city"}}`). | Doc 11 §4c and L4 implication 5: `DOC.FIND` returns stored documents. |
| S8 | A command loads the collection's alias set once, with one atomic pointer load, and uses that set for all its arguments. A plan, and the cursor that runs it, keep the resolution they compiled with. | Cursors already read one snapshot; finishing on one alias definition keeps a reply self-consistent, as MongoDB views do (L14 B11, implication 6). |
| S9 | `nildb-layout-3` marks the phase 2 format. The first alias of a store raises the marker to it in the batch that records the alias, and so does the seal batch that commits the first chunk part with `FlagStrStats` (`ts-performance-phase2.md` 3.5). Nothing lowers it. | A binary from before aliases would read the record, drop the aliases and answer alias queries with no rows (L14 B12), and a phase 1 binary reads a `FlagStrStats` header as `ErrCorrupt` only when a seal or query reaches it. Phase 1 binaries accept only `-1` and `-2`, so `-3` makes them refuse the directory at open. |
| S10 | Many aliases may name one path; one alias names one path. No repoint: DROP then ADD. | RediSearch allows one path under two names (L4 R2); repointing in place is Elasticsearch-only and leaves stored queries on the old target (L14 B2). |
| S11 | The nlq renderer names a column by its alias and puts `stored as <stored name>` first in its comment. The SQL binder accepts the rendered name, any alias, and the stored name. | That rendering scored 55 of 60, the baseline, and the model never wrote the stored name (L14 B15). Accepting the stored name keeps SQL written against the stored schema working. |

Out of scope: folding stored field names at runtime, translating writes through aliases, computed aliases (ClickHouse `ALIAS`-style expressions, L4 implication 10), aliases for `TS.*` label names (they stay byte-exact, design A15), collection-name aliases, and a `DOC.ALIAS` repoint.

## 2. Semantics

### 2.1 Names and targets

An **alias name** matches `[A-Za-z_][A-Za-z0-9_]{0,63}`. It is stored as given; its **folded form** lowers ASCII `A`-`Z`. Within a collection, folded forms are unique. `_id` in any letter case is not an alias name.

A **target** is a stored dotted path: 1 to 1,024 bytes of valid UTF-8, no NUL, no empty component, no component starting with `$`. Numeric components (`tags.0`) are allowed and keep their path meaning (array index or field name, decided per document as today). The target need not exist in any document; NilDB has no schema to check it against.

A collection holds at most 256 aliases.

### 2.2 The resolution rule

For a path `p` written in a command, split off its first component `f`. If `fold(f)` equals the folded form of an alias `a`, the stored path is `a.Path` followed by the rest of `p` unchanged, byte for byte. Otherwise `p` is used as written.

| Aliases | Written | Stored path |
| --- | --- | --- |
| `city` -> `address.city` | `city`, `City`, `CITY` | `address.city` |
| `city` -> `address.city` | `address.city`, `x.city` | unchanged: `city` is not the first component |
| `addr` -> `address.home` | `addr.zip`, `ADDR.zip` | `address.home.zip` |
| `addr` -> `address.home` | `addr.ZIP` | `address.home.ZIP`: only the alias component folds |
| `id` -> `_id` | `id`, `Id.n` | `_id`, `_id.n` |
| `tags` -> `meta.tags` | `tags.0` | `meta.tags.0` |
| `city` -> `address.city` | `cityx`, `ci` | unchanged |

A target never starts with an alias name (no chains), so the rule runs once and the result is final.

### 2.3 Collisions

| Collision | Rule | Checked by |
| --- | --- | --- |
| Alias name and a stored top-level field name, folded (`city` and a stored `City`) | ADD refused (E9); later inserts and replacements with that top-level name refused (W1) | ADD's scan; `docstore.Insert`, `tsstore` inserts, the replacement check |
| Alias name and the time field or meta field of a time-series collection, folded | ADD refused (E10) | `catalog.ValidateAlias` |
| Alias name and the first field of an index key path, folded | ADD refused (E11) | `catalog.ValidateAlias` |
| Two aliases whose names fold alike | ADD refused (E8); the same name with the same target is a no-op that replies `+OK` | `catalog.ValidateAlias` |
| Target whose first field folds to an alias name, the new one included | ADD refused (E6, E6b): no chains | `catalog.ValidateAlias` |
| New alias name that folds to the first field of an existing target | ADD refused (E7): that target could never be written again | `catalog.ValidateAlias` |
| Alias name and an output name a pipeline stage writes | no error; the output name hides the alias for the later stages (2.6) | `query` pipeline rewrite |
| Alias name and an update path's first field | update refused (W2) | `cmddoc` update handler |
| An alias and its target in one argument (`{city: 1, "address.city": 1}`) | no alias error; both keys become `address.city` and the compiler treats them as the stored path written twice: a filter ANDs them, a sort keeps both entries, a projection fails with `Path collision at address.city`, an index spec with `Index key pattern repeats the field 'address.city'` | `doc.ResolveFilter`, `doc.ResolveKeys` and the compilers, unchanged |

Writes check only top-level names: a nested field named `city` (`address.city`) is a different first component and never collides.

### 2.4 Letter case

- Alias names: matched with ASCII case folded, stored and listed as given.
- Paths written in commands: only the first component is folded, and only to compare it with alias names. A path whose first component names no alias is used byte for byte, as every stored name is today.
- The rest of a resolved path and every target: byte-exact.
- Writes: a top-level name that folds to an alias name is refused, so stored data never holds two spellings that a query could confuse with an alias.
- `TS.*` label names and values: byte-exact, no aliases (design A15).

### 2.5 Dotted paths and arrays

Alias names have no dot. Targets may be dotted and may cross arrays (`sku` -> `items.sku`); after resolution the stored path behaves as it does today: filters traverse arrays, `$unwind` takes the array, indexes on it are multikey.

Names that are relative to array elements never resolve:

- the field names inside an object-form `$elemMatch` (`{lines: {$elemMatch: {sku: "a"}}}` resolves `lines`, not `sku`);
- `$pull` conditions and `$push` `$sort` specs in updates (and updates refuse alias paths anyway);
- the array argument of `$size` and other operator operands, which are values, not paths.

After `{$unwind: "$lines"}` (with `lines` -> `items`), a later `lines.sku` still resolves to `items.sku`, which is where the unwound element sits.

### 2.6 Pipelines

A pipeline resolves while its documents still carry stored names. The rewrite walks the stages in order with a flag that starts on:

| Stage | What resolves | After the stage |
| --- | --- | --- |
| `$match` | the filter, as in 2.7 | still on |
| `$sort` | the keys | still on |
| `$limit`, `$skip` | nothing | still on |
| `$unset` | each path | still on |
| `$unwind` | `path` (string form `"$p"` or the `path` field) | still on; `includeArrayIndex` hides its name |
| `$project`, flags only | each key whose whole value is a boolean, any number (int32, int64 or double, as `parseProjectStage` reads them: `{price: 2}` includes `price`) or a nested document of such flags | still on |
| `$project` with a computed field | flag keys as above; computed keys are output names; every computed value is an expression (2.8) | off |
| `$addFields`, `$set` | every value is an expression; keys are output names | still on; each key's first component hides the alias it folds to |
| `$group` | `_id` and every accumulator argument are expressions; keys are output names | off |
| `$count` | nothing | off |
| `$geoNear` | `key` as a path, `query` as a filter | still on; `distanceField` and `includeLocs` hide their names |
| any other stage, or a stage that is not a one-field document | nothing | off; `parseStages` refuses it with its usual text |

A hidden name is compared folded and resolves to nothing for the rest of the pipeline, so `[{$addFields: {city: "$city"}}, {$match: {city: "x"}}]` filters on the field the first stage wrote. A stage hides its output names only after its own paths have resolved: `{$addFields: {city: "$city"}}` reads the alias target, and `{$unwind: {includeArrayIndex: "x", path: "$x"}}` resolves `path` whatever the order of its fields. In a computed `$project`, a key whose value mixes flags and expressions (`{mixed: {a: 1, b: "$qty"}}`) is an output name: `mixed` stays as written and only `b`'s expression is rewritten. `optimize` runs after the rewrite and moves a `$match` only across stages that keep its stored paths, as today.

### 2.7 Filters

`doc.ResolveFilter` rewrites the keys that `doc.Compile` treats as field names: the non-`$` keys of the filter document and of the documents inside `$and`, `$or` and `$nor`. It never descends into a field's value, so operator operands, `$elemMatch` bodies, `$not` bodies, geo operands and literal strings such as `{note: "$city"}` stay as written. `$comment` and the other top-level operators pass through, and so does a logical operator whose value `doc.Compile` refuses (`{$and: {...}}`, an entry that is not a document), which `Compile` then refuses with its usual text. `doc.Compile` refuses `$expr`, `$where`, `$text` and `$jsonSchema` today, so no filter carries an expression; if `$expr` is added later, `ResolveFilter` must rewrite its body as an expression (2.8).

### 2.8 Expressions

The pipeline rewrite mirrors `compileExpr` (`internal/query/expr.go`):

- a string `"$p"` is a field path: it becomes `"$" + resolve(p)`;
- `"$$ROOT.p"` and `"$$CURRENT.p"` become `"$$ROOT." + resolve(p)` and `"$$CURRENT." + resolve(p)`; `$$NOW`, `$$REMOVE`, bare `$$ROOT` and `$$CURRENT` stay;
- `{$literal: v}` stays as written;
- any other operator document `{$op: arg}` keeps `$op` and rewrites `arg`; an operator document with more than one field stays as written, since `compileObject` refuses it with a text that names no path;
- a plain document keeps its keys (output names or argument names such as `date`, `unit`, `branches`, `case`) and rewrites each value;
- an array rewrites each element; every other value stays.

Every named argument of `$cond`, `$switch` and the date operators goes through `compileExpr` today (`namedArgs`, `compileSwitch`, `compileCond`), so a `"$p"` string in any argument position is a path in both the compiler and the rewrite.

### 2.9 Writes

| Write | Rule |
| --- | --- |
| `DOC.INSERT` (ordinary and time-series) | each document's top-level names are checked; a document with a name that folds to an alias gets writeError W1 and the others proceed by `ORDERED` as today |
| `DOC.UPDATE` operator form | the filter resolves; any update path whose first component folds to an alias is refused (W2), including `$rename` sources and targets |
| `DOC.REPLACE`, replacement-style `DOC.UPDATE` | the filter resolves; the replacement document's top-level names are checked (W1): `writeKeys` keeps the parsed replacement in `writeArgs`, and the handler passes it to `Aliases.CheckDoc` |
| `UPSERT` | the filter resolves before `Update.Apply` seeds the new document from its equality fields, so the inserted document gets stored paths; `docstore.Insert` checks it again |
| `DOC.DELETE` | the filter resolves; on a time-series collection the meta and time split then runs on stored names |

`Update.TopLevelNames` returns first components in the order the update first names them (`{$set: {b: 1}, $inc: {a: 1}}` gives `b`, `a`), so W2 quotes the path the client wrote first. It returns nil for a replacement and for an operator update that names no path (`{$set: {}}`).

### 2.10 Errors

Resolution adds no read error. When an argument does not parse as BSON, or a pipeline stage has a shape the rewrite does not know, the argument stays as written and the compiler that reads it refuses it with the text it gives on a collection without aliases (`TestAliasMalformedArgumentsAsWritten` compares the two). `Distinct` checks its field before resolving it, so `invalid distinct field '<field>'` quotes what the client sent. A path the rewrite produced is always a valid path, because targets obey 2.1.

Resolution is idempotent: E6 and E7 keep every alias name away from the first field of every target, so a resolved path never resolves again. `cmddoc`'s write selection relies on this: `writeKeys` resolves the filter, and the `PlanFind` that selects the documents resolves it again with no change, at the cost of one more walk over the filter.

## 3. Catalog record, feature marker and downgrade

### 3.1 Record

The collection record `'c' | ns` gains an `aliases` sub-document, present only when the collection has at least one alias, with the aliases in ADD order:

```
{coll_id, created_ms, timeseries: {...}, aliases: {<name>: <path>, ...}}
```

`catalog.Collection` holds the decoded set behind an `atomic.Pointer[Aliases]`, as it holds its index list. `Aliases()` returns nil when the collection has none, so commands on collections without aliases pay one pointer load and a nil check.

`decodeCollection` refuses a record (`catalog: layout: corrupt value: collection "<ns>": aliases: <reason>`) when the `aliases` value is not a document or is empty, holds more than 256 aliases, an alias name or target breaks 2.1 (`_id` in any case included), two names fold alike, or a target's first field folds to an alias name of the record, its own included. `loadCollections` refuses a record with aliases while the store's layout level is below 3: `catalog: layout: corrupt value: collection "<ns>" has aliases but the layout marker is "nildb-layout-2"` (or `-1`). That check sits in `loadCollections` because `decodeCollection(ns, v)` has no store to ask for the level.

`DOC.ALIAS ADD` and `DROP` rewrite the whole record in one batch under the catalog's `ddl` mutex, while the caller holds the collection's exclusive lock, and then publish a new `Aliases` value.

### 3.2 Layout marker

| Marker | Written by | Read by |
| --- | --- | --- |
| `nildb-layout-1` | a new store | every binary |
| `nildb-layout-2` | the batch that records the first time-series collection or `TS.*` key (design A23), when the level is below 2 | phase 1 binaries and later |
| `nildb-layout-3` (new): the phase 2 format | the batch that records the first alias of the store, or the seal batch that commits the first chunk part with `FlagStrStats` (`ts-performance-phase2.md` 3.5), when the level is below 3 | phase 2 binaries |

Both writers check `store.LayoutLevel()` and write `-3` only when it is below 3, so neither can lower a marker the other wrote. A chunk part exists only in a store that already holds a time-series collection, so the seal batch never sees level 1. If B3 fails its keep rule and is deleted, its marker write goes with it and only aliases raise level 3.

Levels are ordered: level 3 allows everything levels 1 and 2 allow. `store.checkLayout` accepts all three. `catalog.ensure` writes `-2` only when the level is below 2. Before AL1 it wrote `-2` whenever the marker was not `-2`, which would have turned a `-3` store back into `-2` when its first time-series collection was created and let a phase 1 binary open it; AL1 changed the condition and tests it.

### 3.3 Downgrade rule

Once a store holds `nildb-layout-3`, a phase 1 binary refuses it at open with its existing text, `store: <dir> has layout marker "nildb-layout-3", want "nildb-layout-1" or "nildb-layout-2"`, read-write and `--readonly` alike. Dropping every alias does not lower the marker. To go back to a phase 1 binary, restore a `ROCKS.CHECKPOINT` taken before the first `DOC.ALIAS ADD` and, if B3 is kept, before the first seal by a phase 2 binary, as with time series. `--readonly` on the new binary opens `-3` stores and checkpoints and resolves their aliases.

The new binary refuses any other marker. `checkLayout` used to format two markers (`want %q or %q`, `internal/store/store.go`); since AL1 it names all three, so a store a later binary raised to `nildb-layout-4` gets:

```
store: <dir> has layout marker "nildb-layout-4", want "nildb-layout-1", "nildb-layout-2" or "nildb-layout-3"
```

`internal/store/marker_test.go` asserts that text for `Open` and `OpenReadOnly`; its old case that wrote `nildb-layout-3` and expected Open to refuse it is now the `-4` case.

## 4. `DOC.ALIAS`

### 4.1 Syntax

```
DOC.ALIAS ADD <ns> <alias> <path>
DOC.ALIAS DROP <ns> <alias>
DOC.ALIAS LIST <ns>
DOC.ALIAS HELP
```

`DOC.ALIAS` is a container command like `DOC.CURSOR`. Subcommand names ignore ASCII case. An unknown subcommand gets the registry's text, `ERR unknown subcommand '<sub>'. Try DOC.ALIAS HELP.`, and a wrong argument count the registry's arity error, `ERR wrong number of arguments for 'doc.alias|add' command` (`'doc.alias'` for the bare container name). The subcommand's own flags apply, so inside `MULTI` the server refuses ADD and DROP with `ERR Command not allowed inside a transaction` (`internal/server/exec.go`) and queues LIST and HELP.

| Subcommand | Arity | Flags | Locks | Group, since |
| --- | --- | --- | --- | --- |
| `ADD` | 5 | `Write`, `NoMulti` | the collection's exclusive lock | `document`, `1.0.0` |
| `DROP` | 4 | `Write`, `NoMulti` | the collection's exclusive lock | `document`, `1.0.0` |
| `LIST` | 3 | `ReadOnly` | none | `document`, `1.0.0` |
| `HELP` | 2 | `ReadOnly` | none | `document`, `1.0.0` |

The keys function reads the namespace from `args[2]`, refuses `<db>.__ts` for ADD and DROP, and locks nothing when the namespace does not exist (the handler then replies E1).

### 4.2 ADD

1. Resolve the namespace; missing: E1.
2. `catalog.ValidateAlias(coll, name, path)`, checks in this order: the hidden `<db>.__ts` collection (E2, for callers that bypass the keys function), name syntax (E3), `_id` (E4), path syntax (E5), the target starting with the name itself (E6b), an alias with the same folded name (the same target: reply `+OK` and stop; another target: E8), the 256 limit (E12), the target starting with another alias (E6), the name folding to the first field of another alias's target (E7), the time and meta fields (E10), index key paths (E11).
3. Under the exclusive collection lock, look for a stored top-level name that folds to the alias name, comparing with ASCII `A`-`Z` folded and every other byte exact. On an ordinary collection, `docstore.FindTopLevelName` scans the collection's `doc` range on live state and returns the first match in `_id` order, spelled as stored. On a time-series collection the handler takes `h.ts.Collection(coll)` (`errTSDisabled` when the server runs without time series) and compares each name of `tsstore.Collection.FieldNames`, the field dictionary of decision A35. Never compare with `strings.EqualFold`, which folds U+212A to `k` and U+017F to `s`. A match is E9, built by `catalog.AliasHidesField(ns, name, field)`.
4. `catalog.AddAlias`: validate again under `ddl`, write the record and, when the level is below 3, `nildb-layout-3` in the same batch, then publish the new set. A collection dropped while ADD waited gets E13 from `FindTopLevelName` or `AddAlias`.

The field dictionary keeps every name the collection has ever been sent: names whose insert never committed and names whose samples retention has removed stay in it, and `_id` is in it as an ordinary measurement field. So E9 on a time-series collection can name a field that no current sample holds; dropping and recreating the collection clears it. The time and meta fields are not in the dictionary; E10 covers them.

Reply `+OK` in both protocols. The lock keeps inserts out between the scan and the publish; reads do not take it and see the old set or the new one.

### 4.3 DROP

Resolve; missing: E1. Look the name up folded; absent: `:0`. Otherwise rewrite the record without it, publish, reply `:1`. Indexes, time-series options and open cursors are unaffected (section 6).

### 4.4 LIST

Missing namespace: E1. Otherwise a map from alias name, as added, to target, in ADD order; a collection without aliases, `<db>.__ts` included, gives an empty map.

```
RESP3: %2\r\n$4\r\ncity\r\n$12\r\naddress.city\r\n$2\r\nid\r\n$3\r\n_id\r\n
RESP2: *4\r\n$4\r\ncity\r\n$12\r\naddress.city\r\n$2\r\nid\r\n$3\r\n_id\r\n
empty: %0\r\n (RESP3), *0\r\n (RESP2)
```

go-redis decodes the RESP3 map into a Go map, which drops the order; clients that need ADD order read RESP2 or sort by name (the nlq sampler sorts, 8.1).

### 4.5 HELP

Status lines, as `DOC.CURSOR HELP` replies them:

```
DOC.ALIAS <subcommand> [<arg> [value] [opt] ...]. Subcommands are:
ADD <ns> <alias> <path>
    Let every query on <ns> name the stored path <path> as <alias>, in any letter case.
DROP <ns> <alias>
    Remove an alias; replies 1 when it existed.
LIST <ns>
    List the aliases of <ns> and their paths.
HELP
    Print this help.
```

### 4.6 Error texts

Every DDL refusal below is a `*doc.Error` with code 2 (BadValue), replied as `-ERR <text>`, except E1 and E2, which reuse `cmddoc`'s existing replies (`nsNotFound`, `refuseRedisNS`), and E13, which is `catalog.ErrCollectionDropped` (code 26, NamespaceNotFound). The catalog builds the texts in `internal/catalog/alias.go` without the `ERR ` prefix, which the reply adds.

| # | Case | Text |
| --- | --- | --- |
| E1 | namespace does not exist | `ERR ns does not exist: <ns>` |
| E2 | ADD or DROP on `<db>.__ts` | `ERR <ns> holds the TS.* keys of database <db>; use TS.* commands, DEL or FLUSHDB` |
| E3 | bad alias name | `ERR alias names are 1 to 64 ASCII letters, digits and underscores and do not start with a digit: '<name>'` |
| E4 | `_id` in any case | `ERR _id cannot be an alias` |
| E5 | bad target | `ERR alias path is invalid: '<path>'` |
| E6 | target starts with another alias | `ERR alias path '<path>' starts with alias '<other>'; an alias cannot point to another alias` |
| E6b | target starts with the new name | `ERR alias '<name>' cannot point to a path that starts with its own name: '<path>'` |
| E7 | name is the first field of another target | `ERR alias '<name>' would hide the first field of alias '<other>', which stands for '<path>'` |
| E8 | folded name taken by another target | `ERR alias '<existing>' of <ns> already stands for '<path>'` |
| E9 | stored top-level field folds to the name | `ERR alias '<name>' would hide the top-level field '<field>' that documents of <ns> hold` |
| E10 | time or meta field folds to the name | `ERR alias '<name>' would hide '<field>', the time field of <ns>` (or `the meta field of <ns>`) |
| E11 | index key path starts with the name | `ERR alias '<name>' would hide '<key path>', which index '<index>' of <ns> reads`, quoting the whole key path (`'Email.addr'`) |
| E12 | limit | `ERR <ns> has 256 aliases, the most a collection can have` |
| E13 | collection dropped while waiting for the lock | `ERR collection was dropped` |

Write refusals:

| # | Case | Code | Text |
| --- | --- | --- | --- |
| W1 | inserted, replacement or upserted document with a top-level name that folds to an alias | 2 | `top-level field '<field>' matches alias '<alias>' of <ns>, which stands for '<path>'; write the stored path instead` (a writeError `msg` for `DOC.INSERT`; `-ERR ` plus the text for `DOC.REPLACE` and `DOC.UPDATE`) |
| W2 | update path starts with an alias | 2 | `ERR update path '<path>' starts with alias '<alias>' of <ns>, which stands for '<target>'; updates take stored paths in v1` |
| W3 | the alias set changed between parsing a `DOC.UPDATE`, `DOC.REPLACE` or `DOC.DELETE` and taking its locks, and the filter resolves differently under the new set | 117 (ConflictingOperationInProgress) | `ERR the aliases of <ns> changed while the command waited for its locks; send it again` |

W1 for `DOC.INSERT` arrives as a writeError: `code` 2 and `msg` the text above without `ERR `, through `docstore.Code` and `docstore.Message` for ordinary collections and `tsstore.InsertError` for time-series ones. A W1 refusal writes nothing for that document.

**W3 in detail.** `writeKeys` resolves the filter with the set it loads and stores both the written filter and that set in `writeArgs`. Under the locks, the handler loads the set again. When the pointer is the same, nothing more happens. When it differs, the handler resolves the written filter with the current set and compares the bytes with the filter `writeKeys` resolved: equal bytes mean the write selects the same documents and took the right locks, so it goes on; different bytes give W3 and nothing is written. A write whose filter names no alias, old or new, therefore never gets W3. W1 and W2 are always checked with the current set, under the locks, which is what keeps stored data free of names that fold to an alias: ADD publishes only while it holds the exclusive collection lock, and every write holds that lock shared or exclusive.

Reads add no error (2.10).

## 5. Where resolution happens

### 5.1 Per command

| Command | Arguments resolved | Where |
| --- | --- | --- |
| `DOC.FIND`, `DOC.FINDONE` | filter, `PROJECT`, `SORT`, `HINT` as a key document | `query.PlanFind`, first thing |
| `DOC.COUNT`, `NIL.COUNT` | filter | `query.Count` |
| `DOC.DISTINCT`, `NIL.DISTINCT` | field, filter | `query.Distinct`, after it checks the field as written |
| `DOC.AGGREGATE`, `NIL.AGGREGATE`, `NIL.EXPLAIN` | pipeline (2.6) | `query.PlanPipeline`, before `parseStages` |
| `DOC.UPDATE`, `DOC.REPLACE`, `DOC.DELETE` | filter; update paths checked (W2); replacement checked (W1) | `cmddoc` `writeKeys` resolves the filter after it resolves the collection and before the time-series branch (`tsDeleteKeys`) and `idEquality` pick the lock set; the handler (`update`, `delete`), under the locks, runs the W3 check of 4.6 and then checks update paths and the replacement with the current set; `delete` runs it before it branches to `tsDelete` |
| `DOC.INSERT` | none; top-level names checked (W1) | `docstore.Insert`; `tsstore` inserts for time-series collections |
| `DOC.CREATEINDEX` | each key field | the `createIndex` handler, under the exclusive lock, before `docstore.CreateIndex`, so a concurrent ADD cannot slip between resolving and building |
| `DOC.CREATE ... TIMESERIES` | none: the collection is new, so it has no aliases, and `TIMEFIELD` and `METAFIELD` are stored names | |
| `DOC.GET` | none: it takes an `_id` value | |
| `DOC.DROP`, `DOC.DROPINDEX`, `DOC.INDEXES`, `DOC.STATS`, `DOC.COLLECTIONS`, `DOC.CURSOR` | none; `DOC.INDEXES` and `DOC.STATS` show stored paths | |
| `NIL.SNAPSHOT`, `NIL.KEYSTATS`, `NIL.TSADMIN`, `NIL.DEBUG` | none: no field names | |
| `TS.*`, Redis commands, `ROCKS.*` | none | |

`query.Matcher`, which `cmddoc` calls for write selection and the time-series delete split, gets filters `writeKeys` already resolved. `query.PlanFind`, `PlanPipeline`, `Count` and `Distinct` resolve their own arguments (AL4), so `cmddoc` passes `DOC.FIND`, `DOC.FINDONE`, `DOC.COUNT`, `DOC.DISTINCT` and `DOC.AGGREGATE` arguments as the client wrote them, and `internal/analytics` does the same for `NIL.*`; neither handler changes for reads. Code inside `internal/query` that plans from arguments already in stored form calls the unexported `planFind` or `planPipeline`, which do not resolve.

### 5.2 Planner effects

Because the planner sees stored paths, `Predicate.Field` matches `catalog.Key.Field` with no planner change (`planner.go` `btreeCandidate`), covered scans test stored paths, streaming `$group` sees `$address.city`, and `HINT {city: 1}` matches the index on `address.city`. A query that names an alias gets exactly the plan the same query gets with stored paths.

## 6. When aliases change

- **EXPLAIN** (`DOC.FIND ... EXPLAIN`, `DOC.AGGREGATE ... EXPLAIN`, `NIL.EXPLAIN`) prints stored paths in `index` and `bounds`, as today, and adds an `aliases` entry after `estimatedRows`: a map from each alias the command resolved, spelled as added, to its target, in first-use order. The entry is absent when the command resolved no alias, so EXPLAIN replies of existing tests do not change. EXPLAIN runs at call time, so the same query explained after a DROP shows no `aliases` entry and the plan for the literal name.
- **Cursors** run the plan their first command compiled. `DOC.CURSOR READ` after a DROP, or after a DROP and an ADD that points the name elsewhere, keeps returning rows by the old resolution. `DOC.CURSOR LIST` does not change.
- **Writes in flight** fail with W3 when the alias set changed between parsing and locking and their filter resolves differently under the new set (4.6); inserts check the set they see under the lock.
- **Leases.** Aliases are catalog state, not versioned by snapshots, like indexes: a read `AT` a lease resolves with the current aliases.
- **MULTI.** ADD and DROP are refused inside `MULTI`. Reads and writes inside `EXEC` resolve when they run.
- **Restart.** `catalog.Open` loads the aliases with the records; a cursor does not survive a restart anyway.
- **Read-only servers** resolve the aliases they loaded; ADD and DROP are writes and are refused as every write is.

## 7. Time series

- Resolution runs before `PlanFind`, `PlanPipeline`, `Count` and `Distinct` branch to `tsPlanFind`, `planTimeSeries`, `tsCount` and `tsDistinct`. An alias of the time field therefore becomes a time predicate (partition and window pruning, header answers), an alias of the meta field or of a meta sub-path becomes an entity filter, and `$dateTrunc` of `"$<alias of time>"` reaches the header answers of design 5.3 like the stored name does. The same holds for the `DOC.DELETE` split in `cmddoc/timeseries.go`.
- `catalog.TimeSeriesOptions` keep stored names. `DOC.CREATE ... TIMESERIES` runs on a new namespace, which has no aliases, and `ValidateTimeSeries` does not change. An alias whose folded name equals the time field or the meta field is refused (E10).
- Inserts into a time-series collection check top-level names in `tsstore`'s inserter, under the collection's shared lock, and report W1 per document through `InsertError`. The check runs after the `$`, dot and duplicate-name checks and before the TTL test, so a document older than the TTL with a colliding name gets W1 instead of being counted and not written (design 4.1 step 1), and the reply does not depend on the clock. A refused document adds nothing to the field dictionary.
- `<db>.__ts`, the hidden collection of `TS.*` keys, takes no aliases (E2); LIST on it replies an empty map.
- `TS.*` commands, labels and `NIL.TSADMIN` do not see aliases.

## 8. The nlq renderer and the SQL binder

`internal/sqlfront` binds every SQL name to a stored path through `nlq.Schema` and emits stored paths, so translated commands never depend on server-side resolution. If a sample is stale (an alias dropped after sampling), the translation still reads the right stored path.

### 8.1 Sampling

`nlq.sampleCollection` sends `DOC.ALIAS LIST <ns>` after `DOC.INDEXES`. It reads the RESP2 array or the RESP3 map with the existing `fields` helper and sorts the aliases by folded name, so the DDL stays byte-stable whatever the protocol. An error whose text holds `ERR unknown command ` anywhere (so a `Doer` that wraps go-redis errors still matches) means a server without the command and no aliases; `ERR unknown subcommand` and every other error fail the sample with `DOC.ALIAS LIST <ns>: <error>`. `nlq.Collection` gains `Aliases []Alias`. Test fakes that answer only the commands they know must answer `DOC.ALIAS` (`internal/nlq/sample_ts_test.go`'s `fakeNilDB` replies an empty list; `cmd/tsbench`'s fake replies `ERR unknown command`).

### 8.2 Rendering

- An alias applies to the columns of the collection's own table whose path equals its target or starts with target + `.`, and to child-table columns whose full path (`ArrayPath + "." + Path`) does. A column whose path equals the target is renamed to the alias; one below it gets `ident(alias + "." + rest)` (`addr` -> `address` renames `address_city` to `addr_city`, and `address_2`, path `address.2`, to `addr_2`). When several aliases apply, the longest target wins, then the lowest folded name.
- A prefix alias of an array renames every child column under it: `lines` -> `items` renders `items.qty` as `lines_qty`. The stored names (`qty`) still bind (8.3).
- Child table names do not change. The parent key column of a child table (`orders_id`) keeps its name because `FOREIGN KEY` names it, and an alias that folds to it renders with `_2` (`t_id` -> `items.ref` in table `t_items` renders `t_id_2`).
- The column's comment starts with `stored as <stored name>`, where the stored name is what the column is called without aliases, then the existing parts: `city TEXT, -- stored as address_city; values: ['Austin', 'Boston']`. That is the form L14 B15 measured. The `stored as` part is left out when the alias equals the stored name byte for byte (`sku` -> `items.sku` on the child column `sku`); a case difference (`SKU`) keeps it.
- `PRIMARY KEY (...)`, `REFERENCES <parent>(...)` and the `links to <parent>.<id>` comment use the rendered name of the `_id` column, so alias `id` -> `_id` gives `PRIMARY KEY (id)`. Without aliases the text is unchanged.
- Names stay unique under ASCII folding: the parent key is reserved first, then every alias name whose target equals some column's path (the unchosen ones too: with `loc` and `ship_city` both -> `addr.city`, the column renders `loc` and a stored `ship.city` renders `ship_city_2`, so `ship_city` binds only to `addr.city`, as the server resolves it), then alias-derived names, then stored names, each through `uniqueNames`.
- `Infer` skips an alias it cannot render unquoted (a name outside 2.1, empty, or over 64 bytes, or an empty target), and of two names that fold alike keeps the first in folded order. The server never sends either; the rule guards hand-built `Collection` values.
- `Column` gains `StoredName` (the pre-alias name) and `Alias` (the alias that named it, empty when none); `Table` gains `Aliases`, which a child table shares with its collection's table.

### 8.3 Binding

`Table.FindColumn(name)` tries three steps, ASCII case ignored, and returns the match of the first step that has one; names are unique within each step:

1. the rendered column name;
2. an alias of the table's collection whose target equals the column's full path (this reaches the second and later aliases of a path);
3. the column's stored name.

`sqlfront`'s `lookupColumn` calls `FindColumn` per FROM table as today, so a name that resolves in two tables still fails with `ambiguous column name: <name>`. Ambiguity follows `FindColumn`, not the rendered DDL: with `code` and `ref` both -> `ship.code` and array elements holding `ref`, `SELECT ref FROM orders JOIN orders_items ...` is ambiguous in `sqlfront` (step 2 in `orders`, step 1 in `orders_items`), while SQLite over the DDL picks the child column, because `orders` has no column `ref`. `TestAliasAmbiguity` pins this. `sqlfront` needed no code change: every translated path comes from `Column.Path`, which aliases never touch.

The binder's cost per identifier was 91.5 to 115.4 ns in the W5 sections of the four `bench/results/2026-10-20-*.md` reports. AL3 bound the 53 parseable gold queries 3,000 times each with no aliases and with 5 aliases on 5 of 17 columns, where every aliased column binds at step 3, the slowest path: 103 to 110 ns per identifier either way, inside run-to-run noise.

## 9. Exported API

```go
package layout

// LayoutMarker3 marks the phase 2 format. The batch that records the
// first field alias of a store writes it over LayoutMarker or
// LayoutMarker2, and so does the seal batch that commits the first chunk
// part with tscodec.FlagStrStats (server-aliases.md 3.2).
const LayoutMarker3 = "nildb-layout-3"

// MaxLayoutLevel is the highest level LayoutLevel returns.
const MaxLayoutLevel = 3

// LayoutLevel returns 1, 2 or 3 for the three markers and 0 otherwise.
func LayoutLevel(marker string) int

// LayoutMarkerOf returns the marker of level n.
func LayoutMarkerOf(n int) string
```

```go
package store

// LayoutLevel returns the level of the store's layout marker. It keeps the
// highest level it has read, since nothing lowers the marker: one Get of
// the marker key per call until it has read level 3, then one atomic load.
// It reads the marker even after CancelReads (ts-performance-phase2.md 4.7).
func (s *Store) LayoutLevel() int
// LayoutMarker stays and returns layout.LayoutMarkerOf(LayoutLevel()).
```

```go
package doc

// Names maps a path written in a command to the stored path it stands for.
type Names interface {
	Resolve(path string) (stored string, ok bool)
}

// ResolveFilter rewrites the field names of a filter (2.7). It returns
// filter itself, not a copy, when nothing resolves; a nil n returns filter.
func ResolveFilter(filter bson.Raw, n Names) (bson.Raw, error)
// ResolveKeys rewrites the top-level keys of a sort, projection or key
// pattern document and leaves values alone.
func ResolveKeys(d bson.Raw, n Names) (bson.Raw, error)
// TopLevelNames returns the first components of every path an operator
// update touches ($rename targets included). It returns nil for a
// replacement, whose body the caller checks with catalog.Aliases.CheckDoc.
func (u *Update) TopLevelNames() []string
```

A nil `n` is an untyped nil interface. A nil `*catalog.Resolver` stored in a `Names` is not, so the nil check in `ResolveFilter` and `ResolveKeys` does not catch it; the walk then calls `Resolve` on the nil pointer, which the `Resolver` methods below accept. Callers still skip the walk for a collection without aliases (next block).

```go
package catalog

const (
	MaxAliases      = 256
	MaxAliasNameLen = 64
	MaxAliasPathLen = 1024
	CodeConflictingOperation = 117
)

type Alias struct {
	Name string // as given to DOC.ALIAS ADD
	Path string // the stored path
}

// Aliases is a collection's alias set. A value never changes; ADD and
// DROP publish a new one. Methods accept a nil receiver.
type Aliases struct{ /* list in ADD order, folded name -> index */ }

func (a *Aliases) List() []Alias                    // a copy, in ADD order
func (a *Aliases) Len() int
func (a *Aliases) Lookup(name string) (Alias, bool) // ASCII case ignored
func (a *Aliases) Resolver() *Resolver              // nil for a nil set
// CheckDoc returns W1 for the first top-level name of d that folds to an
// alias, or nil. It allocates nothing without a hit; a nil set returns nil
// without reading d.
func (a *Aliases) CheckDoc(ns string, d bson.Raw) error
// CheckNames returns W2 for the first name whose first field folds to an
// alias. names are whole update paths or the first fields that
// doc.Update.TopLevelNames returns; the text quotes the name as given.
func (a *Aliases) CheckNames(ns string, names []string) error

// Resolver is one command's view of an alias set: it implements doc.Names,
// records the aliases it resolved for EXPLAIN, and hides names that a
// pipeline stage writes. Methods accept a nil receiver: Resolve returns
// (path, false), Hide does nothing, Used returns nil.
type Resolver struct{ /* ... */ }

func (r *Resolver) Resolve(path string) (string, bool)
func (r *Resolver) Hide(name string) // hides the alias name's first field folds to
func (r *Resolver) Used() []Alias    // first-use order; callers must not modify it

func (c *Collection) Aliases() *Aliases // nil when the collection has none

// ValidateAlias runs the checks of section 4.2 step 2. exists reports a
// same-name, same-target alias.
func ValidateAlias(coll *Collection, name, path string) (exists bool, err error)
// AddAlias validates again, writes the record (and LayoutMarker3 when the
// level is below 3) in one batch and publishes the set. The caller holds
// coll's exclusive lock and has run the stored-name scan.
func (c *Catalog) AddAlias(coll *Collection, name, path string) (added bool, err error)
// DropAlias removes the alias name folds to; ok is false when there is none.
func (c *Catalog) DropAlias(coll *Collection, name string) (dropped Alias, ok bool, err error)
// AliasesChanged is W3.
func AliasesChanged(ns string) error
// AliasHidesField is E9; the caller found field with the scan of 4.2 step 3.
func AliasHidesField(ns, name, field string) error
```

`ValidateAlias`, `AddAlias` and `DropAlias` return `*doc.Error` values with code 2 except `ErrCollectionDropped` (E13). A `Resolver` belongs to one command on one goroutine; `Resolve` folds into a stack buffer and allocates only when it returns a target followed by a rest (`addr.zip`).

`query.PlanFind`, `PlanPipeline`, `Count` and `Distinct`, and `cmddoc` `writeKeys`, all take the set the same way, so a command on a collection without aliases pays one pointer load and a nil check (section 10) and never builds a `Resolver`:

```go
if a := coll.Aliases(); a != nil {
	r := a.Resolver()
	if f.Filter, err = doc.ResolveFilter(f.Filter, r); err != nil {
		return nil, err
	}
	// ... sort, projection, hint, pipeline, field
}
```

```go
package docstore

// FindTopLevelName scans coll's documents on live state for a top-level
// field whose name equals name with ASCII case ignored, and returns the
// first one found. The caller holds coll's exclusive lock.
func (d *Store) FindTopLevelName(coll *catalog.Collection, name string) (field string, found bool, err error)
```

```go
package tsstore

// FieldNames returns the names in the collection's field dictionary.
func (c *Collection) FieldNames() []string
```

```go
package query

// Plan gains:
	// Aliases are the aliases the plan resolved, in first-use order;
	// EXPLAIN lists them under "aliases".
	Aliases []catalog.Alias
```

```go
package nlq

type Alias struct{ Name, Path string }

// Collection gains Aliases []Alias, filled from DOC.ALIAS LIST.
// Table gains Aliases []Alias.
// Column gains StoredName string and Alias string.
// FindColumn follows section 8.3.
```

`cmddoc` adds `alias.go` with the `DOC.ALIAS` specs and handlers; `Register` gains no parameter. `writeArgs` gains three fields:

```go
	written bson.Raw          // the filter as parsed, before resolution
	aliases *catalog.Aliases  // the set writeKeys resolved with; nil for none
	repl    bson.Raw          // the replacement body parsed from args[3]
```

`filter` holds the resolved filter. `writeKeys` sets `written` and `aliases` whenever the namespace exists, since a set can appear between parsing and locking on a collection that had none; `written` is the parsed slice, not a copy. Before AL6, `writeKeys` parses the replacement, compiles it and drops it; AL6 keeps it in `repl`. `cmddoc/write.go` also gains `testHookAfterKeys func(ns string)`, nil outside tests, which `writeKeys` calls after it resolves the filter. Every `cmddoc` test is in package `cmddoc_test` (`cmddoc_test.go:1`, `timeseries_test.go:1`), which cannot assign an unexported variable, so AL6 adds `internal/cmddoc/export_test.go` in package `cmddoc` with

```go
// SetTestHookAfterKeys installs f as testHookAfterKeys and returns a
// function that puts the previous hook back.
func SetTestHookAfterKeys(f func(ns string)) (restore func())
```

The W3 check is one helper. `writeKeys` returns `p` with `coll` nil for a namespace that does not exist, which `update` and `delete` answer with an early return (`write.go:325`, `write.go:380`), so `update` and `delete` call `checkAliases` right after their `p.coll == nil` return. `delete` calls it before its `p.ts != nil` branch (`write.go:383`), and `tsDelete` does not call it again:

```go
// checkAliases is W3 (server-aliases.md 4.6), run under the locks.
func checkAliases(p *writeArgs) error {
	cur := p.coll.Aliases()
	if cur == p.aliases {
		return nil
	}
	f, err := doc.ResolveFilter(p.written, cur.Resolver())
	if err != nil || !bytes.Equal(f, p.filter) {
		return catalog.AliasesChanged(p.coll.NS)
	}
	return nil
}
```

`cur.Resolver()` is a nil `*Resolver` when the alias set is now empty, and its methods accept a nil receiver, so the walk returns `written` unchanged. `testutil.Spawn` runs the server in the test's process, so `alias_test.go`, in package `cmddoc_test`, calls `SetTestHookAfterKeys` with a hook that sends `DOC.ALIAS DROP` on a second connection, defers the `restore` it returns, and gets W3 on every run; `command.Ctx` does not change. `sqlfront` keeps its API.

## 10. Costs

| What | Cost | Basis |
| --- | --- | --- |
| A command on a collection without aliases | one atomic pointer load and a nil check | |
| A read on a collection with aliases | one walk over the filter, sort, projection or pipeline BSON; per path, a fold into a 64-byte stack buffer and one map probe; one copy of the rewritten document from its first changed element on. Nothing per document. | a `map[string]string` probe per path cost 6.3 to 6.8 ns (L4 §11c). AL4's `BenchmarkResolve`, 16 aliases, a new `Resolver` per iteration: a find with a 2-key filter, a sort and a projection, 3 aliases resolving, 436 to 455 ns (205 to 232 ns with stored paths); a 4-stage pipeline with 5 aliases resolving, 1,686 to 1,768 ns (692 to 735 ns with stored paths) |
| An insert on a collection with aliases | one fold and probe per top-level name, after a name-length and first-byte bitmask test | AL1's `BenchmarkCheckDoc`, 10-field document, 16 aliases: 177 to 186 ns with no match, 0 allocations. AL5's `BenchmarkInsertAliases`: `docstore.Insert` median 1,019 ns with no aliases and 1,098 ns with 16, about 80 ns (8%) per insert, no extra allocation |
| `DOC.ALIAS ADD` on an ordinary collection | a read of every document under the exclusive collection lock, which holds writers of that collection, not readers | AL5's `BenchmarkFindTopLevelName`: 325 to 330 ns per document over 20,000 flushed 10-field documents, so about 0.33 s per million documents |
| `DOC.ALIAS ADD` on a time-series collection, `DROP`, `LIST` | a few map operations and, for ADD and DROP, one record write | |

Runtime folding of stored names would have cost 17 to 20% on every field lookup of every document (doc 11 §2); this design pays per command instead.

## 11. Tests

| Package | Tests |
| --- | --- |
| `layout`, `store` | `LayoutLevel` of each marker and of `nildb-layout-4`; a `-3` store opens read-write and read-only and reports level 3; `nildb-layout-4` is refused with the text of 3.3 (`store/marker_test.go`); `LayoutLevel` never goes down after `-3` is written; all four engines |
| `catalog` | the name and path rules of 2.1 and every DDL text of 4.6 in check order; the resolution table of 2.2; folding (`City`, `CITY`, `city`; `cityx` not); many aliases per path; idempotent ADD; DROP by any case; the first alias writes `-3` in the same batch as the record (inspect the batch with the `begin` hook, as `CreateTimeSeries`'s test does); `-1` and `-2` stores both go to `-3`; `CreateTimeSeries` and `EnsureTimeSeries` on a `-3` store keep `-3`; record round trip with aliases and time-series options; a reopened catalog has the same aliases; decode refuses each corrupt form of 3.1; `CheckDoc` and `CheckNames` texts; `Resolver.Hide` and `Used`; a nil `*Aliases` returns a nil `Resolver`, whose `Resolve`, `Hide` and `Used` run without a panic, and `doc.ResolveFilter(f, (*Aliases)(nil).Resolver())` returns `f` itself; readers racing ADD and DROP see whole sets (`-race`); `BenchmarkCheckDoc` (10-field document, 16 aliases) |
| `doc` | `ResolveFilter` on top-level keys, `$and`/`$or`/`$nor` nesting, `$not`, object and value `$elemMatch` (bodies untouched), geo operators, `$comment`, a string value `"$city"` left alone; the input slice comes back when nothing resolves; a typed-nil `Names` (a nil pointer of a test type whose `Resolve` accepts a nil receiver) gives back the input slice for `ResolveFilter` and `ResolveKeys`; `ResolveKeys` on sort, nested projection and key patterns with `"2dsphere"` values; `TopLevelNames` for every update operator and `$rename` both sides, and nil for a replacement |
| `query` | the stage table of 2.6, one case per row, including hiding after `$addFields`, `includeArrayIndex` and `distanceField`, and stopping after `$group`, `$count` and a computed `$project`; for each operator `compileOperator` accepts, a `"$alias"` argument compiles and evaluates like the stored path, and `$literal` stays literal; `$$ROOT.alias` and `$$CURRENT.alias`; the plan of every query in a fixed list (filters, sorts, hints, covered finds, streaming `$group`, `$geoNear`) equals, field for field except `Aliases`, the plan of the same query with stored paths; the same list on a collection without aliases plans, runs and explains as before, with no `aliases` entry (`PlanFind`, `PlanPipeline`, `Count`, `Distinct`); EXPLAIN bytes in RESP2 and RESP3 with and without `aliases`; `Count` and `Distinct` with aliases; a cursor opened before a DROP, and before a DROP plus an ADD to another path, returns the old resolution to the end while a new query uses the new one; on a time-series collection, aliases of the time field, the meta field and a meta sub-path give the same `Plan` and the same `INFO analytics` chunk counters (`analytics_chunks_decoded`, `analytics_chunks_from_headers`) as stored names; all four engines and `-race` |
| `docstore` | `Insert` refuses W1 with the alias set present and accepts the same document after DROP; `FindTopLevelName` finds folded top-level names, ignores nested ones, sees unflushed writes; `BenchmarkInsertAliases` with 0 and 16 aliases; all four engines |
| `tsstore` | inserts with a top-level name folding to an alias get W1 at their index under `ORDERED` yes and no; `FieldNames` lists the dictionary after a restart; all four engines |
| `cmddoc` | `DOC.ALIAS` ADD, DROP, LIST and HELP reply bytes in RESP2 and RESP3; every text of 4.6 through the server; E9 on an ordinary collection holding `{City: 1}` and on a time-series collection with a measurement `City`; `DOC.FIND`, `DOC.COUNT`, `DOC.DISTINCT`, `DOC.AGGREGATE` with alias names in filters, projections (stored names in the output), sorts and hints; `DOC.CREATEINDEX {city: 1}` records `address.city` and names the index `address.city_1`; W1 for `DOC.INSERT` (writeErrors with `ORDERED` yes and no); W1, not W2, with the W1 text for `DOC.REPLACE` and for a replacement-style `DOC.UPDATE` whose body has a top-level `City`; W2 for `$set`, `$unset`, `$inc`, `$rename` from and to; `UPSERT` with an alias filter stores the target path; `DOC.UPDATE {id: 5}` with `id` -> `_id` takes the single-document lock path; `DOC.ALIAS ADD` and `DROP` sent inside `MULTI` get `ERR Command not allowed inside a transaction` (the `NoMulti` refusal in `internal/server/exec.go`) and the following `EXEC` aborts, while `LIST` is queued; `DOC.CREATEINDEX {city: 1, "address.city": -1}` gets `Index key pattern repeats the field 'address.city'`; W3 on every run for `DOC.UPDATE`, `DOC.REPLACE`, `DOC.DELETE` and a time-series `DOC.DELETE ... MULTI` filtering on an alias of the meta field, through `SetTestHookAfterKeys` (section 9) installing a hook that runs `DOC.ALIAS DROP` of an alias the filter uses between `writeKeys` and the handler, asserting code 117 and the W3 text and that nothing was written; the same hook running `DOC.ALIAS ADD` of an alias whose name is the filter's first field (on a field no document holds) also gives W3; the hook dropping or adding an alias the filter does not use lets the write succeed, and a later `$set` through the dropped alias's name then writes a top-level field (no W2); a stress test that runs ADD and DROP against concurrent UPDATE and INSERT and then asserts that no stored document has a top-level name folding to an alias, and that every failure is W1, W2 or W3; `<db>.__ts` refusals |
| `analytics` | `NIL.AGGREGATE`, `NIL.COUNT`, `NIL.DISTINCT` and `NIL.EXPLAIN` with aliases, EXPLAIN in both protocols; aliases defined through the catalog captured in the `RegisterFunc`; a lease taken with `NIL.SNAPSHOT` before `DOC.ALIAS ADD`, then `NIL.AGGREGATE ... AT <lease>` naming the new alias, resolves it with the current aliases (section 6) |
| `nlq` | `Sample` sends `DOC.ALIAS LIST` and treats `unknown command` as no aliases (fake `Doer`); RESP2 and RESP3 replies give the same DDL; renaming, prefix renaming, child columns, the `stored as` comment, reserved alias names under `uniqueNames`; `FindColumn`'s three steps; DDL with aliases loads in `sqlite3` when the binary exists; without aliases the DDL is byte-identical to today's |
| `sqlfront` | a query naming the rendered alias, a second alias of the same path and the stored name binds to one path; ambiguity across a parent and a child table; translations hold stored paths only |
| `cmd/nildb` | aliases survive a restart; `--readonly` on a `-3` checkpoint resolves them, and `DOC.ALIAS ADD` and `DROP` there fail with the store's read-only error and leave `LIST` unchanged (`testutil.Spawn` always opens the store read-write, so this case runs against the built binary, as `main_test.go`'s `--readonly` checks do); the marker reads `nildb-layout-3` after the first ADD; on every engine |
| `cmd/nlq-eval` | load the shop data, add aliases for a third of the columns, run `translate`: the outcome stays 53 matches and the 7 pinned refusals, because gold SQL binds through stored names |

## 12. Dependencies on the time-series tasks

This list is the same in `ts-performance-phase2.md` section 7.1. It was checked against the file lists of both task tables; any file not listed here is edited by tasks of one document only.

| File or API | Tasks, in order | Dependency |
| --- | --- | --- |
| `internal/store/store.go` | AL1, T2, T9 | T2 depends on AL1; T9 depends on T2 and so on AL1 |
| `internal/query/plan.go` | AL4, T7 | T7 depends on AL4 |
| `internal/tsstore/collection.go` | AL5 (built), T10, AL5 (gate rerun) | T10 depends on AL5 built; AL5's gate reruns after the T9 and T10 gates pass, and AL6 waits for that rerun. T10's interrupted run edited this file (`labels`, line 52) at 23:56:57 on 2026-10-21, before AL5's gate reran |
| `internal/cmddoc/timeseries.go` | T8, AL6 | AL6 depends on T8 |
| `docs/HANDOVER.md` | AL8, T13, T14 | T13 depends on AL8; T14 depends on T13 |
| `layout.LayoutMarker3` and `store.LayoutLevel` (no shared file) | AL1, T7 | T7 depends on AL1, because its seal batch writes the marker (server-aliases.md 3.2, ts-performance-phase2.md 3.5) |
| every file | T14 last | T14 depends on every AL and T task |

A task never edits a file that a task of the other document lists until that task's gate has passed. T10's edit of `collection.go` broke that rule. AL5's code is complete and changes only if its own gate fails, and any such fix stays in AL5's files, so T10 needs only AL5 built; AL5's gate also runs every `tsstore` and `docstore` test, T10's half-written B2 and T9's `internal/store` changes included, so it reruns after both of their gates pass. On 2026-10-26, and again on 2026-10-30, `make test` of `tsstore`, `docstore` and `catalog` passed on RocksDB.

Two orderings come from gates, which the shared file list of both documents does not show:

- **AL5 after T9 and T10.** AL5's 22:42 rerun failed in tests that T4 and T5 own and changed (the status note at the top); T4 and T5 have since passed their gates. AL5's code needs no change. Its gate runs again after the T9 and T10 gates pass, for the reasons above, and AL6 waits for that rerun. T10 depends on AL5 built, not on the rerun, so no cycle forms.
- **AL8 after AL7.** HANDOVER reports the integration results, so the documentation task waits for them.

## 13. Decision 2: zone data

Arka confirmed the lead's approval to embed Go's `zoneinfo.zip` in `internal/tzdb`. On 2026-10-21 this design's author updated design G6 and its licence risk row in `aliasing-and-timeseries.md`, and lead decision 6 and the ground rule in `aliasing-and-timeseries-build-plan.md`. Lead decision 6 also said removing the file falls back to the host's zone database; the code embeds it with `go:embed` and never reads the host database, so the item now says so. Task AL8 updates HANDOVER's lead decision 6 and "Arka decides" item 8. No code changes.

## 14. Tasks

Tasks in one wave touch disjoint files. A task whose package imports a package that a same-wave task edits can see a transient build failure; rerun the gate once that task's files compile. Section 12 orders these tasks against the time-series tasks of `ts-performance-phase2.md`. Each task records its measurements, deviations and open items in its own `tmp/build-notes/phase2-<task>.md` (for example `phase2-AL1.md`), so parallel tasks never write one file.

| Wave | Task | Builds | Depends on | State, 2026-10-30 |
| --- | --- | --- | --- | --- |
| 1 | AL1 | layout marker 3, store level, catalog aliases, record, DDL, `ensure` fix | none | built, gate passed |
| 1 | AL2 | `doc` resolvers and `Update.TopLevelNames` | none | built, gate passed |
| 1 | AL3 | nlq sampling and rendering, binder lookup, sqlfront tests | none | built, gate passed |
| 2 | AL4 | query resolution, pipeline rewrite, EXPLAIN `aliases` | AL1, AL2 | built, gate passed |
| 2 | AL5 | docstore and tsstore insert checks and stored-name scans | AL1; the gate rerun after the T9 and T10 gates pass (section 12) | built; gate to rerun |
| 3 | AL6 | `DOC.ALIAS`, `cmddoc` write and index paths, analytics tests | AL1, AL2, AL4, AL5 (its gate rerun), T8 | not built |
| 4 | AL7 | integration tests in `cmd/nildb` and `cmd/nlq-eval` | AL3, AL6 | not built |
| 5 | AL8 | `docs/compat/aliases.md` and its test, HANDOVER, architecture.md | AL3, AL6, AL7 | not built |

A built task that runs again reads its notes file, checks the code against this file, and reruns its gate; it changes code only where the gate fails or the code and this file disagree, and records the run in its notes file.

Gates run outside the sandbox, which blocks the Go build cache and local port binding, and go through the Makefile, which exports the cgo flags; never call `go test` or `go vet` directly. Each gate starts with

```
test -z "$(find . \( -name '* 2' -o -name '* 2.*' \) -not -path './models/*' -not -path './tmp/*' -not -path './models.nosync/*' -not -path './tmp.nosync/*')" && export PATH=/opt/homebrew/bin:$PATH GOPROXY=off &&
```

The iCloud check also catches copies of directories (`internal/tsstore 2`) and of files without an extension (`Makefile 2`). A hit, including one under the ignored `rust/target/`, is moved, never deleted, into `tmp/icloud-copies-2026-10-20/` under its relative path, and the gate runs again. Since 2026-10-30, `tmp`, `models`, `bin`, `data` and `rust/target` are symlinks to `*.nosync` directories, which iCloud Drive does not sync (`.gitignore`). `find` does not follow the symlinks and walks the `*.nosync` directories, so the check leaves out `./tmp.nosync` and `./models.nosync` by name; without that, copies moved into `tmp/icloud-copies-2026-10-20/` would fail every later gate. The gate then continues:

| Task | Gate after the common start |
| --- | --- |
| AL1 | `test -z "$(gofmt -l internal/layout internal/store internal/catalog)" && make vet PKG='./internal/layout/... ./internal/store/... ./internal/catalog/...' && make test PKG='./internal/layout/... ./internal/store/... ./internal/catalog/... ./internal/tsstore/...' && make test-race PKG=./internal/catalog/... && make test PKG='-run XNONE -bench BenchmarkCheckDoc -benchtime 1x ./internal/catalog/' && make build-engines && make test-engines ENGINE_PKGS='./internal/store/... ./internal/catalog/...'` |
| AL2 | `test -z "$(gofmt -l internal/doc)" && make vet PKG=./internal/doc/... && make test PKG=./internal/doc/...` |
| AL3 | `test -z "$(gofmt -l internal/nlq internal/sqlfront)" && make vet PKG='./internal/nlq/... ./internal/sqlfront/...' && make test PKG='./internal/nlq/... ./internal/sqlfront/... ./cmd/nlq-eval/...'` |
| AL4 | `test -z "$(gofmt -l internal/query)" && make vet PKG=./internal/query/... && make test PKG='./internal/query/... ./internal/analytics/... ./internal/cmddoc/...' && make test-race PKG=./internal/query/... && make build-engines && make test-engines ENGINE_PKGS=./internal/query/...` |
| AL5 | `test -z "$(gofmt -l internal/docstore internal/tsstore)" && make vet PKG='./internal/docstore/... ./internal/tsstore/...' && make test PKG='./internal/docstore/... ./internal/tsstore/...' && make test-race PKG='./internal/docstore/... ./internal/tsstore/...' && make test PKG='-run XNONE -bench BenchmarkInsertAliases -benchtime 1x ./internal/docstore/' && make build-engines && make test-engines ENGINE_PKGS='./internal/docstore/... ./internal/tsstore/...'` |
| AL6 | `test -z "$(gofmt -l internal/cmddoc internal/analytics)" && make vet PKG='./internal/cmddoc/... ./internal/analytics/...' && make test PKG='./internal/cmddoc/... ./internal/analytics/... ./cmd/nildb/...' && make test-race PKG='./internal/cmddoc/... ./internal/analytics/...' && make build-engines && make test-engines ENGINE_PKGS='./internal/cmddoc/... ./internal/analytics/...'` |
| AL7 | `test -z "$(gofmt -l cmd/nildb cmd/nlq-eval)" && make vet PKG='./cmd/nildb/... ./cmd/nlq-eval/...' && make test PKG='./cmd/nildb/... ./cmd/nlq-eval/...' && make test-engines ENGINE_PKGS=./cmd/nildb/...` |
| AL8 | `test -z "$(gofmt -l internal/cmddoc)" && make test PKG='-run AliasCompatDoc ./internal/cmddoc/'` |

### AL1 Catalog, marker and store level

- Files: `internal/layout/catalog.go`, `internal/layout/marker_test.go` (new), `internal/store/store.go`, `internal/store/marker_test.go`, `internal/catalog/alias.go` (new), `internal/catalog/alias_test.go` (new), `internal/catalog/record.go`, `internal/catalog/catalog.go`, `internal/catalog/timeseries.go` (comments on the marker).
- Builds: sections 2.1 to 2.4, 3 and the catalog and layout parts of 9; the `ensure` condition of 3.2; the three-marker refusal text of 3.3.
- Tests: the `layout`, `store` and `catalog` rows of 11, `BenchmarkCheckDoc` included.

### AL2 Filter and key resolvers

- Files: `internal/doc/resolve.go` (new), `internal/doc/resolve_test.go` (new), `internal/doc/update.go`.
- Builds: 2.7, `ResolveKeys`, `TopLevelNames`, the `doc` part of 9.
- Tests: the `doc` row of 11.

### AL3 nlq renderer and SQL binder

- Files: `internal/nlq/schema.go`, `internal/nlq/sample.go`, `internal/nlq/sample_ts_test.go` (its fake answers `DOC.ALIAS`), `internal/nlq/alias_test.go` (new), `internal/sqlfront/alias_test.go` (new).
- Builds: section 8 against the `DOC.ALIAS LIST` reply of 4.4.
- Tests: the `nlq` and `sqlfront` rows of 11; existing `cmd/nlq-eval` tests unchanged.

### AL4 Query resolution

- Files: `internal/query/alias.go` (new), `internal/query/alias_test.go` (new), `internal/query/alias_ts_test.go` (new), `internal/query/planner.go`, `internal/query/pipeline.go`, `internal/query/distinct.go`, `internal/query/plan.go`.
- Builds: 2.6, 2.8, 5.1's query rows, 5.2, the EXPLAIN and cursor rules of 6, the query side of 7.
- Tests: the `query` row of 11.

### AL5 Write checks and stored-name scans

- Files: `internal/docstore/write.go`, `internal/docstore/alias.go` (new), `internal/docstore/alias_test.go` (new), `internal/tsstore/write.go`, `internal/tsstore/collection.go`, `internal/tsstore/alias_test.go` (new).
- Builds: W1 in `docstore.Insert` and the tsstore inserter, `FindTopLevelName`, `FieldNames`, `BenchmarkInsertAliases` (section 10).
- Tests: the `docstore` and `tsstore` rows of 11.

### AL6 `DOC.ALIAS` and command wiring

- Files: `internal/cmddoc/alias.go` (new), `internal/cmddoc/alias_test.go` (new), `internal/cmddoc/export_test.go` (new, package `cmddoc`, `SetTestHookAfterKeys`), `internal/cmddoc/register.go`, `internal/cmddoc/write.go`, `internal/cmddoc/ddl.go`, `internal/cmddoc/timeseries.go`, `internal/analytics/alias_test.go` (new).
- Builds: section 4, the `cmddoc` rows of 5.1 (filter resolution in `writeKeys`, W2, W3 with the re-resolution check of 4.6 and `checkAliases` of section 9 in `update` and `delete`, right after their `p.coll == nil` return and, in `delete`, before the `tsDelete` branch, the replacement check through `writeArgs.repl` and `CheckDoc`, `DOC.CREATEINDEX` key resolution in the handler, each `catalog.Key.Field` through `Resolver.Resolve`, before `docstore.CreateIndex` names the index), `testHookAfterKeys` and its setter in `export_test.go` (section 9). Read handlers (`find.go`) and `internal/analytics` need no change (5.1).
- Starts after T8's gate has passed, since both edit `internal/cmddoc/timeseries.go`, and after AL5's gate rerun has passed (section 12).
- Tests: the `cmddoc` and `analytics` rows of 11.

### AL7 Integration

- Files: `cmd/nildb/alias_integration_test.go` (new), `cmd/nlq-eval/alias_test.go` (new).
- Tests: the `cmd/nildb` and `cmd/nlq-eval` rows of 11, the `--readonly` refusal of ADD and DROP included.
- `cmd/nlq-eval translate` runs each gold query on the SQLite copy that `load` wrote and binds it against a schema it samples at translate time. Add the aliases after `load` has written the copy: if `load` samples them, the copy's columns carry alias names and gold SQL that names stored names fails in SQLite as `gold_error`. Bound that way, every aliased column a gold query reads binds at step 3 of 8.3.
- The `cmd/nildb` tests start their own servers from a binary they build (`nildbBinary`); each takes a port from `freeAddr` and stops its server before it returns, and none touches 6379 or 27017.

### AL8 Documentation

- Files: `docs/compat/aliases.md` (new), `internal/cmddoc/alias_doc_test.go` (new), `docs/HANDOVER.md`, `docs/design/architecture.md`.
- Builds: a compat page with the syntax, replies and every text of 4.6, the resolution rule of 2.2 with its table, what stays byte-exact (2.4), the nlq rendering rules of 8.2 (the array-prefix renaming included), and `TestAliasCompatDoc`, which fails when a text in the page is missing from the code, as `internal/tscmd/compat_doc_test.go` does for time series; in HANDOVER, "Arka decides" item 1 (now built, with AL7's results), item 8 and lead decision 6 (Arka confirmed the zone data on 2026-10-21, section 13), and the layout-marker line under Environment (the first alias raises the marker to `-3`, which phase 1 binaries refuse; T13 adds the `FlagStrStats` trigger if B3 is kept); in `architecture.md`, the catalog record and marker, `DOC.ALIAS ADD|DROP|LIST|HELP` in the `DOC.*` list of section 6 (next to `DOC.CURSOR`, line 580) with arities 5, 4, 3 and 2, and `DOC.ALIAS ADD` and `DROP` added to the `NoMulti` comment (line 207), since ADD and DROP are refused inside `MULTI` while LIST and HELP queue (4.1). Prose follows the no-ai-slop skill.