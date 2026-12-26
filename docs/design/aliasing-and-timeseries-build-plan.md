# Column aliasing and time-series storage: build plan

Written 2026-10-20. This file orders the work that [aliasing-and-timeseries.md](aliasing-and-timeseries.md) (the design) specifies; section numbers like "design §4.6" point there. Six waves. Every task of a wave touches files no other task of that wave touches, and depends only on earlier waves, so the tasks of one wave can run in parallel. A wave ends when its exit gate passes.

Everything stays uncommitted on `nc_nildb_feature_20261005_b1` (design G7). No gate runs a git command.

## Ground rules

- Run go commands through the Makefile, which exports the Homebrew RocksDB cgo flags. `PKG` narrows `make test`, `make vet` and `make test-race`; `ENGINE_PKGS` narrows `make test-engines`.
- The sandbox blocks the Go build cache; run gates outside it, or set `GOCACHE=$TMPDIR/gocache`.
- iCloud can leave `name 2.go` copies after files are replaced (HANDOVER). Every gate starts with `test -z "$(find . -name '* 2.*' -not -path './models/*' -not -path './tmp/*')"`.
- `FMT` below means `test -z "$(gofmt -l ./internal ./cmd)"`.
- A task's tests live in its own files. A test that needs a server uses `internal/testutil.Spawn` with its own `RegisterFunc`, so no task edits another task's wiring.
- Prose in comments and docs follows `~/.claude/skills/no-ai-slop/SKILL.md`.
- Copied code carries its licence file in the package that copies it (design G6): Prometheus `chunkenc` and go-tsz in `internal/tscodec`, jwilder/encoding in `internal/tscodec`, Go's zone zip in `internal/tzdb`, SQLite `date.c` (public domain, notice kept in the file) in `internal/datefn`, TSBS in `cmd/tsbench`, go-redis and Kvrocks tests in `internal/tscmd`, MongoSQL spec cases in `internal/sqlfront/testdata`.
- An Apache-2.0 source that ships a NOTICE file brings it, verbatim, beside its licence (Apache-2.0 §4(d)): `NOTICE-prometheus.txt` in `internal/tscodec`, `NOTICE-kvrocks.txt` in `internal/tscmd`, and the MongoSQL spec repository's NOTICE in `internal/sqlfront/testdata/mongosql` if it has one. Every file that holds copied code starts with a header naming the source, its licence and "modified by NilDB" (§4(b)).
- Go's `lib/time/zoneinfo.zip` (IANA tz data, public domain, packaged by Go under BSD-3-Clause) is not on doc 11 §8's copy list. W1.2 embeds it only after Arka approves the item (design G6). The lead approved it on 2026-10-20 and Arka confirmed it on 2026-10-21.
- RedisTimeSeries and MongoDB behaviour comes from their documentation. A behaviour first read in their source is a row of design §1.3; no test uses its source reading as an oracle before the approved baseline step settles it.

## Lead decisions after waves 1 and 2 (2026-10-20)

Waves 1 and 2 passed their combined exit gate on all four engines. These decisions settle the questions their engineers raised; later waves follow them.

1. **Translator target.** The "at least 58 of 60" target in W2.1 and the wave 5 gate contradicted design §8.2 and §8.9. Seven gold queries need a subquery (q35, q45, q59, q60) or a join from `orders` to `customers` (q42, q43, q44), and v1 refuses both. The target is now: every gold query not in `internal/sqlfront/testdata/refusals.json` matches SQLite, and every listed one is refused with its listed text. Today that is 53 matches and 7 pinned refusals. Derived tables over one collection go on the later list.
2. **Label keys.** W2.2 found that a NUL byte in a label name, together with a value starting with `0xFF`, can give two label pairs one key. W4.2 refuses any `TS.CREATE`, `TS.ALTER` or `TS.ADD` label name that contains a NUL byte, with `TSDB: label names may not contain NUL bytes` (NilDB wording). `SplitTSLabelKey` stays as built.
3. **Jitter size gate.** Independent 0 to 999 ms jitter per timestamp costs about 1.25 B per sample in the time column alone (log2(1000) bits), so the 1.3 B/pt ceiling in W1.1 could not hold. The gate is the value recorded in `internal/tscodec/testdata/sizes.json` plus 10%, as W1.1 built it.
4. **`SCAN ... TYPE`.** `internal/redis/scan.go` compares type names with a function that expects lowercase, and `TTimeSeries.String()` is `TSDB-TYPE`. W4.2 makes the comparison case-insensitive on both sides and adds a test for `SCAN 0 TYPE TSDB-TYPE`.
5. **Stale comments.** The comments that still say "eight" column families in `internal/store/admin.go`, `internal/admin/admin.go` and `internal/admin/rocks.go` are fixed by the wave 4 gate.
6. **Zone data.** W1.2 embedded Go's `zoneinfo.zip` on the lead's approval, which design §1 G6 records. Arka confirmed it on 2026-10-21 (phase 2 decision 2). `internal/tzdb` embeds the file with `go:embed` and never reads the host's zone database, so deleting the file breaks the build; an earlier version of this item said removing it falls back to the host's database, which the code never did.

## Lead decisions after waves 3 and 4 (2026-10-20)

Waves 3 and 4 passed their combined exit gate twice on all four engines. W5.1 also takes these two items:

7. **Lease time for `NIL.*` reads.** `internal/analytics/commands.go` `begin` sets `query.Options.Now` to the lease's creation time, so a `NIL.*` read on a lease clamps retention at the lease's moment rather than at plan time (W4.1). W5.1 adds a test that ingests past the retention window between two reads on one lease and gets the same count.
8. **Entities created inside `EXEC`.** A `DOC.FIND`, `DOC.DELETE` or `DOC.AGGREGATE` inside an `EXEC` does not see an entity a `DOC.INSERT` earlier in the same `EXEC` created, because `View.Entities()` lists committed entities only (W4.1, W4.3). W5.1 makes a view built on a transaction reader also list that transaction's pending entities, in `internal/tsstore`, and adds a `MULTI` test.

The wave 4 gate also changed the three Rust engines: they now reserve file space ahead of writes (`rust/api/src/grow.rs`), which removed write-latency spikes under heavy fsync traffic. `docs/design/rust-engines.md` describes it.

## Dependency overview

| Task | Builds | Depends on |
| --- | --- | --- |
| W1.1 | `internal/tscodec` | none |
| W1.2 | `internal/tzdb`, `internal/datefn`, date expressions and the compile context in `internal/query` | none (Arka's approval of the zone zip) |
| W1.3 | `internal/sqlfront` lexer, parser, AST | none |
| W1.4 | case-unique DDL and `Cell` in `internal/nlq` | none |
| W1.5 | after-commit hooks, the Redis key-hook option, `TTimeSeries`, layout marker 2, `NIL.KEYSTATS` type 6 | none |
| W2.1 | `internal/sqlfront` binder and translator; `cmd/nlq-eval` modes | W1.2, W1.3, W1.4 |
| W2.2 | `ts` CF, read-only opens, store and config knobs, debug clock, `ts` key layouts, `keyenc.AppendEscaped`, `INFO server tzdata_version` | W1.2, W1.5 |
| W2.3 | planner: cost check, streaming `$group`, covered scans, atomic Accountant, the block counters in `query.Stats` | W1.2 |
| W2.4 | `internal/tsagg` | W1.1 |
| W2.5 | time-series options in `internal/catalog` | W1.5 |
| W3.1 | `internal/tsstore` | W1.1, W1.5, W2.2, W2.5 |
| W3.2 | `cmd/tsbench` code | W1.4, W2.1 |
| W4.1 | time-series plans and the block executor in `internal/query` | W1.2, W2.3, W3.1 |
| W4.2 | `internal/tscmd` | W1.5, W2.4, W3.1 |
| W4.3 | `internal/cmddoc`, `internal/analytics`, `internal/docstore` drop and `internal/nlq` sampling for time-series collections | W1.4, W2.3, W2.5, W3.1 |
| W5.1 | server wiring and integration tests | W4.1, W4.2, W4.3 |
| W6.1 | the benchmark run, cost constants | W3.2, W5.1 |
| W6.2 | documentation | W5.1 |

## Wave 1: leaves and small hooks

### W1.1 Column codecs

- **Files (new):** `internal/tscodec/{doc.go, bstream.go, time.go, simple8b.go, int.go, xor.go, floatint.go, bool.go, string.go, bsoncol.go, const.go, bitmap.go, stats.go, header.go, body.go, builder.go, appender.go, decode.go, headrow.go, block.go}`, one `_test.go` per file, `fuzz_test.go`, `bench_test.go`, `size_test.go`, `testdata/sizes.json`, `LICENSE-prometheus.txt`, `NOTICE-prometheus.txt`, `NOTICE-go-tsz.txt`, `LICENSE-jwilder-encoding.txt`. `bstream.go`, `time.go`, `xor.go` and `simple8b.go` start with the copied-code header.
- **Exported:** everything in design §2.3 `internal/tscodec`: `FormatVersion`, `Encoding` and the eight `Enc*` constants, `Kind` and the seven `Kind*` constants, `ErrCorrupt`, `MaxPartRows`, `AppendTimes`, `DecodeTimes`, `AppendInts`, `DecodeInts`, `AppendFloats`, `DecodeFloats`, `Integral`, `Simple8bPack`, `Simple8bUnpack`, `ZigZag`, `UnZigZag`, `Bitmap`, `FieldValue`, `Column`, `Block`, `Stats`, `ColumnHeader`, `HeaderFlags`, `FlagDuplicates`, `FlagMerged`, `Header`, `ParseHeader`, `Builder` with `Full`, `NewBuilder`, `Decode`, `Appender` with `Full`, `NewAppender`, `RowKind`, `RowSample`, `RowDelete`, `AppendHeadRow`, `AppendDeleteMarker`, `ParseHeadRow`.
- **Byte formats:** design §3.3 (header), §3.4 (body, encodings, part sizing), §3.5 (head rows).
- **Tests:**
  - round trips of every codec on random values, TSBS-shaped values (random walk clamped to [0, 100], 10 s steps) and 0 to 999 ms timestamp jitter;
  - `Builder` picks `EncFloatInt` for integral doubles, `EncFloat` otherwise, `EncConst` for one repeated value, `KindBSON` for int32 mixed with int64;
  - `Builder` and `Appender` never hold more than 4,096 rows: `Full` turns true at row 4,096 for a constant series that stays far below the byte cap, `Add` on a full builder panics, and `ParseHeader` and `Decode` of a part claiming 4,097 rows return `ErrCorrupt`;
  - golden bytes of a 3-row, 2-field part and of a `TS.*` head row (12 bytes);
  - `Decode` of a field subset, of a part with presence runs, of a truncated body (`ErrCorrupt`);
  - `Appender.Decode` equals `Builder` plus `Decode` on the same rows, including rows older than the last row;
  - stats: Neumaier sums, NaN counted and excluded, `IOverflow`, first and last;
  - fuzz targets `FuzzDecodeTimes`, `FuzzDecodeInts`, `FuzzDecodeFloats`, `FuzzParseHeader`, `FuzzDecode`, `FuzzParseHeadRow`: no panic, no allocation above 64 MiB;
  - benchmarks report B/pt and ns/pt.
- **Acceptance:** a measured gate, not a borrowed number. L11 M7's 0.544 B/pt used plain delta timestamps with run-length simple8b; its delta-of-delta row measured 0.727 B/pt, and Prometheus-bucket delta-of-delta costs at least 1 bit (about 0.125 B) per sample on exact 10 s data. `size_test.go` encodes M7's data (1,000 series × 1,440 TSBS samples, exact 10 s, fixed seed) with the §3.4 encodings in parts cut as §3.4 cuts them, in two shapes: narrow (1 field, the `TS.*` case) and wide (10 fields, `tsbs.cpu`). It counts body bytes per sample. The first run writes both values to `testdata/sizes.json` with the date and is reported in the hand-off; after that the test fails when either shape exceeds its recorded value by more than 10%. Headers and keys are counted in W3.1. Jittered timestamps with float values stay at most 1.3 B/pt in body bytes (L11 M7: 1.262 for Gorilla).
- **Gate:** `make test PKG=./internal/tscodec/... && make vet PKG=./internal/tscodec/... && for f in FuzzDecodeTimes FuzzDecodeInts FuzzDecodeFloats FuzzParseHeader FuzzDecode FuzzParseHeadRow; do go test -run '^$' -fuzz "^$f\$" -fuzztime 30s ./internal/tscodec || exit 1; done`

### W1.2 Zone data, date math and date expressions

- **Approval first:** Arka approves embedding Go's `zoneinfo.zip` (design G6) before this task copies it.
- **Files (new):** `internal/tzdb/{tzdb.go, zip.go, version.go, zoneinfo.zip, LICENSE-go.txt, tzdb_test.go}`; `internal/datefn/{unit.go, trunc.go, add.go, diff.go, part.go, mongofmt.go, sqlite.go, strftime.go, bincache.go}` with tests; `internal/query/{expr_date.go, expr_switch.go, expr_strftime.go, expr_date_test.go}`.
- **Files (changed):** `internal/query/expr.go` (operator table, removal of `timezone()`, `tzOffset`, `tzMu`, `tzCache`, `compileExpr` and its recursive calls take a `*compileCtx`, `compileVar("NOW")`), `internal/query/pipeline.go` (`compileCtx`, `stageParser` becomes `func(bson.RawValue, *compileCtx) (*stage, error)`, `parseStages(pipeline, &compileCtx{now: o.Now})` with `time.Now()` when `o.Now` is zero, and the six stage parsers registered there), `internal/query/op_group.go` (`parseGroupStage` passes the context to `compileExpr` at its `_id` and accumulator calls, today lines 53 and 92), `internal/query/op_addfields.go` (`$addFields`, `$set`, `$unset` parsers; the `compileExpr` calls at today's lines 319 and 466), `internal/query/op_geonear.go` and `internal/query/op_unwind.go` (parser signatures only), `internal/query/plan.go` (`Options.Now` only), `Makefile` (`tzdb-update` target).
- **Exported:** `tzdb.Version`, `tzdb.ErrUnknown`, `tzdb.Load`, `tzdb.Canonical`, `tzdb.Names`; `datefn.Unit` and its constants, `ParseUnit`, `ParseWeekday`, `Trunc`, `Add`, `Diff`, `Part` and its constants, `DatePart`, `FormatMongo`, `DefaultMongoFormat`, `ParseSQLiteTime`, `SQLiteNumber`, `ApplyModifiers`, `Strftime`, `JulianDay`, `UnixEpoch`, `ErrZoneModifier`, `ErrModifier`, `BinCache`, `NewBinCache`; `query.Options.Now`. New expression operators of design §6.1. `query.CompileExpr` keeps its signature and compiles with `now = time.Now()`.
- **Semantics:** design §6. The sub-day `$dateTrunc` rule is provisional row P1 of design §1.3: the New York tests below pin NilDB's rule, not a MongoDB claim.
- **Tests:**
  - `tzdb`: 598 names; no case collision; `america/new_york`; offsets `+05:30`, `+0530`, `+05` accepted, `+05:`, `+99`, `+24:00` refused; the zip's SHA-256 equals `version.go`; zones load with `ZONEINFO` pointing at an empty directory.
  - `datefn`: the twelve `$dateTrunc` examples of the MongoDB page (L8 §2.3); `$dateAdd` month clamps and the New York DST example (L8 §2.4); the `$dateDiff` week table and the one-year example (L8 §2.5); the `%W %U %V %G` table (L8 §3.2); SQLite modifiers (`+1 month` carry and `floor`, `weekday 1`, `start of month`, `-6 days`); Kolkata (no :30 boundaries), Santiago 2026-09-06 and Havana 2026-03-08 (no skipped-midnight error); when `/opt/homebrew/opt/sqlite/bin/sqlite3` exists, 10,000 random (date, format, modifiers) triples agree with it.
  - DST: `binSize` 2 hours in America/New_York, for every hour of 2026-03-07 to 2026-03-09 and 2026-10-31 to 2026-11-02, gives bins on even EST hours; day bins span 23 h on 2026-03-08 and 25 h on 2026-11-01; `Diff` in hours across both New York transitions; `BinCache.Trunc` equals `Trunc` for hour, day and week in America/New_York, Asia/Kolkata, America/Santiago (2026-09-06) and America/Havana (2026-03-08) over sorted 1 s inputs that cross each transition; `BinCache` equals `Trunc` on 2,000,000 sorted values.
  - `query`: each new operator on Date, Timestamp, ObjectId, null, missing and string inputs; the error codes of design §6.1; a constant `timezone` resolved once (counting `tzdb.Load` calls through a test hook); `$switch` with and without `default`; `$$NOW` equals `Options.Now` in `$group`, `$addFields` and `$project` of one pipeline, and is the same value in every stage; `CompileExpr` of `$$NOW` gives a time within a second of `time.Now()`.
- **Gate:** `make test PKG='./internal/tzdb/... ./internal/datefn/... ./internal/query/...' && make vet PKG='./internal/tzdb/... ./internal/datefn/... ./internal/query/...'`

### W1.3 SQL lexer, parser and AST

- **Files (new):** `internal/sqlfront/{doc.go, token.go, lexer.go, ast.go, parser.go, errors.go, lexer_test.go, parser_test.go}`, `internal/sqlfront/testdata/parse/*.sql` with expected AST dumps.
- **Exported:** `Parse`, `Select` and the AST node types (`Result`, `Source`, `Join`, `Order`, `Expr` and its variants: `Column`, `Literal`, `Unary`, `Binary`, `In`, `Between`, `Like`, `IsNull`, `Call`, `Case`, `Cast`, `Paren`), `Error`.
- **Grammar:** design §8.2 and §8.3; the parse-time refusals of §8.14.
- **Tests:** every gold query of `cmd/nlq-eval/questions.jsonl`; the shapes L3 F6.3 counts (table aliases without `AS`, keyword aliases `year` and `count`, single-quoted aliases, all four quote forms, backticks with spaces, `T1`/`T2` self joins, derived tables refused); every parse refusal with its exact text and byte offset; round trip `Parse` then the AST printer gives a canonical SQL that parses to the same tree.
- **Gate:** `go test ./internal/sqlfront/... && go vet ./internal/sqlfront/...`

### W1.4 Case-unique DDL and `Cell`

- **Files (changed):** `internal/nlq/schema.go`, `internal/nlq/nlq_test.go`.
- **Exported:** `Schema.FindTable`, `Table.FindColumn`, `Cell` (today's unexported `cell`, renamed; every caller in `schema.go` follows).
- **Rules:** design §8.15; `Cell` as design §2.3 `internal/nlq` describes.
- **Tests:** a collection with `Name` and `name` renders `Name` and `name_2`; `a.b` beside `a_B` renders two distinct names; namespaces `Orders` and `orders` render `Orders` and `orders_2`; a child table name that collides with a collection; `FindColumn("NAME")` returns `Name`; the DDL is byte-identical across two `Infer` calls; `Cell` of an array, a Date, an ObjectId and a document gives the literals the SQLite copy stores today; when `sqlite3` is on `PATH`, `CREATE TABLE` statements load without `duplicate column name`.
- **Gate:** `make test PKG=./internal/nlq/... && make vet PKG=./internal/nlq/...`

### W1.5 Hooks, the key-hook option, metadata type and layout marker

- **Files (new):** `internal/command/txnstate.go`, `internal/command/txnstate_test.go`, `internal/server/afterhook_test.go`, `internal/redis/keyhook.go`, `internal/redis/keyhook_test.go`, `internal/analytics/keystats_test.go`.
- **Files (changed):** `internal/command/ctx.go` (`State` field), `internal/server/exec.go` and `internal/server/multi.go` (create a `TxnState` per autocommit command and per `EXEC`; run `RunAfterCommit` whenever the command did not fail, which means after a successful commit and also when `Txn` stayed empty, and skip it only after a commit error, a handler panic or a discarded `EXEC`; hooks run before `touchAfter` and unlock), `internal/redis/register.go` (`Option`, `WithKeyHook`, variadic `Register` that wraps the `Run` of each spec it adds so the handler finds the hook in `c.State`), `internal/redis/common.go` (hook calls in `writeMeta`, `deleteKey`), `internal/redis/generic.go` (hook calls in `RENAME`; in `FLUSHDB` (key nil) and `FLUSHALL` (db 255) after `Store.DeleteRanges` returns; `MOVE` refusal for type 6), `internal/layout/redis.go` (`TTimeSeries`, `IsCollection`, `String`, `Encode`, `DecodeMeta`), `internal/layout/catalog.go` (`LayoutMarker2`), `internal/layout/layout_test.go`, `internal/store/store.go` (`checkLayout` accepts both markers; `LayoutMarker()`), `internal/analytics/keystats.go` (`var byType [layout.TTimeSeries + 1]int64` and the reply loop to `layout.TTimeSeries`, design §3.9).
- **Exported:** `command.TxnState`, `NewTxnState`, `AfterCommit`, `Value`, `SetValue`, `RunAfterCommit`, `Ctx.State`; `redis.Option`, `redis.WithKeyHook`, the variadic `redis.Register`; `layout.TTimeSeries`, `layout.LayoutMarker2`; `store.(*Store).LayoutMarker`.
- **Tests:**
  - hooks run once, in order, after commit and before unlock: a goroutine blocked in `st.Lock` on the command's stripe does not return before the hook finishes;
  - hooks run for a command that wrote nothing; no hook after a failed commit, a discarded `EXEC` or a handler panic; one `TxnState` shared by every command of an `EXEC`;
  - the key hook fires for `DEL`, `UNLINK`, `RENAME` (both names), `EXPIRE`, `PERSIST`, `SET` over a key, `FLUSHDB` (key nil, after `DeleteRanges`) and `FLUSHALL` (db 255), with `c.State` set, and its `AfterCommit` work runs for `FLUSHDB` too;
  - two servers in one test binary, one registered with a hook and one without, never call each other's hook; the three existing `redis.Register(r)` callers compile unchanged;
  - `TYPE` of a type-6 metadata entry replies `TSDB-TYPE`; `MOVE` of one replies `ERR MOVE is not supported for time series keys`; `DecodeMeta` round trip of type 6;
  - `NIL.KEYSTATS` over a scanned range that holds a raw type-6 metadata entry replies with a `TSDB-TYPE` count of 1 and no `ERR internal error`;
  - a store whose marker is `nildb-layout-2` opens, one with `nildb-layout-3` does not.
- **Gate:** `make test PKG='./internal/command/... ./internal/server/... ./internal/redis/... ./internal/layout/... ./internal/store/... ./internal/analytics/...' && make vet`

### Wave 1 exit gate

```
FMT && make vet && make test
for each fuzz target of W1.1: go test -run '^$' -fuzz ... -fuzztime 30s ./internal/tscodec
make build-engines && make test-engines ENGINE_PKGS='./internal/store/... ./internal/redis/... ./internal/server/... ./internal/analytics/...'
```

## Wave 2: translator, storage foundation, planner

### W2.1 SQL binder, translator and `cmd/nlq-eval` modes

- **Files (new):** `internal/sqlfront/{scope.go, bind.go, translate.go, filter.go, expr.go, dates.go, aggregate.go, join.go, command.go, result.go, bind_test.go, translate_test.go, sqlite_test.go}`, `internal/sqlfront/testdata/translate/*.json` (SQL, schema, expected `Translation`), `internal/sqlfront/testdata/mongosql/` with `LICENSE-mongosql.txt`; `cmd/nlq-eval/{translate.go, exec.go, sqlite.go}`, `cmd/nlq-eval/testdata/refusals.json`.
- **Files (changed):** `internal/sqlfront/errors.go` (binder and translator refusals, including the date-column `LIKE` text of design §8.14), `cmd/nlq-eval/main.go` (subcommand `translate`, flags `-exec sqlite|nildb`, `-sqlite-bin`), `cmd/nlq-eval/main_test.go`.
- **Exported:** `Options`, `DefaultOptions`, `Bound`, `Bind`, `Translate`, `Compile`, `Kind` (`KindFind`, `KindCount`, `KindAggregate`), `Route` (`RouteOLTP`, `RouteAnalytic`), `Warning`, `Translation` with `Command`, `Explain`, `Row`.
- **Rules:** design §8.4 to §8.14 and §8.16.
- **Tests:**
  - resolution tables of L3 F1.4 run through `Compile` and, when `sqlite3` 3.46+ is present, through `sqlite3` on the same data, with equal results (alias in `ORDER BY`, input column in `GROUP BY` and inside `ORDER BY` expressions, ordinals, `ORDER BY 2` out of range text, lateral alias refused, alias in `WHERE` refused, case folding of quoted and unquoted names, table alias hiding the table name, ambiguous column);
  - translation goldens for every row of design §8.6 to §8.10;
  - dates against `sqlite3`: every §8.10 row and the `=`, `<>`, `!=`, `IN`, `NOT IN`, `BETWEEN` and `NOT BETWEEN` forms, on `orders.created` and `customers.signup` of the eval data, with literals that carry a time, a date only, and a space instead of `T`, run through NilDB and through `sqlite3` with equal results; no translation emits a string literal against a date-kind column (a check over every golden); `LIKE '%03%'` on a date column is refused with its §8.14 text;
  - division: `SELECT total / 0, qty % 0 FROM orders` returns NULLs on NilDB as on `sqlite3`; goldens show the `$cond` guard around `$divide`, `$mod`, the integer-division form and a division whose `CAST(... AS REAL)` was dropped;
  - the double-quote fallback on XiYan's three queries (q08, q24, q37) and on `status = "status"`;
  - `EmptyRow` for `SELECT COUNT(*), SUM(total) FROM orders WHERE 1 = 0`, and none for the same query with `LIMIT 0` or `LIMIT 1 OFFSET 1`, matching `sqlite3`;
  - `Row` conversions against `nlq.DateText`, `nlq.Cell` and `canon`;
  - `cmd/nlq-eval`: `translate` over the 60 questions against an in-process NilDB (`testutil.Spawn` with `cmddoc` and `analytics`) loaded by `load`'s generator, compared with `sqlite3`; each gold either matches or is listed in `testdata/refusals.json` with its reason; at least 58 of 60 match; the test skips when no `sqlite3` 3.46+ exists.
- **Gate:** `go test ./internal/sqlfront/... && make test PKG=./cmd/nlq-eval/... && make vet PKG='./internal/sqlfront/... ./cmd/nlq-eval/...'`

### W2.2 `ts` column family, read-only opens, knobs, debug clock and `ts` key layouts

- **Files (new):** `internal/layout/ts.go`, `internal/layout/ts_test.go`, `internal/store/knobs_test.go`.
- **Files (changed):** `internal/keyenc/encode.go` (`AppendEscaped`, exported beside the unexported `appendEscaped`), `internal/keyenc/golden_test.go`; `internal/store/store.go` (`CFTS`, `NumCFs = 9`, `cfNames`, `Config` fields, `CFTS` served as empty when a read-only open found no `ts`), `internal/store/options.go` (`ts` CF options of design A29; rate-limiter mode and auto-tune; `manual_wal_flush`), `internal/store/kv_rocks.go` (open checks; read-only opens list the families with `grocksdb.ListColumnFamilies` and open only those), `internal/store/kv_nil.go` (read-only opens retry `nilengine.Open` with the eight older names after `ErrNotFound`), `internal/store/sweeper.go` (`sweepOrder` comment: `ts` is not swept), `internal/store/store_test.go` (`TestNineColumnFamilies`, read-only tests), `internal/config/config.go`, `internal/config/flags.go` (every knob of design §9.5; `Parse` sets `c.Clock = &config.OffsetClock{}` when `EnableDebugCommands` is set, so `openStore` reads that clock through `ClockFunc`), `internal/config/config_test.go`, `cmd/nildb/main.go` (`openStore` passes the new fields; the WAL ticker runs `FlushWAL` under `manual-wal-flush` for `everysec` and `no`), `cmd/nildb/main_test.go` (debug clock test), `internal/testutil/server.go` (passes the new fields), `internal/admin/info.go` and `internal/admin/admin_test.go` (`INFO rocksdb` lines of design §9.6), `internal/server/info.go` (`tzdata_version:` from `tzdb.Version` in `INFO server`), `docs/HANDOVER.md` (one line under Environment: the first read-write open by a binary with the ninth family creates `ts`, after which an older RocksDB binary cannot open the directory even at `nildb-layout-1`; keep a checkpoint from before the upgrade to go back).
- **Exported:** `store.CFTS`, `store.NumCFs`, `store.Config.RateLimiterMode`, `RateLimiterNoAutoTune`, `ManualWALFlush`; `config.Config` and `config.Knobs` fields for every knob of design §9.5; every `layout.TS*` constant and function of design §2.3, `TSDropped` and `TSDroppedKey` included; `keyenc.AppendEscaped`.
- **Tests:**
  - nine families on all four engines; a directory written by the current binary (eight families) opens read-write and gains `ts`;
  - read-only, on all four engines: a checkpoint of an eight-family directory opens with `store.OpenReadOnly`, gains no family, and serves `CFTS` as empty (`Get` not found, `MultiGet` nils, an iterator with no entry); a nine-family checkpoint opens read-only too;
  - the `ts` CF options in `knobs_test.go`: after an open and a flush, `grocksdb.LoadLatestOptions(dir, grocksdb.NewDefaultEnv(), false, grocksdb.NewLRUCache(1<<20))`, and on the `ts` entry of `ColumnFamilyNames()`/`ColumnFamilyOpts()`, `GetCompression()` and `GetBottommostCompression()` are ZSTD, `GetMaxWriteBufferNumber()` is 4, `GetWriteBufferSize()` is 32 MiB and `GetPeriodicCompactionSeconds()` is 0; `block_size=65536` is parsed from the `[TableOptions/BlockBasedTable "ts"]` section of the newest `OPTIONS-*` file. (`ROCKS.CF INFO` prints only integer properties and level file counts, `internal/admin/rocks.go`, so it cannot show these.)
  - rate-limiter mode and auto-tune reach RocksDB (a 1 MiB/s fixed limiter slows a 50 MiB flush measurably); `manual-wal-flush yes` refused with `--fsync always` and on `lsm`, `btree`, `pgheap`; `CONFIG GET nildb.ts-*` returns the defaults;
  - the debug clock: `Parse([]string{"--enable-debug-commands"})` gives a `*config.OffsetClock`, `Parse(nil)` keeps `SystemClock`; a `cmd/nildb` test starts the built binary (which runs `run()`) with `--enable-debug-commands`, and `NIL.DEBUG CLOCK-ADVANCE 1000` replies `+OK`;
  - `INFO server` has `tzdata_version:2026c`;
  - hex goldens of every `ts` key (32-byte chunk keys, 45-byte head keys), of `AppendTime` (8 bytes, never a `TNumber` byte) and of `AppendEscaped`; `t8` order across 1969 and 1970; label key escaping separates `a\x00` from `a`.
- **Gate:** `make test PKG='./internal/store/... ./internal/layout/... ./internal/keyenc/... ./internal/config/... ./internal/admin/... ./internal/server/... ./cmd/nildb/...' && make build-engines && make test-engines ENGINE_PKGS='./internal/store/... ./internal/admin/...'`

### W2.3 Planner work on ordinary collections

- **Files (new):** `internal/query/{cost.go, op_group_stream.go, scan_covered.go, cost_test.go, stream_test.go, covered_test.go, mem_test.go}`.
- **Files (changed):** `internal/query/{planner.go, pipeline.go, op_group.go, distinct.go, plan.go, mem.go, op.go}`, `internal/doc/match.go`, `internal/doc/match_test.go`. The `op.go` change adds every new `Stats` field now: `LastMemPeak` and the block counters `Blocks`, `ChunksDecoded`, `ChunksFromHeaders`, `HeadRows` (`atomic.Int64` each), so W4.1 only increments them and W4.3 can print them in the same wave.
- **Exported:** `doc.(*Matcher).CoveredBy`; `query.Plan.Executor`, `query.Plan.Workers`; the atomic `Accountant` (unchanged method set); `Stats.LastMemPeak`, `Stats.Blocks`, `Stats.ChunksDecoded`, `Stats.ChunksFromHeaders`, `Stats.HeadRows`.
- **Rules:** design §7 and §5.12.
- **Tests:**
  - cost check on a flushed 200,000-document collection: a 50% `ts` range picks `rowscan`, a 1% range picks the index, a range with `HINT` keeps the index, an unflushed collection keeps the index (sizes 0);
  - streaming `$group`: for keys `"$ts"`, `$dateTrunc`, `{y: $year, m: $month}`, `$strftime '%Y-%m'` over a `ts` index, and `{sensor, $dateTrunc ts}` over `{sensor: 1, ts: 1}`, the output equals the hash `$group` as a set, EXPLAIN says `$group (streaming)`, a following `$sort {_id: 1}` disappears, a following `$limit 5` reads at most the rows of 5 groups plus one; `$hour` alone and `{sensor, hour}` over `{ts: 1}` stay hash groups;
  - covered: `$count`, `DOC.COUNT` with a filter, `$group` by a Date index field with `$count`, a projection of index fields, each equal to the fetch plan; a numeric output keeps the fetch; a multikey index keeps the fetch; `DOC.FIND ns {sensor: "a"} PROJECT {sensor: 1, ts: 1, _id: 0}` over `{sensor: 1, ts: 1}` on documents of which some lack `ts` keeps the fetch and omits `ts` for them, while the same projection with a `ts` range in the filter runs covered and equals the fetch plan (design §7.3 rule 5);
  - `Accountant` under 16 goroutines: `used` returns to 0 and `peak` is the true maximum (with `-race`).
- **Gate:** `make test PKG='./internal/query/... ./internal/doc/...' && make test-race PKG=./internal/query/... && make build-engines && make test-engines ENGINE_PKGS=./internal/query/...`

### W2.4 RedisTimeSeries aggregators

- **Files (new):** `internal/tsagg/{kind.go, state.go, grid.go, bucketts.go, reduce.go, empty.go}` with tests.
- **Exported:** design §2.3 `internal/tsagg`: `Kind` and its fourteen constants, `ParseKind`, `State` with `Add`, `AddHeader`, `Merge`, `Result`, `Reset`, `Grid`, `BucketTS` with `StampStart`, `StampEnd`, `StampMid`, `ParseBucketTS`, `EmptyValue`, `ParseReducer`.
- **Tests:** each kind against a brute-force reference on random series with NaN; `twa` refused; compensated sum `1e16, 1, 1, -1e16` gives 2; Welford variance of 1e154-scale values is finite; `AddHeader` over a part equals `Add` over its rows, and refuses `first`/`last`/`range` when `NaN > 0`; `Merge` of two halves equals one pass; `Grid.Start` for negative timestamps and alignments `start`, `end`, a timestamp; `EmptyValue` per kind (`sum` and `count` 0, `last` the previous value, NaN otherwise).
- **Gate:** `go test ./internal/tsagg/... && go vet ./internal/tsagg/...`

### W2.5 Time-series options in the catalog

- **Files (new):** `internal/catalog/timeseries.go`, `internal/catalog/timeseries_test.go`.
- **Files (changed):** `internal/catalog/record.go` (encode and decode `timeseries`), `internal/catalog/catalog.go` (`Collection.TimeSeries`, creation paths writing `LayoutMarker2` in the same batch).
- **Exported:** `TimeSeriesKind`, `TSCollection`, `TSRedis`, `TimeSeriesOptions`, `(*Collection).TimeSeries`, `ValidateTimeSeries`, `DefaultPartitionSeconds`, `RedisNS`, `IsRedisNS`, `(*Catalog).CreateTimeSeries`, `(*Catalog).EnsureTimeSeries`.
- **Tests:** every validation rule of design §9.1 (codes and texts); record round trip through a reopen; the marker is `nildb-layout-1` before and `nildb-layout-2` after the first time-series collection, written in the same batch as its record; `EnsureTimeSeries` from 16 goroutines creates one collection; `DefaultPartitionSeconds(3600, 0)` is 86,400, `(3600, 30 days)` is 1 day rounded to whole hours of TTL/25, `(86400, 0)` is 86,400, never above 30 days.
- **Gate:** `make test PKG=./internal/catalog/... && make vet PKG=./internal/catalog/...`

### Wave 2 exit gate

```
FMT && make vet && make test
make build-engines && make test-engines ENGINE_PKGS='./internal/store/... ./internal/query/... ./internal/catalog/... ./internal/admin/...'
make test PKG=./cmd/nlq-eval/...           # with sqlite3 3.46+ available
```

## Wave 3: the store

### W3.1 `internal/tsstore`

- **Files (new):** `internal/tsstore/{store.go, options.go, collection.go, entity.go, meta.go, cache.go, tail.go, write.go, redis.go, window.go, sealer.go, seal_merge.go, recovery.go, retention.go, sweeper.go, delete.go, labels.go, rules.go, view.go, headscan.go, series.go, stats.go}` with tests, including `crash_test.go`, `property_test.go`, `engines_test.go`, `race_test.go`, `size_test.go`.
- **Exported:** design §2.3 `internal/tsstore`: `Store`, `Open`, `Close`, `Collection`, `Redis`, `DropCollection` (with the `drop func() error` argument), `InvalidateKey`, `InvalidateDB`, `SealStats`, `RetainStats`, `SweepStats`, `Seal`, `Retain`, `Sweep`, `Info`, `BytesWrittenSince`, `CollStats`, `Collection` with `Window`, `Partition`, `Fields`, `Stats`, `Dict`, `DupPolicy` and its constants, `ParseDupPolicy`, `Label`, `Attrs`, `AlterMask` with `AlterRetention`, `AlterChunkSize`, `AlterDup`, `AlterIgnore`, `AlterLabels`, `Entity` with `Last`, `Samples`, `Info`, `EntityInfo`, `CommitHooks`, `TxnValues`, `WriteCtx`, `InsertError`, `LockKeys`, `Insert`, `Key`, `CreateKey`, `AlterKey`, `AddResult`, `AddSample`, `DeleteRange`, `Rule`, `Rules`, `SourceOf`, `PutRule`, `DeleteRule`, `MatchOp` and its constants, `Matcher`, `ParseFilter`, `KeyRef`, `Query`, `LabelNames`, `LabelValues`, `ByteTaker`, `ReadOpts`, `View`, `NewView`, `Close`, `EntitySet`, `Entities`, `ChunkRef`, `Headers`, `Body`, `HeadRow` (with `CmdSeq`, `Row`, `Before`), `Head`, `Series`, `Clamp`. W4.2 and W4.3 build `TS.INFO`, `TS.ALTER`, `NIL.TSADMIN STATS` and `DOC.STATS` from `Entity.Info`, the `Alter*` bits and `Collection.Stats`; they add no API here.
- **Behaviour:** design §3, §4 and §5.1, §5.10. Sequences compare as `(CmdSeq, Row)` everywhere (design §3.5). Read-only stores: `Open` writes nothing and starts nothing (design §2.3).
- **Tests:**
  - write then read through a `View`: random inserts, late rows, duplicates, delete markers and seals, after every operation `Series` through tails equals `Series` with tails dropped (head scan) on the same snapshot, and both equal a model. The test clock is a `config.OffsetClock` advanced by at least 3 s between operations, so `cmdseq` values cross the 2^21 µs boundary at which a packed `cmdseq << 32 | row` would wrap; supersession, markers and `Row.ID` order must still match the model;
  - seal idempotency: a child process ingests and seals; the parent kills it with SIGKILL at points chosen by an environment variable (after the epoch bump, between part batches, before the head range delete, during recovery), reopens, and checks every acknowledged sample is present exactly once; four kill cycles per point under `--fsync always` and `no`;
  - the epoch fence: writers that hold the shared collection lock across a seal pass never lose a row (`-race`, 8 writers, 200 passes), and `DeleteRange` writers in the same loop never let a deleted sample reappear;
  - late samples into sealed windows re-seal with `FlagMerged`; `TS.*` supersession keeps the highest `(CmdSeq, Row)`; collections keep duplicates;
  - duplicate policies, IGNORE, retention rejection and floor;
  - TTL: partitions past `now − e` drop with one range delete each and move the `X` mark; a lease taken before the drop still reads them; the clamp hides them from a read after the drop and before it; after the first pass, 200 more passes with no newly expired partition leave iterator-open time on the LSM within 2× of its value after the first pass; a row 2 × TTL old inserted after its partition dropped counts in `n`, is not written, and after a seal `TSPartitionBounds` of that partition is empty; a head row placed directly in an expired window (the writer-race case) is deleted by the next seal without sealing; retention takes no exclusive collection lock (a writer that holds the shared lock for a whole retention pass does not block it);
  - drop: a `DropCollection` issued from a sealer test hook between steps 2 and 4, with a `drop` function that commits the catalog drop and the `TSCollBounds` range (standing in for `docstore`, which gains that range in W4.3), leaves `TSCollBounds(coll)` empty after the pass, on all four engines; `Open` deletes the `ts` keys of a `coll_id` the catalog does not have;
  - entity cache: under `-race`, 8 goroutines of `Key`/`Query` misses racing `AddSample`, `InvalidateKey` (as `DEL` and `RENAME` call it) and `InvalidateDB` never leave a stale mapping or an older last sample once the writers stop; with `nildb.ts-cache-mb 1`, after 10,000 keys are ingested, `AddSample` at an existing unsealed timestamp under `DupBlock` still returns the `BLOCK` error and `Last` returns the true last sample;
  - clamp under a lease: a `TS.*` key with `RETENTION 60000`; take a lease; ingest past 2 × retention; a `View` on the lease counts the key's samples twice with ingest running in between and gets the count as of the lease both times; the same after an `AlterKey` that raises `RETENTION` while the lease is held (floor rule);
  - sweeper: `RETENTION` parts, dead keys after `DEL`, expiry and `FLUSHDB`, label entries of dead keys;
  - `RENAME` keeps data and labels; `DEL` then `TS.ADD` gives a new, empty series;
  - recovery: tails, watermarks and last samples equal those before a clean close; on a read-only store `Open` writes no key (the store refuses writes), starts no goroutine, and `Series` and `Last` equal the read-write answers;
  - `Collection.Stats` and `Entity.Info` equal brute-force counts after random writes and seals;
  - parts respect the engine caps of design A10 and 4,096 rows; a 1 ms constant `TS.*` series over one hour seals into at least 879 parts;
  - pgheap deletes every `ts` range (sealed windows, partitions, expired head windows, `DropCollection`) in sub-ranges of at most 4,096 keys;
  - size (`size_test.go`): on TSBS-shaped data (40 hosts × 10 fields, 6 hours, and the narrow shape of 400 single-field `TS.*` series), after a seal, body, header and key bytes of every `ts` key per sample are reported separately; the wide shape stays at or below 1 B per sample (design §10.3), and the narrow shape is reported against it;
  - `Query` against a brute-force label matcher on 5,000 random label sets, all six operators;
  - all of the above on four engines.
- **Gate:** `make test PKG=./internal/tsstore/... && make test-race PKG=./internal/tsstore/... && make build-engines && make test-engines ENGINE_PKGS=./internal/tsstore/...`

### W3.2 `cmd/tsbench` code

- **Files (new):** `cmd/tsbench/{main.go, gen.go, tags.go, load.go, queries.go, retention.go, htap.go, alias.go, metrics.go, report.go, spawn.go, LICENSE-tsbs.txt}`, `cmd/tsbench/{gen_test.go, load_test.go, queries_test.go, fakeserver_test.go}`.
- **Files (changed):** `Makefile` (`tsbench` build target, `tsbench-run` wrapper with `TSBENCH_FLAGS`).
- **Exported:** none (a command).
- **Behaviour:** design §10.3. The `ts` path sends the 2022 fork's lines (`TS.CREATE {host_n}_cpu_<field> compressed LABELS ...`, then ten-sample `TS.MADD`); the `doc` path sends PR #173's documents; queries use the fork's `TS.MRANGE`/`TS.MGET` shapes (L13 E1), `NIL.AGGREGATE` pipelines and SQL compiled with `sqlfront` against the schema `nlq.Sample` infers; metrics come from client timing, `INFO commandstats`, `INFO rocksdb`, `INFO analytics`, `INFO timeseries`, `ROCKS.PROPERTY`, `ROCKS.STATS` and `NIL.SNAPSHOT LIST`. W3 measures concurrent `TS.MADD` and `DOC.INSERT` p99 during each partition drop against the p99 before it; `recovery` polls `NIL.TSADMIN STATS` until `sealableWindows` is 0.
- **Tests:** the generator is deterministic for a seed and matches TSBS's tag value lists and value ranges; one host-hour gives 360 rows of 10 fields; command lines match goldens from the fork's serializer test (L13 D1); against an in-test fake RESP server, `load` sends the expected commands and per-command sample counts, `query` builds each TSBS query for a fixed seed, `retention` sends `NIL.DEBUG CLOCK-ADVANCE` and `NIL.TSADMIN RETAIN` and computes the drop-time p99 ratio, and `report` renders a results table; `htap` paces offered rates within 2%.
- **Gate:** `go test ./cmd/tsbench/... && go vet ./cmd/tsbench/... && make tsbench`

### Wave 3 exit gate

```
FMT && make vet && make test
make test-race PKG=./internal/tsstore/...
make build-engines && make test-engines ENGINE_PKGS='./internal/tsstore/... ./internal/store/...'
```

## Wave 4: commands and the read path

### W4.1 Time-series plans and the block executor

- **Files (new):** `internal/query/{ts_plan.go, ts_split.go, ts_source.go, block.go, block_filter.go, block_group.go, block_acc.go, ts_unpack.go, ts_lastpoint.go, ts_parallel.go, ts_pool.go, ts_test.go, block_diff_test.go, ts_header_test.go, ts_limits_test.go}`.
- **Files (changed):** `internal/query/plan.go` (`AttachTimeSeries`, `TimeSeries`, `Options.Workers`, EXPLAIN fields), `internal/query/pipeline.go` and `internal/query/planner.go` (route time-series collections), `internal/query/distinct.go` (`Count`, `Distinct` routes), `internal/query/op.go` (atomic row charge for workers; increments the `Stats` block counters that W2.3 added).
- **Exported:** `(*Engine).AttachTimeSeries`, `(*Engine).TimeSeries`, `Options.Workers`.
- **Behaviour:** design §5.2 to §5.6, §5.10, §5.11, §5.12. Workers come from the store-wide pool of `nildb.ts-agg-workers` slots (`ts_pool.go`), and a plan that decodes bodies on RocksDB while `nildb.ts-scan-io-low` is yes runs one worker (design §5.4). Scratch is charged as `4096 × 8 × (columns + 2)` per worker.
- **Tests:**
  - differential: random pipelines from a generator over the eligible and the ineligible grammar, run through the block plan and through the unpack plan on the same data (with late rows, duplicates, markers and head rows), results equal, doubles within 1e-12 relative, types identical;
  - header answers equal decoding for `$count`, `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last` on hour-aligned bins, and EXPLAIN reports `executor: "headers"` with no body read (a counting reader); hourly `$dateTrunc` in Asia/Kolkata reports `chunksFromHeaders` 0 and equals the row path;
  - empty input: `$group {_id: null}` and `$count` over a range with no parts and no head rows, and over a range the TTL clamp hides entirely, return zero documents on the block, header and row plans ([Q26]), and `DOC.COUNT` returns 0;
  - a value `$match` over the 1 ms constant series of W3.1 (parts of 4,096 rows) equals the row path, and `Stats.LastMemPeak` is at least the decoded bytes;
  - pruning: meta predicates read only matching entities; time ranges read only overlapping partitions; loose measurement predicates skip parts;
  - lastpoint rewrite equals the unpack plan;
  - limits: row cap stops within one part per worker; `MAXMEM` failure text; deadline; 1 and 4 workers give equal results;
  - workers: EXPLAIN shows `workers: 1 (io-low)` for a body-decoding plan on RocksDB with `ts-scan-io-low yes` and 4 with `no`; two concurrent plans never hold more than `ts-agg-workers` helper slots between them;
  - freshness: a sample inserted before `NIL.AGGREGATE` is counted, through a lease;
  - TTL clamp at the lease's creation time;
  - the `TS.*` retention clamp under a held lease: a key with `RETENTION 60000` in `<db>.__ts`; take a lease; ingest past 2 × retention; `[{$match: {"meta.__key": k}}, {$count: "n"}]` through `query.Engine` on that lease, run twice, gives the count as of the lease both times; the same after an `AlterKey` that raises `RETENTION` while the lease is held;
  - `DOC.FIND` row shape and order, `Row.ID` determinism (head rows by `(cmdseq, row)`, chunk rows by index in window);
  - every engine.
- **Gate:** `make test PKG=./internal/query/... && make test-race PKG=./internal/query/... && make build-engines && make test-engines ENGINE_PKGS=./internal/query/...`

### W4.2 `internal/tscmd`

- **Files (new):** `internal/tscmd/{register.go, parse.go, filter.go, create.go, add.go, madd.go, incr.go, del.go, alter.go, get.go, mget.go, range.go, mrange.go, info.go, queryindex.go, querylabels.go, rules.go, reply.go, double.go, admission.go, admin.go, infosec.go, errors.go, keyhook.go}`, tests per file, `reply_golden_test.go`, `race_test.go`, `multi_test.go`, `goredis_conformance_test.go` with `LICENSE-go-redis.txt`, `kvrocks_port_test.go` with `LICENSE-kvrocks.txt` and `NOTICE-kvrocks.txt`, `tsbs_fork_test.go`. `kvrocks_port_test.go` starts with the copied-code header.
- **Exported:** `Register`, `KeyHook`, `FormatDouble`.
- **Behaviour:** design §4.2 to §4.4, §4.9, §5.1 (reads inside `EXEC`), §5.7 to §5.9, §9.3, §9.4, §9.6 (`INFO timeseries`). Every KeysFunc that writes a `W` key, `TS.DEL` included, returns `CollLock(<db>.__ts, false)` after `Store.Redis(db)` and before its `LockRedis` keys (design §4.3). Error constants are full `ERR TSDB: <text>` strings (design §9.3). `KeyHook` invalidates at once, records the key in `c.State`, and invalidates again through `c.State.AfterCommit` (design §4.4). Inside `EXEC` the read commands pass `Ctx.Reader()` to `NewView` (design §5.1). Provisional rows P2 to P8 of design §1.3 follow the documented behaviour.
- **Tests:**
  - argument parsing: keywords in any order, bare `compressed`/`uncompressed`, case, every syntax error;
  - RESP2 and RESP3 reply goldens for every command and option combination of design §9.3, including multi-aggregator rows and `GROUPBY` metadata; every byte is compared except a RESP2 sample value, which is compared by its parsed double (P2);
  - every error text of design §9.3, on the wire as `-ERR TSDB: <text>\r\n` (`-ERR TSDB: key already exists\r\n` for `TS.CREATE` on an existing key), counted under `errorstat_ERR`; `WRONGTYPE` and the `MOVE` refusal keep their codes;
  - provisional rows: `TS.MADD` naming a missing key replies one error and writes no slot (P5); `TS.DECRBY` on an empty series creates the key with one sample at the given timestamp, sign not asserted (P6); `FILTER_BY_TS` with 200 timestamps filters on all 200 (P7); `SELECTED_LABELS` matches names byte-exact and reports nil for a missing label (P8);
  - the go-redis v9.22.0 `timeseries_commands_test.go` specs, ported spec by spec to plain `testing` tables (names kept; no `bsm/ginkgo` or `bsm/gomega` requirement enters `go.mod`), under protocols 2 and 3 against an in-process server; specs for 8.10-only commands this round does not build (`TS.NRANGE`, `TS.READ`) are skipped with a reason, and specs that assert a provisional row assert the documented behaviour instead;
  - the Kvrocks `timeseries_test.go` cases ported;
  - the fork's command lines (L13 D1, E1) replayed with replies decoded as radix v3 decodes them (`[]interface{}`, integer timestamps, simple-string values) and in the fork's debug mode;
  - admission: 10 concurrent `TS.MRANGE` with 4 slots never reply an error and the waits stop at 1 s;
  - rules: buckets close on the next bucket's first sample, late samples re-aggregate, `LATEST` adds the open bucket, deleting the destination drops the rule lazily;
  - `EMPTY` over a range with no samples replies `[]`; `TS.MRANGE ... GROUPBY` with no matching series replies `*0` in RESP2 and `%0` in RESP3;
  - the key hook keeps the cache current across `DEL`, `RENAME`, `EXPIRE`, `FLUSHDB`; a `TS.GET` loop racing `DEL k` never leaves a cached mapping after `DEL` replies (the next `TS.ADD k` creates a new series); under `-race`, 8 goroutines of `TS.GET`/`TS.MGET` misses racing `TS.ADD`, `DEL` and `RENAME` never leave a stale entry; with `CONFIG SET nildb.ts-cache-mb 1` and 10,000 keys ingested, `TS.ADD k <existing unsealed ts> v` replies the `BLOCK` error and `TS.GET k` returns the true last sample;
  - `TS.DEL` in a loop against `NIL.TSADMIN SEAL *` never leaves a deleted sample visible;
  - `MULTI` with `TS.ADD` twice on one key and `BLOCK` replies the duplicate error for the second; `MULTI; TS.ADD k 1 5; TS.GET k; TS.RANGE k - +; EXEC` returns `[1, 5]` from `TS.GET` and `[[1, 5]]` from `TS.RANGE`;
  - every engine.
- **Gate:** `make test PKG=./internal/tscmd/... && make test-race PKG=./internal/tscmd/... && make build-engines && make test-engines ENGINE_PKGS=./internal/tscmd/...`

### W4.3 `DOC.*`, `NIL.*`, drops and sampling on time-series collections

- **Files (new):** `internal/cmddoc/timeseries.go`, `internal/cmddoc/timeseries_test.go`, `internal/nlq/sample_ts_test.go`.
- **Files (changed):** `internal/cmddoc/{register.go, ddl.go, write.go, find.go}` (`Option`, `WithTimeSeries`, `DOC.CREATE` options, routing and refusals; `DOC.DROP` of a time-series collection calls `ts.DropCollection(coll, func() error { return h.ds.DropCollection(coll) })`; `DOC.STATS` fills `timeseries` from `Collection.Stats`), `internal/docstore/drop.go` (`dropRanges` appends `{CF: store.CFTS, Lo, Hi: layout.TSCollBounds(id)}` when `drop.Coll.TimeSeries() != nil`, except on pgheap, design §4.8), `internal/analytics/{register.go, snapshot.go, info.go, analytics_test.go}` (`Option`, `WithTimeSeries`, `ts_bytes_since_created`; `info.go` prints `analytics_blocks`, `analytics_chunks_decoded`, `analytics_chunks_from_headers`, `analytics_head_rows` and `analytics_last_mem_peak` from the `Stats` fields W2.3 added), `internal/nlq/sample.go` (design §2.3 `internal/nlq`: when `DOC.STATS` carries `timeseries`, `DOC.FIND ns {} LIMIT -n BATCH n` without `SORT`, then `DOC.FIND ns {<timeField>: {$gte: <watermark − span>}} LIMIT -n BATCH n`, duplicates dropped by raw document bytes, not by `_id`).
- **Exported:** `cmddoc.Option`, `cmddoc.WithTimeSeries`, the variadic `cmddoc.Register`; `analytics.Option`, `analytics.WithTimeSeries`, the variadic `analytics.Register`.
- **Behaviour:** design §4.1, §4.8 (`DOC.DROP`), §4.9 (`DOC.DELETE`), §9.1, §9.2.
- **Tests:** `DOC.CREATE` options, defaults and every error; inserts with writeErrors under `ORDERED yes` and `no`; reply `ids`; a document older than the TTL counts in `n` and writes no key; refusals of design §9.2 with exact texts; `DOC.STATS` fields, `parts` and `watermark` included; `DOC.DROP` leaves no key in `TSCollBounds` on all four engines, also while `tsstore.Seal` of the collection runs in a loop on another goroutine (W3.1 covers the exact step-2-to-4 window with its own test hook); `DOC.DELETE` with a meta and time filter, and its refusal otherwise; writes to `<db>.__ts` refused; `DOC.COLLECTIONS` hides `<db>.__ts`; `NIL.SNAPSHOT LIST` shows `ts_bytes_since_created`; `INFO analytics` has the five lines; existing callers of `Register` compile and pass unchanged. `sample_ts_test.go` drives `nlq.Sample` with a fake `Doer` whose `DOC.STATS` reply carries `timeseries` and whose `DOC.FIND` replies hold rows without `_id` and with fields spread across rows: the sent commands have no `SORT`, the second carries the `$gte` filter on the time field, every distinct row is kept, and the inferred table has every field; an ordinary collection still gets the two `_id`-ordered reads. Read commands on time-series collections, and `nlq.Sample` against a real one, are tested in W5.1, after W4.1 lands.
- **Gate:** `make test PKG='./internal/cmddoc/... ./internal/analytics/... ./internal/docstore/... ./internal/nlq/... ./cmd/nlq-eval/... ./cmd/nildb-ui/...' && make build-engines && make test-engines ENGINE_PKGS='./internal/cmddoc/... ./internal/analytics/... ./internal/docstore/...'`

### Wave 4 exit gate

```
FMT && make vet && make test
make test-race PKG='./internal/query/... ./internal/tscmd/... ./internal/tsstore/...'
make build-engines && make test-engines
```

## Wave 5: wiring

### W5.1 Server wiring and integration tests

- **Files (new):** `cmd/nildb/ts_integration_test.go`, `cmd/nildb/sql_integration_test.go`.
- **Files (changed):** `cmd/nildb/main.go`: open `tsstore` after the catalog and before `redis.Register` (recovery runs there; on `--readonly` it writes nothing); `redis.Register(reg, redis.WithKeyHook(tscmd.KeyHook(ts)))`; `q.AttachTimeSeries(ts)`; `cmddoc.Register(..., cmddoc.WithTimeSeries(ts))`; `analytics.Register(..., analytics.WithTimeSeries(ts))`; `tscmd.Register(reg, srv, &cfg, ts)`; close order: server, query engine, `tsstore`, store. `cmd/nildb/main_test.go` if its registry list changes.
- **Tests:** on every engine with the full registry: a TSBS-shaped load (40 hosts, 6 hours) through `TS.MADD` and through `DOC.INSERT`; `NIL.TSADMIN SEAL`; the six TSBS queries through `TS.MRANGE`/`TS.MGET`, `NIL.AGGREGATE` and SQL from `sqlfront`, each compared with a brute-force evaluation of the generated data; `DOC.FIND`, `DOC.COUNT`, `DOC.DISTINCT` on the collection; a marker sample written before each query is counted; a restart replays the head and returns the same answers; `--readonly` on a checkpoint taken before the first time-series collection and on one taken after both answer reads; `TYPE`, `EXISTS`, `KEYS`, `DEL`, `RENAME`, `EXPIRE` on `TS.*` keys, with `TS.GET` after `DEL` and `RENAME` showing no stale entry; `NIL.KEYSTATS` counts the `TS.*` keys under `TSDB-TYPE`; `NIL.AGGREGATE 0.__ts [{$match: {"meta.__key": k}}, {$count: "n"}] AT <lease>` twice, with ingest past 2 × `RETENTION` in between, gives the same count; `CONFIG SET nildb.ts-scan-io-low no` takes effect; `INFO timeseries` fields present. `sql_integration_test.go`: `nlq.Sample` over the loaded `tsbs.cpu` infers a `cpu` table with `time`, the ten `tags_*` columns and the ten fields, and over a small time-series collection whose fields are spread across rows infers every field; the SQL queries then run against that schema.
- **Gate:** `make build && make build-engines && make test PKG=./cmd/nildb/... && make test-engines ENGINE_PKGS=./cmd/nildb/...`

### Wave 5 exit gate

```
FMT && make vet && make test
make test-race
make build-engines && make test-engines
make ui
make test PKG=./cmd/nlq-eval/...            # translate: at least 58 of 60
```

## Wave 6: benchmark and documents

Wave 6 starts after the wave 5 gate, because both tasks use the binary W5.1 wires.

### W6.1 The benchmark run

- **Files (new):** `bench/results/<date>-rocksdb.md`, `bench/results/<date>-lsm.md`, `bench/results/<date>-btree.md`, `bench/results/<date>-pgheap.md`.
- **Files (changed):** `internal/query/cost.go` (constants replaced by the values tsbench W5 measures on RocksDB, with the run date in a comment).
- **Runs:** for each engine, a fresh data directory, `bin/nildb --engine <e> --rocks-stats --enable-debug-commands` on 127.0.0.1:6380 (the flag makes the server clock an `OffsetClock`, so W3's `NIL.DEBUG CLOCK-ADVANCE` works, W2.2), then `bin/tsbench all -label <e>`; RocksDB and the LSM at scale 4,000 for 2 days; the B+ tree and pgheap at scale 100 for 1 day. RocksDB again with `--rate-limiter-auto-tune no`, and with `--manual-wal-flush yes` for W1 only. `tsbench recovery` on RocksDB. Record the load average before each run; repeat any headline number that moved more than 1.5 times between two runs (L11 method note).
- **Gate:** every run completes; the correctness assertions of design §10.3 pass (freshness 0, no admission refusal on `TS.*`, every sample counted); the results files carry every metric of design §10.3, the per-engine retention numbers (drop time, and on pgheap the writer p99 ratio during drops) and the target table with measured values. A missed performance target is recorded with its cause, not fixed in this task.

### W6.2 Documents

- **Files (new):** `docs/compat/timeseries.md` (the `TS.*` surface with supported options, reply shapes, NilDB-worded errors marked, the provisional rows of design §1.3, the `DOC.*` behaviour on time-series collections, and the refusals), `internal/tscmd/compat_doc_test.go` (greps the document for every error constant and knob name).
- **Files (changed):** `docs/design/architecture.md` (one paragraph under section 1 pointing to the design for the new packages and to the ninth column family, and the two new rows in the package table), `docs/HANDOVER.md` (status, how to run `tsbench`, the knobs Arka still decides: rate limiter, IO_LOW, `manual_wal_flush`, the baseline installs and the provisional rows they settle; the downgrade line W2.2 added stays).
- **Gate:** `make test PKG='-run CompatDoc ./internal/tscmd/...'` passes, so every command, knob and error text in `docs/compat/timeseries.md` appears in the code; prose checked against the no-ai-slop skill.

### Wave 6 exit gate

```
FMT && make vet && make test
bench/results/ holds the four engine reports and their correctness assertions pass
```

## Sizes, for planning only

Estimates, not measurements: `tscodec` 2,500 lines with tests; `datefn` and `tzdb` 2,000; query date expressions 800; `sqlfront` 4,500 (parser 1,500, binder and translator 3,000); `tsstore` 6,000; `tscmd` 4,000 with conformance ports; block executor and time-series plans 3,500; planner work 1,200; `cmd/tsbench` 2,000; the rest under 500 each.
