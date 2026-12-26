# Time series: what NilDB accepts and replies

This page lists NilDB's time-series surface: the 18 `TS.*` commands of RedisTimeSeries with Redis 8.10 reply shapes, `NIL.TSADMIN`, the knobs, and MongoDB-style time-series collections behind `DOC.*` and `NIL.*`. It says where NilDB differs from the redis.io command pages and the MongoDB manual. The design behind it is [aliasing-and-timeseries.md](../design/aliasing-and-timeseries.md), sections 4, 5 and 9.

`internal/tscmd/compat_doc_test.go` checks this page against the code in both directions. Every `TS.*` command, every time-series knob and every `ERR TSDB:` text in the code must appear here, and every command, knob and error text named here must exist in the code. For the knob table it also checks each default and whether `CONFIG SET` may change the knob. Run it with `make test PKG='-run CompatDoc ./internal/tscmd/...'`.

Behaviour follows the redis.io pages and the MongoDB manual. The research read RedisTimeSeries (RSALv2/SSPLv1/AGPLv3) and MongoDB (SSPL) source for behaviour only. Each behaviour first read there is a provisional row in section 6 until black-box runs against Redis 8.10.2 and `mongo:9.0.4` settle it, and those runs need installs Arka has not approved.

In every table with a Text column, the column holds exact reply texts; `<ns>`, `<db>`, `<timeField>` and the like stand for values the server fills in. (N) marks NilDB wording, which the baseline run compares with Redis 8.10.2.

## 1. Keys and collections

- A `TS.*` key is a Redis key of type 6, and `TYPE` replies `TSDB-TYPE`. `DEL`, `UNLINK`, `RENAME`, `EXPIRE`, `PERSIST`, `EXISTS`, `KEYS`, `SCAN`, `FLUSHDB` and `FLUSHALL` treat it like any other key, and `SCAN 0 TYPE TSDB-TYPE` matches in any letter case. `SET`, a `*STORE` command or `RENAME` onto the key replaces it, as Redis does. `DEL` followed by `TS.ADD` starts a new series that holds only the new sample. `NIL.KEYSTATS` counts these keys under `TSDB-TYPE`.
- `MOVE` of a time-series key and a command of another type on one reply with the texts in the error table of section 2.
- The samples of database `n` live in a hidden collection `n.__ts`, which the first `TS.*` write in that database creates; reads never create it. `DOC.FIND`, `DOC.COUNT`, `NIL.AGGREGATE` and the other reads see one sample as `{time: Date, value: double, meta: {__key: <key>, <label>: <value>, ...}}`, with the key's current name and labels. A label name or value that is not valid UTF-8 reads as BinData subtype 0, and a label named `__key` is left out of `meta`. `DOC.COLLECTIONS` leaves `n.__ts` out unless its database is given (`DOC.COLLECTIONS 0`).
- A time-series collection (`DOC.CREATE ns TIMESERIES ...`, section 5) holds MongoDB-style measurements in the same store.

Both kinds keep their data in the ninth column family, `ts`. The first read-write open by this binary adds `ts` to a directory, and from then on an older RocksDB binary cannot open that directory; `docs/HANDOVER.md` says how to go back.

## 2. `TS.*` commands

### Rules every command follows

- Options come by keyword, in any order after the fixed arguments, in any letter case. A bare `compressed` or `uncompressed` token sets the encoding, as the 2022 TSBS loader sends it.
- A token that is no keyword of the command replies `ERR syntax error`, so a misspelt option fails instead of passing unnoticed.
- Timestamps are integer milliseconds from 0 to 2^62, because RedisTimeSeries timestamps are unsigned. `*` is the server clock. In a range, `-` is 0 and `+` is 2^62. A negative timestamp replies `ERR TSDB: invalid timestamp`.
- Values are doubles. NaN is accepted, as in Redis 8.6; an infinity replies `ERR TSDB: invalid value`.
- Label names and values compare byte for byte everywhere, filters and `SELECTED_LABELS` included, so `Region=EU` and `region=EU` are two labels. A label name may not be empty or hold a NUL byte. `LABELS` takes every argument after it, and a name given twice keeps its last value.
- RESP2 sample values are simple strings such as `58`, `1.5`, `5E-1`, `NaN` and `Infinity` (the text form is provisional row P2). RESP3 values are doubles. Timestamps are integers in both.
- Labels are `[[name, value], ...]` in RESP2 and a map in RESP3.
- Writes carry the `write` flag and reads `readonly`. NilDB has no `deny-oom` flag and never refuses a write for memory. `COMMAND DOCS` lists the commands in group `timeseries`, since `1.1.0`.
- Every command can be queued in `MULTI`. Inside `EXEC` the reads see the transaction's own writes: `MULTI; TS.ADD k 1 5; TS.GET k; TS.RANGE k - +; EXEC` replies `[1, 5]` from `TS.GET` and `[[1, 5]]` from `TS.RANGE`, as Redis does.
- A sample is acknowledged once its batch commits, and every read counts every sample acknowledged before the read started.

### Commands

| Command | Syntax | RESP2 reply | RESP3 reply |
| --- | --- | --- | --- |
| `TS.CREATE` | `key [RETENTION ms] [ENCODING COMPRESSED\|UNCOMPRESSED] [CHUNK_SIZE bytes] [DUPLICATE_POLICY p] [IGNORE maxTimeDiff maxValDiff] [LABELS l v ...]` | `+OK` | `+OK` |
| `TS.ALTER` | `key [RETENTION ms] [CHUNK_SIZE bytes] [DUPLICATE_POLICY p] [IGNORE maxTimeDiff maxValDiff] [LABELS [l v ...]]` | `+OK` | `+OK` |
| `TS.ADD` | `key ts\|* value [RETENTION ms] [ENCODING e] [CHUNK_SIZE bytes] [DUPLICATE_POLICY p] [ON_DUPLICATE p] [IGNORE maxTimeDiff maxValDiff] [LABELS l v ...]` | `:ts` | `:ts` |
| `TS.MADD` | `key ts value [key ts value ...]` | one element per triple, `:ts` or that sample's error | same |
| `TS.INCRBY`, `TS.DECRBY` | `key value [TIMESTAMP ts\|*] [RETENTION ms] [ENCODING e] [CHUNK_SIZE bytes] [DUPLICATE_POLICY p] [IGNORE maxTimeDiff maxValDiff] [LABELS l v ...]` | `:ts` | `:ts` |
| `TS.DEL` | `key from to` | `:n`, the samples deleted | same |
| `TS.GET` | `key [LATEST]` | `[:ts, +value]`, or `[]` for a series with no sample | `[:ts, ,value]` or `[]` |
| `TS.MGET` | `[LATEST] [WITHLABELS \| SELECTED_LABELS l ...] FILTER expr ...` | `[[key, labels, [ts, value]], ...]` | map of key to `[labels, [ts, value]]` |
| `TS.RANGE`, `TS.REVRANGE` | `key from to [LATEST] [FILTER_BY_TS ts ...] [FILTER_BY_VALUE min max] [COUNT n] [[ALIGN a] AGGREGATION agg[,agg ...] bucket [BUCKETTIMESTAMP -\|+\|~] [EMPTY]]` | `[[ts, value], ...]`; with several aggregators each row is `[ts, v1, v2, ...]` | same, values as doubles |
| `TS.MRANGE`, `TS.MREVRANGE` | `from to [LATEST] [FILTER_BY_TS ts ...] [FILTER_BY_VALUE min max] [WITHLABELS \| SELECTED_LABELS l ...] [COUNT n] [[ALIGN a] AGGREGATION ...] FILTER expr ... [GROUPBY label REDUCE r] [EXCLUDEEMPTY]` | `[[key, labels, samples], ...]` | map of key to `[labels, {aggregators: [...]}, samples]`; a `GROUPBY` group is `[labels, {reducers: [r]}, {sources: [keys]}, samples]` |
| `TS.INFO` | `key [DEBUG]` | flat array of names and values | map |
| `TS.QUERYINDEX` | `expr ...` | array of keys | set |
| `TS.QUERYLABELS` | `LABELS \| VALUES label [FILTER expr ...]` | array, sorted bytewise | set |
| `TS.CREATERULE` | `src dst AGGREGATION agg bucket [alignTimestamp]` | `+OK` | `+OK` |
| `TS.DELETERULE` | `src dst` | `+OK` | `+OK` |

What each command does beyond the syntax:

- **Creating a key.** `TS.CREATE`, and `TS.ADD`, `TS.INCRBY` or `TS.DECRBY` on a missing key, take the options given and the defaults of section 4 for the rest. `CHUNK_SIZE` must be a multiple of 8 from 48 to 1,048,576. `ENCODING` and `CHUNK_SIZE` are stored and reported by `TS.INFO`; NilDB compresses every chunk and cuts chunks by time window whatever they say.
- **`TS.ALTER`** changes only the options given. `LABELS` replaces the whole label set, and `LABELS` with no pair removes every label. `IGNORE` is accepted although the `TS.ALTER` page leaves it out, because go-redis sends it. The encoding cannot change. Raising `RETENTION` keeps hidden the samples the old bound had already expired.
- **`TS.ADD`** refuses a sample older than `last - RETENTION` when `RETENTION` is above 0. With policy `LAST` and `IGNORE maxTimeDiff maxValDiff`, a sample no older than the last, within `maxTimeDiff` ms of it and within `maxValDiff` of its value is dropped, and the reply is the last timestamp. The duplicate policies are `BLOCK` (the default), `FIRST`, `LAST`, `MIN`, `MAX` and `SUM`, in any letter case; `ON_DUPLICATE` overrides the key's policy for one call. `MIN`, `MAX` and `SUM` refuse to combine NaN with a number.
- **`TS.MADD`** needs every key to exist. A malformed timestamp or value, a missing key (provisional row P5) or a key of another type fails the whole command, and nothing is written. Only a duplicate under `BLOCK` and a sample older than the retention reply in their own slot; the other slots are written. Valid TSBS input never gets a slot error.
- **`TS.INCRBY`, `TS.DECRBY`** write the newest value plus or minus `value`, at the server clock or `TIMESTAMP`, which may not be older than the newest sample. At the newest sample's own timestamp the sample is replaced whatever the duplicate policy. An empty series starts from 0, so `TS.DECRBY k 5` stores -5 (provisional row P6). A NaN `value` is an invalid value, and a series whose newest value is NaN cannot be changed this way.
- **`TS.DEL`** deletes the closed interval `[from, to]`, accepts `-` and `+`, and replies the count. It writes delete markers that the sealer applies later. On a source with compaction rules and `RETENTION` above 0, a delete that reaches below `last - RETENTION`, or touches a rule bucket that starts there, is refused. Every closed bucket the delete touched is aggregated again, and a destination sample whose bucket became empty is removed.
- **`TS.GET`, `TS.MGET`** take the newest sample from the entity cache outside `EXEC`, so `TS.GET` reads no stored key and `TS.MGET` reads only the label index. `LATEST` on a rule destination adds the open bucket, aggregated from the source so far.
- **`TS.RANGE`, `TS.REVRANGE`** start at `max(from, last - RETENTION)` when `RETENTION` is above 0, as the `TS.CREATE` page documents (row P9). `FILTER_BY_TS` keeps every listed timestamp (provisional row P7). `FILTER_BY_VALUE min max` keeps `min <= value <= max`, and its bounds may not be NaN. `COUNT` takes a positive integer. Buckets start at multiples of the bucket width plus `ALIGN`, counted from the epoch, so 7-day buckets start on Thursdays. `ALIGN` takes `start` or `-` (which needs an explicit `from`), `end` or `+` (an explicit `to`), or a timestamp. A bucket that would start before 0 reports 0. `BUCKETTIMESTAMP` takes `-` or `start` (the default), `+` or `end`, and `~` or `mid`. `EMPTY` fills the buckets between the first and the last bucket that hold a sample, so a range with no sample replies `[]`; a filled bucket reports 0 for `sum` and `count`, the previous sample's value for `last`, and NaN for every other aggregator.
- **`TS.MRANGE`, `TS.MREVRANGE`** first wait at most `nildb.ts-mrange-queue-wait` for one of `nildb.ts-mrange-max-concurrent` slots, then run anyway. They never reply `too many analytical queries`, which go-redis does not retry, and never take a counted lease; inside `EXEC` they skip the queue. Their reads skip the block cache, share one byte bucket paced by `nildb.analytics-read-bps`, and run at IO_LOW on RocksDB while `nildb.ts-scan-io-low` is `yes` (default `no`). `WITHLABELS` reports every label, `SELECTED_LABELS` the named ones with nil for a missing label (names byte-exact, provisional row P8), and neither an empty list. `GROUPBY label REDUCE r` merges the series that carry the label per bucket timestamp, one group per label value in bytewise order, each named `label=value` with the labels `__reducer__` and `__source__` (the comma-joined keys); `WITHLABELS` and `SELECTED_LABELS` then choose among those three labels, and with neither a group's labels are empty. `GROUPBY` takes one aggregator, and with no matching series replies `*0` in RESP2 and `%0` in RESP3. `EXCLUDEEMPTY` drops series with no sample in range and cannot be combined with `GROUPBY`. RESP3 metadata spells aggregators in lower case (`countnan`).
- **Series order.** `TS.MGET`, `TS.MRANGE` and `TS.QUERYINDEX` list series in the order their keys were created (entity version order). RedisTimeSeries promises no order either.
- **`TS.INFO`** replies, in this order, `totalSamples`, `memoryUsage` (sealed header and body bytes plus the unsealed tail), `firstTimestamp` (the first sample written, not clamped to the retention), `lastTimestamp`, `retentionTime`, `chunkCount`, `chunkSize`, `chunkType` (`compressed` or `uncompressed`), `duplicatePolicy` (lower case), `labels`, `sourceKey` (nil when none), `rules` (RESP2 `[[dst, bucket, AGG, align], ...]`, RESP3 a map of dst to `[bucket, AGG, align]`), `ignoreMaxTimeDiff` and `ignoreMaxValDiff` (a sample value, so a simple string in RESP2). `chunkCount` counts sealed parts, at least 1 once the series has a sample, and 0 before that, where RedisTimeSeries reports 1. In RESP2 the field names and the string fields are bulk strings; RedisTimeSeries may send simple strings (unverified). `DEBUG` adds `keySelfName` and `Chunks`, one entry per stored part (`startTimestamp`, `endTimestamp`, `samples`, `size` as body plus header bytes, `bytesPerSample`) and one entry for the unsealed samples.
- **`TS.QUERYLABELS`** (Redis 8.10) lists label names, or one label's values, over the series the filter matches, or over every series without `FILTER`.
- **Compaction rules.** `TS.CREATERULE` needs both keys to exist and differ. A source may feed several destinations, a destination has one source, a destination may not be a source and a source may not be a destination, so rules never chain. A rule aggregates only samples added after it was created, closes a bucket when the source's next bucket gets its first sample, and aggregates a closed bucket again when a late source sample lands in it. It writes the destination with policy `LAST`, so a recomputed bucket replaces its sample under any policy, and skips a destination write that the destination's retention refuses. A rule whose destination is gone, expired or renamed away is dropped at the source's next sample, and `TS.INFO` leaves it out. `TS.DELETERULE` keeps the destination and its samples.

### Aggregators and filters

The aggregators are `avg`, `sum`, `min`, `max`, `range`, `count`, `first`, `last`, `std.p`, `std.s`, `var.p`, `var.s`, `countnan` and `countall`, in any letter case. `twa` replies `ERR TSDB: Unknown aggregation type`. `GROUPBY` takes the same names as reducers except `first` and `last`. Sums are Neumaier-compensated, so `1e16, 1, 1, -1e16` sums to 2, and variance uses Welford's method, so values near 1e154 give a finite variance. In a bucket of NaNs only, `count` is 0, `countnan` and `countall` count them, and every other aggregator is NaN, `sum` included. `std.s` and `var.s` of one sample are NaN.

A filter is one or more of `l=v`, `l!=v`, `l=` (the label is absent), `l!=` (the label is present), `l=(v1,v2)` and `l!=(v1,v2)`, all of which must hold. At least one `l=v` or `l=(...)` is required. Values may be double-quoted to hold spaces or commas. `l=""` means the same as `l=`, and `l=()` is refused.

### Not built

`TS.NRANGE`, `TS.NREVRANGE` and `TS.READ` (Redis 8.10) and the `twa` aggregator. Their go-redis v9.22.0 specs are skipped with that reason; the other 34 specs pass under RESP2 and RESP3, and the port of Kvrocks' time-series tests passes on all four engines.

### Errors

Every error reply goes out as `-ERR TSDB: <text>\r\n` and counts under `errorstat_ERR`. The `ERR TSDB: ` prefix is likely, not verified (provisional row P3). A verified text is one the research read on the redis.io pages or in RedisTimeSeries source (raw file `tmp/research-11/timeseries-redis.md`, findings F9, F15 and F35), and NilDB sends it verbatim.

| Case | Text | Wording |
| --- | --- | --- |
| `TS.CREATE` on an existing key | `ERR TSDB: key already exists` | verified |
| a missing key: a read, `TS.ALTER`, `TS.DEL`, a rule command, or `TS.MADD` for the whole command (P5) | `ERR TSDB: the key does not exist` | (N) for `TS.MADD`, likely elsewhere |
| a `TS.*` command on a key of another type (P4) | `ERR TSDB: the key is not a TSDB key` | verified text |
| a timestamp that is not an integer from 0 to 2^62, or `*` where none is allowed | `ERR TSDB: invalid timestamp` | verified |
| a value that is not a number, an infinity, or a NaN increment | `ERR TSDB: invalid value` | verified |
| a sample older than the retention | `ERR TSDB: Timestamp is older than retention` | verified |
| a duplicate under `BLOCK` | `ERR TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode` | verified |
| `TS.INCRBY` or `TS.DECRBY` below the newest timestamp | `ERR TSDB: timestamp must be equal to or higher than the maximum existing timestamp` | verified |
| an unknown aggregator, `twa` included, or `AGGREGATION` without its arguments | `ERR TSDB: Unknown aggregation type` | verified |
| a filter with no positive matcher | `ERR TSDB: please provide at least one matcher` | verified |
| `TS.QUERYLABELS` with neither `LABELS` nor `VALUES` | `ERR TSDB: unknown subtype, must be one of LABELS\|VALUES` | verified |
| a rule from a key onto itself | `ERR TSDB: the source key and destination key should be different` | verified |
| a rule onto a destination that already has a source | `ERR TSDB: the destination key already has a src rule` | verified |
| `TS.DELETERULE` of a rule that does not exist | `ERR TSDB: compaction rule does not exist` | verified |
| `IGNORE` arguments that do not parse | `ERR TSDB: Couldn't parse IGNORE` | verified |
| a negative `IGNORE` argument | `ERR TSDB: IGNORE arguments cannot be negative` | verified |
| `RETENTION` that is not a non-negative integer | `ERR TSDB: invalid retention value` | (N) |
| `CHUNK_SIZE` outside 48 to 1,048,576 or not a multiple of 8 | `ERR TSDB: invalid chunk size` | (N) |
| an unknown `DUPLICATE_POLICY` or `ON_DUPLICATE` value | `ERR TSDB: Unknown duplicate policy` | (N) |
| `ENCODING`, or a bare encoding token, in `TS.ALTER` | `ERR TSDB: ENCODING cannot be altered` | (N) |
| an `ENCODING` value other than `COMPRESSED` or `UNCOMPRESSED` | `ERR TSDB: unknown ENCODING parameter` | (N) |
| a NaN bound in `FILTER_BY_VALUE` | `ERR TSDB: FILTER_BY_VALUE bounds cannot be NaN` | (N) |
| a filter expression that does not parse | `ERR TSDB: failed parsing labels` | (N) |
| `EXCLUDEEMPTY` with `GROUPBY` | `ERR TSDB: EXCLUDEEMPTY cannot be used with GROUPBY` | (N) |
| a rule whose source is already a destination | `ERR TSDB: the source key already has a src rule` | (N) |
| a rule whose destination is already a source | `ERR TSDB: the destination key already has a dst rule` | (N) |
| a label name with a NUL byte | `ERR TSDB: label names may not contain NUL bytes` | (N) |
| `LABELS` with an odd number of arguments or an empty name | `ERR TSDB: Couldn't parse LABELS` | (N) |
| a bucket width that is not a positive integer | `ERR TSDB: bucketDuration must be greater than zero` | (N) |
| `COUNT` that is not a positive integer | `ERR TSDB: Invalid COUNT value` | (N) |
| an `ALIGN` value other than `start`, `end`, `-`, `+` or a timestamp | `ERR TSDB: unknown ALIGN parameter` | (N) |
| `ALIGN` without `AGGREGATION` | `ERR TSDB: ALIGN parameter can only be used with AGGREGATION` | (N) |
| `ALIGN start` with `from` given as `-` | `ERR TSDB: start alignment can only be used with explicit start timestamp` | (N) |
| `ALIGN end` with `to` given as `+` | `ERR TSDB: end alignment can only be used with explicit end timestamp` | (N) |
| an unknown `BUCKETTIMESTAMP` value | `ERR TSDB: unknown BUCKETTIMESTAMP parameter` | (N) |
| `BUCKETTIMESTAMP` without `AGGREGATION` | `ERR TSDB: BUCKETTIMESTAMP can only be used with AGGREGATION` | (N) |
| `EMPTY` without `AGGREGATION` | `ERR TSDB: EMPTY can only be used with AGGREGATION` | (N) |
| `FILTER_BY_TS` with no timestamp | `ERR TSDB: Couldn't parse FILTER_BY_TS` | (N) |
| `FILTER_BY_VALUE` bounds that are not numbers | `ERR TSDB: Couldn't parse FILTER_BY_VALUE` | (N) |
| a multi-key command without `FILTER`, or `FILTER` with no expression | `ERR TSDB: missing FILTER argument` | (N) |
| an unknown reducer | `ERR TSDB: Unknown reducer type` | (N) |
| `GROUPBY` without a label, `REDUCE` or a reducer | `ERR TSDB: GROUPBY needs a label and REDUCE with a reducer` | (N) |
| `GROUPBY` with more than one aggregator | `ERR TSDB: GROUPBY cannot be used with more than one aggregator` | (N) |
| both `WITHLABELS` and `SELECTED_LABELS` | `ERR TSDB: WITHLABELS and SELECTED_LABELS cannot be used together` | (N) |
| `MIN`, `MAX` or `SUM` combining NaN with a number | `ERR TSDB: DUPLICATE_POLICY MIN, MAX and SUM cannot combine NaN with a number` | (N) |
| `TS.INCRBY` or `TS.DECRBY` on a NaN newest value | `ERR TSDB: INCRBY and DECRBY cannot change a NaN value` | (N) |
| `TS.DEL` below the retention of a source with rules | `ERR TSDB: When a series has compactions, deleting samples or compaction buckets beyond the series retention period is not possible` | Kvrocks' test text |

Three replies come from code the other Redis commands share and carry no `TSDB:` prefix:

| Case | Text |
| --- | --- |
| a token that is no keyword of the command | `ERR syntax error` |
| a Redis command such as `GET` or `HGET` on a time-series key | `WRONGTYPE Operation against a key holding the wrong kind of value` |
| `MOVE` of a time-series key | `ERR MOVE is not supported for time series keys` |

## 3. `NIL.TSADMIN` and INFO

`NIL.TSADMIN` runs the time-series maintenance on demand. It is an admin command and is refused inside `MULTI`. Its replies are maps, flat arrays in RESP2. `ns` is a time-series collection or `<db>.__ts`.

| Command | What it does | Reply |
| --- | --- | --- |
| `NIL.TSADMIN SEAL ns\|*` | seals every window that has head rows, the open ones too | `{windows, entities, chunks, parts, rows, ms}` |
| `NIL.TSADMIN RETAIN ns\|*` | runs the collection TTL job now | `{partitions, windows, rows, ms}` |
| `NIL.TSADMIN SWEEP ns\|*` | runs one sweeper round now | `{chunks, labels, entities, ms}` |
| `NIL.TSADMIN STATS ns` | reports one collection; `*` is refused | `{epoch, entities, windowsOpen, sealableWindows, headRows, tailBytes, parts, headerBytes, bodyBytes, partitions, watermark}` |

| Case | Text |
| --- | --- |
| `ns` is not a time-series collection | `ERR <ns> is not a time-series collection` |
| `SEAL`, `RETAIN` or `SWEEP` on a `--readonly` server | `ERR tsstore: the store is read-only` |

INFO and the other reports gain these fields:

- `INFO timeseries`: `ts_collections`, `ts_entities`, `ts_cache_bytes`, `ts_cache_hits`, `ts_cache_misses`, `ts_tail_bytes`, `ts_tail_evictions`, `ts_windows_open`, `ts_head_rows`, `ts_watermark_lag_ms`, `ts_seal_passes`, `ts_seal_rows`, `ts_seal_parts`, `ts_seal_last_ms`, `ts_late_rows`, `ts_retention_partitions`, `ts_sweeper_parts_deleted`, `ts_mrange_waits` and `ts_mrange_unslotted`.
- `INFO analytics`: `analytics_blocks`, `analytics_chunks_decoded`, `analytics_chunks_from_headers`, `analytics_head_rows` and `analytics_last_mem_peak`.
- `INFO rocksdb`: each `cf_<name>` line ends with `num_files_at_level0=N`; on RocksDB a `cf_<name>_write_stalls` line follows it; the section ends with `rocksdb_rate_limiter_mode`, `rocksdb_rate_limiter_auto_tune`, `rocksdb_manual_wal_flush` and `rocksdb_is_write_stopped`.
- `INFO server`: `tzdata_version` (`2026c`, the embedded zone data).
- `NIL.SNAPSHOT LIST`: `ts_bytes_since_created` per lease, the bytes written to `ts` since the lease began, which bounds what the lease pins.
- `NIL.KEYSTATS`: a `TSDB-TYPE` count after `zset`.

## 4. Knobs

Each knob is a startup flag, `--<name> value`, and answers `CONFIG GET nildb.<name>`. The Runtime column says whether `CONFIG SET` may change it. Defaults are written as `CONFIG GET` prints them, so durations are in seconds.

| Knob | Default | Runtime | Effect |
| --- | --- | --- | --- |
| `nildb.rate-limiter-mode` | `all-io` | no | the I/O RocksDB's rate limiter counts: `all-io`, `writes-only` or `reads-only`. RocksDB only. |
| `nildb.rate-limiter-auto-tune` | `no` | no | `no` holds the limiter at `bg-io-mb-per-sec`, 200 MiB/s by default; `yes` lets RocksDB tune it between 1/20 of that and all of it. The default was `yes` until phase 2: on the 2-day `TS.MADD` load at 4,000 hosts, `no` raised ingest from 615,048 to 747,698 samples/s and took write stops from 15 to 0. RocksDB only. |
| `nildb.manual-wal-flush` | `no` | no | `yes` buffers the WAL in memory and writes it once a second, so a process crash (SIGKILL, panic, OOM kill) can lose about 1 s of acknowledged writes of every kind. Under `--fsync everysec` an OS crash or power loss loses about 1 s with or without it. `SHUTDOWN`, SIGTERM and SIGINT lose nothing: shutdown syncs the WAL before the store closes. The server logs `manual-wal-flush is on: a process crash can lose about 1 s of acknowledged writes` at startup. Refused with `--fsync always` and on `lsm`, `btree` and `pgheap`. |
| `nildb.shutdown-timeout` | `30` | no | longest shutdown after `SHUTDOWN`, SIGTERM or SIGINT, 1 s to 24 h. Past it the server logs every goroutine's stack, syncs the WAL and exits with status 2 without closing the store, and the next start recovers as after a crash. |
| `nildb.ts-scan-io-low` | `no` | yes | `yes` reads `ts` for analytical commands at IO_LOW, which the rate limiter charges, and runs plans that decode chunk bodies on one worker; `no` reads at normal priority and lets those plans use the worker pool. The default was `yes` until phase 2. RocksDB only; the Rust engines have no limiter. |
| `nildb.ts-cache-mb` | `256` | yes | MiB for the entity cache and the unsealed tails, 1 to 1,048,576 |
| `nildb.ts-seal-interval` | `10` | yes | how often the sealer wakes |
| `nildb.ts-seal-grace` | `60` | yes | data time past a window's end before the window seals |
| `nildb.ts-seal-idle` | `30` | yes | wall time without writes after which a window seals |
| `nildb.ts-seal-mem-mb` | `512` | yes | MiB of encoded parts one seal pass may hold for a window, 1 to 1,048,576. When a window's head rows times the collection's sealed bytes per row exceed it, the sealer splits the window's entities into ranges and seals each range in its own pass over the head |
| `nildb.ts-agg-workers` | `4` | yes | slots of the one block-executor worker pool that every analytical command shares, 1 to 1,024 |
| `nildb.ts-mrange-max-concurrent` | `4` | yes | `TS.MRANGE` and `TS.MREVRANGE` slots, 1 to 1,024 |
| `nildb.ts-mrange-queue-wait` | `1` | yes | longest wait for a slot before a `TS.MRANGE` runs without one, up to 1 h |
| `nildb.ts-retention-interval` | `60` | yes | how often the collection TTL job drops expired partitions |
| `nildb.ts-sweep-interval` | `600` | yes | how often the sweeper runs a round |
| `nildb.ts-duplicate-policy` | `block` | yes | default `DUPLICATE_POLICY` of new keys: `block`, `first`, `last`, `min`, `max` or `sum` |
| `nildb.ts-retention-policy` | `0` | yes | default `RETENTION` of new keys in ms, 0 to keep samples forever |
| `nildb.ts-chunk-size-bytes` | `4096` | yes | default `CHUNK_SIZE` that `TS.INFO` reports, a multiple of 8 from 48 to 1,048,576 |
| `nildb.ts-encoding` | `compressed` | yes | default `ENCODING` that `TS.INFO` reports: `compressed` or `uncompressed` |
| `nildb.ts-ignore-max-time-diff` | `0` | yes | default `IGNORE` time difference of new keys in ms |
| `nildb.ts-ignore-max-val-diff` | `0` | yes | default `IGNORE` value difference of new keys, a finite number of at least 0 |
| `nildb.analytics-read-bps` | `268435456` | yes | an older knob: bytes per second one analytical scan may read; every `TS.MRANGE` shares one bucket at this rate |

The intervals take 1 ms to 24 h, and the seal grace and idle times 0 to 30 days. The options of the `ts` column family are fixed, not knobs: the main block cache, 64 KiB blocks, ZSTD on every level, a Ribbon whole-key filter, four 32 MiB memtables, no prefix extractor, no compaction filter and no periodic compaction. Two defaults changed in phase 2, on Arka's decisions of 2026-10-21: `nildb.rate-limiter-auto-tune` and `nildb.ts-scan-io-low` are `no`, and `--rate-limiter-auto-tune=yes --ts-scan-io-low=yes` restores the earlier profile. `nildb.rate-limiter-mode` and `nildb.manual-wal-flush` keep the behaviour from before they existed.

## 5. Time-series collections

### `DOC.CREATE`

```
DOC.CREATE ns [TIMESERIES TIMEFIELD <field> [METAFIELD <field>]
              [GRANULARITY seconds|minutes|hours | BUCKETSPAN <seconds>]
              [EXPIREAFTERSECONDS <seconds>]]
```

Keywords ignore ASCII case and may come in any order after `TIMESERIES`. A repeated or unknown keyword, a keyword without its value, or an option without `TIMESERIES` replies `ERR syntax error`.

| Option | Rule | Default |
| --- | --- | --- |
| `TIMEFIELD` | required; a top-level name with no `.`, no leading `$` and no NUL byte | |
| `METAFIELD` | optional; not `_id`, not the time field, same name rules | none |
| `GRANULARITY` | `seconds` gives 3,600 s windows, `minutes` 86,400 s, `hours` 2,592,000 s (MongoDB's `bucketMaxSpanSeconds`); any letter case, stored in lower case | `seconds` |
| `BUCKETSPAN` | 60 to 2,592,000 s, dividing 86,400 or a multiple of it; refused together with `GRANULARITY`, even when the two agree | |
| `EXPIREAFTERSECONDS` | a positive integer, at most 2,147,483,647 | none |

A window never crosses a partition, and a partition is the unit the TTL job drops. Without a TTL a partition is one day, or the window when the window is longer. With a TTL it is TTL/25 rounded down to a multiple of the window, between one window and 30 days: a 30-day TTL with 1-hour windows gives 28-hour partitions.

| Case | Text |
| --- | --- |
| no `TIMEFIELD` | `ERR TIMEFIELD is required for a time-series collection` |
| `METAFIELD _id` | `ERR METAFIELD cannot be _id` |
| the same field for both | `ERR METAFIELD cannot be the same as TIMEFIELD` |
| a dotted name or a leading `$` | `ERR time-series field names cannot contain '.' or start with '$'` |
| a NUL byte in a name | `ERR time-series field names cannot contain a NUL byte` |
| an unknown granularity | `ERR GRANULARITY must be seconds, minutes or hours` |
| both `GRANULARITY` and `BUCKETSPAN` | `ERR GRANULARITY and BUCKETSPAN cannot both be given` |
| a bad span | `ERR BUCKETSPAN must be 60 to 2592000 seconds and divide 86400 or be a multiple of it` |
| a TTL that is not a positive integer | `ERR EXPIREAFTERSECONDS must be a positive integer` |
| a TTL above 2^31 - 1 | `ERR EXPIREAFTERSECONDS must be at most 2147483647` |
| a namespace that exists | `ERR Collection already exists. NS: <ns>` |
| a namespace ending in `.__ts` | `ERR namespaces ending in .__ts are reserved for TS.* keys` |

### `DOC.INSERT`

Each document must carry the time field as a BSON Date between -2^62 and 2^62 ms, and the meta field, when the collection has one, may not be an array. Rows get no generated `_id`, because RESP clients do not generate one client-side as MongoDB drivers do; a client-supplied `_id` is stored as an ordinary measurement field, and the reply's `ids` holds each document's own `_id` or null. A document older than `EXPIREAFTERSECONDS` counts in `n` and writes nothing. Field names are checked at the top level only. Duplicate times are kept, as MongoDB keeps them. A failing document becomes a writeError; `ORDERED yes` stops there and `ORDERED no` goes on.

| Case | Code | Text |
| --- | --- | --- |
| the time field is missing, not a Date or out of range | 2 | `'<timeField>' must be present and contain a valid BSON UTC datetime value` |
| the meta field is an array | 2 | `'<metaField>' cannot be an array` |
| a document over 4,194,304 bytes, MongoDB's measurement limit | 2 | `measurement is <n> bytes, more than <max>` |
| a top-level name starting with `$` | 2 | `Document can't have $ prefixed field names: <name>` |
| a top-level name with a `.` | 57 | `The dotted field '<name>' in '<name>' is not valid for storage.` |
| a name given twice | 2 | `duplicate field name '<name>'` |

### Reads, deletes and drops

- A row reads as `{<timeField>: Date, <metaField>: <meta>, <field>: <value>, ...}`, fields in the order the collection first saw them, with the meta field left out when the document had none. The meta value comes back with object fields sorted at every level (provisional row P10). Rows come in partition, series, window and time order, and `DOC.FIND` without `SORT` returns that order.
- `DOC.FIND`, `DOC.FINDONE`, `DOC.COUNT`, `DOC.DISTINCT`, `DOC.AGGREGATE`, `NIL.AGGREGATE`, `NIL.COUNT`, `NIL.DISTINCT` and `NIL.EXPLAIN` all accept a time-series collection. `DOC.COUNT` and `DOC.STATS` add the row counts of chunk headers to the unsealed rows; no counter is kept.
- A leading `$match` is split three ways: Date predicates on the time field bound the partitions and windows read, predicates on the meta field pick series, and the rest filter rows. A `$group` keyed by null, constants, meta paths or `$dateTrunc` of the time field, with `$sum`, `$avg`, `$min`, `$max`, `$count`, `$first` or `$last` of a top-level field, runs on column blocks; with hour windows, UTC hour and day bins and New York hour bins are answered from chunk headers without decoding, while Asia/Kolkata hour bins decode. Anything else unpacks rows and runs as on an ordinary collection.
- `EXPLAIN` reports `plan: timeseries`, `executor` (`block`, `headers` or `rows`), `workers` (`4`, or `1` with the reason: `io-low`, `headers`, `oltp`, `rows` or `lastpoint`) and bounds lines `time: [...]`, `entities: k of n` and `partitions: p` or `all`.
- `DOC.STATS` keeps the ordinary fields (`ns`, `count`, `size`, `nindexes` 0, `indexSizes` {}, `created_ms`) and adds `timeseries: {timeField, metaField, granularity, bucketSpanSeconds, partitionSeconds, expireAfterSeconds, entities, parts, headRows, watermark}`. `metaField`, `granularity` and `expireAfterSeconds` are null when not set, and `watermark` is the newest time ingested, in ms, or 0. `DOC.INDEXES` replies an empty list.
- `DOC.DELETE ns filter MULTI` takes the collection's exclusive lock and replies the number of samples deleted. On the time field it accepts a Date (equality), `$eq`, `$gt`, `$gte`, `$lt`, `$lte` and `$in`; a comparison with a value that is not a Date matches nothing. On the meta field and its sub-paths it accepts any operator. `$and` is flattened, `$or` and `$nor` are accepted only when every branch names the meta field, and `$comment` is ignored.
- `DOC.DROP` removes the collection and every `ts` key it owns.

Refusals:

| Command | Text |
| --- | --- |
| `DOC.GET` | `ERR DOC.GET is not supported on time-series collection <ns>: measurements have no _id index` |
| `DOC.UPDATE` | `ERR DOC.UPDATE is not supported on time-series collection <ns>` |
| `DOC.REPLACE` | `ERR DOC.REPLACE is not supported on time-series collection <ns>` |
| `DOC.DELETE` without `MULTI`, or with another filter | `ERR DOC.DELETE on time-series collection <ns> needs MULTI and a filter on <metaField> and <timeField> only` |
| `DOC.DELETE` on a collection without a meta field | `ERR DOC.DELETE on time-series collection <ns> needs MULTI and a filter on <timeField> only` |
| `DOC.CREATEINDEX`, `DOC.DROPINDEX` | `ERR indexes are not supported on time-series collection <ns> in v1` |
| any `DOC.*` write to `<db>.__ts` | `ERR <ns> holds the TS.* keys of database <db>; use TS.* commands, DEL or FLUSHDB` |
| a leading `$geoNear` | `ERR $geoNear is not supported on time-series collection <ns>` |
| `$near` in a filter | `ERR $near is not supported on time-series collection <ns>` |
| any `HINT` | `ERR hint provided does not correspond to an existing index` |

### Consistency and the TTL

- Every `DOC.*` and `NIL.*` read runs on one snapshot and reads unsealed rows through it, so a sample acknowledged before the command is counted.
- A collection with `EXPIREAFTERSECONDS e` hides rows older than `asOf - e` before the TTL job deletes them, so a reply never depends on whether that job has run yet. For `DOC.*` reads `asOf` is the command time.
- `NIL.*` reads plan with the lease's creation time, for a lease they take themselves and for `AT <lease>`. The TTL bound, which `TS.*` keys count as live, and `$$NOW` are all read as of that time, so two reads on one lease return the same rows while ingest goes on. A read `AT` an older lease also gets that lease's `$$NOW`.
- Inside `EXEC`, `DOC.FIND`, `DOC.COUNT`, `DOC.AGGREGATE`, `DOC.DISTINCT`, `DOC.DELETE` and `DOC.STATS` see the series that earlier commands of the same `EXEC` created: new collection series and new `TS.*` keys, read through `<db>.__ts`.
- `TS.GET`, `TS.MGET`, `TS.RANGE`, `TS.REVRANGE`, `TS.INFO`, `TS.QUERYINDEX` and `TS.QUERYLABELS` take no semaphore and no lease. `DOC.*` reads keep their 32 MiB `MAXMEM` default and run on one worker. `NIL.*` reads keep the analytics semaphore, a counted lease, the 50,000,000-row cap and the 100 MiB `MAXMEM` default. A decoded block charges all its rows to the cap at once, and a chunk answered from its header counts as one row.
- A held lease keeps the bytes that retention and the sweeper delete until it ends, about 7 bytes per sample written meanwhile; `ts_bytes_since_created` shows the amount.

## 6. Provisional rows and the baseline diff list

| # | Behaviour | What NilDB does | Status |
| --- | --- | --- | --- |
| P1 | `$dateTrunc` sub-day bins in a zone | counts fixed milliseconds from 2000-01-01T00:00 local time, so New York 2-hour bins sit on even EST hours all year | provisional; tests pin NilDB's rule, not a MongoDB claim |
| P2 | RESP2 value text | the shortest digits that parse back to the value: integers below 10^17 without a decimal point, fixed notation when the value has an integer part and at most 16 fractional digits, otherwise `E` notation with no `+` | provisional; tests compare the parsed double, not the bytes |
| P3 | the `ERR TSDB: ` prefix | every `TS.*` error carries it | likely; the 2022 TSBS fork expects `ERR TSDB: key already exists` |
| P4 | a `TS.*` command on a key of another type | replies `ERR TSDB: the key is not a TSDB key` | provisional; tests check for an `ERR TSDB: ` error and no write |
| P5 | `TS.MADD` naming a missing key | the whole command fails and nothing is written, as the `TS.MADD` page describes; RedisTimeSeries' source writes the error into that slot | NilDB follows the page |
| P6 | `TS.DECRBY k 5` on an empty series | stores -5 (0 minus the subtrahend); the `TS.DECRBY` page says the value "is set to subtrahend" | provisional; tests leave the sign open |
| P7 | `FILTER_BY_TS` limit | honours every listed timestamp; RedisTimeSeries' source honours the first 128 | provisional; tests check 200 timestamps |
| P8 | `SELECTED_LABELS` name match | byte-exact; RedisTimeSeries' source ignores ASCII case | provisional |
| P9 | the `TS.*` read clamp | `max(from, last - RETENTION)`, as the `TS.CREATE` page states | documented |
| P10 | meta value of a collection row | object fields sorted at every level | provisional; tests pin NilDB's rule |

The approved baseline run, against Redis 8.10.2 and `mongo:9.0.4`, settles these rows. It also diffs every text marked (N) above, and these NilDB choices:

- `sum` of a bucket that holds only NaNs (NaN), `std.s` and `var.s` of one sample (NaN), and the `EMPTY` fill of `countnan`, `countall`, `var.p` and `var.s` (NaN);
- the RESP3 spelling `countnan` and `countall` in reply metadata;
- `TS.INFO` field names as bulk strings in RESP2, and `chunkCount` 0 for a series with no sample.

## 7. Read-only servers

`--readonly` serves a `ROCKS.CHECKPOINT` directory without writing to it, also one taken before the first time-series collection, which has no `ts` family. Every read answers; `NIL.TSADMIN SEAL`, `RETAIN` and `SWEEP` reply the read-only error of section 3. A read-only server keeps no tails, so each `TS.*` series read opens its own iterator over the unsealed rows. On the LSM engine that is slow. On a checkpoint taken after a TSBS-shaped load (40 hosts, 6 hours, sealed every 2 s), a `TS.MRANGE` over 400 series took 29.1 s, against 0.4 to 0.8 s on the read-write LSM server and 0.4 to 0.6 s on read-only RocksDB, B+ tree and pgheap. The likely cause is the range tombstones the seal passes left, which every iterator open on the LSM pays for. `NIL.AGGREGATE`, `DOC.AGGREGATE` and SQL over the same data took under 1 s. The cost is recorded, not fixed.
