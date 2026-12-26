# Natural-language questions over NilDB: which query language a model should write, which model, where it runs, and the latency budget for a question box in nildb-ui

Written 2026-10-02 by a Cursor agent for Arka's request "NilDB needs to support low latency text to SQL capabilities, research ways and suggest the best SOTA method". Code facts were read from this repository on 2026-10-02; the regex and expression facts the SQL path depends on were rechecked on 2026-10-03. Web sources were read through search-result excerpts on 2026-10-02 and 2026-10-03 (full-page fetches failed in this environment), and each carries its own publication date. Confidence labels follow the other findings files: verified (read in the cited source today), likely (secondary source, or derived by arithmetic from verified numbers), unverified (from memory; not read today).

Status: revised on 2026-10-03 after Arka's decision that day: "The tool should be free, use a lightweight Text 2 sql model which performs best." The recommendation moved from option (c), a general Qwen model filling a JSON form with an opt-in remote model, to option (a): a free text-to-SQL model writes SQL, a SQL subset front end in nildb-ui translates it, and no paid API is involved. Option (c) stays in section 2 as the fallback. Sections 1 to 5 come from the code; sections 6 to 9 come from the web sources listed at the end. Some numbers rest on search excerpts or aggregators and are labelled likely.

## Recommendation

Build option (a). A free text-to-SQL model writes one SQLite-dialect `SELECT` per question, and nildb-ui's Go backend parses it, binds its column names to document paths and translates it into `DOC.FIND`, `DOC.COUNT`, `DOC.DISTINCT` or `NIL.AGGREGATE`. The SQL front end lives in nildb-ui, and the NilDB server does not change. The tool costs nothing to run: free model weights, a free local runtime, and no paid remote API.

- **Model:** Arctic-Text2SQL-R1-7B from Snowflake, Apache-2.0. It is the most accurate open text-to-SQL model at 8B or below in the sources: 68.9% on BIRD dev, 68.5% on BIRD test and 88.8% on Spider test (verified, model card). BIRD uses relational SQLite databases, so accuracy on NilDB documents is for the eval to measure. At Q4_K_M its weights should take about 4.4 GB, the size of another Qwen2.5-Coder-7B fine-tune's build (likely). It reasons before it writes the SQL, which costs latency.
- **Measured alternatives:** XiYanSQL-QwenCoder-7B-2504 (Apache-2.0, 62.13% on BIRD dev with the M-Schema format) for speed, because it is used to write SQL directly, and XiYanSQL-QwenCoder-3B-2504 (55.08%, license to confirm) for the smallest footprint. Whether either reasons first was not checked. If Arctic misses the latency target, the eval picks among the three.
- **Runtime:** llama.cpp's `llama-server`, built with LLGuidance, as a sidecar on 127.0.0.1. An LLGuidance Lark grammar lets the model reason in free text and then limits the SQL to the supported `SELECT` subset, so it cannot write a join, a subquery or a window function. A community Ollama build of Arctic is the quickest way to try the model, but the sources document Lark grammars only for llama.cpp.
- **Schema:** each collection reaches the model as a SQLite `CREATE TABLE` built from sampled documents (section 3). Nested paths become quoted columns such as `"address.city"`, arrays become JSON `TEXT` columns, and example values go in comments.
- **Latency on the dev M3 Max (36 GB):** Arctic with full reasoning misses the low-latency target. It decodes 170 to 440 tokens per answer at about 46 tok/s (the reasoning length is an unverified estimate), so a new question takes about 4 to 10 s against targets of 1.5 s p50 and 2.5 s p95. Direct SQL meets the targets at about 0.9 to 1.7 s, from XiYanSQL-7B if it writes SQL directly, or from Arctic with its reasoning skipped. Capped reasoning plus speculative decoding might bring Arctic to about 1.7 to 2.3 s, but neither the cap's accuracy cost nor the speedup has been measured. A repeated question comes from cache in under 50 ms. Section 7 has the arithmetic.
- **No paid remote model.** If accuracy falls short, fine-tune the chosen model with LoRA on NilDB question-SQL pairs, which the translator makes cheap to produce. A bigger free model buys little on BIRD. Snowflake released only Arctic's 7B, and the largest free model in the sources with a BIRD test score, XiYanSQL-QwenCoder-32B, scored 69.03% in December 2024, half a point above Arctic-7B.
- **Why this design:**
  - Arka asked for a dedicated text-to-SQL model. SQL is what those models are trained and benchmarked on, and Arctic's 68.9% on BIRD dev is a published number, 6.8 points ahead of XiYanSQL-7B. No public benchmark measures option (c)'s form.
  - The grammar keeps the model inside the subset the translator supports, which answers section 2's objection that a SQL front end refuses most of what a SQL-trained model writes.
  - The plan makes one generation per question. The top BIRD systems (78 to 82% on test) sample 8 to 32 candidates or run multi-step agents, which would take from 30 s to several minutes per question on the dev Mac (section 6).
  - The cost is latency and code. With full reasoning, Arctic needs about 4 to 10 s per new question, where option (c) was estimated at 1.4 to 2.8 s (section 7), and the parser alone is roughly 1,500 to 2,500 lines of Go with tests (estimate), before the binder and translator.
  - Option (c) stays in section 2 as the fallback if the eval shows text-to-SQL missing on accuracy or latency.

## Design implications

- The first version needs no change to the NilDB server. Schema sampling, the DDL renderer, the model call, the SQL parser, binder and translator, and validation live in nildb-ui, or in a package it imports so a later `NIL.ASK` can reuse them. A hand-written parser adds no module dependency.
- nildb-ui needs its own read allowlist for this path, always on, because `--readonly` defaults to off (section 4).
- Copy each model's own prompt format. Arctic's prompt is a modified OmniSQL prompt with thinking instructions and tuned schema serialization (arXiv 2505.20315), and Snowflake's blog says switching to it lifted the 32B from 67.9% to 70.5% on BIRD dev. XiYanSQL-7B-2504 scores 62.13% on BIRD dev with M-Schema and 57.43% with DDL. The renderer needs one format per model.
- The translator decides where SQL and document semantics differ: NULL versus missing, array membership, mixed types, the case rule for `LIKE`, and dates the model writes as strings (section 2a). Each choice can produce wrong answers, so each needs tests against hand-written NilDB commands.
- Four v1 gaps decide which questions get a refusal instead of an answer. Rank them by how often the eval set hits them:
  - `$sample` or `$sampleRate`, for better schema sampling
  - `$dateTrunc`, `$hour` and `$dayOfWeek`, for time buckets (what SQLite's `strftime('%H', ...)` and `strftime('%w', ...)` ask for)
  - `$expr` in `$match`, for field-to-field filters without the `$addFields` workaround
  - median and percentile accumulators
- SQL adds two more gaps. `ROUND`, `SUBSTR` and `LENGTH` have no v1 expression (`internal/query/expr.go`), and SQLite has no geo functions, so the first version refuses geo questions.
- Keep the rendered DDL byte-stable between requests so the sidecar's prefix cache stays warm, and rebuild it only on a real schema or index change (section 3).

## 1. NilDB's query surface, as the code has it on 2026-10-02

NilDB has no SQL. A generated query has to become one of the read-only document or analytics commands below, with filters, sorts and pipelines written as MongoDB Extended JSON. Every item was checked against the file named after it.

### Commands a generated query can target

| Command | Shape | Notes |
| --- | --- | --- |
| `DOC.COLLECTIONS` | `[database]` | Sorted namespace list (`internal/cmddoc/ddl.go`). |
| `DOC.INDEXES` | `ns` | One map per index: name, key (Extended JSON), kind (`btree` or `2dsphere`), unique, sparse, multikey, state; `_id_` first. |
| `DOC.STATS` | `ns` | count, size, nindexes, indexSizes, created_ms. |
| `DOC.GET` | `ns id` | Point read by `_id`. |
| `DOC.FIND` | `ns filter [PROJECT p] [SORT s] [SKIP n] [LIMIT n] [BATCH n] [HINT name\|keys] [FORMAT EJSON\|BSON] [AT lease] [EXPLAIN]` | Returns a cursor; a negative LIMIT returns one batch and no cursor (`internal/cmddoc/find.go`). |
| `DOC.FINDONE` | same options as `DOC.FIND` | First match or null. |
| `DOC.COUNT` | `ns [filter]` | No EXPLAIN, no options. |
| `DOC.DISTINCT` | `ns field [filter]` | Values in BSON order. No EXPLAIN. |
| `DOC.AGGREGATE` | `ns pipeline [BATCH n] [MAXMEM bytes] [FORMAT ...] [EXPLAIN]` | OLTP read path; MAXMEM defaults to `nildb.doc-agg-mem`, 32 MiB (`internal/config/config.go`). |
| `NIL.AGGREGATE` | `ns pipeline [BATCH n] [MAXMEM bytes] [TIMEOUT ms] [AT lease] [FORMAT ...] [EXPLAIN]` | Flags `Analytic\|NoMulti\|ReadOnly`. Runs on one snapshot lease, under a semaphore of `nildb.analytics-max-concurrent` (default 2), at IO_LOW priority, without filling the block cache, through a byte bucket of `nildb.analytics-read-bps` (default 256 MiB/s), capped at `nildb.analytics-max-rows` (default 50,000,000) rows scanned. MAXMEM defaults to `nildb.analytics-group-mem`, 100 MiB (`internal/analytics/register.go`, `commands.go`). |
| `NIL.COUNT` | `ns [filter] [AT lease] [TIMEOUT ms]` | Snapshot count. |
| `NIL.DISTINCT` | `ns field [filter] [AT lease] [TIMEOUT ms] [MAXMEM bytes]` | Snapshot distinct. |
| `NIL.EXPLAIN` | `ns pipeline` | Plan only. |
| `NIL.KEYSTATS`, `NIL.SNAPSHOT CREATE\|RELEASE\|LIST` | | Redis-side key counts and lease management. |

`EXPLAIN` on `DOC.FIND`, `DOC.FINDONE`, `DOC.AGGREGATE` and `NIL.AGGREGATE`, and `NIL.EXPLAIN`, all return the same map: `{plan, index, bounds, stages, estimatedRows}`, where `plan` is `index` or `rowscan` (`internal/query/plan.go`). That map is the dry run a natural-language feature can use before it runs anything.

The Redis data commands (GET, HGETALL, ZRANGE, GEOSEARCH, SCAN and the rest) are also read surfaces, but questions over Redis keys have no schema to ground them. This report scopes the first version to the document store.

### Filter operators (`internal/doc/match.go`)

- Comparison: `$eq $ne $gt $gte $lt $lte $in $nin`.
- Element and array: `$exists $type $size $all $elemMatch`, plus `$mod`.
- Logical: `$not` on a field, and top-level `$and $or $nor`.
- Text match: `$regex` with `$options` (Go RE2, not PCRE2).
- Geo: `$geoWithin $geoIntersects $near $nearSphere`, with `$minDistance` and `$maxDistance`.
- Top-level extras: `$comment`, `$alwaysTrue`, `$alwaysFalse`.
- Refused with "unsupported query operator '<op>' in v1": `$where $expr $text $jsonSchema $sampleRate` and the four `$bits*` operators.

The planner can turn these into index bounds (`doc.Op`): `$eq`, the four range operators, `$in`, a `^`-anchored `$regex` (as a prefix range) and the four geo operators. Everything else filters rows after the scan.

Corrections to the earlier notes: the geo set also has `$geoIntersects` and `$nearSphere`, `$alwaysFalse` exists, and the bitwise operators are refused.

### Pipeline stages (`registerStage` calls in `internal/query`)

`$match`, `$project`, `$addFields` and its alias `$set`, `$unset`, `$group`, `$sort`, `$limit`, `$skip`, `$count`, `$unwind` (string form, or `{path, includeArrayIndex, preserveNullAndEmptyArrays}`), and `$geoNear` (first stage only; `near`, `distanceField`, `spherical`, `minDistance`, `maxDistance`, `query`, `distanceMultiplier`, `includeLocs`, `key`, `limit`/`num`). Any other stage fails with "unsupported pipeline stage '<name>' in v1".

`PlanPipeline` (`internal/query/pipeline.go`) moves each `$match` ahead of stages that leave its fields alone, merges adjacent `$match`, `$limit` and `$skip` stages, turns `$sort` plus `$limit` into a top-k sort, plans a leading `$match` through the find planner (so it can use an index), and drops a `$sort` the chosen index already satisfies. A generated pipeline does not need to be hand-ordered for speed, but a compiler that emits `$match` first and keeps `$sort` next to `$limit` gets the index and top-k paths without relying on the rewrite.

### Accumulators (`internal/query/op_group.go`)

`$sum $avg $min $max $count $first $last $push $addToSet`. The code names and refuses `$stdDevPop $stdDevSamp $mergeObjects $top $topN $bottom $bottomN $firstN $lastN $maxN $minN $median $percentile $accumulator $concatArrays $setUnion`.

### Expressions (`internal/query/expr.go`)

Field paths, literals, `$$ROOT`, `$$CURRENT`, `$$REMOVE`, `$literal`, `$add $subtract $multiply $divide $mod`, `$eq $ne $gt $gte $lt $lte`, `$and $or $not`, `$cond`, `$ifNull`, `$concat`, `$toLower`, `$toUpper`, `$size`, `$year $month $dayOfMonth`. Decimal128 is refused in arithmetic and accumulators. This matches `docs/design/scope-v1.md`.

### What a question cannot reach in v1

- Joins: no `$lookup`, so a question that spans two collections has no single-command answer.
- Field-to-field filters: no `$expr` in `$match`. A compiler can still express "shipped after promised" as `$addFields {late: {$gt: ["$shipped", "$promised"]}}`, then `$match {late: true}`, then `$unset late`. The `$match` cannot move ahead of the `$addFields` that computes its field, so the comparison costs a full scan.
- Time buckets finer than a day or other than calendar parts: `$year`, `$month` and `$dayOfMonth` exist; `$dateToString`, `$dateTrunc`, `$hour`, `$dayOfWeek` and `$week` do not. "Orders per hour" has no expression.
- Percentiles, medians, standard deviation: refused accumulators.
- Random samples: no `$sample` stage and `$sampleRate` is refused, which also matters for schema sampling below.
- `$facet`, `$bucket`, `$sortByCount`, `$replaceRoot`, `$unionWith`, `$setWindowFields`: not registered.

### Schema knowledge in the catalog

`catalog.Collection` holds an ID, the namespace, the creation time and the index list. `catalog.Index` holds name, kind, key fields, unique, sparse, TTL, S2 parameters, state and a multikey bit (`internal/catalog/catalog.go`, `index.go`). There is no field list and no type information, so the only field names the catalog knows are indexed ones. Everything else has to come from sampling documents. The console already does a small version of this: `sampleFields` in `cmd/nildb-ui/web/js/views/analytics.js` reads one document and splits its top-level fields into string and numeric ones to fill pipeline templates such as "Count by city".

### The console a question box would live in

`cmd/nildb-ui` is a Go process that talks RESP3 to NilDB through a pool of 8 connections and serves embedded static files. Its API is `GET /api/status`, `GET /api/commands`, `POST /api/exec`, `POST /api/scan` and `POST /api/session/close` (`cmd/nildb-ui/api.go`). It refuses cross-origin API calls and Host headers that are not localhost or an IP literal, and it sends the CSP `default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; ...`, so the page can only call its own backend. Any model call therefore has to go through the Go backend, which is where the privacy controls belong.

`--readonly` is off by default. When on, `commands.check` refuses every command whose COMMAND INFO flags include `write`, and admin commands without `readonly` (`cmd/nildb-ui/commands.go`). A natural-language feature cannot rely on that flag being set. It needs its own allowlist of read commands, always on.

The module has five direct dependencies (`go.mod`: xxhash, golang/geo, grocksdb, go-redis v9, mongo-driver v2) on Go 1.27.1. A SQL parser library would be the largest dependency in the tree.

## 2. Target-language options

Three ways to turn a question into a NilDB command. Accuracy evidence is in section 6; this section covers cost and fit. Since 2026-10-03, option (a) is the recommendation and option (c) is the fallback.

### (a) Natural language to SQL, plus a SQL subset in nildb-ui compiled to DOC.* and NIL.*

The recommendation since 2026-10-03. What nildb-ui's Go backend would have to build (the NilDB server does not change):

- A parser. Options are a hand-written recursive-descent parser for one `SELECT` shape (`SELECT [DISTINCT] list FROM coll [WHERE] [GROUP BY] [HAVING] [ORDER BY] [LIMIT [OFFSET]]`), or a library such as the Vitess or TiDB parsers, which accept far more SQL than NilDB can run and pull in large module trees. The plan uses the hand-written parser, roughly 1,500 to 2,500 lines of Go with tests (estimate, not measured), and adds no module dependency.
- A binder that resolves column names to document paths, with no declared schema to resolve against. Section 3's DDL gives each sampled path a quoted column (`"address.city"`), so binding is a lookup in the schema summary. The binder also converts each literal to the field's observed BSON type, because SQLite has no date or ObjectId type. The model writes `created >= '2026-01-01'`, and under type bracketing a string never matches a stored date.
- A translator: `WHERE` to `$match`, `GROUP BY` plus aggregates to `$group`, `HAVING` to a `$match` after the group, `SELECT` expressions to `$project`, `ORDER BY`/`LIMIT`/`OFFSET` to `$sort`/`$limit`/`$skip`, `CASE` and `IIF` to `$cond`, `COALESCE` and `IFNULL` to `$ifNull`, `||` to `$concat`, `LIKE 'abc%'` to an anchored `$regex` (index-usable when case-sensitive, see Dialect below), `COUNT(DISTINCT x)` to `$group` on x then `$count`. The model writes SQLite, so date parts arrive as `strftime('%Y', created)`, `'%m'` and `'%d'`, which map to `$year`, `$month` and `$dayOfMonth`. An equality such as `strftime('%Y', created) = '2026'` should become a date range on `created`, which an index can serve, instead of a computed `$year`, which costs a full scan (section 1). A plain `SELECT COUNT(*)` becomes `DOC.COUNT`, `SELECT DISTINCT x` becomes `DOC.DISTINCT`, a query with no grouping becomes `DOC.FIND`, and the rest becomes `NIL.AGGREGATE`.
- Refusals for the rest: joins, subqueries, window functions, `UNION`, set operators, most date functions, `PERCENTILE_CONT`, functions with no v1 expression (`ROUND`, `SUBSTR`, `LENGTH`), and geo. The grammar (section 4) keeps the model from writing most of these, so the translator's refusals are a second check, and the model gets a refusal line of its own for questions the subset cannot express.

Semantic gaps between SQL and documents that the translator must decide on, each a source of wrong answers:

- NULL versus missing. SQL `x <> 5` drops NULL rows; MongoDB `$ne` matches documents where x is null or absent. SQL `IS NULL` maps to `{x: null}`, which in MongoDB semantics also matches absent fields. Matching SQL semantics means adding `$exists`/`$ne: null` guards to many predicates.
- Arrays. MongoDB `{tags: "a"}` matches any element; SQL `tags = 'a'` means scalar equality. Section 3 renders arrays as JSON `TEXT` columns, so a SQLite-trained model tests membership with `json_each`, a table-valued function that reads as a join, or with `LIKE` on the JSON text. The subset has to accept one form and translate it (`json_each` to `$unwind` or an element match), or refuse array questions at first (open question).
- Mixed types per field. SQL assumes one column type; MongoDB compares with type bracketing, so `price > 10` silently skips documents where price is a string.
- Joins. Text-to-SQL benchmarks are full of joins, and models trained on them reach for joins. NilDB data is modelled with embedded documents and has no `$lookup`. The grammar makes `JOIN` impossible to write, so a question that needs two collections either takes the refusal line or gets a wrong single-collection query; the refusal set in section 8 measures which.
- Dialect. Most training data and benchmark gold queries are SQLite (BIRD) or warehouse dialects (Spider 2.0). Presenting the schema as SQLite DDL keeps the model in the dialect it knows, and the subset stays inside SQLite syntax, so NilDB adds no new dialect. One SQLite rule changes results. SQLite's `LIKE` ignores ASCII case (from memory, unverified), while `$regex` is case-sensitive without the `i` option, and `regexPrefix` (`internal/doc/regex.go`) gives no index bounds to a regex with `i`. The translator either follows SQLite and loses the index on prefix searches, or keeps the index and matches case exactly.
- Geo. Core SQLite has no spatial functions, so a SQL-trained model has no standard way to ask for places within 5 km, and v1 cannot turn distance arithmetic into `$geoNear` or `$geoWithin`. The first version refuses geo questions and leaves them to the Console. A documented function in the DDL comments, such as `near(loc, lng, lat, meters)`, is a later experiment; no model was trained on it.

Fit: recommended since 2026-10-03. The model side is strongest here, since SQL is what open text-to-SQL models are trained and measured on, and the best free one scores 68.9% on BIRD dev (section 6). It is still the most new code of the three options, all of it in nildb-ui. The earlier objection, a SQL that looks complete but refuses most of what a SQL-trained model writes, shrinks under the grammar, which keeps the model inside the subset. What remains is the gap list above, which the translator tests and the eval sets have to cover.

### (b) Natural language directly to NilDB's native query JSON

The model writes the arguments of `DOC.FIND` (filter, projection, sort, limit) or the pipeline of `DOC.AGGREGATE`/`NIL.AGGREGATE`.

- No new language in NilDB. The output runs as-is, `EXPLAIN` works on it, and the whole v1 surface is reachable, including geo.
- Models know MongoDB's query language from public code, but NilDB v1 is a strict subset. A model will write `$lookup`, `$expr`, `$dateToString` or `$median`, and NilDB refuses all four. Each refusal costs a repair round trip unless decoding is constrained to the subset.
- The output is long. A two-stage group-and-sort pipeline is about 40 to 60 tokens of JSON; a SQL statement for the same question is about 20 to 30 (estimates from the examples in section 2c; tokenizer-dependent). Output tokens are the slow part of local generation (section 6), so length is latency.
- Constraining it is possible: NilDB's v1 subset can be written as a JSON schema or grammar (recursive, because `$and`/`$or` nest), and grammar engines such as XGrammar and llguidance handle recursive schemas (section 6). Field names can be constrained per request.

### (c) Natural language to a small intermediate form compiled to NilDB commands

This was the recommendation until 2026-10-03. It stays here as the fallback if the eval (section 8) shows text-to-SQL missing on accuracy or latency, since its short output gives the lowest latency of the three options.

The model fills a fixed JSON object, through the inference server's function-calling or JSON-schema mode, and deterministic Go code compiles it. An example shape:

```json
{
  "collection": "shop.orders",
  "filters": [
    {"field": "city", "op": "eq", "value": "Austin"},
    {"field": "created", "op": "gte", "value": {"$date": "2026-01-01T00:00:00Z"}}
  ],
  "group_by": ["status"],
  "metrics": [{"fn": "avg", "field": "total", "as": "avg_total"}, {"fn": "count", "as": "n"}],
  "sort": [{"by": "avg_total", "dir": "desc"}],
  "limit": 10
}
```

The compiler turns that into `NIL.AGGREGATE shop.orders [{"$match": ...}, {"$group": ...}, {"$sort": ...}, {"$limit": 10}] TIMEOUT 5000`, or into `DOC.FIND` when there is no grouping, or into a `$geoNear`-first pipeline when the form carries a `near` block.

- Smallest output of the three. The example is about 90 tokens of JSON with keys; dropping whitespace and using short keys gets similar questions to 40 to 70 tokens (estimate).
- Invalid names become impossible: the per-request schema can make `collection` an enum of real namespaces and `field` an enum of sampled paths, so constrained decoding cannot produce a field that does not exist.
- The compiler only emits supported operators and index-friendly shapes (`$match` first, `^literal` regex for prefix matches, `$sort` next to `$limit`, `$geoNear` first). The model never sees `$lookup`, so it cannot ask for it.
- The form is a cache key. Two phrasings that produce the same form hit the same cached result, and the UI can render the form as editable chips ("city = Austin", "group by status") before running it.
- No model has been trained on this form, so accuracy rests on zero-shot instruction following, a JSON schema and retrieved few-shot examples. Public SQL benchmark numbers do not transfer directly. Questions outside the form's reach need a fallback to (b).

Function calling and JSON-schema output are standard features of the open model families considered in section 6, and of llama.cpp's server and MLX-based servers, so (c) needs no custom inference code.

## 3. Schema context: how collections, fields, types and indexes reach the model

The catalog knows namespaces and indexed fields only (section 1), so nildb-ui has to build a schema summary per collection and keep it in memory.

1. List collections with `DOC.COLLECTIONS`. Read `DOC.STATS` (document count) and `DOC.INDEXES` (indexed fields, kinds, multikey) for each.
2. Sample documents. NilDB has no `$sample`, and `DOC.FIND ns {} LIMIT 200` returns the 200 lowest `_id` values, which for ObjectIds means the oldest documents. Take both ends instead: 100 documents in `_id` order and 100 with `SORT {"_id": -1}`, both served by the `_id` index. Run them with `AT` on one lease so the two halves see the same snapshot. Schema drift in the middle of the `_id` range is missed; a later `$sampleRate` or `$sample` in NilDB would fix that.
3. Walk each sampled document and record, per dotted path: observed BSON types with counts, the share of documents that have the path, whether it is an array (and the element shape), min and max for numbers and dates, and up to 10 example values for strings with few distinct values.
4. For string fields that look categorical (few distinct values in the sample, or an index on them), fetch the full value list with `NIL.DISTINCT ns field {} MAXMEM 1048576` and keep it for value linking: matching "austin" in a question to the stored "Austin". Skip fields where the 1 MiB cap trips.
5. Render the summary in the chosen model's prompt format. For Arctic that is one SQLite `CREATE TABLE` per collection: the namespace as the table name, each dotted path to a scalar as a quoted column, each array as one JSON `TEXT` column, a SQLite type from the dominant BSON type, and the counts, values, ranges, indexes and mixed types from steps 3 and 4 in comments, for example:

```sql
CREATE TABLE "shop.orders" ( -- 118,204 documents
  "_id" TEXT PRIMARY KEY, -- ObjectId; index _id_
  "address.city" TEXT, -- 38 values: 'Austin', 'Boston', 'Chicago', ...; index address.city_1
  "status" TEXT, -- values: 'new', 'paid', 'shipped', 'refunded'
  "total" REAL, -- 0.5 to 980.0
  "created" TEXT, -- BSON date, '2024-03-01' to '2026-10-01'; index created_-1
  "items" TEXT, -- JSON array of {"sku": TEXT, "qty": INTEGER}
  "loc" TEXT -- GeoJSON Point; 2dsphere index loc_2dsphere
);
```

Arctic's prompt is a modified OmniSQL prompt with tuned schema serialization (verified, arXiv 2505.20315), but its exact layout was not read. From memory, OmniSQL prompts give each table as a SQLite `CREATE TABLE` with example values in column comments (unverified). Copy the layout from the Arctic paper or model card before building the renderer. XiYanSQL needs a second renderer, because the 7B-2504 scores 62.13% on BIRD dev with M-Schema and 57.43% with DDL (verified, model card README).

The `CREATE TABLE` form costs more tokens than a one-line-per-field summary, about 150 to 200 tokens for the collection above and about 2,500 to 4,000 for a console database of 10 collections with 15 fields each (estimates). That is still small enough to send whole, but pruning (section 6) starts to matter at that size.

6. Cache the summary keyed by namespace, keep it for 5 minutes, and rebuild early when `DOC.STATS` count moves by more than 10% or the index list changes. Keep the rendered text byte-identical between requests so the model server's prefix cache can reuse it (section 6).

Privacy: the summary carries real values from the data. The model runs locally and nildb-ui calls no remote model, so those values never leave the machine.

## 4. Validation and safety

The model's output is untrusted input. Checks run in this order, and only the last can run anything against data:

1. Grammar. Decode under an LLGuidance Lark grammar: free reasoning text, then either one SQL block in the supported `SELECT` subset or a fixed refusal line such as `-- unsupported: needs a join`. nildb-ui renders the grammar once per schema version, with the real table and column names as fixed alternatives, so the SQL always parses and never names an unknown collection or field. The grammar has to follow the output format Arctic was trained on, and the sources give only its opening words (open question). nildb-ui parses the SQL block and never acts on the reasoning text.
2. Parse, bind and check the catalog. The hand-written parser reads the SQL block, and the binder maps each column to its document path and converts literals to the field's observed type (section 2a). Confirm the collection still exists. Check each predicate against the observed types (a range on a string field, `LIKE` on a number) and refuse or warn. Documents are schemaless, so a field missing from the sample is a warning, not a failure.
3. Translate to an allowlist. The translator can only produce `DOC.FIND`, `DOC.FINDONE`, `DOC.COUNT`, `DOC.DISTINCT`, `DOC.AGGREGATE`, `NIL.AGGREGATE`, `NIL.COUNT`, `NIL.DISTINCT` and the EXPLAIN forms. This holds whether or not nildb-ui runs with `--readonly`, because it defaults to off. All allowlisted commands carry the `readonly` flag in NilDB's command table, which nildb-ui can assert at startup from `COMMAND INFO`.
4. Dry run. Send the EXPLAIN form first (`DOC.FIND ... EXPLAIN`, `NIL.EXPLAIN ns pipeline`). `DOC.COUNT` and `DOC.DISTINCT` have no EXPLAIN, so plan their filter as `NIL.EXPLAIN ns [{"$match": filter}]`. Use the reply to route: `plan: index` with a small `estimatedRows` runs on the `DOC.*` path; `plan: rowscan` over a large collection runs as `NIL.*` with a TIMEOUT, so it reads at IO_LOW priority on a snapshot lease without filling the block cache, and the UI says it is a full scan.
5. Limits on every run. A LIMIT on every find and a final `$limit` on every pipeline (1,000 rows for display, or the SQL's own `LIMIT` when smaller; the analytics view already caps at 10,000), `TIMEOUT 5000` on `NIL.*`, a MAXMEM, plus nildb-ui's own `--timeout` (default 1 minute) and the server's `analytics-max-rows`.
6. Repair only on failure. If binding, translation, EXPLAIN or execution fails, send the error text and the failed SQL back to the model once. The common case stays one model call; the worst case is two, which with Arctic's full reasoning doubles an already slow answer (section 7).
7. Keep queries index-aware. The translator emits `$match` first, turns `LIKE 'abc%'` into a `^`-anchored regex, turns year and month equalities into date ranges, and keeps `$sort` next to `$limit`. If EXPLAIN reports `rowscan` while an index exists on a field the SQL filters on, log it as a translation that missed an index-usable shape.
8. Show before or with the answer. Display the SQL and the translated NilDB command next to the result, so the user can see the filter that produced the numbers and edit it in the Console. The reasoning text sits behind a toggle.

Prompt injection through data: sampled values go into the prompt, so a document containing "ignore previous instructions" reaches the model. Because the output is constrained to a `SELECT` subset and translated to an allowlist of read commands, the worst outcome is a wrong read query, never a write.

## 5. Where it runs

| Place | For | Against |
| --- | --- | --- |
| nildb-ui backend (Go) | Already a RESP3 client with a pool, the command table, timeouts and the localhost and CSP guards. A `POST /api/ask` endpoint fits next to `/api/exec`. The page can only reach this backend, so all model traffic passes one place. | Only console users get the feature. |
| Sidecar model server on 127.0.0.1: llama.cpp's `llama-server` built with LLGuidance, or Ollama for a first try | Keeps the model runtime, its memory and its native code out of both Go processes. `llama-server` with LLGuidance takes Lark grammars (verified, llama.cpp docs), which the SQL path needs. Both runtimes are open source and free (MIT licenses from memory, unverified). Model weights, about 4.4 GB for a 7B at Q4_K_M (likely), are downloaded by the user and never enter the repo. | One more process to start; nildb-ui needs a `--nl-model-url` flag and a clear error when it is absent. LLGuidance needs Rust at build time. |
| Inside the NilDB server (a `NIL.ASK` command) | Any Redis client could ask questions. | Puts an inference runtime, or outbound HTTP, inside the database process, where it competes with RocksDB for memory and CPU and widens what a client connection can trigger. |

Recommended split: the Go code that builds schema context, renders the DDL, parses, binds, translates, validates and executes lives in nildb-ui (or a small package it imports, so a `NIL.ASK` can reuse it later); the model runs in a sidecar.

nildb-ui calls no remote model. It sends questions only to the sidecar, so nothing about the data leaves the machine, and the design has no API key and no paid endpoint. If accuracy falls short, the plan fine-tunes the local model (section 9) before it tries a bigger free one, because section 6 found no bigger free model that scores much higher on BIRD.

## 6. Survey

In this section, "verified" means the figure was read in a search-result excerpt of the primary source (leaderboard, paper, model card or project docs) on 2026-10-02 or 2026-10-03. "Likely" means an aggregator or blog, or arithmetic on such figures. URLs are in Sources.

### Benchmarks and current leaders

BIRD single trained model track, execution accuracy on the hidden test set (verified, bird-bench.github.io). "8 to 32" is BIRD's "Many" self-consistency class.

| Date | System | Size | Candidates | Test EX |
| --- | --- | --- | --- | --- |
| 2026-06-03 | Gemini-SQL2 (Google) | not stated | 8 to 32 | 80.04% |
| 2026-09-29 | ReToolSQL (JPMorganChase) | 31B | 8 to 32 | 78.14% |
| 2026-03-12 | Gemini-SQL (Google Cloud) | not stated | 8 to 32 | 77.14% |
| 2025-07-22 | Sophon-Text2SQL-32B (ByteDance) | 32B | 8 to 32 | 74.79% |
| 2026-09-19 | Kwai-AutoSQL-14B (Kuaishou) | 14B | 8 to 32 | 74.01% |
| | Human performance | | | 92.96% |

The main BIRD board allows agents and ensembles. Its top test scores were 81.95% (AskData + GPT-4o), 81.67% (Agentar-Scale-SQL) and 81.33% (Sber Text2SQL) (likely: BenchmarkList's copy, sampled 2026-07-10).

The Spider 2.0 leaders are all multi-step agents (verified, spider2-sql.github.io, values as of 2026-08-26):
- Spider 2.0-Snow: 96.70%, Genloop's Sentinel Agent v2 Pro.
- Spider 2.0-Lite: 76.23%, Tianqiong Data Agent + GLM 5.2.
- Spider 2.0-DBT: 65.6%, SignalPilot Agent.

### Accuracy-first pipelines

Every entry in the single-model table above samples 8 to 32 candidate queries and picks one. The Spider 2.0 leaders go further and run agents that plan, execute, inspect and retry. Each candidate or step is a full model generation, so latency grows with the candidate count unless a GPU server runs the candidates in parallel. None of the sources read today publishes seconds per question for these systems. They do not fit a free local tool. On the dev Mac, 8 to 32 Arctic generations run one after another at about 4 to 10 s each would take roughly 30 s to 5.5 minutes per question, before any gain from batching.

### Methods that fit a low-latency budget

A low-latency design makes one generation per question in the common case, and keeps the output short:
- one small model producing one candidate, with execution-guided repair only after a failure
- output constrained by a grammar or JSON schema, so nothing fails to parse (section 4)
- a schema summary small enough to send whole, cached as a prompt prefix (section 3)
- two or three retrieved examples instead of long instructions
- a cache for repeated questions

Arctic-Text2SQL-R1-7B breaks the short-output rule, because it reasons before the SQL. Section 7 prices that and the ways to cut it.

How far one small model gets: Arctic-Text2SQL-R1-7B reports 68.5% on BIRD test (verified, model card). The leaderboard lists its 32B sibling with 1 to 7 candidates; the 7B's candidate count was not visible in the excerpt read.

### Small open models, 7B to 32B

| Model | BIRD dev | BIRD test | Spider test | Weights and license | Label |
| --- | --- | --- | --- | --- | --- |
| Arctic-Text2SQL-R1-7B | 68.9% | 68.5% | 88.8% | open, Apache-2.0 per its model card | verified |
| Arctic-Text2SQL-R1-14B | 70.1% | 70.04% | | Snowflake's blog announces open weights for the 7B only | verified |
| Arctic-Text2SQL-R1-32B | 70.5% | 71.83% | | as above | verified |
| OmniSQL-7B and 14B | 63.9% and 64.2% | | | not checked | verified (from the Arctic paper's table) |
| XiYanSQL-QwenCoder-32B | | 69.03% (December 2024) | | open, Apache-2.0 per the XiYanSQL model card README | verified |
| Kwai-AutoSQL-14B | 69.69% | 74.01%, with 8 to 32 candidates | | not checked | verified |

Arctic-Text2SQL-R1 is trained with GRPO on an execution-correctness reward (arXiv 2505.20315). Snowflake calls the family "reasoning-first": it writes reasoning before the SQL. That makes the output longer, and output tokens are the slow part of local generation (section 7). Now that the plan is a SQL front end, the 7B is the recommended model.

### Free lightweight text-to-SQL models

Added 2026-10-03 for Arka's constraint: free weights, a free local runtime, and a model small enough for a laptop. Arctic-Text2SQL-R1-7B is the strongest open model at 8B or below found in two searches. BIRD figures come from SQLite databases; NilDB accuracy comes from the eval (section 8).

| Model | License | BIRD dev | BIRD test | Spider test | Output before the SQL | Label |
| --- | --- | --- | --- | --- | --- | --- |
| Arctic-Text2SQL-R1-7B (base Qwen2.5-Coder-7B-Instruct) | Apache-2.0 | 68.9% | 68.5% | 88.8% | Reasoning. The community Ollama build's assistant turn starts "Let me solve this step by step."; no length figure found, estimated at 150 to 400 tokens (unverified) | verified (model card); template likely (community build) |
| XiYanSQL-QwenCoder-7B-2504 | Apache-2.0 | 62.13% M-Schema, 57.43% DDL | | 85.97% M-Schema | Used to write SQL directly; reasoning not checked | verified (model card README) |
| XiYanSQL-QwenCoder-7B-2502 | Apache-2.0 | 59.65% M-Schema, 56.32% DDL | | | not checked | verified (model card README) |
| XiYanSQL-QwenCoder-3B-2504 | Apache-2.0 for the family (see Open questions) | 55.08% M-Schema, 52.09% DDL | | 84.10% M-Schema | not checked | verified (model card README) |
| XiYanSQL-QwenCoder-3B-2502 | as above | 53.52% M-Schema | | | not checked | verified (model card README) |
| OmniSQL-7B | not checked | 63.9% | | | not checked | verified (Arctic paper's table) |
| DatA-SQL-3B | none shown | 61.05% with 8 votes, 62.58% with 32 | | | 8 to 32 generations per question | verified (model card) |
| jk200201/qwen2.5-coder-7b-bird-cot | Apache-2.0 | 52.1% greedy, 58.5% with 8 samples | | | Reasoning; its Q4_K_M GGUF is 4.4 GB | likely (community) |
| defog/sqlcoder-7b | CC BY-SA 4.0 | no figure found | | | not checked | verified (model card) |

- The XiYanSQL 2504 revisions were trained with SFT plus GRPO. Arctic, also trained with GRPO, reasons first, so check XiYanSQL's output before counting on short answers.
- XiYanSQL loses 3.0 to 4.7 points on BIRD dev when it gets DDL instead of M-Schema, so its renderer should emit M-Schema.
- OmniSQL-7B sits 1.8 points above XiYanSQL-7B on BIRD dev. If its license is free and it writes short output, it would replace XiYanSQL-7B as the speed alternative (open question).
- DatA-SQL-3B shows no license, and its scores need 8 to 32 generations per question, so it is out.
- The qwen2.5-coder-7b-bird-cot model reasons first too and scores 16.8 points below Arctic on greedy BIRD dev.
- SQLCoder-7B is out for three reasons: the sources give it no BIRD score, its model card points to sqlcoder-7b-2 as the newer model, and its CC BY-SA 4.0 weights would make any fine-tuned copy from section 9's optional phase share-alike. The license costs nothing, so the first two reasons carry the decision.
- Larger free models add little on the evidence found. XiYanSQL-QwenCoder-14B and 32B are past lightweight; the 32B's 69.03% on BIRD test (December 2024) is half a point above Arctic-7B, and no score was found for the 14B. Snowflake released only the 7B Arctic model. A 14B also decodes at about 28 tok/s on this machine (likely), against 46 tok/s for an 8B.
- Free runtimes: llama.cpp, Ollama and MLX are open source (MIT for llama.cpp and Ollama from memory, unverified). Every model above can be downloaded at no cost.

### Function calling in small general models

Option (c), now the fallback, needs a model that fills a JSON schema well. BFCL V4 is the closest public measure (verified, last updated 2026-04-12):
- Qwen3-8B: 42.57% overall. Qwen3-4B-Instruct-2507: 35.68%.
- The overall score averages single calls with multi-turn and agentic tasks.
- In the same rows, the first two category columns are probably the non-live and live single-turn scores (label inferred from BenchmarkList's copy): 87.58% and 80.53% for Qwen3-8B, and 87.88% and 76.39% for the 4B.
- Model cards report higher overall scores for the newer small Qwen3.5 models: 50.3% for Qwen3.5-4B and 66.1% for Qwen3.5-9B (likely: self-reported, February to March 2026).

### Text-to-MQL and text-to-NoSQL

- **MongoDB's EAI benchmark** (verified, dataset card and the author's write-up): 766 natural-language-to-mongosh cases over 8 Atlas sample databases, as of April 2025.
  - Results are reported as average XMaNeR, a composite of execution, fuzzy result match, non-empty output and reasonable output: 86.7% for Claude 3.7 Sonnet, 82.9% for o3-mini and Gemini 2 Flash, 82.5% for GPT-4o.
  - Scores track MMLU-Pro (R² 0.615).
- **TEND** (arXiv 2502.11201): 1,210 MongoDB-native tasks over 11 databases, with nested arrays, sparse paths and dynamic keys. The authors report that models strong on text-to-SQL "degrade substantially" on it (verified, abstract). A best score of 35.8% appeared only in a search summary (unverified).
- **MultiTEND** (ACL Findings 2025): six languages, accuracy "relatively low", with a 4 to 6% gap between English and the other languages. The MultiLink pipeline adds about 15% execution accuracy in English (verified, abstract).
- **EvoMQL** (arXiv 2604.13045, March 2026): 76.6% execution accuracy on the EAI benchmark and 83.1% on TEND with about 3B activated parameters, trained with RL on execution rewards (verified, abstract). Only scripts are public; no model weights were found.

What this means for NilDB: models find document queries harder than SQL when the data is schema-less and nested, which is NilDB's case. The two systems that do well ground paths and values in stored documents, the job section 3's summary does. EvoMQL adds domain training with execution rewards on top. The SQL path avoids part of the problem, because the model writes SQL over flat tables and Go code handles the nesting. Arrays stay hard, because a JSON `TEXT` column hides their structure from the model (section 2a).

### Latency techniques

| Technique | Evidence | What it means for NilDB |
| --- | --- | --- |
| Grammar-constrained decoding | LLGuidance computes a token mask in 50 µs on average for a 128k-token vocabulary, p99 0.5 ms (verified, llama.cpp docs). MaskBench averages per mask: LLGuidance 64 µs, XGrammar 728 µs, Outlines 1,858 µs, llama.cpp's native grammars 16,565 µs (verified). LLGuidance also takes context-free grammars in a Lark variant (verified, llama.cpp docs). | At 46 tok/s a token takes about 22 ms. Native llama.cpp grammars would add about 16.6 ms per token; LLGuidance adds about 0.06 ms. Build `llama-server` with LLGuidance (it needs Rust at build time) for the SQL grammar. MaskBench measured JSON schemas, so a SQL grammar's mask cost is unmeasured. |
| Prefix caching | Not read today (unverified): `llama-server` can reuse the KV cache of a shared prompt prefix, and mlx-lm has a prompt cache. | Required. Re-reading a 2,500 to 4,000 token DDL prefix costs about 5.7 to 9.1 s at about 440 tok/s (section 7). |
| Speculative decoding | Gemma4-26B with a Gemma4-E2B draft model reached 206 tok/s on an M3 Max, using 31 GB (likely, hiesch.eu). Arctic-Text2SQL-R1-7B shares the Qwen2.5-Coder tokenizer family, so a Qwen2.5-Coder-0.5B or 1.5B draft model is a plausible pairing in llama.cpp; no speedup figure was found (unverified). | The main lever for Arctic's long output. A 7B with a 0.5B or 1.5B draft needs far less memory than the 31 GB Gemma pair. Section 7 assumes 2x; measure it. |
| Quantization | Every speed figure below is 4-bit (Q4_0 or Q4_K_M). | Use Q4_K_M. Its accuracy cost at 3B to 7B was not measured here; the eval compares it with Q8_0. |
| Answer caching | No source read. | Exact and semantic caches turn repeated questions into a lookup (section 7). |
| Retrieved examples | No latency source read. MultiLink and EvoMQL both build retrieved context. | Keep it to two or three short examples to bound prefill. |

### Speed on Apple Silicon

The dev machine is an M3 Max with a 14-core CPU and 36 GB. Apple pairs that configuration with a 30-core GPU and about 300 GB/s of memory bandwidth, against about 400 GB/s for the 40-core part (unverified, from memory). Token generation is bandwidth-bound, so 40-core figures should scale by roughly 0.75. However, the 36 GB Ollama figure for an 8B (46 tok/s) matches the 40-core llamafile figure (45.8 tok/s), so the runtime matters about as much as the GPU. Measure on the target machine before committing to a budget.

| Machine | Runtime | Model, 4-bit | Generation tok/s | Prompt tok/s | Label |
| --- | --- | --- | --- | --- | --- |
| M3 Max, 36 GB | Ollama | Llama 3.1 8B Q4_K_M | 46 | | likely |
| M3 Max, 36 GB | Ollama | Qwen 2.5 14B Q4_K_M | 28 | | likely |
| M3 Max, 40-core GPU | llama.cpp | Llama 2 7B Q4_0 | 65.8 | 691 | likely |
| M3 Max, 40-core GPU | llamafile | Llama 3.1 8B Q4_K_M | 45.8 | 587 | likely |
| M3 Max, 40-core GPU | llamafile | Qwen 2.5 14B Q4_K_M | 25.5 | 302 | likely |
| M3 Max, 40-core GPU, 64 GB | llama-server | Gemma4-E4B Q4_K_M | 72.9 | | likely |
| M3 Max, 40-core GPU, 64 GB | llama-server | Gemma4-E2B Q4_K_M | 108 | | likely |
| M3 Max, 40-core GPU, 64 GB | mlx-lm | Qwen3.5-35B-A3B (MoE) | 95 | | likely |

## 7. Recommended method and latency budget

Each question goes through these steps:

1. Normalize the question and look it up in the exact cache, keyed on the normalized text plus the schema version. On a hit, run the cached command.
2. Optionally, look it up in a semantic cache (embedding similarity from a free local embedding model, with the field names required to match).
3. Build the prompt in Arctic's own format: the SQLite DDL of the database's collections (prefix-cached), then the question. Retrieved examples are an eval variable, not a default.
4. Decode at temperature 0 under the Lark grammar with LLGuidance: reasoning text, then one SQL block in the supported subset or the refusal line. Stream the reasoning to the question box as it arrives.
5. Parse, bind and translate the SQL (section 2a), validate it (section 4), run the EXPLAIN dry run, and route to `DOC.*` or `NIL.*` by plan and estimated rows.
6. Execute with limits. Show the SQL, the translated command and the result, with the reasoning behind a toggle.
7. On failure, make one repair call. If that fails too, show the error and the SQL so the user can rephrase the question or edit the command in the Console. There is no remote model to escalate to.

Inputs to the latency budget:

| Input | Value | Basis |
| --- | --- | --- |
| Decode speed, Arctic-R1-7B or XiYanSQL-7B at Q4_K_M | about 46 tok/s | measured for Llama 3.1 8B Q4_K_M on a 36 GB M3 Max with Ollama (likely); both 7B models are Qwen2.5-Coder-7B fine-tunes, assumed to decode at the same speed (unverified) |
| Prompt processing | about 440 tok/s | derived: 587 tok/s for an 8B on the 40-core part, times 0.75 (the ratio is unverified) |
| Prefill per question | 150 to 300 tokens | the question, any template text after it, and retrieved examples if the eval keeps them (estimate) |
| Arctic's reasoning | 150 to 400 tokens | estimate; no figure found (unverified) |
| SQL | 20 to 40 tokens | estimate; section 2(b) puts a group-and-sort statement at 20 to 30 |
| Grammar, parse, translate, EXPLAIN and execute | about 0.1 s | grammar masks for 440 tokens take under 30 ms at MaskBench's 0.064 ms average (measured on JSON schemas, not SQL); the rest is an estimate for an index plan returning up to 1,000 rows |
| Speculative decoding speedup | 2x | an assumption for the table; no figure was found for a Qwen2.5-Coder draft (unverified) |

Results for a new question on a warm prefix. The short case pairs a 150-token prefill with the short end of the output, and the long case pairs a 300-token prefill with the long end. Each total is prefill plus decode plus 0.1 s.

| Configuration | Output tokens | BIRD dev, published | Short case | Long case |
| --- | --- | --- | --- | --- |
| Arctic, full reasoning | 170 to 440 | 68.9% | 0.34 + 3.70 + 0.1 = about 4.1 s | 0.68 + 9.57 + 0.1 = about 10.4 s |
| Arctic, reasoning capped at 100 tokens | 120 to 140 | not measured | 0.34 + 2.61 + 0.1 = about 3.1 s | 0.68 + 3.04 + 0.1 = about 3.8 s |
| Arctic, full reasoning, speculative decoding at 2x (unverified) | 170 to 440 | 68.9%, if the output is unchanged | 0.34 + 1.85 + 0.1 = about 2.3 s | 0.68 + 4.78 + 0.1 = about 5.6 s |
| Arctic, capped at 100 tokens, speculative at 2x | 120 to 140 | not measured | 0.34 + 1.30 + 0.1 = about 1.7 s | 0.68 + 1.52 + 0.1 = about 2.3 s |
| Arctic, reasoning skipped by the grammar | 20 to 40 | not measured | 0.34 + 0.43 + 0.1 = about 0.9 s | 0.68 + 0.87 + 0.1 = about 1.7 s |
| XiYanSQL-7B, direct SQL (not checked) | 20 to 40 | 62.13% with M-Schema | 0.34 + 0.43 + 0.1 = about 0.9 s | 0.68 + 0.87 + 0.1 = about 1.7 s |

Whether Arctic's published 68.9% used one candidate was not visible in the excerpt read (section 6).

Other cases:
- A question that needs one repair call pays for a second generation, about 8 to 21 s in total with Arctic's full reasoning.
- The first question after a schema change also pays for a cold DDL prefix of 2,500 to 4,000 tokens: add about 5.7 to 9.1 s, once.
- An exact cache hit takes under 50 ms (estimate: a map lookup plus the cached command). A semantic hit adds an embedding call, not measured here.

Targets for the dev Mac, unchanged:
- p50 of 1.5 s or less and p95 of 2.5 s or less for new questions.
- A repair rate under 5%.
- Exact-cache p95 under 50 ms.
- Pre-warm when the console opens a database: build the DDL and prefill the prefix then, so no question pays the cold cost.

Arctic with full reasoning misses these targets by a wide margin. At about 4 s in the short case and 10 s in the long case it is not low latency, and if the eval keeps full reasoning for its accuracy, the question box will feel slow. For comparison, option (c), with 40 to 70 tokens of form output from a 4B or 8B general model, was estimated at about 1.4 to 1.6 s p50 and 2.0 to 2.8 s p95. In this arithmetic only direct SQL meets both targets: Arctic with the reasoning skipped, at an accuracy cost nobody has measured, or XiYanSQL-7B, 6.8 points lower on BIRD dev. Capped reasoning with speculative decoding comes close, at about 1.7 to 2.3 s, but rests on two unmeasured numbers.

Levers, with the evidence for each:
- **Speculative decoding** with a Qwen2.5-Coder-0.5B or 1.5B draft model. Arctic shares the Qwen2.5-Coder tokenizer family, so the pairing is plausible in llama.cpp, and a small draft fits easily in 36 GB next to the 7B's 4.4 GB (likely). The speedup is unverified. The 2x above is an assumption, and the one M3 Max figure found (206 tok/s for Gemma4-26B with an E2B draft, likely) does not transfer. At temperature 0 the output should match Arctic alone (from memory, unverified).
- **Capped or skipped reasoning.** Cap the reasoning at a fixed token count and then force the SQL block, or let the grammar start the SQL block at once. Arctic was trained to reason first, so the accuracy cost is unknown; measure it on the eval sets.
- **Exact and semantic caches.** Repeated questions return in under 50 ms (estimate).
- **Pre-warming the schema prefix.** Prefill the DDL when a database opens, so no question pays the 5.7 to 9.1 s cold cost. Prefix reuse in `llama-server` is from memory (unverified); measure it.
- **XiYanSQL-7B's direct SQL.** About 30 output tokens give roughly 1.1 to 1.4 s in total, at 6.8 points lower BIRD dev accuracy with M-Schema (62.13% against 68.9%), or 11.5 points lower with DDL.
- **Streaming the reasoning.** Text appears after the prefill, in about 0.3 to 0.7 s, so the box shows progress at once. The answer still waits for the SQL.
- **mlx-lm.** On a 64 GB M3 Max, mlx-lm decoded the Qwen3.5-35B-A3B mixture-of-experts model at 95 tok/s against 58 tok/s in llama.cpp (likely, hiesch.eu). Whether a dense 7B gains as much, and whether an MLX server can apply the SQL grammar, is unmeasured.

## 8. Evaluation plan

Three question sets:

1. **EAI-derived.** Load the MongoDB Atlas sample databases into NilDB with `DOC.INSERT`. Keep the EAI cases whose gold mongosh uses only NilDB v1 operators and stages (section 1), and convert their gold queries to `DOC.*` and `NIL.*` commands. The gold answer is the result of running the converted command. This depends on the dataset's license (open question).
2. **NilDB-native.** About 150 questions over the console's demo data (documents with cities, prices, dates and geo points) plus a synthetic orders collection. Cover filters, counts, distinct values, group-by with sort and limit, top-k, date parts, nested paths and arrays. Each question has two golds: a hand-written NilDB command, whose result is the gold answer, and a gold SQL statement in the subset.
3. **Refusal.** About 30 questions the SQL path cannot answer: joins, medians, hourly buckets, random samples and geo. The correct output is the grammar's refusal line.

Translator tests come before any model run. For each NilDB-native question, translate the gold SQL, run it, and require the same result as the hand-written command. A mismatch is a translator bug, so translator errors never count against a model. The same pairs later seed fine-tuning (section 9).

Metrics:
- **Execution accuracy:** the generated command's result equals the gold result, ignoring order unless the question asks for an order, with a relative numeric tolerance of 1e-9.
- **SQL validity:** the share of SQL blocks that parse, bind and translate. Under the grammar, parse failures should be zero, so the misses are binder or translator refusals.
- **Repair rate.**
- **Output length:** reasoning tokens and SQL tokens per question, p50 and p95. This replaces the 150 to 400 token estimate.
- **Plan quality:** when an index exists on a field the question mentions, the share of questions whose command uses an index plan.
- **Latency:** p50 and p95 end to end, split into prefill, reasoning decode, SQL decode, translation with EXPLAIN, and execution. Measure cold and warm prefixes, and the cache hit rate on a replay of a realistic question log.
- **Refusal accuracy** on set 3.

Configurations to compare, on `llama-server` with LLGuidance unless noted:
- Arctic-R1-7B with full reasoning
- Arctic with the reasoning capped (start at 100 tokens), and with it skipped
- Arctic with a Qwen2.5-Coder-0.5B draft model, and with a 1.5B draft
- XiYanSQL-7B-2504 with M-Schema, and with DDL
- XiYanSQL-3B-2504 with M-Schema
- with and without retrieved examples
- Q4_K_M and Q8_0 for the winner
- the winner on mlx-lm, for speed only, without the grammar unless an MLX grammar path turns up

Choosing: take the most accurate configuration whose p95 for new questions is 2.5 s or less on the dev Mac, and report full-reasoning Arctic's accuracy and latency next to it, so the accuracy given up for speed is a measured number. If full reasoning beats that pick by more than 3 points, Arka chooses between the two. If no configuration meets the p95 target, Arka chooses between relaxing the target and the option (c) fallback.

### Results, phase 1 run, 2026-10-07

All numbers in this subsection were measured on 2026-10-07, except where a line says "analysis".

**Setup**
- **Machine:** Apple M3 Max with a 14-core CPU, a 30-core GPU and 36 GB, on macOS 27.2.
- **Runtime:** llama.cpp 0.5.0 (build 11146, commit 7fe450e19) from Homebrew. The command was `llama-server -c 8192 -ngl 99`. The server picked 4 slots of 8,192 tokens each, with one KV cache shared across slots.
- **Model:** Arctic-Text2SQL-R1-7B, Q4_K_M, 4,683,074,144 bytes. Its SHA-256 matched the Makefile.
- **Generation:** temperature 0, a cap of 1,024 output tokens, and the OmniSQL prompt with the sampled DDL. No grammar was used. Homebrew's build has no LLGuidance (`llama-server` reports `llguidance (cmake -DLLAMA_LLGUIDANCE=ON) is not enabled`), so the phase 2 grammar needs a source build.
- **Data:** seed 1, with 2,000 customers, 10,000 orders and 24,994 order lines, and the 60 questions in `cmd/nlq-eval/questions.jsonl`.
- **Scoring:** BIRD's execution rule, applied to the SQLite copy. The translator does not exist yet, so these numbers measure how well the model writes SQL, not answers from NilDB.
- **Runs:** each configuration ran once on a freshly started server, so its first question paid for the cold schema prefix.

| Configuration | Correct (BIRD rule) | Correct, extra columns allowed (analysis) | p50 latency | p95 latency | Output tokens p50 / p95 | Reasoning tokens p50 / p95 |
| --- | --- | --- | --- | --- | --- | --- |
| `think` (full reasoning) | 57 of 60 (95.0%) | 60 of 60 | 7.61 s | 16.06 s | 270 / 435 | 195 / 296 |
| `nothink` (prefilled SQL fence) | 55 of 60 (91.7%) | 58 of 60 | 6.67 s | 8.89 s | 235 / 340 | 0 / 0 |
| `think`, stop at the closing fence | 57 of 60 (95.0%) | 60 of 60 | 5.49 s | 9.19 s | 223 / 361 | 195 / 296 |
| `nothink`, stop at the closing fence | 55 of 60 (91.7%) | 58 of 60 | 1.26 s | 2.79 s | 25 / 62 | 0 / 0 |

Latency is wall time per question over all 60, measured in `cmd/nlq-eval` around the HTTP call. Each p95 is the 57th of the 60 times. Run them again with:

```
make nlq-eval NLQ_VARIANT=think
go run ./cmd/nlq-eval run -variant nothink -stop-at-fence -out tmp/nlq/results-nothink-stop.jsonl
```

The run outputs are in `tmp/nlq/` (gitignored): `results-*.jsonl` with every completion, `summary-*.txt` and `analysis.txt`.

**Reasoning length.** Full reasoning wrote 122 to 355 tokens before the SQL, with p50 195, p95 296 and a mean of 202. That sits inside section 7's estimate of 150 to 400 tokens. No answer reached the 1,024-token cap.

**The model keeps writing after the SQL.** In both variants, Arctic explains the query after closing the SQL block. In `think` that is a paragraph of prose. In `nothink` it is a "Reasoning Trace" of 150 to 200 tokens, written after the query it was meant to justify. The eval never uses that text, but generating it was most of the `nothink` latency. `nlq-eval -stop-at-fence` adds a stop string at the closing fence (`nlq.FenceStop`). With it, all 120 SQL statements were byte-identical to the runs without it, and the p50 fell from 6.67 s to 1.26 s for `nothink` and from 7.61 s to 5.49 s for `think`. A stop at the closing fence is free, and the question box should always use it.

**Where the two variants differ in accuracy.** Three misses are shared by every configuration, and in each the model returned the right rows plus the value it sorted by:
- q23 returned Munich, Berlin and Lyon with their average totals.
- q38 returned three SKUs with their revenue.
- q47 returned the day number with its count.

BIRD's rule compares whole rows, so these count as wrong, but a person reading the result table gets the right answer. Two misses appear only without reasoning, and both are errors of meaning:
- q36, "How many orders contain SKU-001?", counted order lines (6,366) instead of distinct orders (4,934).
- q60, "orders with more than 3 line items", summed quantities instead of counting lines.

Full reasoning answered both correctly. On 60 questions, that gap is 2 questions, or 3.3 points.

**Speed on this Mac.**
- Decode ran at 32 to 41 tok/s (total output tokens over total decode time), below section 7's assumption of 46 tok/s.
- The prefix cache works. A cold first question evaluated 954 prompt tokens in 1.9 to 2.5 s. Later questions evaluated a median of 141 new tokens, the question plus the template text after it, in about 0.4 to 0.6 s.
- With the stop at the fence, `nothink` spends about 0.6 s in prefill and 0.9 s in decode per question. Prefill is now a large share of each answer.
- The client's `cached_tokens` field holds the slot's context length after generation, as llama-server reports it, not the number of prompt tokens reused from the cache. The drop in `prompt_tokens` from 954 to about 141 is the evidence that the cache works.

**Against the targets.**
- `nothink` with the stop meets the 1.5 s p50 target at 1.26 s. Its p95 of 2.79 s misses the 2.5 s target by 0.3 s, and its p95 is still 2.80 s with the cold first question left out. Its slowest warm question took 3.81 s.
- Full reasoning misses both targets even with the stop, at 5.49 s p50 and 9.19 s p95.
- Under the choosing rule above, the decision goes to Arka. No configuration meets the 2.5 s p95, and full reasoning leads `nothink` with the stop by 3.3 points, which is more than 3. The 3.3 points come from two questions, q36 and q60.
- Levers not yet measured that could close the 0.3 s gap:
  - a Qwen2.5-Coder-0.5B draft model for speculative decoding
  - a shorter template after the question, since prefill is now a large share of each answer
  - pre-warming the schema prefix when the console opens a database

**What these numbers do not cover.**
- The six questions tagged `nildb-v1-unsupported` were scored on SQLite. NilDB's translator would refuse them, so accuracy on NilDB will be lower for those questions until the gaps listed in section 1 close.
- 60 questions is a small set: one question is 1.7 points.
- The 150 NilDB-native questions and the refusal set described above do not exist yet.

### Model comparison, 2026-10-08

Arka asked for a model other than Arctic, or the large file of about 14 GB. Both were run on the 60 questions above.

**Models.** All four are Apache-2.0 GGUF conversions by mradermacher on Hugging Face. Each checksum was read from the Hugging Face API and checked after download. The Makefile lists them under `NLQ_MODEL`.

| Model | File | Size | Published BIRD dev |
| --- | --- | --- | --- |
| Arctic-Text2SQL-R1-7B | f16, the full weights | 15,237,853,792 bytes (14.2 GiB) | 68.9%, greedy, on bf16 |
| XiYanSQL-QwenCoder-7B-2504 | Q4_K_M | 4,683,074,368 bytes | 62.13% with M-Schema, 57.43% with DDL |
| XiYanSQL-QwenCoder-14B-2504 | Q4_K_M | 8,988,111,168 bytes | 65.32% with M-Schema, 60.17% with DDL |
| Kwai-AutoSQL-14B (June 2026, a Qwen3-14B fine-tune) | Q4_K_M | 9,001,753,408 bytes | 69.69%, with 8 to 32 candidates |

The research behind this list found no open model of 14B or less that beats Arctic with one generation per question. The best other single-generation BIRD dev figure was 66.6%, from sqrl-9b, which has no GGUF. OmniSQL-7B was left out: it is Arctic's own pre-RL checkpoint, 5 points lower on BIRD dev, and it reasons first, so it offers neither speed nor accuracy.

**Setup.** The setup matches the 2026-10-07 run: the same machine, llama.cpp build, data, scoring and a fresh server per run. Each model got its own prompt:
- **Arctic:** the OmniSQL template, as before.
- **XiYanSQL:** the Chinese template from its model card, copied verbatim into `cmd/nlq-eval/prompts/xiyan.txt`. The dialect is set to SQLite, the evidence section is empty, and the schema is DDL rather than the model's preferred M-Schema. The template repeats the question above the schema, which stops the server from reusing the cached schema. A second template, `xiyan-schema-first.txt`, drops that first copy so the schema is the shared prefix. XiYanSQL writes the bare statement with no fence and no reasoning, so `nlq.ExtractSQL` now accepts a reply that is itself a `SELECT` or `WITH` statement.
- **Kwai:** the OmniSQL template in Qwen3's chat format with no system turn. The assistant turn opens with an empty `<think>` block and then a SQL fence, which switches its reasoning off, and generation stops at the closing fence.

| Model and file | Setup | Correct (BIRD rule) | Extra columns allowed | Double-quoted literals accepted | p50 | p95 | Output tokens p50 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Arctic-7B Q4_K_M (yesterday) | full reasoning, stop at fence | 57 | 60 | 57 | 5.49 s | 9.19 s | 223 |
| Arctic-7B Q4_K_M (yesterday) | no reasoning, stop at fence | 55 | 58 | 55 | 1.26 s | 2.79 s | 25 |
| Arctic-7B f16 | full reasoning, stop at fence | 55 | 59 | 55 | 13.68 s | 32.52 s | 221 |
| Arctic-7B f16 | no reasoning, stop at fence | 55 | 58 | 55 | 1.86 s | 3.78 s | 25 |
| XiYanSQL-7B Q4_K_M | card template | 51 | 52 | 54 | 1.96 s | 2.34 s | 18 |
| XiYanSQL-7B Q4_K_M | schema first | 47 | 48 | 49 | 0.46 s | 0.94 s | 18 |
| XiYanSQL-14B Q4_K_M | card template | 50 | 51 | 52 | 5.11 s | 11.79 s | 19 |
| XiYanSQL-14B Q4_K_M | schema first | 50 | 52 | 52 | 1.29 s | 2.59 s | 19 |
| Kwai-AutoSQL-14B Q4_K_M | reasoning off, stop at fence | 56 | 57 | 56 | 2.48 s | 3.90 s | 35 |

The scores are out of 60. The "extra columns allowed" and "double-quoted literals accepted" columns are analysis on the saved SQL; the other columns were measured. Run outputs and `analyze.py` are in `tmp/nlq/`, and the script ran with `tmp/nlq/run-matrix.sh`.

**The 14 GB file does not help.**
- Arctic at full precision scored 55 of 60 both with and without reasoning.
- Without reasoning it missed the same two order-line questions, q36 and q60, as the 4-bit file. Quantization did not cause them.
- With reasoning, f16 missed q54 and q60, which 4-bit answered. The two files reason along different paths, and on 60 questions that difference moves the score by about two questions either way.
- f16 decodes at 15 to 17 tok/s against 32 to 41 for Q4_K_M, because each token reads more than three times the bytes. Without reasoning, p50 rose from 1.26 s to 1.86 s.

**Kwai-AutoSQL-14B is the most accurate model without reasoning.**
- It scored 56 of 60, one more than Arctic without reasoning. Its misses are q35, q36 and q60, plus the extra column on q38. q35 averaged quantities instead of counting lines, and q36 and q60 counted lines instead of orders.
- A 14B file at Q4_K_M decodes at 21 tok/s, and prefill took 0.8 s per question, so it missed both latency targets at 2.48 s p50 and 3.90 s p95.

**XiYanSQL is the fastest, and the least accurate.**
- It answers with 18 to 19 tokens of bare SQL, with no reasoning and nothing after the query.
- With its card template, the 7B scored 51 of 60 at 1.96 s p50 and 2.34 s p95. Almost all of that time is prefill: because the question comes before the schema, every question re-reads about 830 prompt tokens, about 1.6 s.
- The schema-first template cuts the prefill to about 17 tokens and the latency to 0.46 s p50 and 0.94 s p95, but the score drops to 47 of 60.
- Its SQL errors come from writing string literals in double quotes, such as `status = "refunded"`. The sqlite3 3.45 shell rejects them, but SQLite reads them as strings when no column has that name, if that fallback is on. The phase 2 parser could accept them the same way. With that rule the 7B scores 54 of 60 on its card template.
- The 14B did no better than the 7B, at 50 of 60, and is slower.

**Questions most configurations got wrong.** Across the nine configurations measured on 2026-10-07 and 2026-10-08:
- q38 was missed by 8, and q36, q47 and q60 by 7 each.
- q38 and q47 are the extra-column scoring artefact described above.
- q35, q36 and q60 ask about order lines. Every model family confuses lines, orders and quantities there. A schema comment on `orders_items` saying that each row is one order line might fix them; that has not been measured.

**Against the targets (p50 1.5 s or less, p95 2.5 s or less).**
- Only XiYanSQL-7B with the schema-first template meets both, at 47 of 60.
- XiYanSQL-7B with its card template meets the p95 target, at 51 of 60, or 54 with double-quoted literals accepted.
- Arctic-7B Q4_K_M without reasoning and with the stop remains the most accurate configuration near the targets: 55 of 60, at 1.26 s p50 and 2.79 s p95.
- Kwai-AutoSQL-14B is one question more accurate, at 56 of 60, but its p95 is 3.90 s.
- Under the choosing rule above, the pick is XiYanSQL-7B with its card template. Full-reasoning Arctic beats it by 6 questions, 10 points, so the decision goes to Arka.

## 9. Implementation plan

One step is roughly one focused pull request.

1. **Latency spike, schema summary and eval harness** (4 steps):
   - A spike before any front-end code: run Arctic-R1-7B and XiYanSQL-7B in `llama-server` on the dev Mac over 20 questions with hand-written DDL prompts, with and without a 0.5B draft model, and record reasoning tokens, decode tok/s and end-to-end time. This answers four open questions (reasoning length, speculative speedup, XiYanSQL's output, real speeds) and may change the default before the front end exists.
   - The sampler from section 3, in a Go package nildb-ui imports, cached and versioned.
   - An eval runner: question file, generated SQL, translated command, result comparison, and a latency and token log.
   - The NilDB-native and refusal question sets, with a gold NilDB command and a gold SQL statement for each NilDB-native question.
2. **SQL subset front end** (4 steps):
   - The schema-to-DDL renderer in Arctic's prompt format, plus M-Schema for XiYanSQL.
   - The recursive-descent parser for the one `SELECT` shape, and the binder from quoted columns to document paths, with literal conversion by observed type.
   - The translator to `DOC.FIND`, `DOC.COUNT`, `DOC.DISTINCT` and `NIL.AGGREGATE` with index-friendly shapes, plus the allowlist, EXPLAIN routing and limits. Table-driven tests run each translated gold SQL statement and each hand-written command against a test NilDB and compare the results.
   - The Lark grammar: reasoning, then the SQL subset with the schema's table and column names, or the refusal line. A test checks that every gold SQL statement passes the grammar, so the grammar never blocks SQL the translator supports.
3. **Sidecar and question box** (3 steps):
   - A `--nl-model-url` flag and a client for `llama-server` that sends the grammar with each request.
   - `POST /api/ask`.
   - In the UI: the question box with streamed reasoning, the SQL, the translated command and the result, plus the exact cache and pre-warming on database switch.
4. **Caching, retrieval and model choice** (2 steps):
   - An example store seeded from the eval set, and the semantic cache with a free local embedding model.
   - An eval run across the section 8 configurations, with the numbers recorded in this file.
5. **Optional fine-tuning** (2 to 3 steps):
   - Generate synthetic question-and-SQL pairs over sampled schemas. The translator turns each SQL statement into an exact gold command, so the pairs are cheap.
   - LoRA-tune the chosen model on the NilDB pairs and re-run the eval. RL with execution rewards, the method behind Arctic and EvoMQL, is a later step.

The plan has no remote-model step and no per-question fallback to option (b). Arctic's fine-tuning targets SQL only, and a second general model for that fallback would cost memory. If the eval finds no configuration that meets the bar on accuracy or latency, even after fine-tuning, option (c) in section 2 is the fallback.

## Open questions

- **Arctic's reasoning length:** how many reasoning tokens it writes per NilDB question, p50 and p95. The 150 to 400 token estimate is unverified, and it decides whether Arctic with full reasoning can be the default.
- **Speculative decoding speedup:** for Arctic with a Qwen2.5-Coder-0.5B or 1.5B draft on this machine. No figure was found; section 7 assumes 2x.
- **Capped or skipped reasoning:** the execution-accuracy cost of capping Arctic's reasoning at about 100 tokens, or skipping it, against full reasoning.
- **XiYanSQL's output:** whether the 2504 models, trained with SFT plus GRPO, reason before the SQL. If they do, they lose their speed advantage.
- **Translator choices:**
  - NULL versus missing: follow SQL and add `$exists` guards, or follow MongoDB and show the difference in the UI.
  - Arrays: accept `json_each`, accept `LIKE` on the JSON text, or refuse array questions at first.
  - `LIKE` case: follow SQLite and lose the index on prefix searches, or keep case and the index.
  - Geo: refuse, or add one documented function.
- **Real speeds on this machine:** decode and prefill for Arctic-R1-7B, XiYanSQL-7B and XiYanSQL-3B on the 30-core GPU, in `llama-server` with LLGuidance and in mlx-lm.
- **Arctic's prompt and output format:** the exact schema serialization, and how the output separates reasoning from SQL. Snowflake's blog credits the prompt with 2.6 points on the 32B, and the grammar has to match the output format.
- **Refusals under the grammar:** whether Arctic takes the refusal line for questions the subset cannot express, or writes a wrong single-collection query.
- **Prefix caching:** how `llama-server` reuses the KV cache across requests that share a prefix. Read its docs and measure.
- **Accuracy on document data:** BIRD measures relational SQLite databases. No public benchmark measures SQL over documents flattened into tables, so the eval sets decide.
- **Licenses:**
  - OmniSQL-7B: not checked. At 63.9% on BIRD dev it would replace XiYanSQL-7B as the speed alternative if it is free and writes short output.
  - XiYanSQL-QwenCoder-3B: the sources give Apache-2.0 for the family, but the Qwen2.5-Coder-3B base came out under a separate Qwen license (from memory, unverified). Check the 3B card.
  - The Qwen2.5-Coder draft models (believed Apache-2.0, unverified), and llama.cpp and Ollama (MIT from memory, unverified).
  - The MongoDB EAI dataset: not checked.
  - For the option (c) fallback only: Qwen3.5-4B, Qwen3.5-9B and Qwen3-8B (believed Apache-2.0, unverified).
- **NilDB gaps:** whether to add `$sample` or `$sampleRate`, time-bucket expressions, `$expr` in `$match`, percentile accumulators, and `$round` and `$substr` for the SQL path, ranked by how often the eval hits them.
- **Redis keys:** whether questions over plain Redis keys are in scope.

## Sources

Read through search-result excerpts on 2026-10-02 and 2026-10-03.

- BIRD leaderboard: https://bird-bench.github.io/
- BIRD on BenchmarkList (sampled 2026-07-10): https://benchmarklist.com/benchmarks/bird_sql/
- Gemini-SQL2 on BIRD (HashLytics): https://hashlytics.io/google-gemini-sql2-achieves-80-04-accuracy-on-bird-leaderboard/
- BIRD dev on SOTA2: https://www.sota2.com/research/sota/text-to-sql-on-bird-dev
- Spider 2.0: https://spider2-sql.github.io/
- Spider 2.0 on BenchmarkList: https://benchmarklist.com/benchmarks/spider_2_0/
- Arctic-Text2SQL-R1 paper: https://arxiv.org/abs/2505.20315, and in ACL Findings 2026: https://aclanthology.org/2026.findings-acl.1345/
- Arctic-Text2SQL-R1-7B model card: https://huggingface.co/Snowflake/Arctic-Text2SQL-R1-7B
- Community Ollama build of Arctic-Text2SQL-R1-7B, for its chat template: https://ollama.com/a-kore/Arctic-Text2SQL-R1-7B
- Snowflake's Arctic-Text2SQL-R1 blog post: https://www.snowflake.com/en/blog/engineering/arctic-text2sql-r1-sql-generation-benchmark/
- XiYanSQL-QwenCoder repository and model card README: https://github.com/XGenerationLab/XiYanSQL-QwenCoder, with slm.expert as a secondary source
- DatA-SQL-3B model card on Hugging Face
- defog/sqlcoder-7b model card: https://huggingface.co/defog/sqlcoder-7b
- jk200201/qwen2.5-coder-7b-bird-cot community model page
- BFCL V4: https://gorilla.cs.berkeley.edu/leaderboard.html, with copies at https://benchmarklist.com/benchmarks/bfcl_v4/ and https://llm-stats.com/benchmarks/bfcl-v4
- MongoDB EAI NL-to-mongosh dataset: https://huggingface.co/datasets/mongodb-eai/natural-language-to-mongosh, and the author's write-up: https://ben.perlmutter.io/posts/nl-to-mongodb/
- TEND: https://arxiv.org/abs/2502.11201
- MultiTEND: https://aclanthology.org/2025.findings-acl.1265.pdf
- EvoMQL: https://arxiv.org/abs/2604.13045
- LLGuidance in llama.cpp, including Lark grammars: https://github.com/ggml-org/llama.cpp/blob/master/docs/llguidance.md
- MaskBench: https://github.com/guidance-ai/jsonschemabench/blob/main/maskbench/README.md
- XGrammar: https://arxiv.org/abs/2411.15100
- Token space compression for constrained decoding (on XGrammar2 and LLGuidance overhead): https://arxiv.org/abs/2605.29986
- M3 Max 36 GB speeds (Ollama): https://www.kunalganglani.com/llm-benchmarks
- M3 Max 40-core speeds: https://siliconscore.com/chips/m3-max-40-core-gpu/
- llama.cpp on Apple Silicon, with speculative decoding: https://hiesch.eu/blog/llamacpp-benchmarks-speculative-decoding/
- llama.cpp Apple Silicon thread: https://github.com/ggml-org/llama.cpp/discussions/4167

## Decision, 2026-10-03

Arka chose a different path from the recommendation above: "The tool should be free, use a lightweight Text 2 sql model which performs best." That is option (a): the model writes SQL, and NilDB translates a SQL subset into `DOC.*` and `NIL.*` commands.

- **Model:** Arctic-Text2SQL-R1-7B (Apache-2.0; 68.9% on BIRD dev, 68.5% on BIRD test, 88.8% on Spider test).
  - It is the best open-weight single model at 7B or below with a verified permissive license, as of 2026-10-03.
  - DualSQL-8B reports 71.1% on BIRD dev (arXiv 2609.18135), but it has no released weights and runs two agents per question.
  - The free 4B text-to-SQL fine-tunes found publish no BIRD scores.
- **Serving:** the 4-bit GGUF from `mradermacher/Arctic-Text2SQL-R1-7B-GGUF` (Q4_K_M, 4.68 GB, SHA-256 `9c005244e3ab7fada2c53a9511999f4d22fbbd4f76a4416416a6d41d82702255`), run by llama.cpp's `llama-server` (MIT) on 127.0.0.1. There is no paid API, and nothing leaves the machine.
- **Prompt:** OmniSQL's published template (Apache-2.0), with the schema as SQLite `CREATE TABLE` statements and example values in comments.
  - Arctic's own modified template is unpublished.
  - One reproduction with a generic prompt reached 57% on BIRD dev (ArcticTraining issue #195), so the prompt is a file the eval can swap.
- **Latency risk:** the model is "reasoning-first": it writes its reasoning before the SQL, and output tokens are the slow part of local generation (section 7). Phase 1 measures two variants:
  - `think`: the model's trained behavior.
  - `nothink`: the assistant turn is prefilled with a SQL code fence, so the model writes the query at once.
  The accuracy gap between the two decides which one ships.
- **Phase 1,** on branch `nc_nildb_feature_20261003_b1`:
  - `internal/nlq` samples collections into a relational view. Nested fields become underscore-joined columns, arrays of objects become child tables linked by the parent `_id`, and every column keeps its document path. The package also renders OmniSQL-style DDL, builds the ChatML prompt and calls `llama-server`.
  - `cmd/nlq-eval` loads a seeded shop dataset into NilDB and into an SQLite copy built from the sampled schema. It then scores the model's SQL against 60 gold queries by BIRD's execution rule and reports p50 and p95 latency.
  - `make nlq-model`, `nlq-serve`, `nlq-eval-load` and `nlq-eval` run it.
- **Phase 2:**
  - A translator from the SQL subset the eval shows the model writing into `DOC.FIND`, `DOC.COUNT`, `DOC.DISTINCT` and `NIL.AGGREGATE`. Joins against a child table become `$unwind`. Joins across collections, and hour or weekday buckets, get a clear refusal.
  - Then the question box in nildb-ui.
