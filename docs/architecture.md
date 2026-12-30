# Architecture

DbChunk is a single Rust crate (`dbchunk`) exposing a library, the `dbchunk`
CLI and an embedded MCP HTTP server. All entry points share the same job engine,
sources, scheduler and reporting model.

## Module map

| Module | Responsibility |
| --- | --- |
| `plan.rs` | Plan schema, defaults, validation, column resolution, credential-free `plan_hash`, secret DSN serde/redaction. |
| `engine.rs` | Entry points (`prepare`, `run_with_plan`, `run_compare`, `run_resume`, `precheck_plan`), DSN → source dispatch, pre-flight checks/warnings, checkpoint setup, JSONL writer task, resume output filtering. |
| `source/mod.rs` | `Source` trait, `TableRef`/`TableMeta`/`ColumnMeta`, `KeyRange`, `SourceError`, portable cross-dialect hash. |
| `source/postgres.rs` | PostgreSQL implementation: metadata, counts, min/max, quantiles, SQL hash, batch streaming with `REPEATABLE READ READ ONLY` snapshot per stream, cursor fallback, index/NULL checks. |
| `source/mysql.rs` | MySQL/MariaDB implementation: metadata from `information_schema` (incl. `tinyint(1)` → boolean), typed/cast projections, binary ordering for text keys, consistent-snapshot per stream, portable hash, cursor fallback, index/NULL checks. |
| `worker/partitioner.rs` | Builds key ranges: `auto` (even integer/timestamp splits, quantile rebalancing for string/skewed keys), explicit `ranges`, or single partition `none`. |
| `worker/hash_filter.rs` | Range/table `(COUNT, hash)` comparison. Uses dialect-native SQL aggregates only when both sides share a dialect; otherwise computes `portable_hash` on both sides. Returns `Match`, `Mismatch` or `Unsupported`. |
| `worker/merge_join.rs` | Streaming merge-join over two key-sorted Arrow batch streams: key cursor, duplicate-key groups, normalization/diff emission, `max_group_size` protection, `MergeStats`. |
| `worker/scheduler.rs` | Runs pending partitions with bounded parallelism, retries failed partitions (up to 3 attempts with exponential backoff when no diff was emitted), cooperative cancellation, flush barriers, progress aggregation and checkpoint persistence. |
| `normalize/mod.rs` | `TypeNormalizer`: typed equality, numeric tolerances, decimal rescaling, string trim/null-equals-empty, JSON canonicalization, string coercion, timestamp/type mismatch detection. |
| `arrow_util.rs` | Typed conversion between decoded `Value` rows and Arrow `RecordBatch` arrays (and back with `value_at`). |
| `diff.rs` | `KeyValue`, `Value`, `DiffType`, `Severity`, `DiffRecord` (the JSONL schema). |
| `checkpoint.rs` | `Checkpoint`/`PartitionState` model; atomic write via temp file + `sync_all` + rename; JSON read. |
| `output/jsonl.rs` | Buffered JSON Lines diff writer. |
| `output/report.rs` | `Report`/`Summary` derived from `Progress`; JSON, Markdown and standalone escaped HTML renderers; format inference. |
| `mcp/mod.rs` | Axum JSON-RPC 2.0 server, job registry, seven tools, rate limiter, JSONL audit log, credential scrubbing, connection file loader. |
| `main.rs` | Clap CLI (`compare`, `precheck`, `resume`, `mcp`), stderr tracing setup (pretty in debug, JSON in release or via `DBCHUNK_LOG_FORMAT=json`). |

## Job lifecycle

### 1. Plan and preparation

`engine::load_plan` reads YAML, deserializes `Plan` and runs structural
validation (`key` non-empty, positive sizes, valid partition strategy/boundaries,
non-negative float tolerances).

`engine::prepare` then:

1. Inspects the DSN scheme (`postgres`/`postgresql` → PostgreSQL,
   `mysql`/`mariadb` → MySQL/MariaDB). Unsupported or missing schemes fail
   without echoing the DSN.
2. Creates both sources with `PgOptions`/`MysqlOptions` from the plan
   (`statement_timeout_ms`, `aggregate_timeout_ms`) plus the optional
   `DBCHUNK_FORCE_CURSOR_FALLBACK` override.
3. Loads and caches table metadata, validates all key and compare columns, and
   resolves `columns: "*"` to all non-key columns of the source table.
4. Rejects NULL keys by default (`null_key_count` on both sides) with an
   actionable error; `allow_null_key: true` skips this pre-flight check.
5. Emits warnings for: unindexed key columns, cursor fallback, cross-database
   DSN pairs (separate snapshots), and `allow_null_key`.

### 2. Partitioning

`Partitioner::plan` counts both sides and obtains the combined key min/max.
Empty tables produce zero partitions. Partition strategies:

- `none`: a single inclusive partition `[min, max]`.
- `auto`: evenly spaced key ranges for integer/timestamp keys
  (up to `partitioning.count` partitions). If a partition holds more than 50%
  of rows on either side (skew) or the key is non-numeric, NTILE quantiles from
  the source (or target if source is empty) rebalance boundaries.
- `ranges`: strictly increasing user boundaries produce `[b_i, b_{i+1})`
  partitions; the final partition is inclusive of its upper bound. Boundaries
  outside the data min/max are filtered; if all are filtered the whole range is
  a single partition.

All partitions are keyed by the first key column for range predicates and
ordered by all key columns; composite keys are compared lexicographically in
the merge-join.

### 3. Scheduler and workers

`run_scheduler` filters the checkpoint for `pending` and `in_progress`
partitions and runs them through `futures::stream::for_each_concurrent` limited
by `parallelism`. Each partition:

1. Marks itself `in_progress` and persists the checkpoint.
2. In `fast` mode, calls `hash_filter::check` for the partition range:
   - `Match` → mark `skipped`, no rows streamed.
   - `Mismatch` → fall through to strict comparison.
   - `Unsupported` → record warning and fall through to strict comparison.
3. Counts rows in the range and opens `stream_range` on both sides.
4. Feeds both streams into the merge-join, sending diff records over a bounded
   `tokio::sync::mpsc` channel to the writer while updating progress.
5. Sends a `Flush` barrier and waits for the writer to flush before marking the
   partition `done` and persisting the checkpoint.

Retries: on error, if no diff record has been emitted for the partition yet,
the partition is retried up to 3 times with exponential backoff starting at
100 ms. Otherwise, or after retries are exhausted, the partition is marked
`failed` with its error; other partitions continue. Cancellation is checked per
emitted diff and stops work cooperatively.

### 4. Writer and backpressure

The writer task owns the output file (`File::create` for a new run, append mode
for resume) and receives records through the bounded channel
(`--channel-capacity`, default 1024). If the disk is slow, workers await
`send`, bounding memory. `Flush` messages flush the `BufWriter` and acknowledge
so a partition is never marked `done` before all its records are durable enough
for resume filtering.

### 5. Resume

Checkpoints store `job_id`, `plan_hash` and per-partition status/bounds/
counters/last key. Partition key bounds and `last_key` use an explicitly
type-tagged JSON encoding (`int`, `string`, `timestamp`, `bytes`) so timestamp
keys survive round-tripping (diff records keep the compact untagged key
representation). `Checkpoint::write_atomic` writes a temp file in the same
directory, fsyncs and renames over `checkpoint.json`. On `resume`:

- The plan's `plan_hash` is compared to the checkpoint; mismatch is an error.
- Finished (`done`) partitions are kept.
- Diff records belonging to non-done partitions are removed from the output
  file; the next free `row_index` is derived from retained records.
- Progress counters for retained records are rebuilt from the JSONL output, and
  pending/in-progress partitions are executed.

`plan_hash` re-serializes the plan with empty DSN strings, so credentials do
not participate, but all other plan settings (tables, schema, key, columns,
mode, tolerances, partitioning) do.

## Sources

### Common trait

Every source implements:

- `metadata(table)` → ordered columns with data types/nullability and primary key;
- `count(table, range, key)`, `minmax(table, key)`, `quantiles(table, key, n)`;
- `hash` / `count_and_hash` over key + compare columns;
- `stream_range(table, range, key, columns, batch_size)` yielding
  `Result<RecordBatch, SourceError>`;
- `sql_dialect()`, `cursor_supported()`, `has_index()`, `null_key_count()`.

All identifiers are quoted (`"..."` for PostgreSQL, `` `...` `` for MySQL) and
escaped; every value (including partition boundaries) is a bind parameter.
Table/column existence is validated against metadata before SQL generation.

### PostgreSQL

- Pool: up to 16 connections per source; `statement_timeout` set per session
  from the plan (0 = disabled).
- `text` key ordering uses `COLLATE "C"` for binary order; text range predicates
  use the same collation so partitions cover every key exactly once.
- Streams run inside `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` on a
  dedicated pooled connection and `COMMIT` at the end, giving each partition a
  consistent snapshot even under concurrent writers.
- Supported types decode to typed `Value`s: smallint/int/bigint, real/double,
  numeric/decimal, boolean, text/varchar/char/name/citext, timestamptz,
  timestamp, date, time, bytea, json/jsonb. Unknown types are cast to `text`
  and compared as strings.
- `count_and_hash` computes `COUNT(*)` and two 64-bit `BIT_XOR` aggregates of
  `hashtextextended` over `concat_ws('|', COALESCE(col::text, '\N'), ...)` in
  one query.
- `has_index` inspects `pg_index`/`pg_class` for an index whose leading column
  is the key column; `null_key_count` counts rows where any key column IS NULL.

### MySQL / MariaDB

- Pool: up to 16 connections; session time zone is set to `+00:00` so
  `TIMESTAMP` decodes to UTC. `statement_timeout_ms > 0` is applied via
  `SET SESSION max_statement_time` (MariaDB); failures are ignored and the
  client-side `aggregate_timeout_ms` still bounds aggregate queries.
- Metadata comes from `information_schema.COLUMNS` and
  `KEY_COLUMN_USAGE`, normalizing `tinyint(1)` to `boolean`.
- Integer-like columns are selected with `CAST(... AS SIGNED)`, text/JSON with
  `CAST(... AS CHAR)`; text ordering and predicates use `CAST(col AS BINARY)`
  for byte-wise ordering compatible with PostgreSQL `COLLATE "C"`. Text keys
  should use a binary-compatible collation (e.g. `utf8mb4_bin`) if used as a
  primary key.
- Streams run in `START TRANSACTION WITH CONSISTENT SNAPSHOT` on a dedicated
  connection and `COMMIT` at the end.
- `hash` delegates to the portable hash so MySQL hashes are directly comparable
  with PostgreSQL hashes.
- `has_index` checks `information_schema.STATISTICS` for an index whose first
  column is the key column.

### Portable hash

`portable_hash` streams key + compare columns in batches of 2048 and for each
row computes SHA-256 over a canonical, length-prefixed encoding of:
column count, then each typed value (null, bool, int LE, canonical float bits,
normalized decimal scale+mantissa, string bytes, UTC timestamp, date/time, JSON
canonicalized with sorted keys, bytes). The first 16 bytes of the digest are
interpreted as big-endian `u128` and summed wrapping. Summing makes the result
order-independent, so it matches regardless of physical row order and across
dialects. It is a fast/whole-table prefilter: collisions are theoretically
possible, so strict mode never uses it for a verdict.

### Cursor fallback

Setting `DBCHUNK_FORCE_CURSOR_FALLBACK=1` (or constructing a source with
`cursor_fallback: true`) replaces the per-stream cursor with repeated
`SELECT ... ORDER BY ... LIMIT ? OFFSET ?` batches. This degrades performance
(offsets rescan) but works without protocol-level streaming/cursors. The
scheduler surfaces a warning in prepare/report.

## Merge-join

`merge_join` pulls rows from two batch cursors (decoding Arrow batches back to
`KeyValue` + `Value` rows) and performs a classic sorted merge:

- `left.key < right.key` → `missing_right` (row in source missing in target).
- `left.key > right.key` → `missing_left` (row in target missing in source).
- Equal keys → collects all rows for that key on both sides (`collect_group`):
  - Single rows: compares each compare column with `TypeNormalizer`; emits
    `changed` or `type_mismatch` per differing column.
  - Duplicate groups: compares row multisets by canonical JSON representation,
    emitting `duplicate_mismatch` per unmatched row.
  - Groups exceeding `max_group_size`: rows are not kept in memory; a 64-bit
    multiset hash comparison is used and a single `duplicate_mismatch` record
    with `severity: warning` (match) or `error` (mismatch) is emitted, making
    the approximation visible. Raise `max_group_size` to compare such groups
    exactly.

Diff records are sent to a bounded channel with capacity 256 and converted to
`DiffRecord`s with sequential `row_index` values (the scheduler assigns a
global, unique `row_index` per emitted record). Missing rows store the full
row's non-key values as a JSON array in `left`/`right`.

## Progress, reports and MCP

`Progress` tracks partition counts (pending/in-progress/done/skipped/failed),
rows left/right, matched rows, total diffs, breakdowns by type/column/partition,
warnings and timestamps. It is updated under a `tokio::sync::Mutex` shared with
callers (MCP/UI).

`Report::from_progress` freezes this into a serializable summary used by CLI
reports and MCP `generate_report`. HTML output escapes every value; Markdown
escapes table-breaking characters; reports contain no DSNs.

The MCP server runs in the same process: `compare` spawns a task using the same
engine with shared `JobRuntime` (cancellation flag + live progress), stores job
metadata in an in-memory map, and exposes job status, paged/filtered diffs,
explanations, report generation, connection listing and cancellation. All
request/response text and audit entries pass through credential scrubbing.

## Memory and concurrency model

- Per active partition: one Arrow batch from each side plus a decode buffer of
  at most `batch_size` rows, plus duplicate-group rows up to `max_group_size`.
- Active partitions: at most `parallelism`.
- Diff pipeline: bounded channel of `--channel-capacity` items; writer uses a
  `BufWriter`.
- Autocomplete statistics: `O(partitions)` in progress, report and checkpoint.
- Metadata caches: one `TableMeta` per referenced table.

Memory therefore does not grow with total table size (except for duplicate
groups, which are bounded by `max_group_size`, and the `LIMIT/OFFSET` fallback
which materializes one page per batch).
