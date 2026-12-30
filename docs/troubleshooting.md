# Troubleshooting

## Connections and fixtures

**`connection refused` on `localhost:5432` or `127.0.0.1:3306`**

Start the fixture databases:

```bash
docker compose up -d
docker compose ps        # wait for healthy
```

If you use existing containers from the development environment named `pg` and
`dbchunk-mysql`, start them with `docker start pg dbchunk-mysql`. Tests read
`DATABASE_URL` and `MYSQL_URL` to override the defaults:

```bash
export DATABASE_URL=postgresql://user:pass@host:5432/db
export MYSQL_URL=mysql://user:pass@host:3306/db
```

**`unsupported DSN scheme` / `missing scheme`**

Only `postgres://`, `postgresql://`, `mysql://` and `mariadb://` are accepted.
The error intentionally never echoes the DSN or credentials. Check the URL in
your plan; for MySQL include the database path (`.../testdb`).

**Authentication or SSL errors**

The binary is compiled without TLS features for SQLx. Use local sockets,
private networks, SSH tunnels/VPN, or a proxy for remote databases. Check
username/password/database and that the server accepts plaintext connections
from the client host.

**Cross-database warning**

`cross-database comparison: each side is read in its own REPEATABLE READ
snapshot...` appears whenever the source and target DSN strings differ (even
`localhost` vs `127.0.0.1` on the same server). Each partition is consistent,
but partitions are not captured in one global transaction across both sides;
concurrent writes between partition snapshots can appear as diffs. Pause writes
or run during a quiet window for authoritative comparisons.

**TLS/credentials in logs or errors**

Credentials are stored with `secrecy` and scrubbed in logs/reports/MCP; errors
from DSN scheme validation do not echo the DSN. If you see credentials in a
custom error path, report it. Never commit plans containing production
credentials.

## Plan and key issues

**`key column "..." not found in source/target table`**

Key/compare column names must match actual metadata. Column names are
case-sensitive in PostgreSQL; MySQL metadata returns actual column names from
`information_schema`. Check `schema` (PG) or DSN database (MySQL) too.

**`key column(s) [...] contain N NULL value(s) in ...`**

The key contains NULLs. Clean the data, use a non-null key, or set
`allow_null_key: true`. Note that `allow_null_key` only skips the check:
partition range predicates and key ordering still exclude rows with NULL keys,
and a warning is emitted. Such rows are not compared; validate them separately
(e.g. `SELECT COUNT(*) WHERE key IS NULL` on both sides).

**Duplicate keys**

Duplicate keys are handled inside the partition that contains the key. Because
partitioning uses key ranges, identical keys on both sides always land in the
same partition. Groups up to `max_group_size` rows are compared as multisets
(canonical JSON), emitting `duplicate_mismatch` for unmatched rows. Groups
larger than `max_group_size` are compared by 64-bit multiset hash; a matching
group still emits a `duplicate_mismatch` record with `severity: warning` (and
zero `error`-severity records), while unmatched rows are reported normally.
Raise `max_group_size` if you need exact comparison of huge groups or must avoid
hash summaries.

**String keys behave differently across databases / case collisions**

DbChunk orders PostgreSQL text keys with `COLLATE "C"` and MySQL text keys with
`CAST(col AS BINARY)`, so comparisons are byte-wise. MySQL primary keys on text
with a case-insensitive collation (e.g. default `utf8mb4_general_ci`) cannot
store both `'A'` and `'a'`; use a binary collation such as `utf8mb4_bin` for
text key columns. Partition boundaries for string keys rely on quantiles; if
the source is empty, target quantiles are used.

**`partitioning.boundaries must contain at least 2 values` / `must be strictly
increasing`**

`strategy: ranges` requires at least two boundary values in the key column's
type, strictly increasing. Values can be YAML integers for int keys, RFC3339
strings for timestamp keys, or strings for text keys. String boundaries are
converted to the discovered key column type (integer/timestamp/bytes/text);
a boundary of the wrong type is rejected. Boundaries outside the combined
min/max are ignored; if all boundaries are filtered out, a single partition
covers `[min, max]`.

**`partitioning.count must be > 0 for auto strategy`**

Set `partitioning.count` to a positive integer, or use `strategy: none`, or set
`mode: precheck`.

**Multi-column (composite) keys**

Supported. Ordering uses all key columns; SQL range predicates for partitions
use the first key column only. Ensure the first key column has good
selectivity/indexing if you rely on partitioning.

## Performance and timeouts

**`query timed out: count exceeded aggregate_timeout_ms=...`**

Aggregate queries (`COUNT`, `MIN/MAX`, `quantiles`, `hash`, index/NULL checks)
are bounded by `aggregate_timeout_ms` (default 30000 ms). Increase it for very
large tables or add/repair indexes on the key columns. Streaming cursors are
not affected by `aggregate_timeout_ms`.

**Server-side statement timeout**

`statement_timeout_ms` defaults to 0 (disabled) and applies per session (PG
`statement_timeout`; MariaDB `max_statement_time`, ignored on MySQL). Setting a
low value can cancel long streaming queries mid-partition. Keep 0 for long
streaming work and rely on `aggregate_timeout_ms` for aggregates.

**Warning: no index on key column**

`prepare` inspects indexes (`pg_index` / `information_schema.STATISTICS`). If no
index has the key column as its leading column, both sides sort on disk and ETA
performance degrades; create indexes on key columns. The warning is non-fatal.

**Cursor fallback warning / `DBCHUNK_FORCE_CURSOR_FALLBACK`**

If `DBCHUNK_FORCE_CURSOR_FALLBACK=1`/`true` is set (or a source is constructed
with `cursor_fallback: true`), streaming uses repeated `LIMIT ? OFFSET ?`
queries. This is slower (offsets rescan) and yields a warning. Unset the
variable to use streaming cursors.

**Partition failures and retries**

Each partition retries up to 3 times (100 ms, 200 ms, 400 ms backoff) only if no
diff record has been emitted for it yet. After retries, the partition is marked
`failed` with the error in `failed_partitions` and warnings; other partitions
continue. `resume` restarts `pending` and `in_progress` partitions, not
partitions already marked `failed` — fix the cause (e.g. timeout, dropped
connection, missing permission) and rerun or recreate the job.

**Skewed partitions / slow string key comparisons**

The auto partitioner rebalances ranges using NTILE quantiles when a partition
holds > 50% of rows. String keys use quantiles (or a single partition if
quantiles fail). For explicit `ranges`, choose boundaries based on data
distribution. `parallelism` controls concurrent partitions; each source pool
supports up to 16 connections.

## Resume and checkpoints

**`checkpoint plan_hash ... does not match current plan ...`**

The plan changed since the checkpoint was written. `plan_hash` covers tables,
schema, key, columns, mode, tolerances, partitioning and other settings (not
DSNs/credentials). Restore the original plan or start a new comparison.

**Resume output contains partial or missing records**

`resume` retains records only for partitions marked `done`, rewrites the output
file to drop records of unfinished partitions, derives the next `row_index`,
and reprocesses `pending`/`in_progress` partitions. Checkpoints are written
atomically (temp file + fsync + rename), so `checkpoint.json` should always be
valid JSON; stale `.tmp` files are ignored and cleaned up by subsequent writes.
If a partition was killed after writing some records but before being marked
done, those records are discarded on resume and regenerated, avoiding
duplicates. `row_index` may change for regenerated records.

**Checkpoint `last_key` and progress**

Checkpoints store per-partition status, diff count, matched count and last key.
Progress `rows_left`/`rows_right` and `matched_rows` reflect streamed partitions;
skipped fast-mode partitions contribute to `skipped_partitions` and do not add
row counts. Reports rebuilt from retained output recover diff breakdowns by
type/column/partition.

## Reports and output

**Report format not inferred / unsupported format**

Format is inferred from `.json`, `.md`/`.markdown`, `.html`/`.htm`; other
extensions default to JSON. `--report-format json|markdown|html` overrides.
Unsupported values cause an error. `--report-format` without `--report` has no
effect.

**`compare` stdout is `0` even though there are differences**

Check whether the plan has `mode: precheck` (prints JSON instead of count) or
whether `fast` mode skipped partitions — fast mode skips only when count and
hash match; mismatching partitions always fall back to strict comparison. Also
verify stdout vs stderr: logs go to stderr, only the diff count goes to stdout.
For authoritative diffs use `mode: strict`.

**Diff output file existing**

`compare` creates/replaces the output file for a fresh run, including when
`--checkpoint-dir` is supplied: a fresh checkpoint has no `done` partitions, so
old records are filtered out and new records are written from scratch. To
continue an interrupted job, use `dbchunk resume --checkpoint <dir>/checkpoint.json`
— only records of `done` partitions are kept, and `row_index` continues after
the highest retained index.

## MCP server

**HTTP 429 / JSON-RPC `-32029`**

Per-client rate limit exceeded (default 120 requests/minute). Send distinct
`x-dbchunk-client` headers per caller behind a proxy, wait for `Retry-After`
seconds, or raise/disable `--rate-limit`.

**`job ... not found`**

Jobs are stored in memory; restarting the server loses job entries. Output
files remain on disk. Re-run `compare`.

**Credentials appear missing/redacted in responses**

By design. `list_connections` returns redacted DSNs and error/report/audit
strings have known secrets, URL userinfo and password-like keys scrubbed. If you
need the actual DSN, read the connections file/plan locally.

**MCP bind/port issues**

Default bind is `127.0.0.1:8765`. In Docker Compose the MCP service binds
`0.0.0.0` inside the container and publishes `8765:8765`. Stop other processes
using the port or change `--port`.

## Docker and CI

**`docker compose up` starts databases but not dbchunk**

The `dbchunk` service is behind the `mcp`/`tools` profiles. Use
`docker compose --profile mcp up -d` or run one-off commands:

```bash
docker compose --profile tools run --rm dbchunk \
  compare --config /plans/docker-compose-plan.yaml --output /data/diffs.jsonl --report /data/report.md
docker compose --profile tools run --rm --entrypoint cat dbchunk /data/report.md
```

**`docker build` fails at `cargo build --locked`**

Ensure `Cargo.lock` is committed (it is tracked in the repository) and Docker
has network access to crates.io. The builder stage uses `rust:1-bookworm` and
does not copy `rust-toolchain.toml`, so it uses the image's stable toolchain.

**Tests fail in CI with database errors**

Ensure PostgreSQL 16 and MariaDB 11.4 service containers are healthy; fixtures
are created by the tests themselves (the service containers only need the
matching users/passwords/database from `ci.yml`: `postgres:pg` and
`root:mysql`/`testdb`). If a previous run left fixture tables with different
data, drop/recreate them or run the fixture SQL from `tests/fixtures/`.
`cargo test --test examples` validates the YAML examples and Compose file
without a database and needs no Python or Node tooling.

**Warnings in HTML/Markdown reports**

Reports include warnings for missing indexes, cursor fallback, cross-database
snapshot caveats, hash-unsupported fallbacks, `allow_null_key`, and failed
partitions. Warnings are informational: a failed partition is recorded in
`failed_partitions` (and the MCP `get_status` `failed` counter) while the other
partitions still run, the command exits 0, and the diff output is incomplete for
that partition. Check `failed_partitions` before trusting a report; fix the
underlying error and rerun the comparison. Hard setup failures (invalid plan,
unreachable database, bad credentials) return a non-zero exit status.
