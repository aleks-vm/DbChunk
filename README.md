# DbChunk

Deterministic, streaming table comparator for PostgreSQL and MySQL/MariaDB.

DbChunk compares two tables (same database or across PostgreSQL ⇄ MySQL/MariaDB),
streams both sides as Arrow `RecordBatch`es, and writes one JSONL record per
difference. It is built for large tables: memory usage is `O(batch_size)`,
not `O(table_size)`, and results are deterministic for a given data snapshot
and plan.

## Highlights

- **Two SQL backends**: PostgreSQL (`postgres://`, `postgresql://`) and
  MySQL/MariaDB (`mysql://`, `mariadb://`), including cross-dialect comparisons.
- **Three modes**: `strict` (always streams and compares normalized values),
  `fast` (partition-level COUNT + hash prefilter, automatic strict fallback on
  mismatch), and `precheck` (whole-table COUNT + hash only).
- **Streaming merge-join**: key-ordered Arrow batches, duplicate-key groups,
  composite keys, bounded backpressure channels, no full-table load.
- **Automatic or explicit partitioning**: integer/timestamp range splits,
  NTILE quantile rebalancing for skewed/string keys, or user-supplied ranges.
- **Normalization & tolerances**: typed comparisons for ints, floats, decimals,
  strings, timestamps, dates, times, booleans, JSON and bytes, with numeric
  tolerances and cross-type coercion.
- **Crash-safe resume**: atomic checkpoints (`temp file + fsync + rename`) with
  a plan hash; interrupted jobs resume without duplicating diff records.
- **Reports**: JSON, Markdown and standalone HTML from the same progress model.
- **MCP server**: JSON-RPC 2.0 over HTTP (`POST /mcp`) with seven tools,
  asynchronous jobs, cooperative cancellation, per-client rate limiting, JSONL
  audit log and credential scrubbing.
- **Safe by construction**: SQL uses bind variables only, identifiers come from
  validated metadata and are quoted, DSNs are held with `secrecy`, and
  credentials never appear in logs, errors, reports or MCP responses.
- **Single static-ish binary**: no Python/Node runtime required; only Rust
  (stable) to build.
- **Verified at 50M rows, same- and cross-dialect**: strict diffs in 76–115 s
  at ~225–234 MiB RSS; `fast`/`precheck` handle identical 50M tables at
  7–43 MiB RSS ([BENCHMARKS.md](BENCHMARKS.md)).

## Requirements

- Rust stable (see `rust-toolchain.toml`; `rustfmt` and `clippy` components)
- Docker + Docker Compose (optional, for the fixture databases, tests and
  container image)

## Quick start

### 1. Start the fixture databases

The repository ships PostgreSQL and MariaDB fixtures used by the tests and
examples:

```bash
docker compose up -d      # postgres on :5432, mariadb on :3306
```

The compose file loads `tests/fixtures/init.sql` and
`tests/fixtures/mysql_init.sql` on first start. Connection strings:

- PostgreSQL: `postgresql://postgres:pg@localhost:5432/postgres`
- MariaDB/MySQL: `mysql://root:mysql@127.0.0.1:3306/testdb`

> If you already run PostgreSQL/MariaDB locally (or started containers named
> `pg` / `dbchunk-mysql`), the tests and examples use those same credentials and
> ports. Use `DATABASE_URL` and `MYSQL_URL` to point the tests elsewhere.

### 2. Build

```bash
cargo build --release
# binary at target/release/dbchunk
```

### 3. Compare tables

The fixtures contain `t1` (source) and `t2` (target) in PostgreSQL with exactly
102 differences: 100 changed `amount` values, 1 row missing on the right
(`id = 5`), and 1 row missing on the left (`id = 99999`).

```bash
./target/release/dbchunk compare --config examples/plan.yaml --output diffs.jsonl
# stdout: 102
# diffs.jsonl: 102 JSON Lines records
```

More examples:

| Example | What it shows | Expected stdout |
| --- | --- | --- |
| `examples/plan.yaml` | PostgreSQL ⇄ PostgreSQL, strict mode | `102` |
| `examples/postgres_to_mysql.yaml` | PostgreSQL `t1` ⇄ MariaDB `my_t2`, strict mode | `102` |
| `examples/mysql_to_mysql.yaml` | MariaDB ⇄ MariaDB, strict mode | `102` |
| `examples/fast_mode.yaml` | Identical tables, fast hash prefilter | `0` |
| `examples/precheck.yaml` | Whole-table COUNT + hash precheck | `{"identical":true,"result":"match"}` |
| `examples/ranges_and_tolerances.yaml` | Explicit ranges, columns and tolerances | `102` |
| `examples/columns_subset.yaml` | Compare only `amount` | `102` |

```bash
./target/release/dbchunk precheck --config examples/precheck.yaml
./target/release/dbchunk compare \
  --config examples/plan.yaml \
  --output diffs.jsonl \
  --report report.html
./target/release/dbchunk compare \
  --config examples/plan.yaml \
  --output diffs.jsonl \
  --report report.json \
  --checkpoint-dir checkpoints
./target/release/dbchunk resume \
  --checkpoint checkpoints/checkpoint.json \
  --config examples/plan.yaml \
  --output diffs.jsonl \
  --report report.md
```

### 4. Run the MCP server

```bash
./target/release/dbchunk mcp --connections examples/mcp_connections.yaml
# listening on http://127.0.0.1:8765/mcp (logs on stderr)
```

```bash
curl -s http://127.0.0.1:8765/health
curl -s -X POST http://127.0.0.1:8765/mcp \
  -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}'
```

See [docs/mcp.md](docs/mcp.md) for the protocol, tools, audit log and security
notes.

## CLI reference

```
dbchunk compare  --config <PLAN> [--output <JSONL>] [--report <FILE>]
                 [--report-format json|markdown|html]
                 [--checkpoint-dir <DIR>] [--channel-capacity <N>]
dbchunk precheck --config <PLAN>
dbchunk resume   --checkpoint <CHECKPOINT_JSON> --config <PLAN>
                 [--output <JSONL>] [--report <FILE>]
                 [--report-format json|markdown|html]
                 [--channel-capacity <N>]
dbchunk mcp      [--port <PORT>] [--bind <IP>] [--connections <YAML>]
                 [--audit-log <JSONL>] [--rate-limit <N>]
```

- `compare` writes diff records to `--output` (default `diffs.jsonl`) and prints
  the total diff count to **stdout**. If the plan has `mode: precheck`, it
  behaves like `precheck` and prints the JSON verdict instead.
- `precheck` prints one JSON object to stdout:
  `{"identical":true,"result":"match"}`,
  `{"identical":false,"result":"mismatch"}` or
  `{"identical":null,"reason":"...","result":"unsupported"}`.
- Logs always go to **stderr**, so stdout stays machine-readable. Set
  `RUST_LOG=debug|info|warn|error` (default `info`) and
  `DBCHUNK_LOG_FORMAT=json` for JSON logs (release builds default to JSON).
- Report format is inferred from the report extension (`.json`, `.md`/`.markdown`,
  `.html`/`.htm`), defaulting to JSON; `--report-format` overrides it.
- `--channel-capacity` (default `1024`) bounds the in-memory diff queue between
  workers and the JSONL writer.
- `mcp` defaults: bind `127.0.0.1:8765`, rate limit `120` requests/minute per
  client (`0` disables).

### Environment variables

| Variable | Purpose |
| --- | --- |
| `RUST_LOG` | Tracing filter (`info` by default). |
| `DBCHUNK_LOG_FORMAT` | `json` forces JSON logs on stderr. |
| `DBCHUNK_FORCE_CURSOR_FALLBACK` | `1`/`true` forces `LIMIT/OFFSET` pagination instead of cursors on both backends. |
| `DBCHUNK_MCP_CONNECTIONS` | Default connections YAML for `dbchunk mcp` when `--connections` is omitted. |
| `DBCHUNK_MCP_AUDIT_LOG` | Default audit log path when `--audit-log` is omitted. |
| `DATABASE_URL` / `MYSQL_URL` | Only used by the integration test suite to locate PostgreSQL/MariaDB. |

## Plan configuration

Plans are YAML (JSON is also accepted by the MCP `plan` argument). Minimal
example:

```yaml
source:
  dsn: postgresql://postgres:pg@localhost:5432/postgres
  schema: public          # optional; defaults to current schema/database
  table: t1
target:
  dsn: mysql://root:mysql@127.0.0.1:3306/testdb
  table: my_t2
key: [id]
columns: "*"              # "*" = all non-key columns, or an explicit list
mode: strict              # fast (default) | strict | precheck
tolerances:
  float_abs: 1e-6
  float_rel: 1e-9
  decimal_scale: 6
  timestamp_tz: UTC
  string_trim: false
  null_equals_empty: false
partitioning:
  strategy: auto          # auto (default) | ranges | none
  count: 16               # default 16 for auto
  boundaries: []          # required for ranges (>= 2 strictly increasing values)
batch_size: 5000
parallelism: 4
max_group_size: 10000
allow_null_key: false
statement_timeout_ms: 0   # server-side timeout; 0 disables (recommended)
aggregate_timeout_ms: 30000
```

Full field reference, validation rules and boundary formats:
[docs/plan-schema.md](docs/plan-schema.md).

## Modes

| Mode | What it does | Final verdict source |
| --- | --- | --- |
| `strict` | Streams and merge-joins every partition, comparing normalized values. | Row-by-row comparison. |
| `fast` | Per partition: SQL/portable `COUNT` + hash. Equal → partition skipped. Different or hash unsupported → automatic strict comparison of that partition. | Strict comparison for every mismatching partition; hashes are only a skip filter. |
| `precheck` | Whole-table `COUNT` + hash only; no rows streamed for same-dialect sources. | Hash only (explicitly probabilistic). |

Cross-dialect hashing uses a canonical, row-order-independent SHA-256-based
portable hash over typed values, so PostgreSQL ⇄ MySQL fast mode works. Strict
mode never trusts hashes for a mismatch verdict. Details and guarantees:
[docs/modes.md](docs/modes.md).

## Outputs

- **Diff JSONL** — one `DiffRecord` per changed column or missing row; see
  [docs/diff-format.md](docs/diff-format.md).
- **Reports** — JSON, Markdown, HTML summarising partitions, diffs by type,
  column and partition, matched rows, warnings and timings.
- **Checkpoints** — atomic type-tagged JSON (`checkpoint.json`) listing every
  partition's status, bounds, diff count, matched count and last key. Resume
  validates `plan_hash` (plan contents without credentials) and discards diff
  records of unfinished partitions before restarting them. `--checkpoint-dir`
  starts a fresh checkpointed run; use `resume --checkpoint
  <dir>/checkpoint.json` to continue an interrupted job.
- **MCP jobs** — live progress counters, paged/filtered diff access, per-record
  explanations, report generation, cancellation and a sanitized JSONL audit log.

## Architecture

```
plan YAML ──► engine::prepare ──► PostgreSQL / MySQL sources (Arrow batches)
                    │
                    ▼
              Partitioner ──► pending partitions
                    │
                    ▼
        Scheduler (bounded parallelism, retries, cancel, checkpoints)
           ├─ fast/precheck: COUNT + hash filter
           └─ strict fallback: streaming merge-join (Arrow batch cursors)
                    │
                    ▼ bounded mpsc (backpressure)
             JSONL writer ──► diffs.jsonl
                    │
                    ▼
        Progress ──► Reports (JSON / Markdown / HTML) / MCP tools
```

Memory is bounded by `parallelism × O(batch_size)` plus the bounded
`--channel-capacity` queue; reports and checkpoints are `O(partitions)`. See
[docs/architecture.md](docs/architecture.md) for module-level details, and
[docs/troubleshooting.md](docs/troubleshooting.md) for common failure modes.

## Security notes

- SQL statements are built only from quoted identifiers (from validated
  metadata/boundaries) and bind variables; values are never interpolated.
- DSNs are stored in `secrecy::SecretString`, redacted from `Debug` output,
  MCP responses and audit logs, and stripped from the checkpoint `plan_hash`.
- MCP tool arguments and error strings pass through credential scrubbing;
  `list_connections` returns redacted DSNs only.
- The MCP server has no built-in authentication: bind it to loopback (default)
  or place it behind an authenticated reverse proxy (and consider its
  per-client rate limit, default 120 req/min).
- Database connections are compiled without TLS support in this build; use a
  trusted network, SSH tunnel or VPN for remote databases.
- The sample credentials in `examples/` and `docker-compose.yml` are for local
  fixtures only.

## Testing and CI

```bash
docker compose up -d
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo bench --bench throughput -- --noplot
docker build -t dbchunk:local .
```

Database-backed tests use `DATABASE_URL` (default
`postgresql://postgres:pg@localhost:5432/postgres`) and `MYSQL_URL` (default
`mysql://root:mysql@127.0.0.1:3306/testdb`), create their own fixture tables and
serialize per binary. `cargo test` runs all unit, integration and doc tests.

GitHub Actions (`.github/workflows/ci.yml`) runs formatting, Clippy, tests with
PostgreSQL 16 and MariaDB 11.4 service containers, a benchmark compile check,
the Docker build and compose config validation. Pushing a `v*` tag triggers
`.github/workflows/release.yml`, which builds and publishes the release binary
with SHA-256 checksums.

See [BENCHMARKS.md](BENCHMARKS.md) for Criterion micro-benchmarks, end-to-end
CLI measurements, 50M-row verification and the data-diff comparison.

## Repository layout

```
src/                    Rust library + CLI
  source/               Source trait, PostgreSQL and MySQL/MariaDB backends
  worker/               Partitioner, hash filter, merge-join, scheduler
  normalize/            Value normalization and comparison rules
  output/               JSONL writer and JSON/Markdown/HTML reports
  mcp/                  MCP JSON-RPC server, jobs, rate limit, audit log
  engine.rs             Shared job orchestration, checkpoint and resume logic
  checkpoint.rs         Atomic checkpoint model/IO
  plan.rs               Plan schema, validation, plan hash, secret serde
  diff.rs               KeyValue/Value/DiffRecord/JSONL shape
benches/                Criterion throughput benchmarks
examples/               Ready-to-run YAML plans and MCP connection files
docs/                   Architecture, plan schema, modes, MCP, diff format, troubleshooting
tests/                  Integration tests + PostgreSQL/MySQL fixture SQL
ui/                     Optional Tauri v2 desktop UI (static web assets + Rust shell)
.github/workflows/      CI (fmt, clippy, tests, bench build, Docker) and release workflows
BENCHMARKS.md           Performance methodology and measured results
Dockerfile              Multi-stage non-root runtime image
docker-compose.yml      PostgreSQL 16 + MariaDB 11.4 fixtures + optional MCP service
```

## UI

An optional Tauri v2 desktop UI lives under `ui/`: static HTML/CSS/JS in
`ui/web` (no Node/Python build step) talking JSON-RPC 2.0 to a running
`dbchunk mcp` server through a small Rust command in `ui/src-tauri`. It covers
plan load/save/reset, server check, redacted connection listing, async
comparison with polling/progress/warnings/errors, cancellation, paged and
filtered diffs with `explain_diff`, and report generation. See
[ui/README.md](ui/README.md) for build prerequisites and usage.

The Tauri shell (Tauri 2.13.1, locked in `ui/src-tauri/Cargo.lock`) is built,
linted and unit-tested in the `ui` CI job, and has been verified locally with
the native window on Linux/X11 plus a headless-browser end-to-end pass over
both the `fetch` and Tauri `invoke` transports. All UI functionality is also
available through the CLI and the MCP server directly; see
[docs/mcp.md](docs/mcp.md) for the API.

## License

MIT
