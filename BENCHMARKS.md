# Benchmarks

This document records reproducible performance measurements for DbChunk. Numbers
are indicative only: database, network, storage and CPU limits dominate real
workloads. DbChunk streams `RecordBatch`es and uses memory proportional to
`batch_size` (plus bounded channels), never to the table size.

## Environment

- CPU: Intel Core i7-10510U @ 1.80 GHz (8 logical CPUs)
- OS: Linux 7.0.0 x86_64
- Rust: rustc 1.98.1, release profile (`lto = "thin"`, `codegen-units = 1`)
- Databases: PostgreSQL 16 and MariaDB 11.4 in local Docker containers over
  loopback
- Commit: `75874bd` (benchmark code added on top of `step-09`)

## In-memory micro-benchmarks (Criterion)

Run with:

```bash
cargo bench --bench throughput -- --noplot
```

| Benchmark | Median | Throughput | What it measures |
| --- | ---: | ---: | --- |
| `normalize_mixed_values_10k` | 9.36 ms | ~7.5 M comparisons/s | `TypeNormalizer::compare` on 70k mixed values (ints, decimals, floats, strings, timestamps, JSON) |
| `arrow/batch_from_rows_1k` | 122.1 µs | 8.19 Melem/s | Building a 1,000-row × 4-column Arrow `RecordBatch` from decoded values |
| `arrow/value_at_1k_x_4col` | 54.3 µs | 18.42 Melem/s | Extracting 4,000 typed values from an Arrow `RecordBatch` |
| `merge_join/50k_rows_10pct_changed` | 21.62 ms | 2.31 Melem/s | End-to-end merge-join + normalization over two key-sorted streams of 50k rows (1,000-row batches, 10% changed rows) |

Criterion measured 100 samples per benchmark with 3 s warm-up and ~5 s
measurement time. The merge-join benchmark includes channel hand-off between
the spawned worker and the diff consumer, key extraction, normalization and
diff-record construction.

## End-to-end CLI benchmarks

Setup: one 100,000-row table (`id int PRIMARY KEY`, `name text`,
`amount numeric(12,2)`, `f double precision`) replicated identically in
PostgreSQL 16 (`bench_src` / `bench_dst`) and MariaDB 11.4 (`bench_src`).
Plan: `mode: strict` (or `fast`), `partitioning: auto, count: 8`,
`batch_size: 5000`, `parallelism: 4`. Each command was run three times with a
warm OS page cache; the median wall-clock time of the `dbchunk` process is
shown (including connection setup, partitioning and shutdown).

| Command | Mode | Median wall time | Result |
| --- | --- | ---: | --- |
| PostgreSQL → PostgreSQL, identical tables | strict | 214 ms | 0 diffs |
| PostgreSQL → PostgreSQL, identical tables | fast | 171 ms | 0 diffs, all 8 partitions skipped by SQL hash |
| PostgreSQL → MariaDB, identical tables | strict | 210 ms | 0 diffs |
| PostgreSQL → MariaDB, identical tables | fast | 297 ms | 0 diffs, all 8 partitions skipped by portable hash |
| PostgreSQL → PostgreSQL precheck | precheck | 193 ms | `{"identical":true,"result":"match"}` |

Observations:

- Same-dialect `fast` mode and `precheck` use a single SQL aggregate query per
  partition/table (`COUNT(*)` + 128-bit XOR hash), so they avoid shipping rows.
- Cross-dialect `fast` mode/precheck cannot use non-portable SQL hash functions;
  it streams rows on both sides and computes a canonical, order-independent
  SHA-256-based hash. That is still faster than a full strict merge because it
  skips diff construction, but it is I/O-bound by design (297 ms vs 210 ms
  strict on a fully identical 100k table in this small test).
- Strict mode never trusts hashes for the final verdict; it always streams and
  compares normalized values.

Reproduce the CLI numbers with a release build:

```bash
cargo build --release
./target/release/dbchunk compare --config plan.yaml --output diffs.jsonl
./target/release/dbchunk precheck --config plan.yaml
```

## 50M-row verification (PostgreSQL 16.16)

Setup: two tables with `id bigint PRIMARY KEY`, `name text`,
`amount numeric(12,2)`, `payload text`; 50,000,000 and 49,999,510 rows
(5,511 / 5,516 MB). Generated with `generate_series(1, 50000000)`;
50,000 rows changed (`id % 1000 = 7`), 500 missing on the right
(`id % 100000 = 0`), 10 missing on the left. Host: 8 logical CPUs, 14 GB RAM,
DB in local Docker. Expected result: **50,510 diff records**.

Plan: `mode: strict`, 32 auto partitions, `batch_size: 10000`,
`parallelism: 8`, `aggregate_timeout_ms: 300000`.

| Run | Result | Wall time | Peak RSS |
| --- | --- | ---: | ---: |
| `strict`, differing tables | 50,510 diffs (32/32 partitions) | 76 s (first run 101 s) | 225 MiB |
| `fast`, identical copy | 0 diffs, 32/32 partitions skipped by hash | 74 s | 7.4 MiB |
| `precheck`, identical copy | `match` | 40 s | 7.7 MiB |
| `precheck`, differing tables | `mismatch` | 32 s | 7.6 MiB |

First-run/warm-run values share the same tables; OS page cache was not
dropped. `fast` and `precheck` memory stays flat because no rows are streamed.

### Head-to-head with archived data-diff

`datafold/data-diff` v0.11.2 (Python 3.11, archived 2024-05-17), run on the
same 50M tables and host:

```bash
data-diff postgresql://postgres:pg@localhost:5432/postgres big_src big_dst \
  -k id -c '%' --no-tracking --json [--threads 8] [--algorithm hashdiff]
```

| Tool / configuration | Wall time | Peak RSS |
| --- | ---: | ---: |
| DbChunk `strict`, 8 workers | 76 s (first 101 s) | 225 MiB |
| data-diff `joindiff`, default `--threads 1` | 137 s | 161 MiB |
| data-diff `joindiff`, `--threads 8` | 61 s (first 74 s) | 167 MiB |
| data-diff `hashdiff` | 902 s | 249 MiB |

Both produced the same 50,510 affected rows (data-diff JSON emits two lines per
updated row: 100,510 lines). `data-diff` compares exact values (no tolerances),
does full outer joins server-side for `joindiff`, and is unmaintained; DbChunk
currently supports only PostgreSQL and MySQL/MariaDB. With default data-diff
settings DbChunk is ~1.8× faster; with `--threads 8` data-diff `joindiff` is
~20% faster than DbChunk `strict`. DbChunk `fast`/`precheck` use 7–8 MiB RSS
and `precheck`/`fast` skip identical partitions entirely.

## Cross-dialect 50M-row verification (PostgreSQL → MariaDB)

PostgreSQL 16.16 `big_src` (50,000,000 rows, 5,511 MB) against MariaDB 11.4
`big_my_dst` (49,999,510 rows, 4,085 MB data) and identical `big_my_src`
(50,000,000 rows). MariaDB schema: `id BIGINT PRIMARY KEY`, `name TEXT`,
`amount DECIMAL(12,2)`, `payload CHAR(32)` with the same values. Expected
result: **50,510 diffs** (50,000 changed `amount`, 500 missing right,
10 missing left). Same host and plan as above (32 partitions, batch 10,000,
8 workers). Single run per configuration; OS page cache was not dropped.

| Run | Result | Wall time | Peak RSS |
| --- | --- | ---: | ---: |
| `strict`, PostgreSQL → MariaDB differing tables | 50,510 diffs (32/32 partitions) | 115.3 s | 234 MiB |
| `precheck`, identical tables | `match` | 150.4 s | 10.6 MiB |
| `fast`, identical tables | 0 diffs, 32/32 partitions skipped | 156.6 s | 43.2 MiB |

Cross-dialect `fast`/`precheck` stream both sides and compute a portable
canonical hash instead of relying on server-side SQL hash functions, so they
reduce diff-construction CPU/memory but remain I/O-bound. Each side is read in
its own `REPEATABLE READ` snapshot; concurrent writes between snapshots may
appear as diffs.

### Head-to-head with archived data-diff

`datafold/data-diff` v0.11.2 on the same differing 50M tables and host:

```bash
data-diff postgresql://postgres:pg@localhost:5432/postgres big_src \
  'mysql://root:mysql@127.0.0.1:3306/testdb' big_my_dst \
  --key-columns id --columns '%' --no-tracking --json --threads 8
```

For cross-database comparisons data-diff selects `hashdiff` automatically
(`joindiff` uses a server-side join and is same-database only).

| Tool / configuration | Wall time | Peak RSS |
| --- | ---: | ---: |
| DbChunk `strict`, 8 workers | 115.3 s | 234 MiB |
| data-diff `hashdiff`, `--threads 8` | 1219.3 s (20:19) | 263 MiB |

Both reported the same 50,510 affected rows (data-diff JSON emits 100,510
lines: 50,000 updated rows as `-`/`+` pairs plus 500 removed and 10 added).
DbChunk is ~10.6× faster on this cross-dialect 50M workload.

## Memory

- Per worker: one `RecordBatch` from each side plus a buffer of at most
  `batch_size` decoded rows.
- Global: bounded `mpsc` channels (`channel_capacity`) between scheduler,
  workers and the JSONL writer, so a slow disk applies backpressure rather than
  growing memory.
- Reports and checkpoints are O(partitions), not O(rows).
