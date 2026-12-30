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

## Memory

- Per worker: one `RecordBatch` from each side plus a buffer of at most
  `batch_size` decoded rows.
- Global: bounded `mpsc` channels (`channel_capacity`) between scheduler,
  workers and the JSONL writer, so a slow disk applies backpressure rather than
  growing memory.
- Reports and checkpoints are O(partitions), not O(rows).
