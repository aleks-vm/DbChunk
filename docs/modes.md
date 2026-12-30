# Comparison modes

DbChunk supports three modes (`mode` in the plan or `--config`):

## `strict`

Strict mode is the source of truth for data differences.

- Every partition is streamed from both sides as key-ordered Arrow batches.
- The merge-join compares key sets and, for equal keys, compares every compare
  column after normalization/tolerance rules.
- **Hashes are never used for the final verdict.** There is no hash shortcut in
  strict mode.

The only hash-adjacent behaviour in strict mode is the `max_group_size`
safeguard for huge duplicate-key groups: when a group exceeds `max_group_size`
rows, DbChunk does not buffer it in memory and instead compares 64-bit multiset
hashes, emitting a `duplicate_mismatch` record with `severity: warning` when
they match (and `error` when they differ). This makes the approximation visible
in the output; raise `max_group_size` to compare the group exactly.

## `fast` (default)

Fast mode tries to skip partitions that are provably identical according to a
range hash and count.

For each partition range:

1. Compute `(COUNT(*), aggregate_hash)` for source and target over the key +
   compare columns, filtered to the partition range.
2. If both counts and hashes match → mark the partition `skipped` and stream no
   rows.
3. If counts or hashes differ → run the full strict merge-join for that
   partition. Hash mismatch is only a signal to look closer; all reported diff
   records come from the strict comparison.
4. If the hash function is unsupported/unavailable → log and record a warning,
   then run the partition in strict mode.

Hash implementations:

- **Same dialect (PostgreSQL ⇄ PostgreSQL)**: one SQL query per side computes
  `COUNT(*)` and a 128-bit `BIT_XOR` of two 64-bit `hashtextextended` values
  over a row text representation. The row projection includes key + compare
  columns in deterministic order, with `COALESCE(col::text, '\N')` joined by
  `|`. Note that because it hashes the SQL text representation, values that
  normalize to equal across types (for example numeric/string coercion or
  tolerance differences) are not equal in the hash — such partitions simply
  fail the filter and are compared strictly, never incorrectly skipped.
- **Cross dialect (PostgreSQL ⇄ MySQL/MariaDB)**: counts are computed in SQL
  on both sides and each side is streamed through the canonical
  `portable_hash`; the results are comparable across dialects.
- **MySQL/MariaDB native**: MySQL's `hash` delegates to `portable_hash`, and
  the default `count_and_hash` combines the SQL `COUNT(*)` with that portable
  hash. `HashResult::Unsupported` only occurs if a source reports the hash
  unsupported.
- **`precheck`**: the whole table is hashed with the same mechanism (no
  partitioning); see below.

Properties:

- False negatives are impossible (identical rows always produce equal
  count+hash), so fast mode never misses a real diff.
- False positives are theoretically possible due to hash collisions; a
  colliding partition is compared strictly, so the final diff output is still
  produced by strict comparison.
- Fast mode is a prefilter: for identical data, skipped partitions incur no
  row transfer on same-dialect SQL hashes; for differing data, partition(s)
  with differences are compared strictly.

## `precheck`

Precheck performs only the whole-table `(COUNT, hash)` comparison — no
partitioning, no merge-join, no diff records. It is intended for CI gates and
quick "are these two tables identical?" checks.

CLI behaviour:

```bash
dbchunk precheck --config plan.yaml
```

prints one JSON object to stdout:

```json
{"identical":true,"result":"match"}
```

Possible results:

| `result` | `identical` | Meaning |
| --- | --- | --- |
| `match` | `true` | Count and hash match on both sides. |
| `mismatch` | `false` | Count and/or hash differ. |
| `unsupported` | `null` | Hash not supported (with `reason` string). |

`dbchunk compare --config plan.yaml` with `mode: precheck` in the plan prints
the same JSON object instead of writing diffs. Running `precheck` on a plan with
another mode ignores the mode and performs the precheck.

Precheck is probabilistic for `match`: hash collisions are theoretically
possible (same caveat as fast mode). Use `mode: strict` for the authoritative
verdict.

## Choosing a mode

| Goal | Mode |
| --- | --- |
| Authoritative diff output for auditing/migration | `strict` (or `fast` when you want the same output faster — mismatching partitions still run strict) |
| Fast check of identical partitions before/while comparing | `fast` |
| CI gate / smoke check without diff records | `precheck` |
| Cross-dialect comparisons | `strict` or `fast` both work; `fast` uses the portable hash |
