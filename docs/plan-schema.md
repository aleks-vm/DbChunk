# Plan schema

A plan is a YAML document (JSON is also accepted by MCP `compare`'s inline
`plan` argument) describing the two endpoints and comparison settings. Example:

```yaml
source:
  dsn: postgresql://postgres:pg@localhost:5432/postgres
  schema: public
  table: t1
target:
  dsn: mysql://root:mysql@127.0.0.1:3306/testdb
  table: my_t2
key: [id]
columns: "*"
mode: strict
tolerances:
  float_abs: 1e-6
  float_rel: 1e-9
  decimal_scale: 6
  timestamp_tz: UTC
  string_trim: false
  null_equals_empty: false
partitioning:
  strategy: auto
  count: 16
  boundaries: []
batch_size: 5000
parallelism: 4
max_group_size: 10000
allow_null_key: false
statement_timeout_ms: 0
aggregate_timeout_ms: 30000
```

Unknown fields are ignored by serde. Missing fields use the defaults listed
below.

## `source` / `target` (required)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `dsn` | string | yes | Connection URL. Scheme selects the backend: `postgres://` / `postgresql://` → PostgreSQL; `mysql://` / `mariadb://` → MySQL/MariaDB. The DSN is held as `SecretString` and redacted from `Debug`, logs, reports, MCP responses and audit logs. |
| `table` | string | yes | Table name (non-empty). Quoted as an identifier and validated against metadata. |
| `schema` | string | no | PostgreSQL schema or MySQL database. When omitted, PostgreSQL uses `current_schema()` and MySQL uses `DATABASE()` (the database in the DSN). |

DSN scheme errors never echo the DSN and the error never includes credentials.
Unsupported schemes (e.g. `oracle://`) and strings without `://` are rejected
during `prepare`. For MySQL, include the database in the DSN path
(`mysql://user:pass@host:3306/dbname`). For PostgreSQL, the DSN may include
`sslmode`/options accepted by SQLx, but this build has no TLS feature compiled
in.

## `key` (required)

Non-empty array of column names forming the comparison key, e.g. `[id]` or
`[tenant_id, id]`. Every key column must exist on both sides. Rows are streamed
ordered by all key columns; range partitioning/pruning predicates use the first
key column. Supported key types: integers, binary-ordered text/string,
timestamps (and dates coerced to strings by `KeyValue`). Key values must not be
NULL unless `allow_null_key: true` is set; with the default `false`, `prepare`
fails with an error naming the offending side and count.

> `allow_null_key: true` only skips the pre-flight NULL check (useful when NULL
> detection is unavailable). Range predicates and ordering still exclude rows
> whose key contains NULL, and a warning is emitted; such rows must be validated
> separately.

## `columns`

Either the string `"*"` (default) or a list of column names (canonicalized
`[a, b]` in YAML, serialized as a JSON array). With `"*"`, all source columns
except key columns are compared, in source table order. With a list, exactly
those columns are compared; each must exist on both sides. Key columns are
always streamed even if omitted from `columns`.

## `mode`

| Value | Default | Behaviour |
| --- | --- | --- |
| `fast` | **yes** | Per-partition COUNT + hash filter; equal partitions skipped, unequal/unsupported partitions compared strictly. |
| `strict` | | Always stream and compare every partition row by row. |
| `precheck` | | Only whole-table COUNT + hash; the CLI `compare` command prints the precheck JSON instead of writing diffs. Not accepted by the MCP `compare` tool (use `fast`/`strict` there). |

See [modes.md](modes.md).

## `tolerances`

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `float_abs` | float ≥ 0 | `1e-6` | Absolute tolerance for float comparisons. |
| `float_rel` | float ≥ 0 | `1e-9` | Relative tolerance; allowed difference is `max(float_abs, float_rel * max(|a|, |b|))`. |
| `decimal_scale` | integer ≥ 0 | `6` | Both decimal values are rescaled to this many fractional digits before exact comparison. Differences beyond this scale are reported as changed. |
| `timestamp_tz` | string | `"UTC"` | Accepted for compatibility; timezone-aware timestamps are normalized to UTC when decoded. Keep `UTC`. Naive vs timezone-aware timestamps produce `type_mismatch`. |
| `string_trim` | bool | `false` | Trim leading/trailing whitespace before comparing strings. |
| `null_equals_empty` | bool | `false` | Treat SQL NULL and empty string `""` as equal. |

Details of normalization/coercion are in [architecture.md](architecture.md) and
`src/normalize/mod.rs`. Key rules:

- Integers and decimals compare numerically (decimal/int promote to decimal).
- Floats compare with `float_abs`/`float_rel`; NaN equals NaN, NaN vs non-NaN
  is a diff.
- Strings compare byte-wise after optional trimming.
- JSON/JSONB values compare canonically (object keys sorted, no whitespace);
  JSON string vs text attempts to parse the string as JSON.
- Timestamps are compared as instants; date and time compare component-wise.
- Binary values compare byte-for-byte.
- Strings can coerce to int/float/decimal/bool/timestamp/date when compared to
  that type (`"42"` vs `42`, `"true"`/`"1"` vs `true`, RFC3339 timestamp, etc.);
  failed coercion yields `type_mismatch`.

## `partitioning`

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `strategy` | `auto` \| `ranges` \| `none` | `auto` | Partitioning strategy. |
| `count` | integer | `16` | Target partition count for `auto` (must be > 0 for non-precheck plans). |
| `boundaries` | array of key values | `[]` | Explicit boundaries for `ranges`; must contain at least 2 values and be strictly increasing. Values use the key column type: integers for int keys, RFC3339 strings for timestamps, strings for text. |

Behaviour:

- `auto`: integer/timestamp keys are split into equal-width ranges between the
  combined source/target min and max (respecting `count`). If a partition holds
  > 50% of rows on either side, NTILE quantiles are used to rebalance. String
  keys fall back to NTILE quantiles (or a single partition if quantiles are
  unavailable).
- `ranges`: boundaries outside the data min/max are ignored; partitions are
  `[b_i, b_{i+1})` and the last partition is inclusive of its upper bound. If
  the data range does not overlap any pair of boundaries, a single inclusive
  partition covers `[min, max]`.
- `none`: one inclusive partition `[min, max]`. Empty tables produce zero
  partitions.

Each partition is processed as `key >= from AND key < to` (or `<= to` for the
final inclusive partition), with the first key column used in the SQL predicate.

## Execution settings

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `batch_size` | usize > 0 | `5000` | Rows per Arrow `RecordBatch` and decode buffer size. Controls per-worker memory. |
| `parallelism` | usize > 0 | `4` | Maximum concurrent partition workers. |
| `max_group_size` | usize > 0 | `10000` | Maximum duplicate-key group rows held in memory. Larger groups are summarized via multiset hash with a warning record. |
| `allow_null_key` | bool | `false` | Skip pre-flight NULL-key rejection (see caveat above). |
| `statement_timeout_ms` | integer | `0` (disabled) | Server-side statement timeout. PostgreSQL sets `statement_timeout` per session; MariaDB attempts `SET SESSION max_statement_time` (other MySQL servers ignore it). 0 disables it, recommended for long streaming queries. |
| `aggregate_timeout_ms` | integer | `30000` | Client-side timeout for aggregate queries (`count`, `minmax`, `quantiles`, `hash`, `count_and_hash`, `has_index`, `null_key_count`). Must be ≥ 1 effectively (values below 1 are clamped to 1). Streaming cursors are not subject to this timeout. |

## Validation rules

`Plan::validate()` rejects:

- empty `key`;
- empty `source.table` or `target.table`;
- `batch_size == 0`, `parallelism == 0`, `max_group_size == 0`;
- `partitioning.strategy == auto` with `partitioning.count == 0` for modes
  other than `precheck`;
- `partitioning.strategy == ranges` with fewer than 2 `boundaries`;
- negative `float_abs` or `float_rel`.

Additional validation happens in `prepare`/`partitioner`:

- DSN scheme supported (credentials never echoed on error);
- both tables exist and have metadata;
- key columns exist on both sides; compare columns exist on both sides;
- NULL keys rejected unless `allow_null_key: true`;
- `ranges` boundaries strictly increasing (error from partitioner).

## Plan hash

`plan.plan_hash()` is SHA-256 over JSON serialization of the plan with both
`dsn` fields replaced by empty strings. It is stored in checkpoints and reports
and used to reject resuming a checkpoint with a modified plan. Credentials are
never part of the hash.
