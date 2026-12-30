# Diff JSONL format and reports

## Diff record (`DiffRecord`)

`compare` writes one JSON object per line (JSON Lines) to `--output`
(default `diffs.jsonl`). Each record has the following fields:

| Field | Type | Description |
| --- | --- | --- |
| `partition` | integer | Partition id (0-based) that produced the record. |
| `key` | array | Key values in key-column order. KeyValue serializes as a number (int), string, RFC3339 timestamp string, or byte array. |
| `column` | string \| null | Column name for `changed`/`type_mismatch`; `null` for row-level records (`missing_left`, `missing_right`, duplicate mismatch). |
| `left` | value \| null | Source value (for changed/type mismatch), source row values as JSON array (for missing_right/duplicate source rows), or `null` when not applicable. |
| `right` | value \| null | Target value / target row values / `null`. |
| `diff_type` | string | One of `changed`, `missing_left`, `missing_right`, `duplicate_mismatch`, `type_mismatch`. |
| `explanation` | string | Human-readable reason (tolerance details, coercion, missing-row text, etc.). |
| `severity` | string | `error`, `warning` or `info`. Most diffs are `error`; a duplicate group over `max_group_size` that matches by multiset hash is emitted as `warning`. |
| `row_index` | integer | Globally unique sequential index for addressing records (also used by MCP `explain_diff`). |

Example record (changed decimal):

```json
{"partition":1,"key":[1100],"column":"amount","left":"1.00","right":"1.01","diff_type":"changed","explanation":"numeric difference 0.01 (0.9901%) exceeds tolerance scale 2 (left 1.00, right 1.01)","severity":"error","row_index":0}
```

Missing row records put the full non-key row (in `columns` order) into a JSON
array:

```json
{"partition":0,"key":[5],"column":null,"left":["name_5","0.05",1.0],"right":null,"diff_type":"missing_right","explanation":"row present in source but missing on target","severity":"error","row_index":0}
{"partition":3,"key":[99999],"column":null,"left":null,"right":[null,"1.00",1.0],"diff_type":"missing_left","explanation":"row present in target but missing in source","severity":"error","row_index":51}
```

### Value serialization

`Value` is an untagged enum; JSON representation depends on the value type:

| Value variant | JSON |
| --- | --- |
| Null | `null` |
| Bool | `true` / `false` |
| Int | number |
| Float | number (finite values; NaN handled in comparison only) |
| Decimal | string preserving scale, e.g. `"1.00"` |
| String | string |
| Timestamp | RFC3339 string in UTC; expected SQL type (e.g. `"2024-01-02T03:04:05Z"`) |
| NaiveTimestamp | ISO local date-time string, e.g. `"2024-01-02T03:04:05"` |
| Date | `"YYYY-MM-DD"` |
| Time | `"HH:MM:SS[.ffffff]"` |
| Json | inline JSON value (canonicalized only for comparison, not rewritten in records) |
| Bytes | array of byte integers, e.g. `[222,173,190,239]` |

### Diff types

- **`changed`** — key exists on both sides but a compare column differs.
  `column` names it; `left`/`right` hold the values; `explanation` describes
  the difference (integer, string, numeric tolerance, float tolerance, JSON,
  timestamp, boolean, date/time, binary, or NULL vs value).
- **`type_mismatch`** — values cannot be meaningfully compared (e.g. string
  not coercible to the other side's type, timezone-aware vs naive timestamp).
  `column` is set and `left`/`right` are the original values.
- **`missing_right`** — key exists in source (left) but not target (right).
  `left` is a JSON array of the source row's compare values; `right` is null.
- **`missing_left`** — key exists in target but not source. `right` is a JSON
  array of target row values; `left` is null.
- **`duplicate_mismatch`** — key has multiple rows on at least one side and the
  multisets differ, or a group exceeded `max_group_size` and was summarized by
  multiset hash. For unmatched rows, `left` or `right` holds the row's values
  as a JSON array.

### Ordering

Records are written as workers emit them: there is no global sort. Within a
partition, records follow key order (and column order within a row). Across
partitions, order depends on parallelism; `row_index` is unique and increasing
in write order. Sort by partition/key if you need a stable order.

### Compact output and reports

Diff records are compact JSON (one line each). Reports are separate files
produced via `--report <path>` (or MCP `generate_report`):

- **JSON** (`.json` or default): pretty-printed `Report` with `job_id`,
  `plan_hash`, timestamps, `summary` (`total_partitions`, `done_partitions`,
  `skipped_partitions`, `failed_partitions`, `pending_partitions`, `rows_left`,
  `rows_right`, `matched_rows`, `diffs_total`, `identical`,
  `elapsed_seconds`), `by_column`, `by_type`, `by_partition`,
  `failed_partitions`, `skipped_partitions`, `warnings`.
- **Markdown** (`.md`/`.markdown`): headings and tables, pipes escaped.
- **HTML** (`.html`/`.htm`): standalone escaped HTML page with summary and
  breakdown tables (no scripts).

`identical` is `true` only when `diffs_total == 0`. Reports never contain
credentials or DSNs; warnings include operational notes such as missing
indexes, cursor fallback, cross-database snapshot caveats and hash fallback.
