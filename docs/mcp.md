# MCP server

DbChunk embeds an MCP-compatible JSON-RPC 2.0 server over HTTP. It exposes the
same comparison engine as the CLI as asynchronous jobs with status, paged diff
access, explanations, reporting, connection listing and cancellation.

## Starting the server

```bash
dbchunk mcp \
  --bind 127.0.0.1 \
  --port 8765 \
  --connections examples/mcp_connections.yaml \
  --audit-log audit.jsonl \
  --rate-limit 120
```

| Flag | Default | Description |
| --- | --- | --- |
| `--bind` | `127.0.0.1` | Listen address. Keep loopback unless you put an authenticated proxy in front. |
| `--port` | `8765` | TCP port. `0` selects an ephemeral port (useful for tests/library use). |
| `--connections` | `$DBCHUNK_MCP_CONNECTIONS` | YAML file of named connections. |
| `--audit-log` | `$DBCHUNK_MCP_AUDIT_LOG` | Append JSONL audit events to this file (also emitted via tracing on stderr). |
| `--rate-limit` | `120` | Requests per client per 60-second window; `0` disables limiting. |

The process prints `dbchunk MCP server listening on http://<addr>/mcp` to
stderr. The server runs until terminated.

### Endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/mcp` or `/` | JSON-RPC 2.0 request (object or batch array) with `Content-Type: application/json`. |
| `GET` | `/health` | Returns `{"status":"ok","name":"dbchunk","version":"0.1.0"}`. |

Request body limit is 2 MiB. Notifications (requests without `id`, e.g.
`notifications/initialized`) return HTTP `202 Accepted` with an empty body.
Batch requests return a JSON array (or 202 if all items are notifications).
Malformed JSON returns JSON-RPC parse error `-32700` (HTTP 200).

### Rate limiting

Requests are keyed per client by the `x-dbchunk-client` header if present,
otherwise the first address in `x-forwarded-for`, otherwise the shared key
`"default"`. Over-limit requests receive HTTP `429 Too Many Requests` with a
`Retry-After` header (seconds) and JSON body:

```json
{"jsonrpc":"2.0","id":null,"error":{"code":-32029,"message":"rate limit exceeded"}}
```

Clients sharing `"default"` share one budget; send `x-dbchunk-client` per
caller (e.g. from a reverse proxy) to isolate budgets.

## Protocol

Supported methods:

- `initialize` — returns `protocolVersion` (echoes requested version, default
  `2025-03-26`), `capabilities.tools` and `serverInfo`.
- `notifications/initialized` (and any notification) — accepted, no response.
- `ping` — returns `{}`.
- `tools/list` — returns the seven tool definitions with JSON schemas.
- `tools/call` — invokes a tool; tool failures are returned as MCP results with
  `isError: true` and a text message (sanitized of credentials).

JSON-RPC errors: `-32700` parse error, `-32600` invalid request (e.g. empty
batch), `-32601` method not found, `-32602` invalid params/unknown tool,
`-32029` rate limited.

## Tools

### `compare`

Start an asynchronous comparison job. Provide exactly one of `config_path` or
`plan`:

| Argument | Type | Description |
| --- | --- | --- |
| `config_path` | string | Path to a plan YAML file (read by the server process). |
| `plan` | string \| object | Inline plan as a YAML string or JSON object. |
| `output` | string | Diff JSONL output path. Defaults to a temporary file under `<tmp>/dbchunk-mcp/<job_id>.jsonl`. |
| `report` | string | Optional report path written when the job completes. Format inferred from extension unless `report_format` is set. |
| `report_format` | `json` \| `html` \| `markdown` | Optional explicit report format. |
| `checkpoint_dir` | string | Optional directory for `checkpoint.json` checkpoints. |

Returns immediately:

```json
{
  "job_id": "uuid",
  "status": "queued",
  "plan_hash": "sha256-hex",
  "source_table": "t1",
  "target_table": "t2",
  "output": "/tmp/dbchunk-mcp/<job_id>.jsonl",
  "report": null
}
```

The job runs in the background through `engine::prepare` and
`engine::run_with_plan_runtime`. Errors are stored on the job (status `failed`)
and sanitized before being returned or audited. Plan validation and argument
errors fail the tool call synchronously. Plans with `mode: precheck` are
rejected by this tool; use `fast`/`strict` plans or the CLI `precheck` command.

### `get_status`

Arguments: `job_id` (required). Returns job status (`queued`, `running`,
`completed`, `failed`, `cancelled`), tables, plan hash, output/report paths,
`written` count, `created_at`/`finished_at`, `error` (sanitized, or null),
`cancel_requested` and the `progress` object. `progress` contains `job_id`,
`plan_hash`, `total`, `done`, `failed`, `skipped`, `in_progress`, `pending`,
`rows_left`, `rows_right`, `matched_rows`, `diffs_total`, `diffs_by_type`,
`diffs_by_column`, `diff_by_partition`, `failed_partitions`,
`skipped_partitions`, `warnings`, `started_at` and `finished_at`.

### `get_diffs`

Arguments: `job_id` (required), `offset` (default 0), `limit` (1–1000, default
100), optional `diff_type` filter (`missing_left`, `missing_right`, `changed`,
`duplicate_mismatch`, `type_mismatch`), optional `column` filter.

Reads the job's JSONL output and returns:

```json
{
  "job_id": "...",
  "status": "completed",
  "total": 102,
  "offset": 0,
  "limit": 10,
  "returned": 10,
  "diffs": [ ... DiffRecord objects ... ]
}
```

`total` is the number of records matching the filters (not the total file
size). The file is streamed line by line; no full-file buffering.

### `explain_diff`

Arguments: `job_id` (required) and either `row_index` (matching
`DiffRecord.row_index`) or `key` (a scalar for single-column keys or an array
for composite keys). Returns the matching `diff` record and a human-readable
`explanation` string. If both are given, `row_index` takes precedence. Errors if
no record matches.

### `generate_report`

Arguments: `job_id` (required), optional `format` (`json`, `html`,
`markdown`; inferred from `output` extension if omitted, else JSON), optional
`output` path. Renders the report from the job's current progress; if `output`
is given, writes it (creating parent directories) and returns its path, plus
always returns the rendered `report` text. Output is credential-scrubbed.

### `list_connections`

No required arguments. Returns configured connections from the server's
connection file:

```json
{
  "connections": [
    {
      "name": "local-postgres",
      "description": "Local PostgreSQL fixture database",
      "dialect": "postgres",
      "dsn": "postgresql://***@localhost:5432/postgres"
    }
  ]
}
```

DSNs are redacted: userinfo is replaced with `***` and password-like query
parameters (`password=`, `passwd=`, `pwd=`, `secret=`, `token=`) are replaced
with `<redacted>`. Raw credentials are never returned.

### `cancel_job`

Arguments: `job_id` (required). Sets the job's cooperative cancellation flag.
Running work stops at the next diff record/checkpoint boundary; status becomes
`cancelled`. Cancelling a terminal job returns its current status with
`cancel_requested: false`.

## Connections file

YAML, either a top-level list or wrapped under `connections:`:

```yaml
connections:
  - name: local-postgres
    dsn: postgresql://postgres:pg@localhost:5432/postgres
    description: Local fixture database
  - name: local-mariadb
    dsn: mysql://root:mysql@127.0.0.1:3306/testdb
```

Validation: names must be non-empty, unique, and each DSN non-empty. DSNs are
wrapped in `secrecy::SecretString` and excluded from `Debug` output. The file
itself stores plaintext DSNs — restrict permissions (`chmod 600`) or provide it
from a secret store.

`list_connections` is informational; `compare` accepts plan DSNs directly (or
via `config_path`). Connections are not automatically injected into plans.

## Audit log and credential scrubbing

Every non-notification request appends one JSON object to the audit log (if
configured) and logs it to tracing target `dbchunk::audit`:

```json
{"timestamp":"...","client":"default","id":1,"method":"tools/call","tool":"compare","arguments":{...},"ok":false,"duration_ms":2,"error":"..."}
```

Sanitization applied before logs/audit/errors:

- Plan DSNs (from every submitted plan and configured connections) are tracked
  as secrets and replaced with `<redacted>` wherever they appear in text.
- URL userinfo (`scheme://user:pass@host`) becomes `scheme://***@host`.
- Query parameters named `password`, `passwd`, `pwd`, `secret`, `token`
  (case-insensitive) have their values replaced with `<redacted>`.
- JSON keys containing `dsn`, `password`, `passwd`, `secret`, `token`,
  `authorization`, `api_key`, `apikey` or `credential` are recursively replaced
  with `<redacted>`.
- Tool error messages and rendered reports are scrubbed before being returned.

Audit logging failures are ignored (warnings only) so they cannot break request
handling; audit errors from the logger itself never include credentials.

## Security notes

- No authentication/authorization is built in. Bind to `127.0.0.1` (default) or
  place behind an authenticated TLS reverse proxy.
- Jobs live in memory only; restarting the server loses job registry entries
  (output files on disk remain). There is no job retention/eviction policy, so
  long-lived servers should be restarted or bounded externally.
- `compare` can read local plan files (`config_path`) and write to
  local paths (`output`, `report`, `checkpoint_dir`). Only expose the server to
  trusted operators.
- `get_diffs` reads only the output path recorded for that job; `row_index` and
  key explanations are read-only.

## Example: JSON-RPC via curl

```bash
BASE=http://127.0.0.1:8765/mcp

curl -s -X POST "$BASE" -H 'content-type: application/json' -d '{
  "jsonrpc": "2.0", "id": 1, "method": "initialize",
  "params": {"protocolVersion": "2025-03-26", "capabilities": {},
             "clientInfo": {"name": "curl", "version": "1"}}
}'

curl -s -X POST "$BASE" -H 'content-type: application/json' -d '{
  "jsonrpc": "2.0", "id": 2, "method": "tools/call",
  "params": {"name": "compare", "arguments": {
    "config_path": "examples/plan.yaml",
    "output": "/tmp/diffs.jsonl",
    "report": "/tmp/report.html"
  }}
}'

curl -s -X POST "$BASE" -H 'content-type: application/json' -d '{
  "jsonrpc": "2.0", "id": 3, "method": "tools/call",
  "params": {"name": "get_status", "arguments": {"job_id": "<job_id>"}}
}'

curl -s -X POST "$BASE" -H 'content-type: application/json' -d '{
  "jsonrpc": "2.0", "id": 4, "method": "tools/call",
  "params": {"name": "get_diffs", "arguments": {"job_id": "<job_id>", "limit": 5}}
}'
```

Tool results use MCP content structure: `result.content[0].text` is a JSON
string of the tool's return value (or an error message with `isError: true`).
