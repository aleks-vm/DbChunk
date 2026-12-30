# DbChunk desktop UI (Tauri v2)

Optional desktop frontend for a running `dbchunk mcp` server. It provides a
plan editor, job controls, live progress, a paged/filterable differences table
with per-record explanations and report generation.

The UI is a **static HTML/CSS/JavaScript app** embedded in a small **Tauri v2**
Rust shell. There is no Node.js, npm, Python or frontend bundler step:
`ui/src-tauri/tauri.conf.json` points `frontendDist` directly at `ui/web`.

## Layout

```
ui/
  web/                     Static frontend (served as Tauri frontendDist)
    index.html
    styles.css
    app.js                 JSON-RPC 2.0 client and UI state machine
  src-tauri/               Tauri v2 shell (independent Cargo project)
    Cargo.toml
    build.rs
    tauri.conf.json
    capabilities/default.json
    src/main.rs            `mcp_request` Tauri command (std::net HTTP client)
```

## Features

- **Plan editor**: starts with a PostgreSQL⇄PostgreSQL template; load a YAML/JSON
  plan from disk, save the current text via browser download, or reset it.
- **Job options**: optional diff output path, checkpoint directory and report
  path passed to the MCP `compare` tool.
- **Server check and connections**: MCP `initialize` handshake plus
  `list_connections` (redacted DSNs only).
- **Comparison lifecycle**: `compare` returns a job id immediately; the UI
  polls `get_status`, renders status, progress bar, rows/matched rows, diff
  totals, warnings and sanitized errors, and supports cooperative
  `cancel_job`.
- **Differences**: `get_diffs` with `diff_type`/`column` filters, limit
  (1–1000) and Previous/Next paging. Clicking a row opens the Explain tab and
  calls `explain_diff` by `row_index` (falling back to the loaded record).
- **Reports**: `generate_report` in Markdown, JSON or HTML, with an optional
  output path; the rendered report is shown in a read-only preview.

All dynamic content is written with `textContent`/DOM nodes (never
`innerHTML`), so server-provided values cannot inject markup.

## Running

1. Start the MCP server from the repository root (fixture databases from
   `docker compose up -d` are needed for the example plans):

   ```bash
   cargo run --release -- mcp \
     --bind 127.0.0.1 \
     --port 8765 \
     --connections examples/mcp_connections.yaml
   ```

2. Build and run the desktop shell:

   ```bash
   cd ui/src-tauri
   cargo run
   ```

3. In the UI, keep the default endpoint `http://127.0.0.1:8765/mcp`, click
   **Check server**, then **Run comparison**.

### Linux prerequisites

Tauri v2 on Debian/Ubuntu needs the GTK/WebKitGTK development packages. For
example:

```bash
sudo apt-get install -y \
  build-essential curl wget file pkg-config \
  libssl-dev libgtk-3-dev libwebkit2gtk-4.1-dev \
  libayatana-appindicator3-dev librsvg2-dev libxdo-dev
```

`cargo run` from `ui/src-tauri` is sufficient to build and open the app;
`tauri-cli` is only needed for `tauri dev` or packaging. Bundling is disabled
in `tauri.conf.json` (`bundle.active: false`) for now.

### Transport and browser fallback

`src-tauri/src/main.rs` exposes a single Tauri command, `mcp_request`, which
sends an HTTP/1.1 `POST` with `std::net::TcpStream` and decodes plain or chunked
responses. It supports `http://` endpoints only (no TLS); keep the MCP server
on loopback. The command never logs request bodies.

When the page is opened outside Tauri (for example from a static file server),
`app.js` falls back to `fetch`. The MCP server does not send CORS headers, so
that path only works behind a same-origin proxy or a CORS-enabled front proxy.
Inside the desktop shell, calls go through `mcp_request` and are not subject to
browser CORS.

## Security notes

- The MCP server has no authentication. Bind it to `127.0.0.1` as shown above.
- Plan credentials are sent inline to the local server; they are registered
  there as secrets and scrubbed from audit logs, errors, diffs and reports.
- `list_connections` displays only the server's redacted DSNs.
- Plans with `mode: precheck` are rejected by the MCP `compare` tool; use
  `strict` or `fast` plans here, or `dbchunk precheck` on the CLI.
- The desktop shell needs network access to the configured endpoint only.

## Verification status

The MCP backend used by this UI is covered by the integration tests in
`tests/mcp.rs` and `tests/report.rs`. The Tauri shell itself was **not compiled
or run** in the development environment used for this repository because the
host lacks the `webkit2gtk`/GTK3 system libraries and `tauri-cli`. Treat
`ui/src-tauri` as an unverified scaffold: build it on a machine with the Tauri
system dependencies installed, and report any build issues. The frontend assets
have no build step and are checked for JavaScript syntax where a runtime is
available.
