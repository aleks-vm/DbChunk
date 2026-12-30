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
    Cargo.lock
    build.rs
    tauri.conf.json
    capabilities/default.json
    icons/                 App icons (32/128/256/512 px PNG)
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

`src-tauri/src/main.rs` exposes a single async Tauri command, `mcp_request`,
which runs an HTTP/1.1 `POST` on a blocking worker thread with
`std::net::TcpStream` and decodes plain or chunked responses. It validates the
endpoint URL, caps responses at 64 MiB and supports `http://` endpoints only
(no TLS); keep the MCP server on loopback. The command never logs request
bodies.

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
`tests/mcp.rs` and `tests/report.rs`.

The Tauri shell is compiled and tested in CI (`.github/workflows/ci.yml`, job
`ui`): `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`,
`cargo test --locked` and `cargo build --locked` for `ui/src-tauri`. The shell
has also been verified locally against Tauri 2.13.1:

- `src/main.rs` unit tests cover URL validation, chunked decoding, HTTP status
  handling and request framing (6 tests).
- The native binary launches and opens the `DbChunk` window on Linux/X11.
- A headless-Chrome end-to-end pass exercised both the `fetch` fallback and the
  `window.__TAURI__.core.invoke` (`mcp_request`) path against a live
  `dbchunk mcp` server with the PostgreSQL/MariaDB fixtures: server check,
  redacted connections, comparison of 102 differences, diff paging and
  filtering, `explain_diff`, Markdown report generation, plan reset and invalid
  plan errors.

The frontend assets have no build step. Run `node --check ui/web/app.js` (or
open the page in a browser) after editing them.
