//! MCP server (Phase 14).
//!
//! Implements a JSON-RPC 2.0 MCP endpoint over HTTP (`POST /mcp`) with the
//! tools `compare`, `get_status`, `get_diffs`, `explain_diff`,
//! `generate_report`, `list_connections` and `cancel_job`.
//!
//! Security properties:
//! - DSNs/credentials are stored with `secrecy` and never returned or logged;
//! - every audit entry and response passes through credential scrubbing;
//! - requests are rate limited per client;
//! - tool arguments are validated before any work is scheduled.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Mutex, RwLock};
use tracing::{info, warn};
use uuid::Uuid;

use crate::diff::DiffRecord;
use crate::engine::{self, JobRuntime};
use crate::output::report::{Report, ReportFormat};
use crate::plan::{Mode, Plan};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// A named database connection configured for the MCP server. The DSN is a
/// `SecretString` and is never exposed in responses or logs.
#[derive(Clone)]
pub struct ConnectionConfig {
    pub name: String,
    pub dsn: SecretString,
    pub description: Option<String>,
}

impl std::fmt::Debug for ConnectionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionConfig")
            .field("name", &self.name)
            .field("dsn", &"<redacted>")
            .field("description", &self.description)
            .finish()
    }
}

#[derive(Debug, Deserialize)]
struct ConnectionEntry {
    name: String,
    dsn: String,
    #[serde(default)]
    description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ConnectionsDoc {
    Wrapped { connections: Vec<ConnectionEntry> },
    List(Vec<ConnectionEntry>),
}

/// Load named connections from a YAML file (either a list or `connections:`).
pub fn load_connections(path: &Path) -> anyhow::Result<Vec<ConnectionConfig>> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("read connections file {}: {e}", path.display()))?;
    let entries = match serde_yaml::from_str::<ConnectionsDoc>(&text)? {
        ConnectionsDoc::Wrapped { connections } => connections,
        ConnectionsDoc::List(list) => list,
    };
    let mut seen = std::collections::BTreeSet::new();
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        let name = entry.name.trim().to_string();
        if name.is_empty() {
            anyhow::bail!("connection name must not be empty");
        }
        if !seen.insert(name.clone()) {
            anyhow::bail!("duplicate connection name {name:?}");
        }
        if entry.dsn.trim().is_empty() {
            anyhow::bail!("connection {name:?} has an empty dsn");
        }
        out.push(ConnectionConfig {
            name,
            dsn: SecretString::new(entry.dsn),
            description: entry.description,
        });
    }
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct McpConfig {
    pub bind: IpAddr,
    pub port: u16,
    pub connections: Vec<ConnectionConfig>,
    pub audit_log: Option<PathBuf>,
    /// Maximum requests per client per 60-second window; `0` disables limiting.
    pub rate_limit_per_min: u32,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 8765,
            connections: Vec::new(),
            audit_log: None,
            rate_limit_per_min: 120,
        }
    }
}

// ---------------------------------------------------------------------------
// Secret scrubbing
// ---------------------------------------------------------------------------

/// Remove the userinfo (username/password) part of URL-like DSNs.
pub fn redact_dsn(dsn: &str) -> String {
    let mut out = scrub_url_userinfo(dsn);
    out = scrub_password_params(&out);
    out
}

fn scrub_url_userinfo(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    while i < chars.len() {
        if i + 3 <= chars.len() && chars[i] == ':' && chars[i + 1] == '/' && chars[i + 2] == '/' {
            out.push_str("://");
            i += 3;
            // Find the end of this URL-ish token.
            let start = i;
            let mut end = start;
            while end < chars.len() {
                let c = chars[end];
                if c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>' | ')' | ']' | '}') {
                    break;
                }
                end += 1;
            }
            if start < end {
                // Authority ends at the first '/', '?' or '#'.
                let mut auth_end = start;
                while auth_end < end && !matches!(chars[auth_end], '/' | '?' | '#') {
                    auth_end += 1;
                }
                let mut at = None;
                for k in (start..auth_end).rev() {
                    if chars[k] == '@' {
                        at = Some(k);
                        break;
                    }
                }
                if let Some(at_idx) = at {
                    out.push_str("***");
                    for c in &chars[at_idx..end] {
                        out.push(*c);
                    }
                } else {
                    for c in &chars[start..end] {
                        out.push(*c);
                    }
                }
                i = end;
            }
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

fn scrub_password_params(input: &str) -> String {
    const KEYS: [&str; 5] = ["password=", "passwd=", "pwd=", "secret=", "token="];
    let lower = input.to_ascii_lowercase();
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    while i < input.len() {
        let mut matched = None;
        for key in KEYS {
            if lower[i..].starts_with(key) {
                matched = Some(key.len());
                break;
            }
        }
        if let Some(klen) = matched {
            // Only scrub if this looks like a key boundary (start or non-alnum).
            let boundary = i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
            if boundary {
                out.push_str(&input[i..i + klen]);
                out.push_str("<redacted>");
                let mut j = i + klen;
                while j < input.len() {
                    let c = bytes[j] as char;
                    if c.is_whitespace() || matches!(c, '&' | '"' | '\'' | ';' | ',' | '}' | ')') {
                        break;
                    }
                    j += 1;
                }
                i = j;
                continue;
            }
        }
        // Advance one UTF-8 char safely.
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn is_secret_key(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    [
        "dsn",
        "password",
        "passwd",
        "secret",
        "token",
        "authorization",
        "api_key",
        "apikey",
        "credential",
    ]
    .iter()
    .any(|needle| k.contains(needle))
}

fn sanitize_json(value: &JsonValue, secrets: &[String]) -> JsonValue {
    match value {
        JsonValue::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                if is_secret_key(k) {
                    out.insert(k.clone(), JsonValue::String("<redacted>".to_string()));
                } else {
                    out.insert(k.clone(), sanitize_json(v, secrets));
                }
            }
            JsonValue::Object(out)
        }
        JsonValue::Array(items) => {
            JsonValue::Array(items.iter().map(|v| sanitize_json(v, secrets)).collect())
        }
        JsonValue::String(s) => JsonValue::String(scrub_credentials(s, secrets)),
        other => other.clone(),
    }
}

pub fn scrub_credentials(input: &str, secrets: &[String]) -> String {
    let mut out = input.to_string();
    // Replace known full DSNs/secrets first (longest first to avoid partials).
    let mut list: Vec<&String> = secrets.iter().filter(|s| !s.is_empty()).collect();
    list.sort_by_key(|s| std::cmp::Reverse(s.len()));
    for secret in list {
        if out.contains(secret.as_str()) {
            out = out.replace(secret.as_str(), "<redacted>");
        }
    }
    scrub_password_params(&scrub_url_userinfo(&out))
}

// ---------------------------------------------------------------------------
// Rate limiting
// ---------------------------------------------------------------------------

struct RateLimiter {
    limit: u32,
    window: Duration,
    entries: Mutex<HashMap<String, (Instant, u32)>>,
}

impl RateLimiter {
    fn new(limit_per_min: u32) -> Self {
        Self {
            limit: limit_per_min,
            window: Duration::from_secs(60),
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Returns `Err(retry_after_seconds)` when the client is over the limit.
    async fn check(&self, client: &str) -> Result<(), u64> {
        if self.limit == 0 {
            return Ok(());
        }
        let now = Instant::now();
        let mut entries = self.entries.lock().await;
        if entries.len() > 1024 {
            entries.retain(|_, (start, _)| now.duration_since(*start) < self.window);
        }
        let entry = entries.entry(client.to_string()).or_insert((now, 0));
        if now.duration_since(entry.0) >= self.window {
            *entry = (now, 0);
        }
        if entry.1 >= self.limit {
            let elapsed = now.duration_since(entry.0).as_secs();
            let remaining = self.window.as_secs().saturating_sub(elapsed).max(1);
            return Err(remaining);
        }
        entry.1 += 1;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Audit log
// ---------------------------------------------------------------------------

struct AuditLog {
    path: Option<PathBuf>,
    write_lock: Mutex<()>,
}

impl AuditLog {
    async fn record(&self, entry: &JsonValue) {
        let line = match serde_json::to_string(entry) {
            Ok(line) => line,
            Err(_) => return,
        };
        if let Some(path) = &self.path {
            let _guard = self.write_lock.lock().await;
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    let _ = tokio::fs::create_dir_all(parent).await;
                }
            }
            match tokio::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .await
            {
                Ok(mut file) => {
                    let line = format!("{line}\n");
                    if file.write_all(line.as_bytes()).await.is_err() {
                        warn!("failed to write MCP audit log entry");
                    } else {
                        let _ = file.flush().await;
                    }
                }
                Err(_) => warn!("failed to open MCP audit log file"),
            }
        }
        // Structured audit events also go to tracing (stderr), never to secrets.
        info!(target: "dbchunk::audit", audit = %line, "mcp audit event");
    }
}

// ---------------------------------------------------------------------------
// Job registry
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JobState {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl JobState {
    fn as_str(self) -> &'static str {
        match self {
            JobState::Queued => "queued",
            JobState::Running => "running",
            JobState::Completed => "completed",
            JobState::Failed => "failed",
            JobState::Cancelled => "cancelled",
        }
    }

    fn is_terminal(self) -> bool {
        matches!(
            self,
            JobState::Completed | JobState::Failed | JobState::Cancelled
        )
    }
}

struct JobEntry {
    job_id: Uuid,
    source_table: String,
    target_table: String,
    plan_hash: String,
    output: PathBuf,
    report: Option<PathBuf>,
    runtime: JobRuntime,
    status: Mutex<JobState>,
    error: Mutex<Option<String>>,
    written: AtomicU64,
    created_at: DateTime<Utc>,
    finished_at: Mutex<Option<DateTime<Utc>>>,
}

#[derive(Clone)]
struct AppState {
    jobs: Arc<Mutex<HashMap<Uuid, Arc<JobEntry>>>>,
    connections: Arc<Vec<ConnectionConfig>>,
    audit: Arc<AuditLog>,
    rate: Arc<RateLimiter>,
    secrets: Arc<RwLock<Vec<String>>>,
}

impl AppState {
    async fn sanitize_text(&self, text: &str) -> String {
        let secrets = self.secrets.read().await.clone();
        scrub_credentials(text, &secrets)
    }

    async fn sanitize_value(&self, value: &JsonValue) -> JsonValue {
        let secrets = self.secrets.read().await.clone();
        sanitize_json(value, &secrets)
    }
}

// ---------------------------------------------------------------------------
// Server lifecycle
// ---------------------------------------------------------------------------

pub struct ServerHandle {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl ServerHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }

    /// Gracefully stop the HTTP server.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
    }

    /// Keep the server running until the process exits or an external signal.
    pub async fn wait(mut self) {
        let _keep_tx = self.shutdown_tx.take();
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
    }
}

async fn build_state(config: McpConfig) -> Arc<AppState> {
    let mut secrets = Vec::new();
    for c in &config.connections {
        secrets.push(c.dsn.expose_secret().to_string());
    }
    if let Some(path) = &config.audit_log {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = tokio::fs::create_dir_all(parent).await;
            }
        }
    }
    Arc::new(AppState {
        jobs: Arc::new(Mutex::new(HashMap::new())),
        connections: Arc::new(config.connections),
        audit: Arc::new(AuditLog {
            path: config.audit_log,
            write_lock: Mutex::new(()),
        }),
        rate: Arc::new(RateLimiter::new(config.rate_limit_per_min)),
        secrets: Arc::new(RwLock::new(secrets)),
    })
}

/// Start the MCP HTTP server. Use `port: 0` to bind an ephemeral port (the
/// actual address is available via [`ServerHandle::addr`]).
pub async fn serve(config: McpConfig) -> anyhow::Result<ServerHandle> {
    let listener = TcpListener::bind((config.bind, config.port))
        .await
        .map_err(|e| anyhow::anyhow!("bind {}:{}: {e}", config.bind, config.port))?;
    let addr = listener.local_addr()?;
    let state = build_state(config).await;

    let app = Router::new()
        .route("/mcp", post(mcp_post))
        .route("/", post(mcp_post))
        .route("/health", get(health))
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
        .with_state(state);

    let (tx, rx) = oneshot::channel::<()>();
    let join = tokio::spawn(async move {
        let result = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
        if let Err(e) = result {
            warn!("MCP server stopped with error: {e}");
        }
    });
    Ok(ServerHandle {
        addr,
        shutdown_tx: Some(tx),
        join: Some(join),
    })
}

async fn health() -> Json<JsonValue> {
    Json(json!({
        "status": "ok",
        "name": "dbchunk",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn mcp_post(State(state): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> Response {
    let client = client_key(&headers);
    if let Err(retry_after) = state.rate.check(&client).await {
        let err = json!({
            "jsonrpc": "2.0",
            "id": JsonValue::Null,
            "error": {
                "code": -32029,
                "message": "rate limit exceeded",
            }
        });
        return (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, retry_after.to_string())],
            Json(err),
        )
            .into_response();
    }

    let started = Instant::now();
    let payload: JsonValue = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            let resp = rpc_error(JsonValue::Null, -32700, format!("parse error: {e}"));
            return Json(resp).into_response();
        }
    };

    let is_batch = payload.is_array();
    let messages: Vec<JsonValue> = match payload {
        JsonValue::Array(items) => items,
        other => vec![other],
    };
    if messages.is_empty() {
        return Json(rpc_error(
            JsonValue::Null,
            -32600,
            "invalid request: empty batch".to_string(),
        ))
        .into_response();
    }

    let mut responses = Vec::new();
    for msg in messages {
        if let Some(resp) = handle_message(&state, msg, &client, started).await {
            responses.push(resp);
        }
    }
    if is_batch {
        if responses.is_empty() {
            StatusCode::ACCEPTED.into_response()
        } else {
            Json(JsonValue::Array(responses)).into_response()
        }
    } else if let Some(resp) = responses.into_iter().next() {
        Json(resp).into_response()
    } else {
        StatusCode::ACCEPTED.into_response()
    }
}

fn client_key(headers: &HeaderMap) -> String {
    if let Some(v) = headers
        .get("x-dbchunk-client")
        .and_then(|v| v.to_str().ok())
    {
        let v = v.trim();
        if !v.is_empty() {
            return v.chars().take(128).collect();
        }
    }
    if let Some(v) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        if let Some(first) = v.split(',').next() {
            let first = first.trim();
            if !first.is_empty() {
                return first.chars().take(128).collect();
            }
        }
    }
    "default".to_string()
}

fn rpc_error(id: JsonValue, code: i64, message: String) -> JsonValue {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

fn rpc_result(id: JsonValue, result: JsonValue) -> JsonValue {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    })
}

async fn handle_message(
    state: &Arc<AppState>,
    msg: JsonValue,
    client: &str,
    started: Instant,
) -> Option<JsonValue> {
    let id = msg.get("id").cloned();
    let method = match msg.get("method").and_then(|v| v.as_str()) {
        Some(m) => m.to_string(),
        None => {
            return Some(rpc_error(
                id.unwrap_or(JsonValue::Null),
                -32600,
                "invalid request: missing method".to_string(),
            ));
        }
    };
    let params = msg.get("params").cloned().unwrap_or(JsonValue::Null);
    let is_notification = id.is_none();

    // Audit entry skeleton; arguments are sanitized below.
    let mut audit_args = JsonValue::Null;
    let mut audit_ok = true;
    let mut audit_error: Option<String> = None;

    let response = if is_notification {
        // Notifications never produce a response.
        None
    } else {
        let req_id = id.clone().unwrap_or(JsonValue::Null);
        match method.as_str() {
            "initialize" => {
                let protocol = params
                    .get("protocolVersion")
                    .and_then(|v| v.as_str())
                    .unwrap_or("2025-03-26")
                    .to_string();
                Some(rpc_result(
                    req_id,
                    json!({
                        "protocolVersion": protocol,
                        "capabilities": { "tools": { "listChanged": false } },
                        "serverInfo": {
                            "name": "dbchunk",
                            "version": env!("CARGO_PKG_VERSION"),
                        }
                    }),
                ))
            }
            "ping" => Some(rpc_result(req_id, json!({}))),
            "tools/list" => Some(rpc_result(req_id, json!({ "tools": tool_definitions() }))),
            "tools/call" => {
                let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let arguments = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                audit_args = state.sanitize_value(&arguments).await;
                if tool_name.is_empty() {
                    audit_ok = false;
                    audit_error = Some("missing tool name".to_string());
                    Some(rpc_error(
                        req_id,
                        -32602,
                        "invalid params: missing tool name".to_string(),
                    ))
                } else if !tool_names().contains(&tool_name) {
                    audit_ok = false;
                    audit_error = Some(format!("unknown tool: {tool_name}"));
                    Some(rpc_error(
                        req_id,
                        -32602,
                        format!("unknown tool: {tool_name}"),
                    ))
                } else {
                    match call_tool(state, tool_name, &arguments).await {
                        Ok(result) => Some(rpc_result(req_id, tool_result_ok(&result))),
                        Err(err) => {
                            audit_ok = false;
                            let sanitized = state.sanitize_text(&err).await;
                            audit_error = Some(sanitized.clone());
                            Some(rpc_result(req_id, tool_result_error(&sanitized)))
                        }
                    }
                }
            }
            other => {
                audit_ok = false;
                audit_error = Some(format!("method not found: {other}"));
                Some(rpc_error(
                    req_id,
                    -32601,
                    format!("method not found: {other}"),
                ))
            }
        }
    };

    // Audit all non-notification requests.
    if !is_notification {
        let tool_name = if method == "tools/call" {
            params
                .get("name")
                .and_then(|v| v.as_str())
                .map(|s| JsonValue::String(s.to_string()))
                .unwrap_or(JsonValue::Null)
        } else {
            JsonValue::Null
        };
        let mut entry = json!({
            "timestamp": Utc::now().to_rfc3339(),
            "client": client,
            "id": id.clone().unwrap_or(JsonValue::Null),
            "method": method,
            "tool": tool_name,
            "arguments": audit_args,
            "ok": audit_ok,
            "duration_ms": started.elapsed().as_millis() as u64,
        });
        if let Some(err) = audit_error {
            if let Some(obj) = entry.as_object_mut() {
                obj.insert("error".to_string(), JsonValue::String(err));
            }
        }
        let entry = state.sanitize_value(&entry).await;
        state.audit.record(&entry).await;
    }

    response
}

fn tool_names() -> Vec<&'static str> {
    vec![
        "compare",
        "get_status",
        "get_diffs",
        "explain_diff",
        "generate_report",
        "list_connections",
        "cancel_job",
    ]
}

fn tool_result_ok(value: &JsonValue) -> JsonValue {
    let text = serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string());
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": false
    })
}

fn tool_result_error(message: &str) -> JsonValue {
    json!({
        "content": [{ "type": "text", "text": message }],
        "isError": true
    })
}

fn tool_definitions() -> JsonValue {
    json!([
        {
            "name": "compare",
            "description": "Start an asynchronous table comparison job and return its job_id. Provide either config_path or an inline plan (YAML/JSON).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "config_path": { "type": "string", "description": "Path to a plan YAML file." },
                    "plan": { "description": "Inline plan as YAML string or JSON object." },
                    "output": { "type": "string", "description": "Path for diff JSONL output (defaults to a temporary file)." },
                    "report": { "type": "string", "description": "Optional path to write a report after completion." },
                    "report_format": { "type": "string", "enum": ["json", "html", "markdown"] },
                    "checkpoint_dir": { "type": "string", "description": "Optional checkpoint directory." }
                },
                "anyOf": [
                    { "required": ["config_path"] },
                    { "required": ["plan"] }
                ]
            }
        },
        {
            "name": "get_status",
            "description": "Get job status and live progress counters.",
            "inputSchema": {
                "type": "object",
                "properties": { "job_id": { "type": "string" } },
                "required": ["job_id"]
            }
        },
        {
            "name": "get_diffs",
            "description": "Read a page of diff records from a job's JSONL output.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "offset": { "type": "integer", "minimum": 0 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 },
                    "diff_type": { "type": "string", "enum": ["missing_left", "missing_right", "changed", "duplicate_mismatch", "type_mismatch"] },
                    "column": { "type": "string" }
                },
                "required": ["job_id"]
            }
        },
        {
            "name": "explain_diff",
            "description": "Explain a single diff record selected by row_index or key.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "row_index": { "type": "integer", "minimum": 0 },
                    "key": { "description": "Key value or array of key values." }
                },
                "required": ["job_id"]
            }
        },
        {
            "name": "generate_report",
            "description": "Generate a JSON, Markdown or HTML report for a job.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "format": { "type": "string", "enum": ["json", "html", "markdown"] },
                    "output": { "type": "string", "description": "Optional path to write the report." }
                },
                "required": ["job_id"]
            }
        },
        {
            "name": "list_connections",
            "description": "List configured connection names with redacted DSNs (credentials are never returned).",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "cancel_job",
            "description": "Request cooperative cancellation of a running job.",
            "inputSchema": {
                "type": "object",
                "properties": { "job_id": { "type": "string" } },
                "required": ["job_id"]
            }
        }
    ])
}

// ---------------------------------------------------------------------------
// Tool implementations
// ---------------------------------------------------------------------------

fn parse_job_id(args: &JsonValue) -> Result<Uuid, String> {
    let s = args
        .get("job_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing required string argument `job_id`".to_string())?;
    Uuid::parse_str(s).map_err(|_| format!("invalid job_id {s:?}"))
}

fn opt_string(args: &JsonValue, key: &str) -> Result<Option<String>, String> {
    match args.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(format!("argument `{key}` must be a string")),
    }
}

fn opt_u64(args: &JsonValue, key: &str) -> Result<Option<u64>, String> {
    match args.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("argument `{key}` must be a non-negative integer")),
    }
}

async fn get_job(state: &AppState, args: &JsonValue) -> Result<Arc<JobEntry>, String> {
    let job_id = parse_job_id(args)?;
    let jobs = state.jobs.lock().await;
    jobs.get(&job_id)
        .cloned()
        .ok_or_else(|| format!("job {job_id} not found"))
}

async fn call_tool(state: &AppState, name: &str, args: &JsonValue) -> Result<JsonValue, String> {
    if !args.is_object() && !args.is_null() {
        return Err("arguments must be a JSON object".to_string());
    }
    match name {
        "compare" => tool_compare(state, args).await,
        "get_status" => tool_get_status(state, args).await,
        "get_diffs" => tool_get_diffs(state, args).await,
        "explain_diff" => tool_explain_diff(state, args).await,
        "generate_report" => tool_generate_report(state, args).await,
        "list_connections" => Ok(tool_list_connections(state)),
        "cancel_job" => tool_cancel_job(state, args).await,
        other => Err(format!("unknown tool: {other}")),
    }
}

async fn tool_compare(state: &AppState, args: &JsonValue) -> Result<JsonValue, String> {
    let config_path = opt_string(args, "config_path")?;
    let inline_plan = args.get("plan").filter(|v| !v.is_null());
    if config_path.is_some() == inline_plan.is_some() {
        return Err("provide exactly one of `config_path` or `plan`".to_string());
    }

    let plan: Plan = if let Some(path) = &config_path {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read plan file {path}: {e}"))?;
        let plan: Plan =
            serde_yaml::from_str(&text).map_err(|e| format!("invalid plan YAML: {e}"))?;
        plan
    } else {
        match inline_plan.unwrap() {
            JsonValue::String(text) => {
                serde_yaml::from_str(text).map_err(|e| format!("invalid plan YAML: {e}"))?
            }
            other => serde_json::from_value(other.clone())
                .map_err(|e| format!("invalid plan JSON: {e}"))?,
        }
    };
    plan.validate().map_err(|e| format!("invalid plan: {e}"))?;
    if plan.mode == Mode::Precheck {
        return Err(
            "plan mode `precheck` is not supported by the MCP `compare` tool; use `fast` or `strict` in plans, or run the CLI `precheck` command".to_string(),
        );
    }

    // Register DSNs as secrets so they can never surface in errors or audit.
    {
        let mut secrets = state.secrets.write().await;
        secrets.push(plan.source.dsn().to_string());
        secrets.push(plan.target.dsn().to_string());
    }

    let output = match opt_string(args, "output")? {
        Some(path) => PathBuf::from(path),
        None => std::env::temp_dir()
            .join("dbchunk-mcp")
            .join(format!("{}.jsonl", Uuid::new_v4())),
    };
    if output.is_dir() {
        return Err(format!("output path {} is a directory", output.display()));
    }
    if let Some(parent) = output.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| format!("create output directory: {e}"))?;
        }
    }

    let cp_path =
        opt_string(args, "checkpoint_dir")?.map(|dir| PathBuf::from(dir).join("checkpoint.json"));
    let report_path = opt_string(args, "report")?.map(PathBuf::from);
    let report_format = opt_string(args, "report_format")?;
    let report_format_for_task = report_format.clone();
    if let Some(fmt) = &report_format {
        ReportFormat::parse(fmt).map_err(|e| e.to_string())?;
    }
    if let Some(path) = &report_path {
        // Validate format resolution eagerly.
        ReportFormat::resolve(path, report_format.as_deref()).map_err(|e| e.to_string())?;
    }

    // Pre-generate the job id so the default output name is stable.
    let job_id = Uuid::new_v4();
    let output = if opt_string(args, "output")?.is_none() {
        std::env::temp_dir()
            .join("dbchunk-mcp")
            .join(format!("{job_id}.jsonl"))
    } else {
        output
    };

    let plan_hash = plan.plan_hash();
    let source_table = plan.source.table.clone();
    let target_table = plan.target.table.clone();
    let runtime = JobRuntime::new();
    {
        let mut p = runtime.progress.lock().await;
        p.job_id = Some(job_id);
        p.plan_hash = Some(plan_hash.clone());
    }
    let entry = Arc::new(JobEntry {
        job_id,
        source_table: source_table.clone(),
        target_table: target_table.clone(),
        plan_hash: plan_hash.clone(),
        output: output.clone(),
        report: report_path.clone(),
        runtime: runtime.clone(),
        status: Mutex::new(JobState::Queued),
        error: Mutex::new(None),
        written: AtomicU64::new(0),
        created_at: Utc::now(),
        finished_at: Mutex::new(None),
    });
    {
        let mut jobs = state.jobs.lock().await;
        jobs.insert(job_id, entry.clone());
    }

    let state_for_task = state.clone();
    tokio::spawn(async move {
        {
            let mut st = entry.status.lock().await;
            if *st == JobState::Queued {
                *st = JobState::Running;
            }
        }
        let result = async {
            let prepared = engine::prepare(&plan).await?;
            engine::run_with_plan_runtime(
                plan,
                prepared,
                &entry.output,
                cp_path,
                1024,
                None,
                Some(entry.runtime.clone()),
            )
            .await
        }
        .await;

        let cancelled = entry.runtime.cancel.load(Ordering::Relaxed);
        match result {
            Ok(outcome) => {
                entry.written.store(outcome.written, Ordering::Relaxed);
                if let Some(report_path) = &entry.report {
                    let progress = entry.runtime.progress.lock().await.clone();
                    let report = Report::from_progress(&progress);
                    let format =
                        ReportFormat::resolve(report_path, report_format_for_task.as_deref())
                            .unwrap_or(ReportFormat::Json);
                    if let Ok(rendered) = report.render(format) {
                        let rendered = state_for_task.sanitize_text(&rendered).await;
                        if let Some(parent) = report_path.parent() {
                            if !parent.as_os_str().is_empty() {
                                let _ = std::fs::create_dir_all(parent);
                            }
                        }
                        let _ = std::fs::write(report_path, rendered);
                    }
                }
                let mut st = entry.status.lock().await;
                *st = if cancelled {
                    JobState::Cancelled
                } else {
                    JobState::Completed
                };
            }
            Err(e) => {
                let msg = state_for_task.sanitize_text(&format!("{e:#}")).await;
                *entry.error.lock().await = Some(msg);
                let mut st = entry.status.lock().await;
                *st = if cancelled {
                    JobState::Cancelled
                } else {
                    JobState::Failed
                };
            }
        }
        *entry.finished_at.lock().await = Some(Utc::now());
    });

    Ok(json!({
        "job_id": job_id.to_string(),
        "status": "queued",
        "plan_hash": plan_hash,
        "source_table": source_table,
        "target_table": target_table,
        "output": output.display().to_string(),
        "report": report_path.map(|p| p.display().to_string()),
    }))
}

async fn tool_get_status(state: &AppState, args: &JsonValue) -> Result<JsonValue, String> {
    let entry = get_job(state, args).await?;
    let status = *entry.status.lock().await;
    let error = entry.error.lock().await.clone();
    let finished_at = *entry.finished_at.lock().await;
    let progress = entry.runtime.progress.lock().await.clone();
    Ok(json!({
        "job_id": entry.job_id.to_string(),
        "status": status.as_str(),
        "source_table": entry.source_table,
        "target_table": entry.target_table,
        "plan_hash": entry.plan_hash,
        "output": entry.output.display().to_string(),
        "report": entry.report.as_ref().map(|p| p.display().to_string()),
        "written": entry.written.load(Ordering::Relaxed),
        "created_at": entry.created_at.to_rfc3339(),
        "finished_at": finished_at.map(|t| t.to_rfc3339()),
        "error": error,
        "progress": progress,
        "cancel_requested": entry.runtime.cancel.load(Ordering::Relaxed),
    }))
}

async fn tool_cancel_job(state: &AppState, args: &JsonValue) -> Result<JsonValue, String> {
    let entry = get_job(state, args).await?;
    let status = *entry.status.lock().await;
    if status.is_terminal() {
        return Ok(json!({
            "job_id": entry.job_id.to_string(),
            "status": status.as_str(),
            "cancel_requested": false,
        }));
    }
    entry.runtime.cancel.store(true, Ordering::Relaxed);
    Ok(json!({
        "job_id": entry.job_id.to_string(),
        "status": "cancelling",
        "cancel_requested": true,
    }))
}

async fn read_diffs_paged(
    path: &Path,
    diff_type: Option<&str>,
    column: Option<&str>,
    offset: u64,
    limit: usize,
) -> Result<(u64, Vec<DiffRecord>), String> {
    if !path.exists() {
        return Ok((0, Vec::new()));
    }
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|e| format!("open diff output {}: {e}", path.display()))?;
    let mut lines = BufReader::new(file).lines();
    let mut total = 0u64;
    let mut out = Vec::new();
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|e| format!("read diff output: {e}"))?
    {
        if line.trim().is_empty() {
            continue;
        }
        let rec: DiffRecord = match serde_json::from_str(&line) {
            Ok(r) => r,
            Err(_) => continue,
        };
        if let Some(dt) = diff_type {
            if rec.diff_type.to_string() != dt {
                continue;
            }
        }
        if let Some(col) = column {
            if rec.column.as_deref() != Some(col) {
                continue;
            }
        }
        if total >= offset && out.len() < limit {
            out.push(rec);
        }
        total += 1;
    }
    Ok((total, out))
}

fn validate_diff_type(value: &str) -> Result<(), String> {
    match value {
        "missing_left" | "missing_right" | "changed" | "duplicate_mismatch" | "type_mismatch" => {
            Ok(())
        }
        other => Err(format!(
            "invalid diff_type {other:?}; expected missing_left, missing_right, changed, duplicate_mismatch or type_mismatch"
        )),
    }
}

async fn tool_get_diffs(state: &AppState, args: &JsonValue) -> Result<JsonValue, String> {
    let entry = get_job(state, args).await?;
    let offset = opt_u64(args, "offset")?.unwrap_or(0);
    let limit = opt_u64(args, "limit")?.unwrap_or(100);
    if limit == 0 || limit > 1000 {
        return Err("`limit` must be between 1 and 1000".to_string());
    }
    let diff_type = opt_string(args, "diff_type")?;
    if let Some(dt) = &diff_type {
        validate_diff_type(dt)?;
    }
    let column = opt_string(args, "column")?;
    let (total, diffs) = read_diffs_paged(
        &entry.output,
        diff_type.as_deref(),
        column.as_deref(),
        offset,
        limit as usize,
    )
    .await?;
    let status = *entry.status.lock().await;
    Ok(json!({
        "job_id": entry.job_id.to_string(),
        "status": status.as_str(),
        "total": total,
        "offset": offset,
        "limit": limit,
        "returned": diffs.len(),
        "diffs": diffs,
    }))
}

fn key_matches(record_key: &[crate::diff::KeyValue], wanted: &JsonValue) -> bool {
    let rec_key = serde_json::to_value(record_key).unwrap_or(JsonValue::Null);
    if let Some(arr) = wanted.as_array() {
        if arr.len() != record_key.len() {
            return false;
        }
        match &rec_key {
            JsonValue::Array(values) => values.iter().zip(arr).all(|(a, b)| a == b),
            _ => false,
        }
    } else {
        record_key.len() == 1
            && match &rec_key {
                JsonValue::Array(values) => values.first() == Some(wanted),
                _ => false,
            }
    }
}

fn explain_text(rec: &DiffRecord) -> String {
    match rec.diff_type {
        crate::diff::DiffType::Changed => format!(
            "Column {:?} changed for key {:?}: source={}, target={}",
            rec.column.as_deref().unwrap_or("?"),
            rec.key,
            rec.left
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "?".to_string()))
                .unwrap_or_else(|| "<none>".to_string()),
            rec.right
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "?".to_string()))
                .unwrap_or_else(|| "<none>".to_string()),
        ),
        crate::diff::DiffType::MissingLeft => format!(
            "Row with key {:?} exists in target but is missing in source: {}",
            rec.key, rec.explanation
        ),
        crate::diff::DiffType::MissingRight => format!(
            "Row with key {:?} exists in source but is missing in target: {}",
            rec.key, rec.explanation
        ),
        crate::diff::DiffType::DuplicateMismatch => {
            format!(
                "Duplicate key group mismatch for {:?}: {}",
                rec.key, rec.explanation
            )
        }
        crate::diff::DiffType::TypeMismatch => format!(
            "Type mismatch in column {:?} for key {:?}: {}",
            rec.column.as_deref().unwrap_or("?"),
            rec.key,
            rec.explanation
        ),
    }
}

async fn tool_explain_diff(state: &AppState, args: &JsonValue) -> Result<JsonValue, String> {
    let entry = get_job(state, args).await?;
    let row_index = opt_u64(args, "row_index")?;
    let key = args.get("key").filter(|v| !v.is_null());
    if row_index.is_none() && key.is_none() {
        return Err("provide either `row_index` or `key`".to_string());
    }
    if !entry.output.exists() {
        return Err(format!("no diff output available for job {}", entry.job_id));
    }
    let file = tokio::fs::File::open(&entry.output)
        .await
        .map_err(|e| format!("open diff output: {e}"))?;
    let mut lines = BufReader::new(file).lines();
    let mut found: Option<DiffRecord> = None;
    while let Some(line) = lines
        .next_line()
        .await
        .map_err(|e| format!("read diff output: {e}"))?
    {
        if line.trim().is_empty() {
            continue;
        }
        let rec: DiffRecord = match serde_json::from_str(&line) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let matched = if let Some(idx) = row_index {
            rec.row_index == idx
        } else if let Some(k) = key {
            key_matches(&rec.key, k)
        } else {
            false
        };
        if matched {
            found = Some(rec);
            break;
        }
    }
    let rec = found.ok_or_else(|| "matching diff record not found".to_string())?;
    let status = *entry.status.lock().await;
    Ok(json!({
        "job_id": entry.job_id.to_string(),
        "status": status.as_str(),
        "diff": rec,
        "explanation": explain_text(&rec),
    }))
}

async fn tool_generate_report(state: &AppState, args: &JsonValue) -> Result<JsonValue, String> {
    let entry = get_job(state, args).await?;
    let format_arg = opt_string(args, "format")?;
    let output = opt_string(args, "output")?.map(PathBuf::from);
    let format = match (&format_arg, &output) {
        (Some(f), _) => ReportFormat::parse(f).map_err(|e| e.to_string())?,
        (None, Some(path)) => ReportFormat::resolve(path, None).map_err(|e| e.to_string())?,
        (None, None) => ReportFormat::Json,
    };
    let progress = entry.runtime.progress.lock().await.clone();
    let report = Report::from_progress(&progress);
    let rendered = report
        .render(format)
        .map_err(|e| format!("render report: {e}"))?;
    let rendered = state.sanitize_text(&rendered).await;
    if let Some(path) = &output {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("create report directory: {e}"))?;
            }
        }
        std::fs::write(path, &rendered)
            .map_err(|e| format!("write report {}: {e}", path.display()))?;
    }
    let status = *entry.status.lock().await;
    Ok(json!({
        "job_id": entry.job_id.to_string(),
        "status": status.as_str(),
        "format": match format {
            ReportFormat::Json => "json",
            ReportFormat::Html => "html",
            ReportFormat::Markdown => "markdown",
        },
        "output": output.as_ref().map(|p| p.display().to_string()),
        "report": rendered,
    }))
}

fn dialect_of_dsn(dsn: &str) -> &'static str {
    let lower = dsn.to_ascii_lowercase();
    if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
        "postgres"
    } else if lower.starts_with("mysql://") || lower.starts_with("mariadb://") {
        "mysql"
    } else {
        "unknown"
    }
}

fn tool_list_connections(state: &AppState) -> JsonValue {
    let connections: Vec<JsonValue> = state
        .connections
        .iter()
        .map(|c| {
            let dsn = c.dsn.expose_secret();
            json!({
                "name": c.name,
                "description": c.description,
                "dialect": dialect_of_dsn(dsn),
                "dsn": redact_dsn(dsn),
            })
        })
        .collect();
    json!({ "connections": connections })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diff::KeyValue;

    #[test]
    fn redact_dsn_removes_credentials() {
        assert_eq!(
            redact_dsn("postgresql://postgres:pg@localhost:5432/postgres"),
            "postgresql://***@localhost:5432/postgres"
        );
        assert_eq!(
            redact_dsn("mysql://user:secret@db.example.com/app"),
            "mysql://***@db.example.com/app"
        );
        assert_eq!(
            redact_dsn("postgresql://localhost/db"),
            "postgresql://localhost/db"
        );
        let scrubbed = redact_dsn("postgresql://localhost/db?password=topsecret&user=x");
        assert!(!scrubbed.contains("topsecret"));
        assert!(scrubbed.contains("password=<redacted>"));
    }

    #[test]
    fn scrub_credentials_replaces_known_secrets_and_urls() {
        let secrets = vec!["postgresql://u:p@h/db".to_string()];
        let out = scrub_credentials(
            "connect postgresql://u:p@h/db failed; url postgresql://a:b@x/y",
            &secrets,
        );
        assert!(!out.contains("u:p@h"));
        assert!(!out.contains("a:b@x"));
        assert!(out.contains("<redacted>"));
        assert!(out.contains("postgresql://***@x/y"));
    }

    #[test]
    fn sanitize_json_redacts_secret_keys_nested() {
        let secrets = Vec::new();
        let value = json!({
            "source": {"dsn": "postgresql://u:p@h/db", "table": "t1"},
            "list": [{"password": "x"}, "postgresql://a:b@h/d"],
            "normal": "hello"
        });
        let sanitized = sanitize_json(&value, &secrets);
        assert_eq!(sanitized["source"]["dsn"], "<redacted>");
        assert_eq!(sanitized["list"][0]["password"], "<redacted>");
        assert_eq!(sanitized["list"][1], "postgresql://***@h/d");
        assert_eq!(sanitized["normal"], "hello");
        assert_eq!(sanitized["source"]["table"], "t1");
    }

    #[test]
    fn key_matching_supports_scalar_and_array() {
        let key = vec![KeyValue::Int(42)];
        assert!(key_matches(&key, &json!(42)));
        assert!(key_matches(&key, &json!([42])));
        assert!(!key_matches(&key, &json!(41)));
        assert!(!key_matches(&key, &json!([42, 1])));
        let composite = vec![KeyValue::Int(1), KeyValue::String("a".into())];
        assert!(key_matches(&composite, &json!([1, "a"])));
        assert!(!key_matches(&composite, &json!([1])));
    }

    #[test]
    fn tool_definitions_contains_all_tools() {
        let defs = tool_definitions();
        let arr = defs.as_array().unwrap();
        let names: Vec<&str> = arr
            .iter()
            .map(|d| d.get("name").and_then(|v| v.as_str()).unwrap())
            .collect();
        for expected in tool_names() {
            assert!(names.contains(&expected), "missing tool {expected}");
        }
    }
}
