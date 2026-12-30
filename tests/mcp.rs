mod common;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use dbchunk::mcp::{self, McpConfig};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use common::database_url;

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn http_post(
    addr: SocketAddr,
    path: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).to_string();
    let status_line = text.lines().next().unwrap_or("");
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let (_, rest) = text.split_once("\r\n\r\n").unwrap_or(("", ""));
    (code, rest.to_string())
}

async fn rpc(addr: SocketAddr, method: &str, params: Value) -> Value {
    let req = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let (code, body) = http_post(addr, "/mcp", &req.to_string(), &[]).await;
    assert_eq!(code, 200, "unexpected status {code}, body={body}");
    serde_json::from_str(&body).unwrap_or_else(|e| panic!("invalid JSON ({e}): {body}"))
}

async fn call_tool(addr: SocketAddr, name: &str, args: Value) -> (bool, String) {
    let resp = rpc(
        addr,
        "tools/call",
        json!({ "name": name, "arguments": args }),
    )
    .await;
    assert!(resp.get("error").is_none(), "unexpected RPC error: {resp}");
    let result = &resp["result"];
    let is_error = result["isError"].as_bool().unwrap_or(true);
    let text = result["content"][0]["text"]
        .as_str()
        .unwrap_or("")
        .to_string();
    (is_error, text)
}

async fn call_tool_json(addr: SocketAddr, name: &str, args: Value) -> Value {
    let (is_error, text) = call_tool(addr, name, args).await;
    assert!(!is_error, "tool {name} failed: {text}");
    serde_json::from_str(&text)
        .unwrap_or_else(|e| panic!("tool {name} returned non-JSON: {e}: {text}"))
}

async fn wait_job(addr: SocketAddr, job_id: &str, timeout: Duration) -> Value {
    let start = Instant::now();
    loop {
        let status = call_tool_json(addr, "get_status", json!({ "job_id": job_id })).await;
        let st = status["status"].as_str().unwrap_or("");
        if matches!(st, "completed" | "failed" | "cancelled") {
            return status;
        }
        assert!(
            start.elapsed() < timeout,
            "job {job_id} did not finish in {timeout:?}; last status: {status}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn test_plan(source: &str, target: &str, partitions: usize) -> dbchunk::plan::Plan {
    dbchunk::plan::Plan {
        source: dbchunk::plan::SourceSpec::new(database_url(), source),
        target: dbchunk::plan::SourceSpec::new(database_url(), target),
        key: vec!["id".into()],
        columns: dbchunk::plan::Columns::All,
        mode: dbchunk::plan::Mode::Strict,
        tolerances: dbchunk::plan::Tolerance::default(),
        partitioning: dbchunk::plan::Partitioning {
            strategy: dbchunk::plan::PartitionStrategy::Auto,
            count: partitions,
            boundaries: Vec::new(),
        },
        batch_size: 1000,
        parallelism: 1,
        max_group_size: 10000,
        allow_null_key: false,
        statement_timeout_ms: None,
        aggregate_timeout_ms: 30_000,
    }
}

#[tokio::test]
async fn mcp_tools_end_to_end() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let dir = tempfile::tempdir().unwrap();
    let conn_file = dir.path().join("connections.yaml");
    std::fs::write(
        &conn_file,
        format!(
            "connections:\n  - name: local\n    dsn: {}\n    description: local test db\n",
            database_url()
        ),
    )
    .unwrap();
    let connections = mcp::load_connections(&conn_file).unwrap();
    let audit_path = dir.path().join("audit.jsonl");
    let server = mcp::serve(McpConfig {
        port: 0,
        connections,
        audit_log: Some(audit_path.clone()),
        rate_limit_per_min: 0,
        ..Default::default()
    })
    .await
    .unwrap();
    let addr = server.addr();

    // Health endpoint.
    let (code, _) = http_post(addr, "/health", "", &[]).await;
    assert_eq!(code, 405); // GET-only route

    // initialize
    let init = rpc(
        addr,
        "initialize",
        json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "test", "version": "1"}
        }),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(init["result"]["serverInfo"]["name"], "dbchunk");
    assert!(init["result"]["capabilities"]["tools"].is_object());

    // notification returns 202 and no body
    let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    let (code, body) = http_post(addr, "/mcp", &note.to_string(), &[]).await;
    assert_eq!(code, 202);
    assert!(body.is_empty());

    // tools/list
    let list = rpc(addr, "tools/list", json!({})).await;
    let tools = list["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    for expected in [
        "compare",
        "get_status",
        "get_diffs",
        "explain_diff",
        "generate_report",
        "list_connections",
        "cancel_job",
    ] {
        assert!(names.contains(&expected), "missing tool {expected}");
        let tool = tools.iter().find(|t| t["name"] == expected).unwrap();
        assert!(tool["description"].as_str().unwrap().len() > 5);
        assert_eq!(tool["inputSchema"]["type"], "object");
    }

    // list_connections redacts credentials.
    let conns = call_tool_json(addr, "list_connections", json!({})).await;
    let arr = conns["connections"].as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["name"], "local");
    assert_eq!(arr[0]["dialect"], "postgres");
    assert!(arr[0]["dsn"].as_str().unwrap().contains("***@"));
    assert!(!arr[0]["dsn"].as_str().unwrap().contains("postgres:pg@"));

    // Invalid plan: parse error is reported as a tool error and does not leak dsn.
    let (is_err, text) = call_tool(
        addr,
        "compare",
        json!({"plan": "source: {dsn: postgresql://user:supersecret@localhost:5432/postgres,\n table: t1}\nkey: []"}),
    )
    .await;
    assert!(is_err, "expected validation error, got: {text}");

    let (is_err, text) = call_tool(
        addr,
        "compare",
        json!({
            "plan": {
                "source": {"dsn": database_url(), "table": "t1"},
                "target": {"dsn": database_url(), "table": "t2"},
                "key": [],
            }
        }),
    )
    .await;
    assert!(is_err);
    assert!(!text.contains("postgres:pg@"), "leaked credentials: {text}");

    // Unknown tool -> JSON-RPC error.
    let unknown = rpc(addr, "tools/call", json!({"name": "nope", "arguments": {}})).await;
    assert_eq!(unknown["error"]["code"], -32602);
    // Unknown method -> -32601.
    let unknown_method = rpc(addr, "does/not/exist", json!({})).await;
    assert_eq!(unknown_method["error"]["code"], -32601);

    // Valid compare run via config_path, with report + checkpoint.
    let plan = test_plan("t1", "t2", 4);
    let config = dir.path().join("plan.yaml");
    std::fs::write(&config, serde_yaml::to_string(&plan).unwrap()).unwrap();
    let output = dir.path().join("diffs.jsonl");
    let report_path = dir.path().join("report.html");
    let cp_dir = dir.path().join("cp");
    let submitted = call_tool_json(
        addr,
        "compare",
        json!({
            "config_path": config.to_str().unwrap(),
            "output": output.to_str().unwrap(),
            "checkpoint_dir": cp_dir.to_str().unwrap(),
            "report": report_path.to_str().unwrap(),
        }),
    )
    .await;
    let job_id = submitted["job_id"].as_str().unwrap().to_string();
    let status = wait_job(addr, &job_id, Duration::from_secs(30)).await;
    assert_eq!(status["status"], "completed", "status: {status}");
    assert_eq!(status["progress"]["diffs_total"], 102);
    assert_eq!(status["progress"]["done"], 4);
    assert_eq!(status["progress"]["failed"], 0);
    assert_eq!(status["written"], 102);
    assert!(report_path.exists());
    assert!(std::fs::read_to_string(&report_path)
        .unwrap()
        .contains("<!DOCTYPE html>"));

    // get_diffs pagination + filters.
    let page = call_tool_json(
        addr,
        "get_diffs",
        json!({"job_id": job_id, "offset": 0, "limit": 10}),
    )
    .await;
    assert_eq!(page["total"], 102);
    assert_eq!(page["returned"], 10);
    assert_eq!(page["diffs"].as_array().unwrap().len(), 10);
    let first_row_index = page["diffs"][0]["row_index"].as_u64().unwrap();

    let missing_right = call_tool_json(
        addr,
        "get_diffs",
        json!({"job_id": job_id, "diff_type": "missing_right"}),
    )
    .await;
    assert_eq!(missing_right["total"], 1);
    assert_eq!(missing_right["diffs"][0]["diff_type"], "missing_right");
    assert_eq!(missing_right["diffs"][0]["key"], json!([5]));

    let by_column = call_tool_json(
        addr,
        "get_diffs",
        json!({"job_id": job_id, "column": "amount", "limit": 5}),
    )
    .await;
    assert_eq!(by_column["total"], 100);
    assert_eq!(by_column["returned"], 5);
    for rec in by_column["diffs"].as_array().unwrap() {
        assert_eq!(rec["column"], "amount");
    }
    // Invalid diff_type and limit are validation errors.
    let (is_err, _) = call_tool(
        addr,
        "get_diffs",
        json!({"job_id": job_id, "diff_type": "bogus"}),
    )
    .await;
    assert!(is_err);
    let (is_err, _) = call_tool(addr, "get_diffs", json!({"job_id": job_id, "limit": 0})).await;
    assert!(is_err);
    let (is_err, _) = call_tool(addr, "get_diffs", json!({"job_id": "not-a-uuid"})).await;
    assert!(is_err);

    // explain_diff by row_index and by key.
    let explained = call_tool_json(
        addr,
        "explain_diff",
        json!({"job_id": job_id, "row_index": first_row_index}),
    )
    .await;
    assert_eq!(explained["diff"]["row_index"], first_row_index);
    assert!(explained["explanation"].as_str().unwrap().len() > 10);

    let explained_by_key =
        call_tool_json(addr, "explain_diff", json!({"job_id": job_id, "key": 5})).await;
    assert_eq!(explained_by_key["diff"]["diff_type"], "missing_right");
    assert_eq!(explained_by_key["diff"]["key"], json!([5]));

    let (is_err, text) = call_tool(
        addr,
        "explain_diff",
        json!({"job_id": job_id, "row_index": 999999}),
    )
    .await;
    assert!(is_err, "expected not found error, got {text:?}");
    let (is_err, _) = call_tool(addr, "explain_diff", json!({"job_id": job_id})).await;
    assert!(is_err);

    // generate_report in all formats.
    let md = call_tool_json(
        addr,
        "generate_report",
        json!({"job_id": job_id, "format": "markdown"}),
    )
    .await;
    assert_eq!(md["format"], "markdown");
    assert!(md["report"]
        .as_str()
        .unwrap()
        .starts_with("# DbChunk Comparison Report"));
    assert!(md["report"]
        .as_str()
        .unwrap()
        .contains("| Total diffs | 102 |"));

    let json_rep = call_tool_json(
        addr,
        "generate_report",
        json!({"job_id": job_id, "format": "json"}),
    )
    .await;
    let parsed: Value = serde_json::from_str(json_rep["report"].as_str().unwrap()).unwrap();
    assert_eq!(parsed["summary"]["diffs_total"], 102);
    assert_eq!(parsed["by_type"]["changed"], 100);
    assert_eq!(parsed["by_type"]["missing_left"], 1);
    assert_eq!(parsed["by_type"]["missing_right"], 1);

    let html_out = dir.path().join("generated.html");
    let html_rep = call_tool_json(
        addr,
        "generate_report",
        json!({"job_id": job_id, "format": "html", "output": html_out.to_str().unwrap()}),
    )
    .await;
    assert!(html_out.exists());
    assert!(html_rep["report"]
        .as_str()
        .unwrap()
        .contains("<!DOCTYPE html>"));
    assert_eq!(html_rep["output"], html_out.to_str().unwrap());

    // Unknown job id errors for status/report/cancel.
    let (is_err, _) = call_tool(
        addr,
        "get_status",
        json!({"job_id": "00000000-0000-0000-0000-000000000000"}),
    )
    .await;
    assert!(is_err);

    // Audit log exists, contains entries, and has no credentials.
    let audit = std::fs::read_to_string(&audit_path).unwrap();
    assert!(!audit.trim().is_empty());
    let entries: Vec<Value> = audit
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(entries.iter().any(|e| e["tool"] == "compare"));
    assert!(entries.iter().any(|e| e["tool"] == "get_status"));
    let tool_compare = entries
        .iter()
        .find(|e| e["tool"] == "compare" && e["ok"] == false)
        .expect("failed compare audit entry");
    assert!(!tool_compare.to_string().contains("supersecret"));
    assert!(
        !audit.contains("postgres:pg@"),
        "audit leaked credentials: {audit}"
    );
    assert!(!audit.contains("supersecret"));

    server.shutdown().await;
}

#[tokio::test]
async fn mcp_rate_limit_returns_429_per_client() {
    let server = mcp::serve(McpConfig {
        port: 0,
        rate_limit_per_min: 2,
        ..Default::default()
    })
    .await
    .unwrap();
    let addr = server.addr();

    let req = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}});
    let body = req.to_string();
    let (code, _) = http_post(addr, "/mcp", &body, &[("x-dbchunk-client", "alice")]).await;
    assert_eq!(code, 200);
    let (code, _) = http_post(addr, "/mcp", &body, &[("x-dbchunk-client", "alice")]).await;
    assert_eq!(code, 200);
    let (code, body) = http_post(addr, "/mcp", &body, &[("x-dbchunk-client", "alice")]).await;
    assert_eq!(code, 429);
    let err: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(err["error"]["code"], -32029);

    // Another client has its own budget.
    let (code, _) = http_post(addr, "/mcp", &body, &[("x-dbchunk-client", "bob")]).await;
    assert_eq!(code, 200);

    server.shutdown().await;
}

#[tokio::test]
async fn mcp_cancel_job_stops_work() {
    let _guard = TEST_LOCK.lock().await;
    common::ensure_fixtures().await;
    let pool = sqlx::PgPool::connect(&database_url()).await.unwrap();
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS mcp_cancel_src; \
         DROP TABLE IF EXISTS mcp_cancel_dst; \
         CREATE TABLE mcp_cancel_src (id integer NOT NULL, v text); \
         INSERT INTO mcp_cancel_src SELECT g, 'v_' || g FROM generate_series(1, 150000) AS g; \
         CREATE TABLE mcp_cancel_dst AS SELECT * FROM mcp_cancel_src; \
         UPDATE mcp_cancel_dst SET v = 'changed' WHERE id % 1000 = 0;",
    )
    .execute(&pool)
    .await
    .unwrap();

    let server = mcp::serve(McpConfig {
        port: 0,
        rate_limit_per_min: 0,
        ..Default::default()
    })
    .await
    .unwrap();
    let addr = server.addr();
    let dir = tempfile::tempdir().unwrap();
    let plan = test_plan("mcp_cancel_src", "mcp_cancel_dst", 8);
    let plan_value = serde_json::to_value(&plan).unwrap();
    let submitted = call_tool_json(
        addr,
        "compare",
        json!({
            "plan": plan_value,
            "output": dir.path().join("diffs.jsonl").to_str().unwrap(),
        }),
    )
    .await;
    let job_id = submitted["job_id"].as_str().unwrap().to_string();

    // Cancel immediately; the job must not run to completion.
    let cancel = call_tool_json(addr, "cancel_job", json!({"job_id": job_id})).await;
    if cancel["cancel_requested"] == true {
        let status = wait_job(addr, &job_id, Duration::from_secs(20)).await;
        assert_eq!(status["status"], "cancelled", "status: {status}");
        assert!(
            status["progress"]["done"].as_u64().unwrap_or(0) < 8,
            "job was not cancelled early: {status}"
        );
    } else {
        // Extremely fast machine finished before cancel arrived; only accept completed.
        let status = wait_job(addr, &job_id, Duration::from_secs(20)).await;
        assert_eq!(status["status"], "completed");
    }
    // Cancelling a finished/unknown job is handled cleanly.
    let (is_err, _) = call_tool(
        addr,
        "cancel_job",
        json!({"job_id": "00000000-0000-0000-0000-000000000000"}),
    )
    .await;
    assert!(is_err);

    let _ =
        sqlx::raw_sql("DROP TABLE IF EXISTS mcp_cancel_src; DROP TABLE IF EXISTS mcp_cancel_dst;")
            .execute(&pool)
            .await;
    server.shutdown().await;
}

#[tokio::test]
async fn mcp_protocol_errors_and_connection_file_validation() {
    let server = mcp::serve(McpConfig::default()).await.unwrap();
    let addr = server.addr();

    // Malformed JSON -> -32700.
    let (code, body) = http_post(addr, "/mcp", "{not json", &[]).await;
    assert_eq!(code, 200);
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["error"]["code"], -32700);

    // Missing method -> -32600.
    let (code, body) = http_post(addr, "/mcp", r#"{"jsonrpc":"2.0","id":1}"#, &[]).await;
    assert_eq!(code, 200);
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["error"]["code"], -32600);

    // Empty batch -> -32600.
    let (_, body) = http_post(addr, "/mcp", "[]", &[]).await;
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["error"]["code"], -32600);

    // Batch request.
    let batch = json!([
        {"jsonrpc": "2.0", "id": 1, "method": "ping"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}
    ]);
    let (code, body) = http_post(addr, "/mcp", &batch.to_string(), &[]).await;
    assert_eq!(code, 200);
    let arr: Vec<Value> = serde_json::from_str(&body).unwrap();
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["id"], 1);
    assert_eq!(arr[1]["id"], 2);

    // ping
    let pong = rpc(addr, "ping", json!({})).await;
    assert_eq!(pong["result"], json!({}));

    // Health via GET would need a GET helper; just check connection file loader.
    let dir = tempfile::tempdir().unwrap();
    let dup = dir.path().join("dup.yaml");
    std::fs::write(
        &dup,
        "connections:\n  - {name: a, dsn: x}\n  - {name: a, dsn: y}\n",
    )
    .unwrap();
    assert!(mcp::load_connections(&dup).is_err());
    let list = dir.path().join("list.yaml");
    std::fs::write(&list, "- {name: a, dsn: 'postgresql://u:p@h/db'}\n").unwrap();
    let conns = mcp::load_connections(&list).unwrap();
    assert_eq!(conns.len(), 1);
    assert_eq!(conns[0].name, "a");
    assert!(!format!("{:?}", conns[0]).contains("u:p@"));

    server.shutdown().await;
}
