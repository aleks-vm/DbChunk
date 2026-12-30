#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

//! Tauri shell for the DbChunk desktop UI.
//!
//! The UI is a static HTML/JS page that talks JSON-RPC 2.0 to a running
//! `dbchunk mcp` server. `mcp_request` is a small HTTP/1.1 client implemented
//! on `std::net` so the desktop shell needs no extra HTTP dependencies; it
//! keeps credentials in the plan text supplied by the operator and never logs
//! request bodies.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// Upper bound for a single MCP response, matching the server's 2 MiB request
/// limit with headroom for pages of diff records and generated reports.
const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// Parse an `http://host[:port][/path][?query]` endpoint into the TCP address
/// to connect to, the value for the `Host` header, and the request target.
fn parse_http_url(url: &str) -> Result<(String, String, String), String> {
    let url = url.trim();
    if url.is_empty() {
        return Err("MCP endpoint is empty".to_string());
    }
    if url.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("MCP endpoint must not contain whitespace or control characters".to_string());
    }
    let rest = url.strip_prefix("http://").ok_or_else(|| {
        "only http:// endpoints are supported (e.g. http://127.0.0.1:8765/mcp)".to_string()
    })?;
    let rest = match rest.find('#') {
        Some(idx) => &rest[..idx],
        None => rest,
    };
    if rest.is_empty() {
        return Err("MCP endpoint is missing a host".to_string());
    }
    let (authority, target) = match rest.find(['/', '?']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() {
        return Err("MCP endpoint host is empty".to_string());
    }
    if authority.contains('@') {
        return Err("MCP endpoint must not contain credentials".to_string());
    }

    let has_port = if let Some(stripped) = authority.strip_prefix('[') {
        let end = stripped
            .find(']')
            .ok_or_else(|| "invalid bracketed IPv6 host in MCP endpoint".to_string())?;
        let host = &stripped[..end];
        if host.is_empty() {
            return Err("MCP endpoint host is empty".to_string());
        }
        let suffix = &stripped[end + 1..];
        if suffix.is_empty() {
            false
        } else if let Some(port) = suffix.strip_prefix(':') {
            validate_port(port)?;
            true
        } else {
            return Err("invalid characters after bracketed host in MCP endpoint".to_string());
        }
    } else if let Some((host, port)) = authority.split_once(':') {
        if host.is_empty() {
            return Err("MCP endpoint host is empty".to_string());
        }
        if port.contains(':') {
            return Err("IPv6 hosts in MCP endpoint must be enclosed in brackets".to_string());
        }
        validate_port(port)?;
        true
    } else {
        false
    };

    let addr = if has_port {
        authority.to_string()
    } else {
        format!("{authority}:80")
    };
    let host = authority.to_string();
    let path = if target.is_empty() {
        "/".to_string()
    } else if target.starts_with('?') {
        format!("/{target}")
    } else {
        target.to_string()
    };
    Ok((addr, host, path))
}

fn validate_port(port: &str) -> Result<(), String> {
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid port {port:?} in MCP endpoint"));
    }
    if port.parse::<u16>().is_err() {
        return Err(format!("port {port:?} in MCP endpoint is out of range"));
    }
    Ok(())
}

fn decode_chunked(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut rest = data;
    loop {
        let line_end = rest
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| "truncated chunked response".to_string())?;
        let line = std::str::from_utf8(&rest[..line_end])
            .map_err(|_| "invalid chunk size line".to_string())?;
        let size_text = line.split(';').next().unwrap_or("").trim();
        if size_text.is_empty() {
            return Err("empty chunk size".to_string());
        }
        let size = usize::from_str_radix(size_text, 16)
            .map_err(|_| format!("invalid chunk size {size_text:?}"))?;
        rest = &rest[line_end + 2..];
        if size == 0 {
            break;
        }
        if rest.len() < size + 2 {
            return Err("truncated chunk body".to_string());
        }
        if &rest[size..size + 2] != b"\r\n" {
            return Err("malformed chunk terminator".to_string());
        }
        out.extend_from_slice(&rest[..size]);
        rest = &rest[size + 2..];
    }
    Ok(out)
}

fn parse_http_response(raw: &[u8]) -> Result<String, String> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response".to_string())?;
    let header_text = String::from_utf8_lossy(&raw[..header_end]);
    let mut lines = header_text.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    if !status_line.starts_with("HTTP/") {
        return Err(format!("malformed status line {status_line:?}"));
    }
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("malformed status line {status_line:?}"))?;
    let mut chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim();
        if name == "transfer-encoding"
            && value
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case("chunked"))
        {
            chunked = true;
        } else if name == "content-length" {
            content_length = Some(
                value
                    .parse::<usize>()
                    .map_err(|_| format!("invalid Content-Length {value:?}"))?,
            );
        }
    }
    let body_bytes = &raw[header_end + 4..];
    let decoded = if status == 204 || status == 304 {
        Vec::new()
    } else if chunked {
        decode_chunked(body_bytes)?
    } else if let Some(len) = content_length {
        if body_bytes.len() < len {
            return Err("truncated HTTP response body".to_string());
        }
        body_bytes[..len].to_vec()
    } else {
        body_bytes.to_vec()
    };
    let text = String::from_utf8_lossy(&decoded).into_owned();
    if !(200..300).contains(&status) {
        let mut snippet: String = text.chars().take(1000).collect();
        if text.chars().count() > 1000 {
            snippet.push('…');
        }
        return Err(format!("HTTP {status}: {snippet}"));
    }
    Ok(text)
}

fn http_request(method: &str, endpoint: &str, body: Option<&str>) -> Result<String, String> {
    let method = method.trim().to_ascii_uppercase();
    if method != "GET" && method != "POST" {
        return Err(format!("unsupported HTTP method {method:?}"));
    }
    let (addr, host, path) = parse_http_url(endpoint)?;
    let mut stream = TcpStream::connect(&addr)
        .map_err(|e| format!("connect {addr}: {e} (is `dbchunk mcp` running?)"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .map_err(|e| format!("set read timeout: {e}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(15)))
        .map_err(|e| format!("set write timeout: {e}"))?;

    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nAccept: application/json\r\nAccept-Encoding: identity\r\nConnection: close\r\n"
    );
    let payload = body.unwrap_or("");
    if method == "POST" {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    req.push_str("\r\n");
    if method == "POST" {
        req.push_str(payload);
    }
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;
    stream.flush().map_err(|e| format!("flush request: {e}"))?;

    let mut raw = Vec::new();
    let mut limited = stream.take((MAX_RESPONSE_BYTES as u64) + 1);
    limited
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    if raw.len() > MAX_RESPONSE_BYTES {
        return Err(format!(
            "MCP response exceeds the {} MiB limit",
            MAX_RESPONSE_BYTES / (1024 * 1024)
        ));
    }
    parse_http_response(&raw)
}

#[tauri::command]
async fn mcp_request(
    endpoint: String,
    method: String,
    body: Option<String>,
) -> Result<String, String> {
    tauri::async_runtime::spawn_blocking(move || http_request(&method, &endpoint, body.as_deref()))
        .await
        .map_err(|e| format!("request task failed: {e}"))?
}

fn main() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![mcp_request])
        .run(tauri::generate_context!())
        .expect("error while running dbchunk UI");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn parses_http_urls() {
        assert_eq!(
            parse_http_url("http://127.0.0.1:8765/mcp").unwrap(),
            (
                "127.0.0.1:8765".to_string(),
                "127.0.0.1:8765".to_string(),
                "/mcp".to_string()
            )
        );
        assert_eq!(
            parse_http_url("http://localhost/").unwrap(),
            (
                "localhost:80".to_string(),
                "localhost".to_string(),
                "/".to_string()
            )
        );
        assert_eq!(
            parse_http_url("http://example.test:8080").unwrap(),
            (
                "example.test:8080".to_string(),
                "example.test:8080".to_string(),
                "/".to_string()
            )
        );
        assert_eq!(
            parse_http_url("http://example.test:8080?x=1").unwrap(),
            (
                "example.test:8080".to_string(),
                "example.test:8080".to_string(),
                "/?x=1".to_string()
            )
        );
        assert_eq!(
            parse_http_url(" http://[::1]:9000/mcp#frag ").unwrap(),
            (
                "[::1]:9000".to_string(),
                "[::1]:9000".to_string(),
                "/mcp".to_string()
            )
        );
        assert_eq!(
            parse_http_url("http://[::1]/mcp").unwrap(),
            (
                "[::1]:80".to_string(),
                "[::1]".to_string(),
                "/mcp".to_string()
            )
        );
    }

    #[test]
    fn rejects_invalid_urls() {
        for bad in [
            "",
            "https://127.0.0.1:8765/mcp",
            "http://",
            "http:///mcp",
            "http://user:pass@localhost/mcp",
            "http://localhost:abc/mcp",
            "http://localhost:99999/mcp",
            "http://localhost:8765/mcp\nX: y",
            "http://::1/mcp",
            "http://[::1/mcp",
        ] {
            assert!(parse_http_url(bad).is_err(), "should reject {bad:?}");
        }
    }

    #[test]
    fn decodes_chunked_bodies() {
        let data = b"4\r\n{\"a\"\r\n3;ext=1\r\n:1}\r\n0\r\n\r\n";
        assert_eq!(decode_chunked(data).unwrap(), b"{\"a\":1}");
        assert!(decode_chunked(b"4\r\nabc").is_err());
        assert!(decode_chunked(b"zz\r\n").is_err());
        assert!(decode_chunked(b"1\r\nab\r\n").is_err());
    }

    #[test]
    fn parses_http_responses() {
        let chunked =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n8\r\n{\"ok\":1}\r\n0\r\n\r\n";
        assert_eq!(parse_http_response(chunked).unwrap(), "{\"ok\":1}");
        let sized = b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n{\"ok\":1}extra";
        assert_eq!(parse_http_response(sized).unwrap(), "{\"ok\":1}");
        let err = parse_http_response(
            b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 2\r\nRetry-After: 5\r\n\r\n{}",
        )
        .unwrap_err();
        assert!(err.contains("HTTP 429"), "{err}");
        assert!(parse_http_response(b"garbage").is_err());
        assert!(parse_http_response(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nab").is_err());
    }

    fn serve_once(response: Vec<u8>) -> (String, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 1024];
            let request = loop {
                let n = stream.read(&mut chunk).unwrap();
                if n == 0 {
                    break String::from_utf8_lossy(&buf).into_owned();
                }
                buf.extend_from_slice(&chunk[..n]);
                let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                    continue;
                };
                let headers = String::from_utf8_lossy(&buf[..end]);
                let len = headers
                    .split("\r\n")
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        if name.eq_ignore_ascii_case("content-length") {
                            value.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                if buf.len() >= end + 4 + len {
                    break String::from_utf8_lossy(&buf[..end + 4 + len]).into_owned();
                }
            };
            let _ = tx.send(request);
            let _ = stream.write_all(&response);
        });
        (format!("http://{addr}/mcp"), rx)
    }

    #[test]
    fn posts_request_and_parses_chunked_response() {
        let (endpoint, rx) = serve_once(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n8\r\n{\"ok\":1}\r\n0\r\n\r\n".to_vec(),
        );
        let body = http_request("post", &endpoint, Some("{\"jsonrpc\":\"2.0\"}")).unwrap();
        assert_eq!(body, "{\"ok\":1}");
        let request = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(request.starts_with("POST /mcp HTTP/1.1\r\n"), "{request}");
        assert!(request.contains("Content-Type: application/json\r\n"));
        assert!(request.contains("Content-Length: 17\r\n"));
        assert!(request.ends_with("\r\n\r\n{\"jsonrpc\":\"2.0\"}"));
    }

    #[test]
    fn returns_sanitized_status_error() {
        let (endpoint, rx) = serve_once(
            b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 12\r\n\r\nunauthorized".to_vec(),
        );
        let err = http_request("GET", &endpoint, None).unwrap_err();
        assert!(err.contains("HTTP 401"), "{err}");
        assert!(err.contains("unauthorized"), "{err}");
        let request = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(request.starts_with("GET /mcp HTTP/1.1\r\n"), "{request}");
    }
}
