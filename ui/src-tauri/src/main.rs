#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

//! Minimal Tauri shell for the DbChunk desktop UI.
//!
//! The UI is a static HTML/JS page that talks JSON-RPC 2.0 to a running
//! `dbchunk mcp` server. `mcp_request` is a tiny HTTP/1.1 client implemented
//! on `std::net` so the desktop shell needs no extra HTTP dependencies; it
//! keeps credentials in the plan text supplied by the operator and never logs
//! request bodies.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

fn parse_http_url(url: &str) -> Result<(String, String, String), String> {
    let url = url.trim();
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| "only http:// endpoints are supported (e.g. http://127.0.0.1:8765/mcp)".to_string())?;
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    if authority.is_empty() {
        return Err("endpoint host is empty".to_string());
    }
    let addr = if authority.contains(':') {
        authority.to_string()
    } else {
        format!("{authority}:80")
    };
    let path = if path.is_empty() { "/" } else { path };
    Ok((addr, authority.to_string(), path.to_string()))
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
        let size = usize::from_str_radix(size_text, 16)
            .map_err(|_| format!("invalid chunk size {size_text:?}"))?;
        rest = &rest[line_end + 2..];
        if size == 0 {
            break;
        }
        if rest.len() < size + 2 {
            return Err("truncated chunk body".to_string());
        }
        out.extend_from_slice(&rest[..size]);
        rest = &rest[size + 2..];
    }
    Ok(out)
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
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nAccept: application/json\r\nConnection: close\r\n"
    );
    if method == "POST" {
        let payload = body.unwrap_or("");
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
        req.push_str("\r\n");
        req.push_str(payload);
    } else {
        req.push_str("\r\n");
    }
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;
    stream.flush().map_err(|e| format!("flush request: {e}"))?;

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response".to_string())?;
    let header_text = String::from_utf8_lossy(&raw[..header_end]);
    let mut lines = header_text.lines();
    let status_line = lines.next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("malformed status line {status_line:?}"))?;
    let header_lower = header_text.to_ascii_lowercase();
    let body_bytes = &raw[header_end + 4..];
    let decoded = if header_lower.contains("transfer-encoding: chunked") {
        decode_chunked(body_bytes)?
    } else {
        body_bytes.to_vec()
    };
    let text = String::from_utf8_lossy(&decoded).into_owned();
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}: {text}"));
    }
    Ok(text)
}

#[tauri::command]
fn mcp_request(endpoint: String, method: String, body: Option<String>) -> Result<String, String> {
    http_request(&method, &endpoint, body.as_deref())
}

fn main() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![mcp_request])
        .run(tauri::generate_context!())
        .expect("error while running dbchunk UI");
}
