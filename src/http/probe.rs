use crate::error::{LoomError, LoomResult};
use crate::net::{BoundClient, build_bound_client};
use reqwest::header::{ACCEPT_ENCODING, CONTENT_RANGE, ETAG, LAST_MODIFIED, RANGE, RETRY_AFTER};
use std::net::IpAddr;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentRange {
    pub start: u64,
    pub end: u64,
    pub total: u64,
}

#[derive(Debug, Clone)]
pub struct RemoteFileInfo {
    pub final_url: String,
    /// Planned download length (may be clamped by `--max-mb`).
    pub size: u64,
    /// Server's full remote file size from `Content-Range`.
    pub total_size: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    /// Strong `ETag` preferred per RFC 9110 §13.1.5, else `Last-Modified`.
    pub if_range: Option<String>,
    pub probed_via: Option<IpAddr>,
}

/// Strictly parses HTTP `Content-Range: bytes <start>-<end>/<total>`.
pub fn parse_content_range(header: &str) -> LoomResult<ContentRange> {
    let trimmed = header.trim();
    let rest = trimmed
        .strip_prefix("bytes ")
        .ok_or_else(|| LoomError::Http(format!("Unsupported Content-Range unit: '{trimmed}'")))?;
    let (range_part, total_part) = rest
        .split_once('/')
        .ok_or_else(|| LoomError::Http(format!("Malformed Content-Range header: '{trimmed}'")))?;
    if total_part.trim() == "*" {
        return Err(LoomError::RangeNotSupported(
            "Server omitted total file size (Content-Range: */*)".into(),
        ));
    }
    let total = total_part.trim().parse::<u64>().map_err(|_| {
        LoomError::Http(format!("Invalid total size in Content-Range: '{trimmed}'"))
    })?;
    let (start_s, end_s) = range_part.split_once('-').ok_or_else(|| {
        LoomError::Http(format!("Invalid byte range in Content-Range: '{trimmed}'"))
    })?;
    let start = start_s.trim().parse::<u64>().map_err(|_| {
        LoomError::Http(format!(
            "Invalid start offset in Content-Range: '{trimmed}'"
        ))
    })?;
    let end = end_s.trim().parse::<u64>().map_err(|_| {
        LoomError::Http(format!("Invalid end offset in Content-Range: '{trimmed}'"))
    })?;
    if start > end || end >= total {
        return Err(LoomError::Http(format!(
            "Out-of-bounds Content-Range: '{trimmed}'"
        )));
    }
    Ok(ContentRange { start, end, total })
}

/// Parses total size from HTTP 416 `Content-Range: bytes */<total>`.
pub fn parse_unsatisfiable_total(header: &str) -> Option<u64> {
    let rest = header.trim().strip_prefix("bytes */")?;
    let total_str = rest.trim();
    if total_str == "*" {
        return None;
    }
    total_str.parse::<u64>().ok()
}

pub fn is_strong_etag(etag: &str) -> bool {
    let t = etag.trim();
    !t.is_empty() && !t.starts_with("W/") && !t.starts_with("w/")
}

pub async fn probe_remote_file(
    url: &str,
    clients: &[BoundClient],
    connect_timeout: Duration,
    stall_timeout: Duration,
) -> LoomResult<RemoteFileInfo> {
    let mut last_err: Option<LoomError> = None;

    for bc in clients {
        match probe_with_client(&bc.client, url, Some(bc.adapter.ipv4)).await {
            Ok(info) => return Ok(info),
            Err(err @ LoomError::RangeNotSupported(_)) => return Err(err),
            Err(err) => last_err = Some(err),
        }
    }

    if let Ok(unbound) = build_bound_client(None, connect_timeout, stall_timeout, 1) {
        match probe_with_client(&unbound, url, None).await {
            Ok(info) => return Ok(info),
            Err(err) => last_err = Some(err),
        }
    }

    Err(last_err.unwrap_or_else(|| {
        LoomError::Network("Failed to contact download server on any network adapter.".into())
    }))
}

async fn probe_with_client(
    client: &reqwest::Client,
    url: &str,
    via_ip: Option<IpAddr>,
) -> LoomResult<RemoteFileInfo> {
    let resp = client
        .get(url)
        .header(RANGE, "bytes=0-0")
        .header(ACCEPT_ENCODING, "identity")
        .send()
        .await
        .map_err(|e| LoomError::Network(format!("Probe request failed: {e}")))?;

    let status = resp.status();
    if status.as_u16() == 429 || status.as_u16() == 503 {
        let retry_after_ms = resp
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map(|secs| secs.saturating_mul(1000).min(15_000));
        return Err(LoomError::RateLimited {
            message: format!("HTTP {status} returned by server during probe"),
            retry_after_ms,
        });
    }
    if status.as_u16() == 200 {
        return Err(LoomError::RangeNotSupported(
            "Server returned HTTP 200 OK instead of 206 Partial Content for Range: bytes=0-0"
                .into(),
        ));
    }
    if status.as_u16() != 206 {
        return Err(LoomError::Http(format!(
            "HTTP {status} returned during probe"
        )));
    }

    let final_url = resp.url().to_string();
    let content_range_raw = resp
        .headers()
        .get(CONTENT_RANGE)
        .ok_or_else(|| LoomError::Http("Server omitted Content-Range header on HTTP 206".into()))?
        .to_str()
        .map_err(|e| LoomError::Http(format!("Non-UTF-8 Content-Range header: {e}")))?;
    let parsed = parse_content_range(content_range_raw)?;
    if parsed.start != 0 || parsed.end != 0 {
        return Err(LoomError::Http(format!(
            "Server ignored probe range bytes=0-0, returned '{content_range_raw}'"
        )));
    }

    let etag = resp
        .headers()
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let last_modified = resp
        .headers()
        .get(LAST_MODIFIED)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let if_range = match etag.as_deref() {
        Some(tag) if is_strong_etag(tag) => Some(tag.to_string()),
        _ => last_modified.clone(),
    };

    Ok(RemoteFileInfo {
        final_url,
        size: parsed.total,
        total_size: parsed.total,
        etag,
        last_modified,
        if_range,
        probed_via: via_ip,
    })
}
