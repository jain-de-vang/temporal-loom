use crate::net::binding::build_bound_client;
use crate::net::discovery::NetworkAdapter;
use reqwest::header::ACCEPT_ENCODING;
use std::collections::HashMap;
use std::process::Command;
use std::time::{Duration, Instant};

const CONNECTIVITY_TRACE_URL: &str = "https://www.cloudflare.com/cdn-cgi/trace";
const CONNECTIVITY_FALLBACK_URL: &str = "https://connectivitycheck.gstatic.com/generate_204";

#[derive(Debug, Clone)]
pub struct ConnectivityResult {
    pub adapter: NetworkAdapter,
    pub online: bool,
    pub latency_ms: u64,
    pub egress_ip: Option<String>,
    pub colo: Option<String>,
    pub error: Option<String>,
}

/// Checks internet reachability, latency, public egress IP, and CDN colo concurrently.
pub async fn check_connectivity_all(
    adapters: &[NetworkAdapter],
    connect_timeout: Duration,
) -> Vec<ConnectivityResult> {
    let mut handles = Vec::with_capacity(adapters.len());
    for adapter in adapters.iter().cloned() {
        handles.push(tokio::spawn(async move {
            check_single(adapter, connect_timeout).await
        }));
    }
    let mut out = Vec::with_capacity(handles.len());
    for h in handles {
        if let Ok(r) = h.await {
            out.push(r);
        }
    }
    out
}

async fn check_single(adapter: NetworkAdapter, connect_timeout: Duration) -> ConnectivityResult {
    let client = match build_bound_client(
        Some(adapter.ipv4),
        connect_timeout,
        Duration::from_secs(8),
        1,
    ) {
        Ok(c) => c,
        Err(e) => {
            return ConnectivityResult {
                adapter,
                online: false,
                latency_ms: 0,
                egress_ip: None,
                colo: None,
                error: Some(e.to_string()),
            };
        }
    };

    let started = Instant::now();
    match client
        .get(CONNECTIVITY_TRACE_URL)
        .header(ACCEPT_ENCODING, "identity")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let latency_ms = started.elapsed().as_millis() as u64;
            let body = resp.text().await.unwrap_or_default();
            let (egress_ip, colo) = parse_cloudflare_trace(&body);
            ConnectivityResult {
                adapter,
                online: true,
                latency_ms,
                egress_ip,
                colo,
                error: None,
            }
        }
        Ok(resp) => {
            let code = resp.status();
            let online = check_fallback(&client).await;
            ConnectivityResult {
                adapter,
                online,
                latency_ms: started.elapsed().as_millis() as u64,
                egress_ip: None,
                colo: None,
                error: if online {
                    None
                } else {
                    Some(format!("HTTP {code}"))
                },
            }
        }
        Err(err) => {
            let online = check_fallback(&client).await;
            ConnectivityResult {
                adapter,
                online,
                latency_ms: started.elapsed().as_millis() as u64,
                egress_ip: None,
                colo: None,
                error: if online { None } else { Some(err.to_string()) },
            }
        }
    }
}

async fn check_fallback(client: &reqwest::Client) -> bool {
    matches!(
        client
            .get(CONNECTIVITY_FALLBACK_URL)
            .header(ACCEPT_ENCODING, "identity")
            .send()
            .await,
        Ok(r) if r.status().is_success()
    )
}

pub fn parse_cloudflare_trace(body: &str) -> (Option<String>, Option<String>) {
    let mut ip = None;
    let mut colo = None;
    for line in body.lines() {
        if let Some(val) = line.strip_prefix("ip=") {
            ip = Some(val.trim().to_string());
        } else if let Some(val) = line.strip_prefix("colo=") {
            colo = Some(val.trim().to_string());
        }
    }
    (ip, colo)
}

/// Returns a warning list if multiple adapters share the exact same public egress IP
/// (which may indicate Weak-Host routing leak or shared upstream NAT/router).
pub fn detect_duplicate_egress(
    online: &[(NetworkAdapter, Option<String>, Option<String>)],
) -> Vec<String> {
    let mut by_ip: HashMap<&str, Vec<String>> = HashMap::new();
    for (adapter, egress, _) in online {
        if let Some(ip) = egress.as_deref() {
            by_ip.entry(ip).or_default().push(adapter.display_name());
        }
    }
    let mut warnings = Vec::new();
    for (ip, adapters) in by_ip {
        if adapters.len() > 1 {
            warnings.push(format!(
                "Adapters share egress IP {ip} ({}) — combined throughput may be limited by a single upstream link or Weak-Host routing.",
                adapters.join(", ")
            ));
        }
    }
    warnings
}

/// Captures OS-level ReceivedBytes per adapter alias on Windows via `Get-NetAdapterStatistics`.
pub fn snapshot_adapter_rx_bytes() -> HashMap<String, u64> {
    if !cfg!(windows) {
        return HashMap::new();
    }
    let script = r#"
$ErrorActionPreference = 'SilentlyContinue'
Get-NetAdapterStatistics | ForEach-Object {
    Write-Output "$($_.Name)|$($_.ReceivedBytes)"
}
"#;
    let output = match Command::new("powershell")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .output()
    {
        Ok(o) if o.status.success() => o,
        _ => return HashMap::new(),
    };
    let mut map = HashMap::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        if let Some((name, val)) = line.trim().split_once('|') {
            if let Ok(bytes) = val.trim().parse::<u64>() {
                map.insert(name.trim().to_string(), bytes);
            }
        }
    }
    map
}
