use crate::net::binding::build_adapter_client;
use crate::net::discovery::NetworkAdapter;
use crate::net::win_bind::connect_tcp_pinned;
use reqwest::header::ACCEPT_ENCODING;
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::Command;
use std::time::{Duration, Instant};

const PROBE_TARGETS: [SocketAddr; 2] = [
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)), 443),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)), 443),
];
const PROBE_WINDOW: usize = 10;

#[derive(Debug, Clone, Copy, Default)]
pub struct AdapterIoBytes {
    pub rx_bytes: u64,
    pub tx_bytes: u64,
}

#[derive(Debug, Clone, Default)]
pub struct StabilityMetrics {
    pub samples: usize,
    pub rtt_ms: Option<f64>,
    pub jitter_ms: Option<f64>,
    pub packet_loss_pct: f64,
    pub stability_score: u8,
    pub status: &'static str,
}

/// Rolling probe history per adapter tracking TCP connect RTT, jitter, loss %, and stability.
#[derive(Debug, Clone, Default)]
pub struct ProbeHistory {
    /// `Some(rtt_ms)` for success, `None` for timeout/failure.
    samples: VecDeque<Option<f64>>,
}

impl ProbeHistory {
    pub fn record(&mut self, rtt_ms: Option<f64>) {
        if self.samples.len() >= PROBE_WINDOW {
            self.samples.pop_front();
        }
        self.samples.push_back(rtt_ms);
    }

    pub fn metrics(&self) -> StabilityMetrics {
        if self.samples.is_empty() {
            return StabilityMetrics {
                status: "Checking",
                ..Default::default()
            };
        }
        let total = self.samples.len();
        let ok: Vec<f64> = self.samples.iter().filter_map(|&v| v).collect();
        let lost = total - ok.len();
        let loss_pct = (lost as f64 * 100.0) / total as f64;
        if ok.is_empty() {
            return StabilityMetrics {
                samples: total,
                rtt_ms: None,
                jitter_ms: None,
                packet_loss_pct: 100.0,
                stability_score: 0,
                status: "Offline",
            };
        }
        let avg_rtt = ok.iter().sum::<f64>() / ok.len() as f64;
        let jitter = if ok.len() >= 2 {
            let mut sum_diff = 0.0;
            for w in ok.windows(2) {
                sum_diff += (w[1] - w[0]).abs();
            }
            Some(sum_diff / (ok.len() - 1) as f64)
        } else {
            Some(0.0)
        };
        let jitter_penalty = jitter.unwrap_or(0.0).min(150.0) * 0.25;
        let rtt_penalty = (avg_rtt - 50.0).clamp(0.0, 400.0) * 0.05;
        let loss_penalty = loss_pct * 0.9;
        let score = (100.0 - jitter_penalty - rtt_penalty - loss_penalty)
            .clamp(0.0, 100.0)
            .round() as u8;
        let status = if loss_pct >= 50.0 || score < 40 {
            "Degraded"
        } else if loss_pct >= 15.0 || score < 70 {
            "Fair"
        } else {
            "Healthy"
        };
        StabilityMetrics {
            samples: total,
            rtt_ms: Some(avg_rtt),
            jitter_ms: jitter,
            packet_loss_pct: loss_pct,
            stability_score: score,
            status,
        }
    }
}

/// Performs a user-space TCP connect latency probe pinned via Windows `IP_UNICAST_IF`.
pub async fn measure_tcp_rtt_pinned(adapter: &NetworkAdapter, timeout: Duration) -> Option<f64> {
    for target in PROBE_TARGETS {
        let started = Instant::now();
        if connect_tcp_pinned(target, adapter.ipv4, adapter.if_index, timeout)
            .await
            .is_ok()
        {
            return Some(started.elapsed().as_secs_f64() * 1000.0);
        }
    }
    None
}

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
    let bound = match build_adapter_client(&adapter, connect_timeout, Duration::from_secs(8), 1) {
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
    let client = &bound.client;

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
            let online = check_fallback(client).await;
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
            let online = check_fallback(client).await;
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

/// Fast, zero-subprocess Windows OS byte counter reader using `iphlpapi.dll` `GetIfEntry`.
/// Avoids spawning `powershell.exe` every 2 seconds on low-RAM laptops.
#[cfg(windows)]
pub fn snapshot_adapter_io_for(targets: &[(u32, String)]) -> HashMap<String, AdapterIoBytes> {
    #[repr(C)]
    struct MibIfRow {
        wsz_name: [u16; 256],
        dw_index: u32,
        dw_type: u32,
        dw_mtu: u32,
        dw_speed: u32,
        dw_phys_addr_len: u32,
        b_phys_addr: [u8; 8],
        dw_admin_status: u32,
        dw_oper_status: u32,
        dw_last_change: u32,
        dw_in_octets: u32,
        dw_in_ucast_pkts: u32,
        dw_in_nucast_pkts: u32,
        dw_in_discards: u32,
        dw_in_errors: u32,
        dw_in_unknown_protos: u32,
        dw_out_octets: u32,
        dw_out_ucast_pkts: u32,
        dw_out_nucast_pkts: u32,
        dw_out_discards: u32,
        dw_out_errors: u32,
        dw_out_qlen: u32,
        dw_descr_len: u32,
        b_descr: [u8; 256],
    }

    #[link(name = "iphlpapi")]
    unsafe extern "system" {
        fn GetIfEntry(p_if_row: *mut MibIfRow) -> u32;
    }

    let mut map = HashMap::with_capacity(targets.len());
    for (if_index, alias) in targets {
        let mut row: MibIfRow = unsafe { std::mem::zeroed() };
        row.dw_index = *if_index;
        let rc = unsafe { GetIfEntry(&mut row) };
        if rc == 0 {
            map.insert(
                alias.clone(),
                AdapterIoBytes {
                    rx_bytes: row.dw_in_octets as u64,
                    tx_bytes: row.dw_out_octets as u64,
                },
            );
        }
    }
    map
}

#[cfg(not(windows))]
pub fn snapshot_adapter_io_for(_targets: &[(u32, String)]) -> HashMap<String, AdapterIoBytes> {
    HashMap::new()
}

/// Captures OS-level ReceivedBytes and SentBytes per adapter alias on Windows.
pub fn snapshot_adapter_io_counters() -> HashMap<String, AdapterIoBytes> {
    if !cfg!(windows) {
        return HashMap::new();
    }
    let script = r#"
$ErrorActionPreference = 'SilentlyContinue'
Get-NetAdapterStatistics | ForEach-Object {
    Write-Output "$($_.Name)|$($_.ReceivedBytes)|$($_.SentBytes)"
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
        let parts: Vec<&str> = line.trim().split('|').collect();
        if parts.len() >= 3
            && let (Ok(rx), Ok(tx)) = (
                parts[1].trim().parse::<u64>(),
                parts[2].trim().parse::<u64>(),
            )
        {
            map.insert(
                parts[0].trim().to_string(),
                AdapterIoBytes {
                    rx_bytes: rx,
                    tx_bytes: tx,
                },
            );
        }
    }
    map
}

/// Captures OS-level ReceivedBytes per adapter alias on Windows via `Get-NetAdapterStatistics`.
pub fn snapshot_adapter_rx_bytes() -> HashMap<String, u64> {
    snapshot_adapter_io_counters()
        .into_iter()
        .map(|(k, v)| (k, v.rx_bytes))
        .collect()
}
