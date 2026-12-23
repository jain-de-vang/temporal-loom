use crate::error::{LoomError, LoomResult};
use crate::http::probe::parse_content_range;
use crate::net::binding::BoundClient;
use reqwest::header::{ACCEPT_ENCODING, CONTENT_RANGE, IF_RANGE, RANGE};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const EWMA_ALPHA: f64 = 0.35;
const CIRCUIT_BREAKER_FAILURES: u32 = 5;
const CIRCUIT_BREAKER_COOLDOWN_MS: u64 = 30_000;

#[derive(Debug, Clone)]
pub struct AdapterMetricsSnapshot {
    pub bytes_transferred: u64,
    pub avg_bps: f64,
    pub peak_bps: f64,
    pub chunks_completed: u64,
    pub hedges_won: u64,
    pub retries: u64,
    pub failures: u64,
    pub quota_bytes: Option<u64>,
    pub circuit_open: bool,
}

struct AdapterRuntimeStats {
    bytes: AtomicU64,
    window_bytes: AtomicU64,
    chunks_completed: AtomicU64,
    hedges_won: AtomicU64,
    retries: AtomicU64,
    failures: AtomicU64,
    quota_bytes: Option<u64>,
    dynamic: Mutex<AdapterDynamicState>,
}

struct AdapterDynamicState {
    ewma_bps: f64,
    peak_bps: f64,
    rtt_ms: Option<f64>,
    packet_loss_pct: f64,
    consecutive_failures: u32,
    cooldown_until: Option<Instant>,
    /// Server-requested HTTP 429/503 Retry-After backoff. Never cleared by an already-in-flight
    /// chunk completing on another worker slot.
    rate_limited_until: Option<Instant>,
}

/// Lock-free per-adapter telemetry, EWMA throughput, cooldown, circuit breaker, and quota monitor.
pub struct SpeedMonitor {
    adapters: Vec<AdapterRuntimeStats>,
    total_samples: AtomicU64,
    simultaneous_samples: AtomicU64,
    last_sample_at: Mutex<Instant>,
}

impl SpeedMonitor {
    pub fn new(adapter_count: usize) -> Arc<Self> {
        Self::with_quotas(vec![None; adapter_count])
    }

    pub fn with_quotas(quotas: Vec<Option<u64>>) -> Arc<Self> {
        let now = Instant::now();
        let adapters = quotas
            .into_iter()
            .map(|quota_bytes| AdapterRuntimeStats {
                bytes: AtomicU64::new(0),
                window_bytes: AtomicU64::new(0),
                chunks_completed: AtomicU64::new(0),
                hedges_won: AtomicU64::new(0),
                retries: AtomicU64::new(0),
                failures: AtomicU64::new(0),
                quota_bytes,
                dynamic: Mutex::new(AdapterDynamicState {
                    ewma_bps: 0.0,
                    peak_bps: 0.0,
                    rtt_ms: None,
                    packet_loss_pct: 0.0,
                    consecutive_failures: 0,
                    cooldown_until: None,
                    rate_limited_until: None,
                }),
            })
            .collect();
        Arc::new(Self {
            adapters,
            total_samples: AtomicU64::new(0),
            simultaneous_samples: AtomicU64::new(0),
            last_sample_at: Mutex::new(now),
        })
    }

    pub fn seed_ewma(&self, adapter_index: usize, bytes_per_sec: f64) {
        if let Some(a) = self.adapters.get(adapter_index) {
            if let Ok(mut d) = a.dynamic.lock() {
                d.ewma_bps = bytes_per_sec.max(0.0);
                if d.ewma_bps > d.peak_bps {
                    d.peak_bps = d.ewma_bps;
                }
            }
        }
    }

    pub fn record_bytes(&self, adapter_index: usize, count: u64) {
        if let Some(a) = self.adapters.get(adapter_index) {
            a.bytes.fetch_add(count, Ordering::Relaxed);
            a.window_bytes.fetch_add(count, Ordering::Relaxed);
        }
    }

    pub fn is_quota_exceeded(&self, adapter_index: usize) -> bool {
        let Some(a) = self.adapters.get(adapter_index) else {
            return false;
        };
        let Some(limit) = a.quota_bytes else {
            return false;
        };
        a.bytes.load(Ordering::Relaxed) >= limit
    }

    pub fn all_quotas_exceeded(&self) -> bool {
        !self.adapters.is_empty() && (0..self.adapters.len()).all(|i| self.is_quota_exceeded(i))
    }

    pub fn record_chunk_completed(&self, adapter_index: usize, hedged: bool) {
        if let Some(a) = self.adapters.get(adapter_index) {
            a.chunks_completed.fetch_add(1, Ordering::Relaxed);
            if hedged {
                a.hedges_won.fetch_add(1, Ordering::Relaxed);
            }
            if let Ok(mut d) = a.dynamic.lock() {
                d.consecutive_failures = 0;
                d.cooldown_until = None;
            }
        }
    }

    pub fn record_retry(&self, adapter_index: usize) {
        if let Some(a) = self.adapters.get(adapter_index) {
            a.retries.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_failure(&self, adapter_index: usize, apply_cooldown: bool) {
        self.record_failure_with_cooldown(adapter_index, apply_cooldown, None);
    }

    pub fn record_failure_with_cooldown(
        &self,
        adapter_index: usize,
        apply_cooldown: bool,
        min_cooldown_ms: Option<u64>,
    ) {
        if let Some(a) = self.adapters.get(adapter_index) {
            a.failures.fetch_add(1, Ordering::Relaxed);
            if let Ok(mut d) = a.dynamic.lock() {
                d.consecutive_failures = d.consecutive_failures.saturating_add(1);
                if apply_cooldown {
                    let ms = if let Some(min_ms) = min_cooldown_ms {
                        let shift = (d.consecutive_failures.saturating_sub(1)).min(4);
                        let base_ms = (300u64 << shift).min(5_000);
                        min_ms.max(base_ms).min(15_000)
                    } else if d.consecutive_failures >= CIRCUIT_BREAKER_FAILURES {
                        CIRCUIT_BREAKER_COOLDOWN_MS
                    } else {
                        let shift = (d.consecutive_failures.saturating_sub(1)).min(4);
                        (300u64 << shift).min(5_000)
                    };
                    let until = Instant::now() + Duration::from_millis(ms);
                    d.cooldown_until = Some(until);
                    if min_cooldown_ms.is_some() {
                        d.rate_limited_until = Some(match d.rate_limited_until {
                            Some(existing) if existing > until => existing,
                            _ => until,
                        });
                    }
                }
            }
        }
    }

    pub fn is_circuit_open(&self, adapter_index: usize) -> bool {
        let Some(a) = self.adapters.get(adapter_index) else {
            return false;
        };
        let Ok(d) = a.dynamic.lock() else {
            return false;
        };
        d.consecutive_failures >= CIRCUIT_BREAKER_FAILURES
            && d.cooldown_until
                .map(|u| u > Instant::now())
                .unwrap_or(false)
    }

    pub fn cooldown_remaining(&self, adapter_index: usize) -> Option<Duration> {
        let a = self.adapters.get(adapter_index)?;
        let d = a.dynamic.lock().ok()?;
        let now = Instant::now();
        let trans = d.cooldown_until.filter(|&u| u > now).map(|u| u - now);
        let rl = d.rate_limited_until.filter(|&u| u > now).map(|u| u - now);
        match (trans, rl) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    pub fn total_bytes(&self) -> u64 {
        self.adapters
            .iter()
            .map(|a| a.bytes.load(Ordering::Relaxed))
            .sum()
    }

    pub fn seed_health(&self, adapter_index: usize, rtt_ms: Option<f64>, packet_loss_pct: f64) {
        if let Some(a) = self.adapters.get(adapter_index) {
            if let Ok(mut d) = a.dynamic.lock() {
                d.rtt_ms = rtt_ms;
                d.packet_loss_pct = packet_loss_pct.clamp(0.0, 100.0);
            }
        }
    }

    /// Composite scheduling score combining measured EWMA throughput with latency,
    /// packet loss, and consecutive failure penalties so unstable links get less work.
    pub fn effective_bps(&self, adapter_index: usize) -> f64 {
        let Some(a) = self.adapters.get(adapter_index) else {
            return 0.0;
        };
        let Ok(d) = a.dynamic.lock() else {
            return 0.0;
        };
        if d.ewma_bps <= 0.0 {
            return 0.0;
        }
        let loss_factor = (1.0 - (d.packet_loss_pct / 100.0) * 0.7).clamp(0.2, 1.0);
        let rtt_factor = match d.rtt_ms {
            Some(rtt) if rtt > 300.0 => (1.0 - ((rtt - 300.0) / 1500.0) * 0.4).clamp(0.55, 1.0),
            _ => 1.0,
        };
        let fail_factor = match d.consecutive_failures {
            0 => 1.0,
            1 => 0.75,
            2 => 0.50,
            _ => 0.25,
        };
        d.ewma_bps * loss_factor * rtt_factor * fail_factor
    }

    pub fn total_effective_bps(&self) -> f64 {
        (0..self.adapters.len())
            .map(|i| self.effective_bps(i))
            .sum()
    }

    pub fn ewma_bps(&self, adapter_index: usize) -> f64 {
        self.adapters
            .get(adapter_index)
            .and_then(|a| a.dynamic.lock().ok().map(|d| d.ewma_bps))
            .unwrap_or(0.0)
    }

    pub fn total_ewma_bps(&self) -> f64 {
        (0..self.adapters.len()).map(|i| self.ewma_bps(i)).sum()
    }

    pub fn sample_tick(&self) -> f64 {
        self.sample_tick_with_active(&[])
    }

    /// Samples the latest window across all adapters, updating EWMA throughput.
    /// If `active_mask[i]` is `true` and adapter `i` transferred 0 bytes during this tick,
    /// its EWMA smoothly decays so a stalled link does not stay artificially "fast".
    pub fn sample_tick_with_active(&self, active_mask: &[bool]) -> f64 {
        let now = Instant::now();
        let dt = {
            let mut last = self.last_sample_at.lock().unwrap();
            let elapsed = now.duration_since(*last).as_secs_f64().max(0.001);
            *last = now;
            elapsed
        };

        let mut active_count = 0usize;
        let mut instant_total_bps = 0.0f64;

        for (i, a) in self.adapters.iter().enumerate() {
            let win_bytes = a.window_bytes.swap(0, Ordering::Relaxed);
            let instant_bps = win_bytes as f64 / dt;
            instant_total_bps += instant_bps;
            if win_bytes > 0 {
                active_count += 1;
                if let Ok(mut d) = a.dynamic.lock() {
                    if d.ewma_bps <= 0.0 {
                        d.ewma_bps = instant_bps;
                    } else {
                        d.ewma_bps = EWMA_ALPHA * instant_bps + (1.0 - EWMA_ALPHA) * d.ewma_bps;
                    }
                    if instant_bps > d.peak_bps {
                        d.peak_bps = instant_bps;
                    }
                }
            } else if active_mask.get(i).copied().unwrap_or(false) {
                if let Ok(mut d) = a.dynamic.lock() {
                    if d.ewma_bps > 0.0 {
                        d.ewma_bps *= 0.85;
                    }
                }
            }
        }

        if active_count > 0 {
            self.total_samples.fetch_add(1, Ordering::Relaxed);
            if active_count >= 2 {
                self.simultaneous_samples.fetch_add(1, Ordering::Relaxed);
            }
        }
        instant_total_bps
    }

    pub fn simultaneous_utilization_pct(&self) -> f64 {
        let total = self.total_samples.load(Ordering::Relaxed);
        if total == 0 {
            return 0.0;
        }
        (self.simultaneous_samples.load(Ordering::Relaxed) as f64 * 100.0) / total as f64
    }

    pub fn snapshots(&self, wall_elapsed_secs: f64) -> Vec<AdapterMetricsSnapshot> {
        let denom = wall_elapsed_secs.max(0.001);
        self.adapters
            .iter()
            .enumerate()
            .map(|(i, a)| {
                let bytes_transferred = a.bytes.load(Ordering::Relaxed);
                let peak_bps = a.dynamic.lock().map(|d| d.peak_bps).unwrap_or(0.0);
                AdapterMetricsSnapshot {
                    bytes_transferred,
                    avg_bps: bytes_transferred as f64 / denom,
                    peak_bps,
                    chunks_completed: a.chunks_completed.load(Ordering::Relaxed),
                    hedges_won: a.hedges_won.load(Ordering::Relaxed),
                    retries: a.retries.load(Ordering::Relaxed),
                    failures: a.failures.load(Ordering::Relaxed),
                    quota_bytes: a.quota_bytes,
                    circuit_open: self.is_circuit_open(i),
                }
            })
            .collect()
    }
}

/// Concurrent post-TTFB speed probe across adapters (excludes DNS/TCP/TLS handshake latency).
pub async fn probe_speeds_concurrent(
    clients: &[BoundClient],
    url: &str,
    file_size: u64,
    probe_bytes: u64,
    if_range: Option<&str>,
) -> Vec<Option<f64>> {
    let target = file_size.min(probe_bytes);
    if target == 0 {
        return vec![None; clients.len()];
    }

    let mut handles = Vec::with_capacity(clients.len());
    for bc in clients {
        let bc_clone = bc.clone();
        let url_owned = url.to_string();
        let if_range_owned = if_range.map(|s| s.to_string());
        handles.push(tokio::spawn(async move {
            measure_one(&bc_clone, &url_owned, target, if_range_owned.as_deref()).await
        }));
    }

    let mut out = Vec::with_capacity(clients.len());
    for h in handles {
        match h.await {
            Ok(Ok(bps)) => out.push(Some(bps)),
            _ => out.push(None),
        }
    }
    out
}

async fn measure_one(
    bc: &BoundClient,
    url: &str,
    probe_len: u64,
    if_range: Option<&str>,
) -> LoomResult<f64> {
    let end = probe_len - 1;
    let mut req = bc
        .client
        .get(url)
        .header(RANGE, format!("bytes=0-{end}"))
        .header(ACCEPT_ENCODING, "identity");
    if let Some(tag) = if_range {
        req = req.header(IF_RANGE, tag);
    }

    let mut resp = req
        .send()
        .await
        .map_err(|e| LoomError::Network(format!("Speed probe failed: {e}")))?;

    if resp.status().as_u16() != 206 {
        return Err(LoomError::Http(format!(
            "Speed probe returned HTTP {}",
            resp.status()
        )));
    }
    if let Some(raw_cr) = resp
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
    {
        let cr = parse_content_range(raw_cr)?;
        if cr.start != 0 || cr.end != end {
            return Err(LoomError::Http(format!(
                "Speed probe returned unexpected range {raw_cr}"
            )));
        }
    }

    let body_start = Instant::now();
    let mut received = 0u64;
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| LoomError::Network(format!("Speed probe read failed: {e}")))?
    {
        received += chunk.len() as u64;
        if received > probe_len {
            break;
        }
    }
    if received == 0 {
        return Err(LoomError::Network("Speed probe returned 0 bytes".into()));
    }
    Ok(received as f64 / body_start.elapsed().as_secs_f64().max(0.001))
}
