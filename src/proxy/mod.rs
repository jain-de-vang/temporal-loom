//! Local multi-WAN load-balancing HTTP/HTTPS CONNECT & SOCKS5 proxy.
//!
//! Distributes separate outbound TCP connections across all enabled, healthy Windows
//! adapters using strict `IP_UNICAST_IF` socket pinning (`connect_tcp_pinned`) with
//! health-weighted round-robin, per-adapter failure cooldown, automatic failover, and
//! a live recent-flow log proving which WAN carried each connection.
//!
//! NOTE: This load-balances *separate connections* (like Net-merge / Dispatch-proxy).
//! Single-connection system-wide packet bonding requires a remote relay (`relay/`).

use crate::error::{LoomError, LoomResult};
use crate::logs::LogBuffer;
use crate::net::{NetworkAdapter, connect_tcp_pinned};
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const MAX_RECENT_FLOWS: usize = 25;
const DIAL_FAILURE_COOLDOWN: Duration = Duration::from_secs(5);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const RELAY_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// Scheduling policy for the local multi-WAN load balancer proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyMode {
    /// Health-weighted round-robin across all healthy adapters.
    Balanced,
    /// Latency-first routing (picks lowest RTT healthy adapter; fails over automatically).
    Gaming,
    /// Sticky priority failover (picks lowest priority number healthy adapter).
    Failover,
}

impl ProxyMode {
    pub fn from_str_lossy(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "gaming" => ProxyMode::Gaming,
            "failover" => ProxyMode::Failover,
            _ => ProxyMode::Balanced,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            ProxyMode::Balanced => "balanced",
            ProxyMode::Gaming => "gaming",
            ProxyMode::Failover => "failover",
        }
    }
}

/// Optional domain-to-adapter routing rule (`pattern` may be exact or `*.suffix`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyDomainRule {
    pub pattern: String,
    pub adapter_ip: String,
}

impl ProxyDomainRule {
    pub fn matches_host(&self, host: &str) -> bool {
        let h = host.trim().to_ascii_lowercase();
        let p = self.pattern.trim().to_ascii_lowercase();
        if let Some(suffix) = p.strip_prefix("*.") {
            h == suffix || h.ends_with(&format!(".{suffix}"))
        } else {
            h == p
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProxyAdapterChoice {
    pub adapter: NetworkAdapter,
    pub egress_ip: Option<String>,
    /// Relative scheduling weight (>= 1).
    pub weight: u32,
    /// Adapter priority (lower number = higher priority, default 10).
    pub priority: u16,
    /// Latest measured TCP connect RTT in ms (used in Gaming mode).
    pub rtt_ms: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub struct ProxyAdapterStats {
    pub ipv4: String,
    pub alias: String,
    pub egress_ip: Option<String>,
    pub connections: u64,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub failovers: u64,
    pub cooling_down: bool,
}

#[derive(Debug, Clone)]
pub struct RecentProxyFlow {
    pub timestamp_secs: u64,
    pub protocol: &'static str,
    pub target: String,
    pub adapter_alias: String,
    pub adapter_ipv4: String,
    pub egress_ip: Option<String>,
    pub failover: bool,
    pub status: &'static str,
}

#[derive(Debug, Clone, Default)]
pub struct ProxyStatsSnapshot {
    pub running: bool,
    pub http_addr: String,
    pub socks5_addr: String,
    pub active_connections: usize,
    pub total_connections: u64,
    pub total_failovers: u64,
    pub per_adapter: Vec<ProxyAdapterStats>,
    pub recent_flows: Vec<RecentProxyFlow>,
}

struct AdapterCounters {
    adapter: NetworkAdapter,
    egress_ip: Mutex<Option<String>>,
    connections: AtomicU64,
    rx_bytes: AtomicU64,
    tx_bytes: AtomicU64,
    failovers: AtomicU64,
    cooldown_until: Mutex<Option<Instant>>,
}

impl AdapterCounters {
    fn is_cooling(&self) -> bool {
        self.cooldown_until
            .lock()
            .ok()
            .and_then(|g| *g)
            .map(|u| u > Instant::now())
            .unwrap_or(false)
    }

    fn set_cooldown(&self, dur: Duration) {
        if let Ok(mut g) = self.cooldown_until.lock() {
            *g = Some(Instant::now() + dur);
        }
    }

    fn clear_cooldown(&self) {
        if let Ok(mut g) = self.cooldown_until.lock() {
            *g = None;
        }
    }
}

struct ProxyState {
    choices: Vec<ProxyAdapterChoice>,
    mode: ProxyMode,
    domain_rules: Vec<ProxyDomainRule>,
    rr_cursor: usize,
    counters: HashMap<String, Arc<AdapterCounters>>,
}

#[derive(Clone)]
pub struct MultiWanProxy {
    state: Arc<RwLock<ProxyState>>,
    recent_flows: Arc<Mutex<VecDeque<RecentProxyFlow>>>,
    active_conns: Arc<AtomicUsize>,
    total_conns: Arc<AtomicU64>,
    total_failovers: Arc<AtomicU64>,
    connect_timeout: Duration,
    logs: LogBuffer,
}

impl MultiWanProxy {
    pub fn new(connect_timeout: Duration, logs: LogBuffer) -> Self {
        Self {
            state: Arc::new(RwLock::new(ProxyState {
                choices: Vec::new(),
                mode: ProxyMode::Balanced,
                domain_rules: Vec::new(),
                rr_cursor: 0,
                counters: HashMap::new(),
            })),
            recent_flows: Arc::new(Mutex::new(VecDeque::with_capacity(MAX_RECENT_FLOWS))),
            active_conns: Arc::new(AtomicUsize::new(0)),
            total_conns: Arc::new(AtomicU64::new(0)),
            total_failovers: Arc::new(AtomicU64::new(0)),
            connect_timeout,
            logs,
        }
    }

    fn record_flow(
        &self,
        protocol: &'static str,
        target: String,
        adapter_alias: String,
        adapter_ipv4: String,
        egress_ip: Option<String>,
        failover: bool,
        status: &'static str,
    ) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        if let Ok(mut q) = self.recent_flows.lock() {
            if q.len() >= MAX_RECENT_FLOWS {
                q.pop_front();
            }
            q.push_back(RecentProxyFlow {
                timestamp_secs: ts,
                protocol,
                target,
                adapter_alias,
                adapter_ipv4,
                egress_ip,
                failover,
                status,
            });
        }
    }

    pub fn update_adapters(&self, choices: Vec<ProxyAdapterChoice>) {
        if let Ok(mut st) = self.state.write() {
            for c in &choices {
                let key = c.adapter.ipv4.to_string();
                let entry = st.counters.entry(key).or_insert_with(|| {
                    Arc::new(AdapterCounters {
                        adapter: c.adapter.clone(),
                        egress_ip: Mutex::new(c.egress_ip.clone()),
                        connections: AtomicU64::new(0),
                        rx_bytes: AtomicU64::new(0),
                        tx_bytes: AtomicU64::new(0),
                        failovers: AtomicU64::new(0),
                        cooldown_until: Mutex::new(None),
                    })
                });
                if c.egress_ip.is_some() {
                    if let Ok(mut e) = entry.egress_ip.lock() {
                        *e = c.egress_ip.clone();
                    }
                }
            }
            st.choices = choices;
        }
    }

    pub fn set_mode(&self, mode: ProxyMode) {
        if let Ok(mut st) = self.state.write() {
            st.mode = mode;
        }
    }

    pub fn set_domain_rules(&self, rules: Vec<ProxyDomainRule>) {
        if let Ok(mut st) = self.state.write() {
            st.domain_rules = rules;
        }
    }

    /// Returns the ordered list of candidate adapters for `host` (useful for tests/diagnostics).
    pub fn preview_route_order(&self, host: &str) -> Vec<NetworkAdapter> {
        self.ordered_candidates_for(host)
            .into_iter()
            .map(|(ad, _)| ad)
            .collect()
    }

    fn ordered_candidates_for(&self, host: &str) -> Vec<(NetworkAdapter, Arc<AdapterCounters>)> {
        let Ok(mut st) = self.state.write() else {
            return Vec::new();
        };
        if st.choices.is_empty() {
            return Vec::new();
        }
        let choice_count = st.choices.len();
        let mode = st.mode;

        let pinned_idx = st
            .domain_rules
            .iter()
            .find(|r| r.matches_host(host))
            .and_then(|r| {
                st.choices
                    .iter()
                    .position(|c| c.adapter.ipv4.to_string() == r.adapter_ip)
            });

        let mut order: Vec<usize> = match (pinned_idx, mode) {
            (Some(p), _) => {
                let mut v = vec![p];
                for i in 0..choice_count {
                    if i != p {
                        v.push(i);
                    }
                }
                v
            }
            (None, ProxyMode::Gaming) => {
                let mut idxs: Vec<usize> = (0..choice_count).collect();
                idxs.sort_by(|&a, &b| {
                    let ra = st.choices[a].rtt_ms.unwrap_or(f64::MAX);
                    let rb = st.choices[b].rtt_ms.unwrap_or(f64::MAX);
                    ra.partial_cmp(&rb)
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then_with(|| st.choices[a].priority.cmp(&st.choices[b].priority))
                });
                idxs
            }
            (None, ProxyMode::Failover) => {
                let mut idxs: Vec<usize> = (0..choice_count).collect();
                idxs.sort_by_key(|&i| st.choices[i].priority);
                idxs
            }
            (None, ProxyMode::Balanced) => {
                let mut ring: Vec<usize> = Vec::new();
                for (idx, c) in st.choices.iter().enumerate() {
                    let key = c.adapter.ipv4.to_string();
                    let cooling = st
                        .counters
                        .get(&key)
                        .map(|cnt| cnt.is_cooling())
                        .unwrap_or(false);
                    if cooling {
                        continue;
                    }
                    let reps = c.weight.clamp(1, 8) as usize;
                    for _ in 0..reps {
                        ring.push(idx);
                    }
                }
                if ring.is_empty() {
                    ring.extend(0..choice_count);
                }
                let pick_pos = st.rr_cursor % ring.len();
                st.rr_cursor = st.rr_cursor.wrapping_add(1);
                let first_idx = ring[pick_pos];
                let mut v = vec![first_idx];
                for i in 0..choice_count {
                    if i != first_idx {
                        v.push(i);
                    }
                }
                v
            }
        };

        let mut out = Vec::with_capacity(choice_count);
        for i in order.drain(..) {
            let ad = st.choices[i].adapter.clone();
            let eg = st.choices[i].egress_ip.clone();
            let key = ad.ipv4.to_string();
            let cnt = st
                .counters
                .entry(key)
                .or_insert_with(|| {
                    Arc::new(AdapterCounters {
                        adapter: ad.clone(),
                        egress_ip: Mutex::new(eg),
                        connections: AtomicU64::new(0),
                        rx_bytes: AtomicU64::new(0),
                        tx_bytes: AtomicU64::new(0),
                        failovers: AtomicU64::new(0),
                        cooldown_until: Mutex::new(None),
                    })
                })
                .clone();
            out.push((ad, cnt));
        }
        // Stable partition: put non-cooling adapters before cooling ones.
        out.sort_by_key(|(_, cnt)| if cnt.is_cooling() { 1u8 } else { 0u8 });
        out
    }

    pub fn snapshot(
        &self,
        running: bool,
        http_addr: &str,
        socks5_addr: &str,
    ) -> ProxyStatsSnapshot {
        let mut per_adapter = Vec::new();
        if let Ok(st) = self.state.read() {
            for cnt in st.counters.values() {
                let egress_ip = cnt.egress_ip.lock().ok().and_then(|g| g.clone());
                per_adapter.push(ProxyAdapterStats {
                    ipv4: cnt.adapter.ipv4.to_string(),
                    alias: cnt.adapter.short_label(),
                    egress_ip,
                    connections: cnt.connections.load(Ordering::Relaxed),
                    rx_bytes: cnt.rx_bytes.load(Ordering::Relaxed),
                    tx_bytes: cnt.tx_bytes.load(Ordering::Relaxed),
                    failovers: cnt.failovers.load(Ordering::Relaxed),
                    cooling_down: cnt.is_cooling(),
                });
            }
        }
        per_adapter.sort_by(|a, b| a.alias.cmp(&b.alias));
        let recent_flows = self
            .recent_flows
            .lock()
            .map(|q| q.iter().rev().cloned().collect())
            .unwrap_or_default();
        ProxyStatsSnapshot {
            running,
            http_addr: http_addr.to_string(),
            socks5_addr: socks5_addr.to_string(),
            active_connections: self.active_conns.load(Ordering::Relaxed),
            total_connections: self.total_conns.load(Ordering::Relaxed),
            total_failovers: self.total_failovers.load(Ordering::Relaxed),
            per_adapter,
            recent_flows,
        }
    }

    async fn dial_with_failover(
        &self,
        protocol: &'static str,
        host: &str,
        port: u16,
    ) -> LoomResult<(TcpStream, Arc<AdapterCounters>)> {
        let target = format!("{host}:{port}");
        let addr = resolve_ipv4(host, port, self.connect_timeout).await?;
        let candidates = self.ordered_candidates_for(host);
        if candidates.is_empty() {
            return Err(LoomError::NoAdapters(
                "No enabled adapters available for proxy routing.".into(),
            ));
        }

        let mut last_err = None;
        for (attempt, (adapter, counters)) in candidates.into_iter().enumerate() {
            match connect_tcp_pinned(addr, adapter.ipv4, adapter.if_index, self.connect_timeout)
                .await
            {
                Ok(stream) => {
                    counters.clear_cooldown();
                    counters.connections.fetch_add(1, Ordering::Relaxed);
                    self.total_conns.fetch_add(1, Ordering::Relaxed);
                    let failover = attempt > 0;
                    if failover {
                        counters.failovers.fetch_add(1, Ordering::Relaxed);
                        self.total_failovers.fetch_add(1, Ordering::Relaxed);
                        self.logs.warn(
                            "proxy",
                            format!(
                                "Failover succeeded to {} ({}) for {target}",
                                adapter.short_label(),
                                adapter.ipv4
                            ),
                        );
                    }
                    let eg = counters.egress_ip.lock().ok().and_then(|g| g.clone());
                    self.record_flow(
                        protocol,
                        target,
                        adapter.short_label(),
                        adapter.ipv4.to_string(),
                        eg,
                        failover,
                        "OK",
                    );
                    return Ok((stream, counters));
                }
                Err(err) => {
                    counters.set_cooldown(DIAL_FAILURE_COOLDOWN);
                    self.logs.warn(
                        "proxy",
                        format!(
                            "Connect via {} ({}) failed for {target} (5s cooldown): {err}",
                            adapter.short_label(),
                            adapter.ipv4
                        ),
                    );
                    last_err = Some(err);
                }
            }
        }
        self.record_flow(
            protocol,
            target,
            "none".into(),
            "-".into(),
            None,
            false,
            "FAILED",
        );
        Err(last_err.unwrap_or_else(|| LoomError::Network("All proxy adapters failed.".into())))
    }

    async fn relay(&self, client: TcpStream, remote: TcpStream, counters: Arc<AdapterCounters>) {
        self.active_conns.fetch_add(1, Ordering::Relaxed);
        let (mut cr, mut cw) = client.into_split();
        let (mut rr, mut rw) = remote.into_split();
        let tx_cnt = Arc::clone(&counters);
        let rx_cnt = counters;

        let c2r = tokio::spawn(async move {
            let mut buf = [0u8; 32 * 1024];
            loop {
                match tokio::time::timeout(RELAY_IDLE_TIMEOUT, cr.read(&mut buf)).await {
                    Ok(Ok(n)) if n > 0 => {
                        if rw.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                        tx_cnt.tx_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    }
                    _ => break,
                }
            }
            let _ = rw.shutdown().await;
        });

        let r2c = tokio::spawn(async move {
            let mut buf = [0u8; 32 * 1024];
            loop {
                match tokio::time::timeout(RELAY_IDLE_TIMEOUT, rr.read(&mut buf)).await {
                    Ok(Ok(n)) if n > 0 => {
                        if cw.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                        rx_cnt.rx_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    }
                    _ => break,
                }
            }
            let _ = cw.shutdown().await;
        });

        let _ = c2r.await;
        let _ = r2c.await;
        self.active_conns.fetch_sub(1, Ordering::Relaxed);
    }

    pub async fn run_http_proxy(
        self,
        bind_addr: SocketAddr,
        mut stop_rx: watch::Receiver<bool>,
    ) -> LoomResult<()> {
        let listener = TcpListener::bind(bind_addr).await?;
        self.logs.info(
            "proxy",
            format!("HTTP/CONNECT proxy listening on {bind_addr}"),
        );
        loop {
            if *stop_rx.borrow() {
                break;
            }
            let accept_res = tokio::select_or_poll(listener.accept(), &mut stop_rx).await;
            let Some(Ok((client, _))) = accept_res else {
                if *stop_rx.borrow() {
                    break;
                }
                continue;
            };
            let proxy = self.clone();
            tokio::spawn(async move {
                let _ = proxy.handle_http_client(client).await;
            });
        }
        self.logs.info("proxy", "HTTP/CONNECT proxy stopped");
        Ok(())
    }

    async fn handle_http_client(&self, mut client: TcpStream) -> LoomResult<()> {
        let mut buf = vec![0u8; 8192];
        let mut filled = 0usize;
        let header_end = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
            loop {
                if filled >= buf.len() {
                    return Err(LoomError::Http("HTTP proxy header too large".into()));
                }
                let n = client.read(&mut buf[filled..]).await?;
                if n == 0 {
                    return Err(LoomError::Network("Client closed before headers".into()));
                }
                filled += n;
                if let Some(pos) = find_double_crlf(&buf[..filled]) {
                    return Ok(pos);
                }
            }
        })
        .await
        .map_err(|_| LoomError::Network("HTTP proxy handshake timed out".into()))??;

        let header_text = String::from_utf8_lossy(&buf[..header_end]);
        let mut lines = header_text.lines();
        let request_line = lines
            .next()
            .ok_or_else(|| LoomError::Http("Empty HTTP proxy request".into()))?;
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("");
        let target = parts.next().unwrap_or("");
        let version = parts.next().unwrap_or("HTTP/1.1");

        if method.eq_ignore_ascii_case("CONNECT") {
            let (host, port) = parse_host_port(target, 443)?;
            match self.dial_with_failover("CONNECT", &host, port).await {
                Ok((remote, counters)) => {
                    client
                        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                        .await?;
                    self.relay(client, remote, counters).await;
                }
                Err(_) => {
                    let _ = client
                        .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                        .await;
                }
            }
            return Ok(());
        }

        let stripped = target
            .strip_prefix("http://")
            .ok_or_else(|| LoomError::Http(format!("Unsupported proxy target: {target}")))?;
        let (authority, path) = match stripped.find('/') {
            Some(idx) => (&stripped[..idx], &stripped[idx..]),
            None => (stripped, "/"),
        };
        let (host, port) = parse_host_port(authority, 80)?;
        match self.dial_with_failover("HTTP", &host, port).await {
            Ok((mut remote, counters)) => {
                let mut rebuilt = format!("{method} {path} {version}\r\n");
                for line in lines {
                    if line.is_empty() {
                        continue;
                    }
                    let lower = line.to_ascii_lowercase();
                    if lower.starts_with("proxy-connection:")
                        || lower.starts_with("proxy-authorization:")
                        || lower.starts_with("connection:")
                        || lower.starts_with("keep-alive:")
                    {
                        continue;
                    }
                    rebuilt.push_str(line);
                    rebuilt.push_str("\r\n");
                }
                rebuilt.push_str("Connection: close\r\n\r\n");
                remote.write_all(rebuilt.as_bytes()).await?;
                if filled > header_end {
                    remote.write_all(&buf[header_end..filled]).await?;
                }
                counters
                    .tx_bytes
                    .fetch_add(rebuilt.len() as u64, Ordering::Relaxed);
                self.relay(client, remote, counters).await;
            }
            Err(_) => {
                let _ = client
                    .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        }
        Ok(())
    }

    pub async fn run_socks5_proxy(
        self,
        bind_addr: SocketAddr,
        mut stop_rx: watch::Receiver<bool>,
    ) -> LoomResult<()> {
        let listener = TcpListener::bind(bind_addr).await?;
        self.logs
            .info("proxy", format!("SOCKS5 proxy listening on {bind_addr}"));
        loop {
            if *stop_rx.borrow() {
                break;
            }
            let accept_res = tokio::select_or_poll(listener.accept(), &mut stop_rx).await;
            let Some(Ok((client, _))) = accept_res else {
                if *stop_rx.borrow() {
                    break;
                }
                continue;
            };
            let proxy = self.clone();
            tokio::spawn(async move {
                let _ = proxy.handle_socks5_client(client).await;
            });
        }
        self.logs.info("proxy", "SOCKS5 proxy stopped");
        Ok(())
    }

    async fn handle_socks5_client(&self, mut client: TcpStream) -> LoomResult<()> {
        let (host, port) = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
            let mut greeting = [0u8; 2];
            client.read_exact(&mut greeting).await?;
            if greeting[0] != 0x05 {
                return Err(LoomError::Http("Unsupported SOCKS version".into()));
            }
            let nmethods = greeting[1] as usize;
            let mut methods = vec![0u8; nmethods];
            client.read_exact(&mut methods).await?;
            if !methods.contains(&0x00) {
                client.write_all(&[0x05, 0xFF]).await?;
                return Ok((String::new(), 0));
            }
            client.write_all(&[0x05, 0x00]).await?;

            let mut req_hdr = [0u8; 4];
            client.read_exact(&mut req_hdr).await?;
            if req_hdr[0] != 0x05 || req_hdr[1] != 0x01 {
                client
                    .write_all(&[0x05, 0x07, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                    .await?;
                return Ok((String::new(), 0));
            }

            let host = match req_hdr[3] {
                0x01 => {
                    let mut ip = [0u8; 4];
                    client.read_exact(&mut ip).await?;
                    Ipv4Addr::from(ip).to_string()
                }
                0x03 => {
                    let mut len = [0u8; 1];
                    client.read_exact(&mut len).await?;
                    if len[0] == 0 {
                        return Err(LoomError::Http("Empty SOCKS5 domain".into()));
                    }
                    let mut domain = vec![0u8; len[0] as usize];
                    client.read_exact(&mut domain).await?;
                    String::from_utf8_lossy(&domain).to_string()
                }
                _ => {
                    client
                        .write_all(&[0x05, 0x08, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                        .await?;
                    return Ok((String::new(), 0));
                }
            };
            let mut port_buf = [0u8; 2];
            client.read_exact(&mut port_buf).await?;
            let port = u16::from_be_bytes(port_buf);
            Ok((host, port))
        })
        .await
        .map_err(|_| LoomError::Network("SOCKS5 handshake timed out".into()))??;

        if host.is_empty() || port == 0 {
            return Ok(());
        }

        match self.dial_with_failover("SOCKS5", &host, port).await {
            Ok((remote, counters)) => {
                client
                    .write_all(&[0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                    .await?;
                self.relay(client, remote, counters).await;
            }
            Err(_) => {
                let _ = client
                    .write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                    .await;
            }
        }
        Ok(())
    }
}

mod tokio {
    pub use ::tokio::*;
    use std::future::Future;
    use std::task::Poll;

    pub async fn select_or_poll<F: Future>(
        fut: F,
        stop_rx: &mut ::tokio::sync::watch::Receiver<bool>,
    ) -> Option<F::Output> {
        let mut fut = std::pin::pin!(fut);
        let mut stop = std::pin::pin!(wait_true(stop_rx));
        std::future::poll_fn(|cx| {
            if let Poll::Ready(v) = fut.as_mut().poll(cx) {
                return Poll::Ready(Some(v));
            }
            if stop.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            Poll::Pending
        })
        .await
    }

    async fn wait_true(rx: &mut ::tokio::sync::watch::Receiver<bool>) {
        loop {
            if *rx.borrow() {
                return;
            }
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

async fn resolve_ipv4(host: &str, port: u16, timeout: Duration) -> LoomResult<SocketAddr> {
    if let Ok(v4) = host.parse::<Ipv4Addr>() {
        return Ok(SocketAddr::new(IpAddr::V4(v4), port));
    }
    let addrs = tokio::time::timeout(timeout, tokio::net::lookup_host((host, port)))
        .await
        .map_err(|_| LoomError::Network(format!("DNS lookup timed out for {host}")))?
        .map_err(|e| LoomError::Network(format!("DNS lookup failed for {host}: {e}")))?;
    for a in addrs {
        if a.is_ipv4() {
            return Ok(a);
        }
    }
    Err(LoomError::Network(format!(
        "No IPv4 address found for {host}"
    )))
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4)
}

fn parse_host_port(authority: &str, default_port: u16) -> LoomResult<(String, u16)> {
    let trimmed = authority.trim();
    if trimmed.is_empty() || trimmed.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err(LoomError::Http("Invalid target host".into()));
    }
    if let Some((host, port_s)) = trimmed.rsplit_once(':') {
        let port = port_s
            .parse::<u16>()
            .map_err(|_| LoomError::Http(format!("Invalid port in '{authority}'")))?;
        if host.is_empty() || port == 0 {
            return Err(LoomError::Http(format!("Invalid authority '{authority}'")));
        }
        Ok((host.to_string(), port))
    } else {
        Ok((trimmed.to_string(), default_port))
    }
}
