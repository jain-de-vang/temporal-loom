//! Local multi-WAN load-balancing HTTP/HTTPS CONNECT & SOCKS5 proxy.
//!
//! Distributes separate outbound TCP connections across all enabled, healthy Windows
//! adapters using strict `IP_UNICAST_IF` socket pinning (`connect_tcp_pinned`) with
//! automatic failover when an adapter fails to reach a destination.
//!
//! NOTE: This load-balances *separate connections* (like Net-merge / Dispatch-proxy).
//! Single-connection system-wide packet bonding requires a remote relay (`relay/`).

use crate::error::{LoomError, LoomResult};
use crate::logs::LogBuffer;
use crate::net::{NetworkAdapter, connect_tcp_pinned};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct ProxyAdapterChoice {
    pub adapter: NetworkAdapter,
    /// Relative scheduling weight (>= 1).
    pub weight: u32,
}

#[derive(Debug, Clone, Default)]
pub struct ProxyAdapterStats {
    pub ipv4: String,
    pub alias: String,
    pub connections: u64,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub failovers: u64,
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
}

struct AdapterCounters {
    adapter: NetworkAdapter,
    connections: AtomicU64,
    rx_bytes: AtomicU64,
    tx_bytes: AtomicU64,
    failovers: AtomicU64,
}

struct ProxyState {
    choices: Vec<ProxyAdapterChoice>,
    rr_cursor: usize,
    counters: HashMap<String, Arc<AdapterCounters>>,
}

#[derive(Clone)]
pub struct MultiWanProxy {
    state: Arc<RwLock<ProxyState>>,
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
                rr_cursor: 0,
                counters: HashMap::new(),
            })),
            active_conns: Arc::new(AtomicUsize::new(0)),
            total_conns: Arc::new(AtomicU64::new(0)),
            total_failovers: Arc::new(AtomicU64::new(0)),
            connect_timeout,
            logs,
        }
    }

    pub fn update_adapters(&self, choices: Vec<ProxyAdapterChoice>) {
        if let Ok(mut st) = self.state.write() {
            for c in &choices {
                let key = c.adapter.ipv4.to_string();
                st.counters.entry(key).or_insert_with(|| {
                    Arc::new(AdapterCounters {
                        adapter: c.adapter.clone(),
                        connections: AtomicU64::new(0),
                        rx_bytes: AtomicU64::new(0),
                        tx_bytes: AtomicU64::new(0),
                        failovers: AtomicU64::new(0),
                    })
                });
            }
            st.choices = choices;
        }
    }

    /// Returns adapters ordered starting at the next weighted round-robin selection,
    /// so every remaining healthy adapter serves as an automatic failover target.
    fn ordered_candidates(&self) -> Vec<(NetworkAdapter, Arc<AdapterCounters>)> {
        let Ok(mut st) = self.state.write() else {
            return Vec::new();
        };
        if st.choices.is_empty() {
            return Vec::new();
        }
        let mut ring: Vec<usize> = Vec::new();
        for (idx, c) in st.choices.iter().enumerate() {
            let reps = c.weight.clamp(1, 8) as usize;
            for _ in 0..reps {
                ring.push(idx);
            }
        }
        let pick_pos = st.rr_cursor % ring.len();
        st.rr_cursor = st.rr_cursor.wrapping_add(1);
        let first_idx = ring[pick_pos];

        let choice_count = st.choices.len();
        let mut out = Vec::with_capacity(choice_count);
        let mut push_idx = |i: usize| {
            let ad = st.choices[i].adapter.clone();
            let key = ad.ipv4.to_string();
            let cnt = st
                .counters
                .entry(key)
                .or_insert_with(|| {
                    Arc::new(AdapterCounters {
                        adapter: ad.clone(),
                        connections: AtomicU64::new(0),
                        rx_bytes: AtomicU64::new(0),
                        tx_bytes: AtomicU64::new(0),
                        failovers: AtomicU64::new(0),
                    })
                })
                .clone();
            out.push((ad, cnt));
        };
        push_idx(first_idx);
        for i in 0..choice_count {
            if i != first_idx {
                push_idx(i);
            }
        }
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
                per_adapter.push(ProxyAdapterStats {
                    ipv4: cnt.adapter.ipv4.to_string(),
                    alias: cnt.adapter.short_label(),
                    connections: cnt.connections.load(Ordering::Relaxed),
                    rx_bytes: cnt.rx_bytes.load(Ordering::Relaxed),
                    tx_bytes: cnt.tx_bytes.load(Ordering::Relaxed),
                    failovers: cnt.failovers.load(Ordering::Relaxed),
                });
            }
        }
        per_adapter.sort_by(|a, b| a.alias.cmp(&b.alias));
        ProxyStatsSnapshot {
            running,
            http_addr: http_addr.to_string(),
            socks5_addr: socks5_addr.to_string(),
            active_connections: self.active_conns.load(Ordering::Relaxed),
            total_connections: self.total_conns.load(Ordering::Relaxed),
            total_failovers: self.total_failovers.load(Ordering::Relaxed),
            per_adapter,
        }
    }

    async fn dial_with_failover(
        &self,
        host: &str,
        port: u16,
    ) -> LoomResult<(TcpStream, Arc<AdapterCounters>)> {
        let addr = resolve_ipv4(host, port).await?;
        let candidates = self.ordered_candidates();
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
                    counters.connections.fetch_add(1, Ordering::Relaxed);
                    self.total_conns.fetch_add(1, Ordering::Relaxed);
                    if attempt > 0 {
                        counters.failovers.fetch_add(1, Ordering::Relaxed);
                        self.total_failovers.fetch_add(1, Ordering::Relaxed);
                        self.logs.warn(
                            "proxy",
                            format!(
                                "Failover succeeded to {} ({}) for {host}:{port}",
                                adapter.short_label(),
                                adapter.ipv4
                            ),
                        );
                    }
                    return Ok((stream, counters));
                }
                Err(err) => {
                    self.logs.warn(
                        "proxy",
                        format!(
                            "Connect via {} ({}) failed for {host}:{port}: {err}",
                            adapter.short_label(),
                            adapter.ipv4
                        ),
                    );
                    last_err = Some(err);
                }
            }
        }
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
                match cr.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if rw.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                        tx_cnt.tx_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    }
                }
            }
            let _ = rw.shutdown().await;
        });

        let r2c = tokio::spawn(async move {
            let mut buf = [0u8; 32 * 1024];
            loop {
                match rr.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if cw.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                        rx_cnt.rx_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    }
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
                if let Err(err) = proxy.handle_http_client(client).await {
                    let _ = err;
                }
            });
        }
        self.logs.info("proxy", "HTTP/CONNECT proxy stopped");
        Ok(())
    }

    async fn handle_http_client(&self, mut client: TcpStream) -> LoomResult<()> {
        let mut buf = vec![0u8; 8192];
        let mut filled = 0usize;
        let header_end = loop {
            if filled >= buf.len() {
                return Err(LoomError::Http("HTTP proxy header too large".into()));
            }
            let n = client.read(&mut buf[filled..]).await?;
            if n == 0 {
                return Ok(());
            }
            filled += n;
            if let Some(pos) = find_double_crlf(&buf[..filled]) {
                break pos;
            }
        };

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
            match self.dial_with_failover(&host, port).await {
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

        // Standard plain HTTP proxy request (e.g., GET http://host[:port]/path HTTP/1.1)
        let stripped = target
            .strip_prefix("http://")
            .ok_or_else(|| LoomError::Http(format!("Unsupported proxy target: {target}")))?;
        let (authority, path) = match stripped.find('/') {
            Some(idx) => (&stripped[..idx], &stripped[idx..]),
            None => (stripped, "/"),
        };
        let (host, port) = parse_host_port(authority, 80)?;
        match self.dial_with_failover(&host, port).await {
            Ok((mut remote, counters)) => {
                let mut rebuilt = format!("{method} {path} {version}\r\n");
                for line in lines {
                    if line.to_ascii_lowercase().starts_with("proxy-connection:") {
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
            return Ok(());
        }
        client.write_all(&[0x05, 0x00]).await?;

        let mut req_hdr = [0u8; 4];
        client.read_exact(&mut req_hdr).await?;
        if req_hdr[0] != 0x05 || req_hdr[1] != 0x01 {
            // Only CONNECT (0x01) is supported.
            client
                .write_all(&[0x05, 0x07, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                .await?;
            return Ok(());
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
                let mut domain = vec![0u8; len[0] as usize];
                client.read_exact(&mut domain).await?;
                String::from_utf8_lossy(&domain).to_string()
            }
            _ => {
                client
                    .write_all(&[0x05, 0x08, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                    .await?;
                return Ok(());
            }
        };
        let mut port_buf = [0u8; 2];
        client.read_exact(&mut port_buf).await?;
        let port = u16::from_be_bytes(port_buf);

        match self.dial_with_failover(&host, port).await {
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

/// Zero-macro helper racing a future against `stop_rx` becoming true.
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

async fn resolve_ipv4(host: &str, port: u16) -> LoomResult<SocketAddr> {
    if let Ok(v4) = host.parse::<Ipv4Addr>() {
        return Ok(SocketAddr::new(IpAddr::V4(v4), port));
    }
    let addrs = tokio::net::lookup_host((host, port))
        .await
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
    if let Some((host, port_s)) = trimmed.rsplit_once(':') {
        let port = port_s
            .parse::<u16>()
            .map_err(|_| LoomError::Http(format!("Invalid port in '{authority}'")))?;
        Ok((host.to_string(), port))
    } else if !trimmed.is_empty() {
        Ok((trimmed.to_string(), default_port))
    } else {
        Err(LoomError::Http("Empty target host".into()))
    }
}
