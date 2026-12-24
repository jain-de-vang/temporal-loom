use crate::config::VERSION;
use crate::error::{LoomError, LoomResult};
use crate::net::discovery::NetworkAdapter;
use crate::net::win_bind::connect_tcp_pinned;
use reqwest::redirect::Policy;
use reqwest::{Client, Proxy};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const TUNNEL_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const TUNNEL_IDLE_TIMEOUT: Duration = Duration::from_secs(180);

static TUNNEL_SEQ: AtomicU64 = AtomicU64::new(1);

/// Strategy for binding outbound HTTP sockets to a specific Windows network adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindingStrategy {
    LocalIpv4Bind,
    LocalIpv4PlusUnicastIf,
}

impl BindingStrategy {
    pub fn as_str(&self) -> &'static str {
        match self {
            BindingStrategy::LocalIpv4Bind => "local_address",
            BindingStrategy::LocalIpv4PlusUnicastIf => "IP_UNICAST_IF",
        }
    }
}

struct AdapterTunnelGuard {
    stop_tx: watch::Sender<bool>,
}

impl Drop for AdapterTunnelGuard {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
    }
}

#[derive(Clone)]
pub struct BoundClient {
    pub adapter: NetworkAdapter,
    pub client: Client,
    pub strategy: BindingStrategy,
    /// Keeps the per-adapter authenticated loopback `IP_UNICAST_IF` tunnel alive
    /// for as long as any clone of this `BoundClient` exists.
    _tunnel: Option<Arc<AdapterTunnelGuard>>,
}

/// Builds a reusable async `reqwest::Client` tuned for streaming multi-WAN transfers.
/// Intentionally omits any whole-request `.timeout(...)`; uses `connect_timeout` and
/// per-read `read_timeout` (stall detection) instead.
pub fn build_bound_client(
    local_ip: Option<IpAddr>,
    connect_timeout: Duration,
    stall_timeout: Duration,
    max_workers: usize,
) -> LoomResult<Client> {
    let mut builder = Client::builder()
        .connect_timeout(connect_timeout)
        .read_timeout(stall_timeout)
        .tcp_nodelay(true)
        .tcp_keepalive(Duration::from_secs(15))
        .tcp_keepalive_interval(Duration::from_secs(5))
        .tcp_keepalive_retries(3)
        .pool_max_idle_per_host(max_workers.max(4))
        .pool_idle_timeout(Duration::from_secs(90))
        .redirect(Policy::limited(10))
        .user_agent(format!("TemporalLoom/{VERSION}"));

    if let Some(ip) = local_ip {
        builder = builder.local_address(ip);
    }

    builder
        .build()
        .map_err(|e| LoomError::Network(format!("Failed to build HTTP client: {e}")))
}

/// Builds a `BoundClient` for a specific adapter.
///
/// On Windows, when `adapter.if_index` is available and a Tokio runtime is active,
/// this spawns a private, token-authenticated loopback tunnel (`127.0.0.1:0`) whose
/// outbound sockets are explicitly pinned with **both** `IP_UNICAST_IF` (Winsock opt `31`,
/// network byte order) **and** `bind(adapter.ipv4)`. End-to-end TLS stays inside `reqwest`
/// (`rustls`). Every outbound HTTP/HTTPS socket from this client uses the pinned tunnel.
pub fn build_adapter_client(
    adapter: &NetworkAdapter,
    connect_timeout: Duration,
    stall_timeout: Duration,
    max_workers: usize,
) -> LoomResult<BoundClient> {
    #[cfg(windows)]
    {
        if let Some(if_index) = adapter.if_index {
            if adapter.ipv4.is_ipv4()
                && !adapter.ipv4.is_loopback()
                && tokio::runtime::Handle::try_current().is_ok()
            {
                match spawn_unicast_if_tunnel(adapter.clone(), if_index, connect_timeout) {
                    Ok((port, token, guard)) => {
                        let proxy = Proxy::all(format!("http://127.0.0.1:{port}"))
                            .map_err(|e| {
                                LoomError::Network(format!(
                                    "Failed to configure adapter tunnel: {e}"
                                ))
                            })?
                            .basic_auth("tl", &token);
                        let client = Client::builder()
                            .proxy(proxy)
                            .connect_timeout(connect_timeout)
                            .read_timeout(stall_timeout)
                            .tcp_nodelay(true)
                            .pool_max_idle_per_host(max_workers.max(4))
                            .pool_idle_timeout(Duration::from_secs(90))
                            .redirect(Policy::limited(10))
                            .user_agent(format!("TemporalLoom/{VERSION}"))
                            .build()
                            .map_err(|e| {
                                LoomError::Network(format!(
                                    "Failed to build IP_UNICAST_IF HTTP client: {e}"
                                ))
                            })?;
                        return Ok(BoundClient {
                            adapter: adapter.clone(),
                            client,
                            strategy: BindingStrategy::LocalIpv4PlusUnicastIf,
                            _tunnel: Some(guard),
                        });
                    }
                    Err(_) => {
                        // Fall through cleanly to local_address binding if loopback tunnel fails.
                    }
                }
            }
        }
    }

    let client = build_bound_client(
        Some(adapter.ipv4),
        connect_timeout,
        stall_timeout,
        max_workers,
    )?;
    Ok(BoundClient {
        adapter: adapter.clone(),
        client,
        strategy: BindingStrategy::LocalIpv4Bind,
        _tunnel: None,
    })
}

pub fn build_adapter_clients(
    adapters: &[NetworkAdapter],
    connect_timeout: Duration,
    stall_timeout: Duration,
    max_workers_per_adapter: usize,
) -> LoomResult<Vec<BoundClient>> {
    let mut clients = Vec::with_capacity(adapters.len());
    for adapter in adapters {
        clients.push(build_adapter_client(
            adapter,
            connect_timeout,
            stall_timeout,
            max_workers_per_adapter,
        )?);
    }
    Ok(clients)
}

#[cfg(windows)]
fn random_hex_token() -> String {
    #[link(name = "bcrypt")]
    unsafe extern "system" {
        fn BCryptGenRandom(
            h_algorithm: *mut std::ffi::c_void,
            pb_buffer: *mut u8,
            cb_buffer: u32,
            dw_flags: u32,
        ) -> i32;
    }

    let mut bytes = [0u8; 16];
    // BCRYPT_USE_SYSTEM_PREFERRED_RNG = 0x2
    let rc = unsafe { BCryptGenRandom(std::ptr::null_mut(), bytes.as_mut_ptr(), 16, 0x2) };
    if rc != 0 {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = TUNNEL_SEQ.fetch_add(1, Ordering::Relaxed) as u128;
        let pid = std::process::id() as u128;
        let mixed = nanos ^ (seq << 64) ^ (pid << 32);
        bytes = mixed.to_le_bytes();
    }
    let mut out = String::with_capacity(32);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity((input.len() + 2) / 3 * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(windows)]
fn spawn_unicast_if_tunnel(
    adapter: NetworkAdapter,
    if_index: u32,
    connect_timeout: Duration,
) -> LoomResult<(u16, String, Arc<AdapterTunnelGuard>)> {
    let std_listener = StdTcpListener::bind("127.0.0.1:0")?;
    std_listener.set_nonblocking(true)?;
    let port = std_listener.local_addr()?.port();
    let listener = TcpListener::from_std(std_listener)?;

    let token = random_hex_token();
    let expected_auth = format!("Basic {}", base64_encode(format!("tl:{token}").as_bytes()));
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let auth_clone = expected_auth.clone();

    tokio::spawn(async move {
        loop {
            if *stop_rx.borrow() {
                break;
            }
            let accepted = accept_or_stop(&listener, &mut stop_rx).await;
            let Some(Ok((client, _))) = accepted else {
                if *stop_rx.borrow() {
                    break;
                }
                continue;
            };
            let ad = adapter.clone();
            let auth = auth_clone.clone();
            tokio::spawn(async move {
                let _ = handle_tunnel_client(client, ad, if_index, connect_timeout, &auth).await;
            });
        }
    });

    Ok((port, token, Arc::new(AdapterTunnelGuard { stop_tx })))
}

async fn accept_or_stop(
    listener: &TcpListener,
    stop_rx: &mut watch::Receiver<bool>,
) -> Option<std::io::Result<(TcpStream, SocketAddr)>> {
    let mut acc = std::pin::pin!(listener.accept());
    let mut stop = std::pin::pin!(wait_stop(stop_rx));
    std::future::poll_fn(|cx| {
        use std::task::Poll;
        if let Poll::Ready(v) = acc.as_mut().poll(cx) {
            return Poll::Ready(Some(v));
        }
        if stop.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

async fn wait_stop(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

fn auth_matches(provided: &str, expected: &str) -> bool {
    let a = provided.trim().as_bytes();
    let b = expected.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn handle_tunnel_client(
    mut client: TcpStream,
    adapter: NetworkAdapter,
    if_index: u32,
    connect_timeout: Duration,
    expected_auth: &str,
) -> LoomResult<()> {
    let _ = client.set_nodelay(true);
    let mut buf = vec![0u8; 8192];
    let mut filled = 0usize;
    let header_end = tokio::time::timeout(TUNNEL_HANDSHAKE_TIMEOUT, async {
        loop {
            if filled >= buf.len() {
                return Err(LoomError::Http("Tunnel header too large".into()));
            }
            let n = client.read(&mut buf[filled..]).await?;
            if n == 0 {
                return Err(LoomError::Network("Tunnel client closed early".into()));
            }
            filled += n;
            if let Some(pos) = buf[..filled]
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .map(|p| p + 4)
            {
                return Ok(pos);
            }
        }
    })
    .await
    .map_err(|_| LoomError::Network("Tunnel handshake timed out".into()))??;

    let header_text = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_text.lines();
    let request_line = lines
        .next()
        .ok_or_else(|| LoomError::Http("Empty tunnel request".into()))?;
    let mut proxy_auth: Option<&str> = None;
    let mut remaining_headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            if kl == "proxy-authorization" {
                proxy_auth = Some(v.trim());
                continue;
            }
            if kl == "proxy-connection" || kl == "connection" || kl == "keep-alive" {
                continue;
            }
        }
        remaining_headers.push(line);
    }

    if !proxy_auth
        .map(|v| auth_matches(v, expected_auth))
        .unwrap_or(false)
    {
        let _ = client
            .write_all(
                b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"TemporalLoom\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
        return Ok(());
    }

    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let version = parts.next().unwrap_or("HTTP/1.1");

    if method.eq_ignore_ascii_case("CONNECT") {
        let (host, port) = parse_tunnel_host_port(target, 443)?;
        let remote_addr = resolve_ipv4_timeout(&host, port, connect_timeout).await?;
        let remote =
            connect_tcp_pinned(remote_addr, adapter.ipv4, Some(if_index), connect_timeout).await?;
        client
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await?;
        relay_bidi(client, remote).await;
        return Ok(());
    }

    let stripped = target
        .strip_prefix("http://")
        .ok_or_else(|| LoomError::Http(format!("Unsupported tunnel target: {target}")))?;
    let (authority, path) = match stripped.find('/') {
        Some(idx) => (&stripped[..idx], &stripped[idx..]),
        None => (stripped, "/"),
    };
    let (host, port) = parse_tunnel_host_port(authority, 80)?;
    let remote_addr = resolve_ipv4_timeout(&host, port, connect_timeout).await?;
    let mut remote =
        connect_tcp_pinned(remote_addr, adapter.ipv4, Some(if_index), connect_timeout).await?;

    let mut rebuilt = format!("{method} {path} {version}\r\n");
    for h in remaining_headers {
        rebuilt.push_str(h);
        rebuilt.push_str("\r\n");
    }
    rebuilt.push_str("Connection: close\r\n\r\n");
    remote.write_all(rebuilt.as_bytes()).await?;
    if filled > header_end {
        remote.write_all(&buf[header_end..filled]).await?;
    }
    relay_bidi(client, remote).await;
    Ok(())
}

async fn relay_bidi(client: TcpStream, remote: TcpStream) {
    let (mut cr, mut cw) = client.into_split();
    let (mut rr, mut rw) = remote.into_split();
    let epoch = std::time::Instant::now();
    let last_activity_ms = Arc::new(AtomicU64::new(0));
    let act_c2r = Arc::clone(&last_activity_ms);
    let act_r2c = last_activity_ms;
    let idle_ms = TUNNEL_IDLE_TIMEOUT.as_millis() as u64;

    let c2r = tokio::spawn(async move {
        let mut buf = [0u8; 32 * 1024];
        loop {
            match tokio::time::timeout(Duration::from_secs(30), cr.read(&mut buf)).await {
                Ok(Ok(n)) if n > 0 => {
                    act_c2r.store(epoch.elapsed().as_millis() as u64, Ordering::Relaxed);
                    if rw.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                Err(_) => {
                    let last = act_c2r.load(Ordering::Relaxed);
                    if (epoch.elapsed().as_millis() as u64).saturating_sub(last) >= idle_ms {
                        break;
                    }
                }
                _ => break,
            }
        }
        let _ = rw.shutdown().await;
    });

    let r2c = tokio::spawn(async move {
        let mut buf = [0u8; 32 * 1024];
        loop {
            match tokio::time::timeout(Duration::from_secs(30), rr.read(&mut buf)).await {
                Ok(Ok(n)) if n > 0 => {
                    act_r2c.store(epoch.elapsed().as_millis() as u64, Ordering::Relaxed);
                    if cw.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
                Err(_) => {
                    let last = act_r2c.load(Ordering::Relaxed);
                    if (epoch.elapsed().as_millis() as u64).saturating_sub(last) >= idle_ms {
                        break;
                    }
                }
                _ => break,
            }
        }
        let _ = cw.shutdown().await;
    });

    let _ = c2r.await;
    let _ = r2c.await;
}

fn parse_tunnel_host_port(authority: &str, default_port: u16) -> LoomResult<(String, u16)> {
    let trimmed = authority.trim();
    if trimmed.is_empty() || trimmed.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err(LoomError::Http("Invalid tunnel host".into()));
    }
    let (host, port) = if let Some((h, p)) = trimmed.rsplit_once(':') {
        let port = p
            .parse::<u16>()
            .map_err(|_| LoomError::Http(format!("Invalid tunnel port in '{authority}'")))?;
        if port == 0 {
            return Err(LoomError::Http("Tunnel port must be > 0".into()));
        }
        (h.to_string(), port)
    } else {
        (trimmed.to_string(), default_port)
    };
    if host.is_empty() {
        return Err(LoomError::Http("Empty tunnel host".into()));
    }
    Ok((host, port))
}

async fn resolve_ipv4_timeout(host: &str, port: u16, timeout: Duration) -> LoomResult<SocketAddr> {
    if let Ok(v4) = host.parse::<Ipv4Addr>() {
        return Ok(SocketAddr::new(IpAddr::V4(v4), port));
    }
    let lookup = tokio::time::timeout(timeout, tokio::net::lookup_host((host, port)))
        .await
        .map_err(|_| LoomError::Network(format!("DNS lookup timed out for {host}")))?
        .map_err(|e| LoomError::Network(format!("DNS lookup failed for {host}: {e}")))?;
    for a in lookup {
        if a.is_ipv4() {
            return Ok(a);
        }
    }
    Err(LoomError::Network(format!(
        "No IPv4 address found for {host}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_and_auth_check() {
        assert_eq!(base64_encode(b"tl:secret"), "dGw6c2VjcmV0");
        assert!(auth_matches("Basic dGw6c2VjcmV0", "Basic dGw6c2VjcmV0"));
        assert!(!auth_matches("Basic dGw6d3Jvbmc=", "Basic dGw6c2VjcmV0"));
        assert!(!auth_matches("Basic short", "Basic dGw6c2VjcmV0"));
    }

    #[test]
    fn tunnel_host_port_validation() {
        let (h, p) = parse_tunnel_host_port("fsn1-speed.hetzner.com:443", 443).unwrap();
        assert_eq!((h.as_str(), p), ("fsn1-speed.hetzner.com", 443));
        assert!(parse_tunnel_host_port("evil.com\r\nX-Inject: 1:80", 80).is_err());
        assert!(parse_tunnel_host_port("example.com:0", 80).is_err());
        assert!(parse_tunnel_host_port("", 80).is_err());
    }
}
