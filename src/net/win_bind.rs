//! Windows strict outbound interface binding using `IP_UNICAST_IF` (IPv4).
//!
//! Unlike `bind(local_ip)` alone (which relies on Windows Weak-Host source-address routing
//! heuristics), setting `IP_UNICAST_IF` (level `IPPROTO_IP = 0`, option `31`) explicitly
//! forces outbound IPv4 packets through the specified `IfIndex` without changing system
//! routing tables, firewall rules, or requiring administrator privileges.
//!
//! NOTE (Microsoft Winsock quirk): for IPv4 `IP_UNICAST_IF`, `if_index` MUST be passed in
//! **network byte order** (`if_index.to_be()`).

use crate::error::{LoomError, LoomResult};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;
use tokio::net::{TcpSocket, TcpStream};

#[cfg(windows)]
const IPPROTO_IP: i32 = 0;
#[cfg(windows)]
const IP_UNICAST_IF: i32 = 31;

#[cfg(windows)]
#[link(name = "ws2_32")]
unsafe extern "system" {
    fn setsockopt(s: usize, level: i32, optname: i32, optval: *const u8, optlen: i32) -> i32;
    fn WSAGetLastError() -> i32;
}

/// Applies Windows `IP_UNICAST_IF` to an IPv4 Winsock raw socket handle.
/// Returns `Ok(())` on success or a descriptive `LoomError::Network` with the WSA error code.
#[cfg(windows)]
pub fn apply_ipv4_unicast_if(raw_socket: u64, if_index: u32) -> LoomResult<()> {
    if if_index == 0 {
        return Err(LoomError::Config("Interface index must be > 0".into()));
    }
    // Microsoft Winsock requirement: IPv4 IP_UNICAST_IF expects network byte order.
    let if_index_be: u32 = if_index.to_be();
    let rc = unsafe {
        setsockopt(
            raw_socket as usize,
            IPPROTO_IP,
            IP_UNICAST_IF,
            (&if_index_be as *const u32).cast::<u8>(),
            std::mem::size_of::<u32>() as i32,
        )
    };
    if rc != 0 {
        let code = unsafe { WSAGetLastError() };
        return Err(LoomError::Network(format!(
            "setsockopt(IP_UNICAST_IF={if_index}) failed with WSA error {code}"
        )));
    }
    Ok(())
}

#[cfg(not(windows))]
pub fn apply_ipv4_unicast_if(_raw_socket: u64, _if_index: u32) -> LoomResult<()> {
    Ok(())
}

/// Creates an IPv4 TCP socket explicitly bound to `local_ip` AND pinned via `IP_UNICAST_IF`
/// (when `if_index` is available), then connects to `dest` with a timeout.
///
/// This primitive underpins future custom `hyper` connectors, local SOCKS5/HTTP proxies,
/// and remote relay transports.
pub async fn connect_tcp_pinned(
    dest: SocketAddr,
    local_ip: IpAddr,
    if_index: Option<u32>,
    timeout: Duration,
) -> LoomResult<TcpStream> {
    let socket = match dest {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => {
            return Err(LoomError::Config(
                "IPv4 pinning only supports IPv4 destinations".into(),
            ));
        }
    };
    socket.set_nodelay(true)?;

    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawSocket;
        if let Some(idx) = if_index {
            apply_ipv4_unicast_if(socket.as_raw_socket(), idx)?;
        }
    }
    #[cfg(not(windows))]
    let _ = if_index;

    socket.bind(SocketAddr::new(local_ip, 0))?;

    match tokio::time::timeout(timeout, socket.connect(dest)).await {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(e)) => Err(LoomError::Network(format!(
            "Pinned TCP connect to {dest} via {local_ip} failed: {e}"
        ))),
        Err(_) => Err(LoomError::Network(format!(
            "Pinned TCP connect to {dest} via {local_ip} timed out after {} ms",
            timeout.as_millis()
        ))),
    }
}

/// Verifies whether Windows accepts `IP_UNICAST_IF` on a fresh IPv4 TCP socket for `if_index`
/// without needing administrator rights or modifying system routes.
pub fn probe_unicast_if_supported(local_ip: IpAddr, if_index: Option<u32>) -> Result<bool, String> {
    let Some(idx) = if_index else {
        return Ok(false);
    };
    #[cfg(windows)]
    {
        use std::net::TcpListener;
        use std::os::windows::io::AsRawSocket;
        let sock = TcpListener::bind(SocketAddr::new(local_ip, 0)).map_err(|e| e.to_string())?;
        apply_ipv4_unicast_if(sock.as_raw_socket(), idx)
            .map(|_| true)
            .map_err(|e| e.to_string())
    }
    #[cfg(not(windows))]
    {
        let _ = (local_ip, idx);
        Ok(false)
    }
}
