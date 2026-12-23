use crate::config::VERSION;
use crate::error::{LoomError, LoomResult};
use crate::net::discovery::NetworkAdapter;
use reqwest::Client;
use reqwest::redirect::Policy;
use std::net::IpAddr;
use std::time::Duration;

/// Strategy for binding outbound HTTP sockets to a specific Windows network adapter.
///
/// Current implementation binds source IPv4 via `reqwest::ClientBuilder::local_address(ip)`.
/// On Windows 11 with separate default gateways this routes per-adapter in normal setups
/// (verified experimentally by distinct egress IPs and `Get-NetAdapterStatistics` counters).
/// Strict Strong-Host pinning (`IP_UNICAST_IF`, `setsockopt` level `IPPROTO_IP`, opt `31`)
/// requires a custom `hyper` connector and is planned as the next transport hardening step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindingStrategy {
    LocalIpv4Bind,
    LocalIpv4PlusUnicastIf,
}

#[derive(Clone)]
pub struct BoundClient {
    pub adapter: NetworkAdapter,
    pub client: Client,
    pub strategy: BindingStrategy,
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

pub fn build_adapter_clients(
    adapters: &[NetworkAdapter],
    connect_timeout: Duration,
    stall_timeout: Duration,
    max_workers_per_adapter: usize,
) -> LoomResult<Vec<BoundClient>> {
    let mut clients = Vec::with_capacity(adapters.len());
    for adapter in adapters {
        let client = build_bound_client(
            Some(adapter.ipv4),
            connect_timeout,
            stall_timeout,
            max_workers_per_adapter,
        )?;
        clients.push(BoundClient {
            adapter: adapter.clone(),
            client,
            strategy: BindingStrategy::LocalIpv4Bind,
        });
    }
    Ok(clients)
}
