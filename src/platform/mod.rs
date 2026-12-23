//! Future platform interfaces for system-wide multi-WAN routing and true bonding.
//!
//! IMPORTANT:
//! HTTP byte-range chunking accelerates compatible direct downloads across multiple WAN
//! adapters in user space. It is NOT system-wide packet bonding. True general-purpose
//! multipath bonding (like Speedify) requires a remote relay endpoint or multipath-aware
//! destination (e.g., MPQUIC / UDP tunnel + FEC / packet reordering) plus OS routing hooks
//! (e.g., WinTUN virtual adapter, WFP callout, or per-process proxy).
//!
//! No kernel drivers or system-wide routing changes are implemented here.

use crate::net::NetworkAdapter;
use std::net::IpAddr;
use std::time::Duration;

/// Routing policy modes for future load balancing, failover, and latency-aware scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutingPolicy {
    BalancedThroughput,
    LatencySensitive,
    AutomaticFailover,
    PinnedAdapter,
}

/// Application-specific routing rule for future per-process traffic steering.
#[derive(Debug, Clone)]
pub struct AppRoutingRule {
    pub executable_name: String,
    pub policy: RoutingPolicy,
    pub preferred_adapters: Vec<IpAddr>,
}

/// Per-adapter policy configuration (supports unlimited adapters).
#[derive(Debug, Clone)]
pub struct AdapterPolicy {
    pub adapter_ip: IpAddr,
    pub enabled: bool,
    pub priority: u16,
    pub data_quota_bytes: Option<u64>,
    pub weight_override: Option<f64>,
}

/// Health snapshot exposed to failover controllers and future Windows desktop UI.
#[derive(Debug, Clone)]
pub struct HealthSnapshot {
    pub adapter: NetworkAdapter,
    pub rtt_ms: Option<u64>,
    pub packet_loss_pct: Option<f64>,
    pub throughput_bps: u64,
    pub healthy: bool,
    pub circuit_open: bool,
    pub cooldown_remaining: Duration,
}

/// Future trait for a remote multipath bonding relay (MPQUIC / encrypted UDP tunnel).
pub trait RelayTransport: Send + Sync {
    fn endpoint(&self) -> &str;
    fn supports_fec(&self) -> bool;
    fn active_paths(&self) -> usize;
}

/// Future trait for OS packet-capture / virtual-adapter backends (WinTUN / WFP).
pub trait TunnelBackend: Send + Sync {
    fn backend_name(&self) -> &str;
    fn requires_elevation(&self) -> bool;
}
