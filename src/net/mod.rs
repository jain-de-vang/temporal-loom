pub mod binding;
pub mod discovery;
pub mod health;
pub mod monitor;
pub mod win_bind;

pub use binding::{BindingStrategy, BoundClient, build_adapter_clients, build_bound_client};
pub use discovery::{NetworkAdapter, discover_adapters, filter_adapters, parse_ipconfig_all};
pub use health::{
    ConnectivityResult, check_connectivity_all, detect_duplicate_egress, parse_cloudflare_trace,
    snapshot_adapter_rx_bytes,
};
pub use monitor::{AdapterMetricsSnapshot, SpeedMonitor, probe_speeds_concurrent};
pub use win_bind::{apply_ipv4_unicast_if, connect_tcp_pinned, probe_unicast_if_supported};
