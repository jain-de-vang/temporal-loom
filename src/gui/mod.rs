//! Embedded Windows 11 desktop UI server (zero external GUI dependencies).
//! Serves a modern fluent dark-mode dashboard on loopback (`127.0.0.1`) and opens it
//! in a native chromeless Microsoft Edge `--app=` window when available.

use crate::config::{DownloadConfig, VERSION};
use crate::engine::{EngineEvent, EventSink, prepare_online_adapters, run_download_with_adapters};
use crate::error::{LoomError, LoomResult};
use crate::logs::LogBuffer;
use crate::net::{
    AdapterIoBytes, NetworkAdapter, ProbeHistory, StabilityMetrics, check_connectivity_all,
    discover_all_adapters, measure_tcp_rtt_pinned, probe_unicast_if_supported,
    snapshot_adapter_io_counters, snapshot_adapter_io_for,
};
use crate::proxy::{
    MultiWanProxy, ProxyAdapterChoice, ProxyDomainRule, ProxyMode, verify_proxy_health,
};
use crate::settings::{AppSettings, json_esc, json_unesc};
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const INDEX_HTML: &str = include_str!("index.html");
const POPUP_HTML: &str = include_str!("popup.html");
const ADAPTER_SPARK_LEN: usize = 30;

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
struct LiveAdapter {
    adapter: NetworkAdapter,
    online: bool,
    egress_ip: Option<String>,
    colo: Option<String>,
    unicast_if: bool,
    rx_bps: f64,
    tx_bps: f64,
    session_rx_bytes: u64,
    session_tx_bytes: u64,
    rx_history: VecDeque<f64>,
    last_updated_secs: u64,
    history: ProbeHistory,
    metrics: StabilityMetrics,
}

#[derive(Debug, Clone)]
struct DownloadAdapterShare {
    alias: String,
    ipv4: String,
    app_bytes: u64,
    share_pct: f64,
    avg_mbs: f64,
    retries: u64,
}

#[derive(Debug, Clone, Default)]
struct DownloadUiState {
    running: bool,
    state: String,
    output_path: String,
    downloaded_bytes: u64,
    total_bytes: u64,
    instant_bps: f64,
    avg_bps: f64,
    simultaneous_pct: f64,
    elapsed_secs: f64,
    sha256: Option<String>,
    error: Option<String>,
    adapters: Vec<DownloadAdapterShare>,
}

struct UiEventSink {
    dl: Arc<Mutex<DownloadUiState>>,
}

impl EventSink for UiEventSink {
    fn on_event(&self, event: EngineEvent) {
        if let EngineEvent::Progress {
            downloaded_bytes,
            total_bytes,
            instant_bps,
            simultaneous_pct,
        } = event
            && let Ok(mut st) = self.dl.lock()
        {
            st.downloaded_bytes = downloaded_bytes;
            st.total_bytes = total_bytes;
            st.instant_bps = instant_bps;
            st.simultaneous_pct = simultaneous_pct;
        }
    }
}

struct ProxyRuntime {
    stop_tx: watch::Sender<bool>,
    http_addr: String,
    socks5_addr: String,
}

#[derive(Clone)]
pub struct AppState {
    settings: Arc<RwLock<AppSettings>>,
    adapters: Arc<RwLock<Vec<LiveAdapter>>>,
    disconnected: Arc<RwLock<Vec<NetworkAdapter>>>,
    download: Arc<Mutex<DownloadUiState>>,
    dl_cancel: Arc<Mutex<Option<watch::Sender<bool>>>>,
    proxy: MultiWanProxy,
    proxy_rt: Arc<Mutex<Option<ProxyRuntime>>>,
    logs: LogBuffer,
    last_io: Arc<Mutex<(Instant, HashMap<String, AdapterIoBytes>)>>,
    tick_counter: Arc<Mutex<u64>>,
    base_url: Arc<RwLock<String>>,
    proxy_startup_state: Arc<RwLock<String>>,
    proxy_startup_error: Arc<RwLock<Option<String>>>,
    auto_start_suppressed: Arc<std::sync::atomic::AtomicBool>,
    auto_start_in_flight: Arc<std::sync::atomic::AtomicBool>,
}

impl AppState {
    pub fn new() -> Self {
        let settings = AppSettings::load_default();
        let initial_state = if settings.auto_start_proxy_on_launch {
            "starting"
        } else {
            "idle"
        };
        let logs = LogBuffer::new();
        let proxy = MultiWanProxy::new(
            Duration::from_secs(settings.connect_timeout_secs),
            logs.clone(),
        );
        let dl = DownloadUiState {
            state: "Idle".to_string(),
            ..Default::default()
        };
        Self {
            settings: Arc::new(RwLock::new(settings)),
            adapters: Arc::new(RwLock::new(Vec::new())),
            disconnected: Arc::new(RwLock::new(Vec::new())),
            download: Arc::new(Mutex::new(dl)),
            dl_cancel: Arc::new(Mutex::new(None)),
            proxy,
            proxy_rt: Arc::new(Mutex::new(None)),
            logs,
            last_io: Arc::new(Mutex::new((Instant::now(), HashMap::new()))),
            tick_counter: Arc::new(Mutex::new(0)),
            base_url: Arc::new(RwLock::new("http://127.0.0.1:47320/".to_string())),
            proxy_startup_state: Arc::new(RwLock::new(initial_state.to_string())),
            proxy_startup_error: Arc::new(RwLock::new(None)),
            auto_start_suppressed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            auto_start_in_flight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    fn set_startup_status(&self, state: &str, err: Option<String>) {
        if let Ok(mut s) = self.proxy_startup_state.write() {
            *s = state.to_string();
        }
        if let Ok(mut e) = self.proxy_startup_error.write() {
            *e = err;
        }
    }

    pub fn has_healthy_enabled_adapter(&self) -> bool {
        let settings = self.settings.read().unwrap().clone();
        self.adapters
            .read()
            .map(|list| {
                list.iter().any(|a| {
                    a.online
                        && a.metrics.status != "Offline"
                        && settings.adapter_is_enabled(&a.adapter.ipv4)
                })
            })
            .unwrap_or(false)
    }

    /// Safely starts the local proxy and enables the reversible Windows HKCU system proxy
    /// ONLY after adapter discovery succeeds and the live `CONNECT` health check passes.
    /// Single-flight guarded and suppressed if the user clicked Stop during this launch.
    pub async fn maybe_auto_start_proxy(&self) {
        use std::sync::atomic::Ordering;
        let auto_enabled = self.settings.read().unwrap().auto_start_proxy_on_launch;
        if !auto_enabled {
            if !self.is_proxy_running() {
                self.set_startup_status("idle", None);
            }
            return;
        }
        if self.auto_start_suppressed.load(Ordering::SeqCst) || self.is_proxy_running() {
            return;
        }
        if self
            .auto_start_in_flight
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }

        let _guard = AutoStartGuard(Arc::clone(&self.auto_start_in_flight));
        self.set_startup_status("starting", None);

        if !self.has_healthy_enabled_adapter() {
            let msg = "No healthy internet adapter available. Waiting to retry automatically."
                .to_string();
            self.set_startup_status("waiting_for_adapters", Some(msg.clone()));
            self.logs.warn("auto-start", msg);
            return;
        }

        // Re-check suppression right before binding in case user clicked Stop during discovery.
        if self.auto_start_suppressed.load(Ordering::SeqCst) {
            return;
        }

        match self.start_proxy_internal() {
            Ok(()) => {}
            Err(err) => {
                let msg = err.to_string();
                self.set_startup_status("error", Some(msg.clone()));
                self.logs
                    .error("auto-start", format!("Could not bind local proxy: {msg}"));
                return;
            }
        }

        let port = self.settings.read().unwrap().http_proxy_port;
        let http_addr_str = format!("127.0.0.1:{port}");
        let http_addr: SocketAddr = match http_addr_str.parse() {
            Ok(a) => a,
            Err(_) => {
                self.stop_proxy_internal();
                self.set_startup_status("error", Some("Invalid HTTP proxy port.".into()));
                return;
            }
        };

        if let Err(err) = verify_proxy_health(http_addr, Duration::from_secs(6)).await {
            self.stop_proxy_internal();
            let msg =
                format!("Local proxy health check failed — Windows settings unchanged ({err}).");
            self.set_startup_status("error", Some(msg.clone()));
            self.logs.error("auto-start", msg);
            return;
        }

        // User may have clicked Stop while the health check was running.
        if self.auto_start_suppressed.load(Ordering::SeqCst) {
            self.stop_proxy_internal();
            return;
        }

        if let Err(err) = crate::net::sys_proxy::apply_system_proxy(&http_addr_str) {
            let msg = format!("Proxy ready locally, but Windows proxy apply failed: {err}");
            self.set_startup_status("error", Some(msg.clone()));
            self.logs.error("auto-start", msg);
            return;
        }
        {
            let mut s = self.settings.write().unwrap();
            s.manage_system_proxy = true;
            let _ = s.save_default();
        }
        self.set_startup_status("ready", None);
        self.logs.info(
            "auto-start",
            format!("Proxy Ready — Windows system proxy active -> {http_addr_str}"),
        );
    }

    pub async fn refresh_adapters(&self) {
        let all = discover_all_adapters();
        let discovered: Vec<NetworkAdapter> = all.iter().filter(|a| a.is_up).cloned().collect();
        let down: Vec<NetworkAdapter> = all.into_iter().filter(|a| !a.is_up).collect();
        if let Ok(mut d) = self.disconnected.write() {
            *d = down;
        }
        let checks = check_connectivity_all(&discovered, Duration::from_secs(5)).await;
        type SavedAdapterState = (ProbeHistory, VecDeque<f64>, f64, f64, u64, u64);
        let existing: HashMap<String, SavedAdapterState> = self
            .adapters
            .read()
            .map(|list| {
                list.iter()
                    .map(|a| {
                        (
                            a.adapter.ipv4.to_string(),
                            (
                                a.history.clone(),
                                a.rx_history.clone(),
                                a.rx_bps,
                                a.tx_bps,
                                a.session_rx_bytes,
                                a.session_tx_bytes,
                            ),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();

        let ts = now_secs();
        let mut updated = Vec::new();
        for c in checks {
            let key = c.adapter.ipv4.to_string();
            let (history, rx_history, rx_bps, tx_bps, session_rx_bytes, session_tx_bytes) =
                existing.get(&key).cloned().unwrap_or_default();
            let metrics = if c.online {
                history.metrics()
            } else {
                let mut h = history.clone();
                h.record(None);
                h.metrics()
            };
            let unicast_if =
                probe_unicast_if_supported(c.adapter.ipv4, c.adapter.if_index).unwrap_or(false);
            updated.push(LiveAdapter {
                adapter: c.adapter,
                online: c.online,
                egress_ip: c.egress_ip,
                colo: c.colo,
                unicast_if,
                rx_bps,
                tx_bps,
                session_rx_bytes,
                session_tx_bytes,
                rx_history,
                last_updated_secs: ts,
                history,
                metrics,
            });
        }
        self.logs.info(
            "network",
            format!("Discovered {} active IPv4 adapter(s)", updated.len()),
        );
        if let Ok(mut list) = self.adapters.write() {
            *list = updated;
        }
        self.sync_proxy_choices();
    }

    pub async fn monitor_tick(&self) {
        let should_rediscover = {
            let mut tc = self.tick_counter.lock().unwrap();
            *tc += 1;
            (*tc).is_multiple_of(30)
        };
        if should_rediscover {
            self.refresh_adapters().await;
            let cur_state = self.proxy_startup_state.read().unwrap().clone();
            let auto_on = self.settings.read().unwrap().auto_start_proxy_on_launch;
            let suppressed = self
                .auto_start_suppressed
                .load(std::sync::atomic::Ordering::SeqCst);
            if auto_on
                && !suppressed
                && !self.is_proxy_running()
                && matches!(cur_state.as_str(), "waiting_for_adapters" | "error")
            {
                self.maybe_auto_start_proxy().await;
            }
            return;
        }
        // Fast native iphlpapi.dll GetIfEntry path (zero PowerShell subprocesses on 8 GB laptops).
        let targets: Vec<(u32, String)> = self
            .adapters
            .read()
            .map(|l| {
                l.iter()
                    .filter_map(|a| a.adapter.if_index.map(|idx| (idx, a.adapter.alias.clone())))
                    .collect()
            })
            .unwrap_or_default();
        let counters = if !targets.is_empty() {
            let fast = snapshot_adapter_io_for(&targets);
            if !fast.is_empty() {
                fast
            } else {
                snapshot_adapter_io_counters()
            }
        } else {
            snapshot_adapter_io_counters()
        };
        let deltas = {
            let mut guard = self.last_io.lock().unwrap();
            let now = Instant::now();
            let dt = now.duration_since(guard.0).as_secs_f64().max(0.25);
            let mut map: HashMap<String, (f64, f64, u64, u64)> = HashMap::new();
            for (name, cur) in &counters {
                if let Some(prev) = guard.1.get(name) {
                    // Use 32-bit wrapping delta when backed by GetIfEntry counters.
                    let raw_rx = (cur.rx_bytes as u32).wrapping_sub(prev.rx_bytes as u32) as u64;
                    let raw_tx = (cur.tx_bytes as u32).wrapping_sub(prev.tx_bytes as u32) as u64;
                    let drx = raw_rx as f64 / dt;
                    let dtx = raw_tx as f64 / dt;
                    map.insert(name.clone(), (drx, dtx, raw_rx, raw_tx));
                }
            }
            *guard = (now, counters);
            map
        };

        let snapshot: Vec<NetworkAdapter> = self
            .adapters
            .read()
            .map(|l| l.iter().map(|a| a.adapter.clone()).collect())
            .unwrap_or_default();

        let mut rtt_results = Vec::with_capacity(snapshot.len());
        for ad in snapshot {
            rtt_results.push(tokio::spawn(async move {
                (
                    ad.ipv4.to_string(),
                    measure_tcp_rtt_pinned(&ad, Duration::from_secs(2)).await,
                )
            }));
        }
        let mut rtts: HashMap<String, Option<f64>> = HashMap::new();
        for h in rtt_results {
            if let Ok((ip, rtt)) = h.await {
                rtts.insert(ip, rtt);
            }
        }

        let ts = now_secs();
        if let Ok(mut list) = self.adapters.write() {
            for a in list.iter_mut() {
                if let Some(&(rx, tx, raw_rx, raw_tx)) = deltas.get(&a.adapter.alias) {
                    a.rx_bps = rx;
                    a.tx_bps = tx;
                    a.session_rx_bytes = a.session_rx_bytes.saturating_add(raw_rx);
                    a.session_tx_bytes = a.session_tx_bytes.saturating_add(raw_tx);
                    if a.rx_history.len() >= ADAPTER_SPARK_LEN {
                        a.rx_history.pop_front();
                    }
                    a.rx_history.push_back(rx);
                }
                if let Some(&rtt) = rtts.get(&a.adapter.ipv4.to_string()) {
                    a.history.record(rtt);
                    a.metrics = a.history.metrics();
                    a.last_updated_secs = ts;
                }
            }
        }
        self.sync_proxy_choices();
    }

    fn sync_proxy_choices(&self) {
        let settings = self.settings.read().unwrap().clone();
        let list = self.adapters.read().unwrap().clone();
        let mut choices = Vec::new();
        for a in list {
            if !settings.adapter_is_enabled(&a.adapter.ipv4) {
                continue;
            }
            if !a.online || a.metrics.status == "Offline" {
                continue;
            }
            let weight = match a.metrics.stability_score {
                80..=100 => 3,
                55..=79 => 2,
                _ => 1,
            };
            choices.push(ProxyAdapterChoice {
                priority: settings.adapter_priority(&a.adapter.ipv4),
                rtt_ms: a.metrics.rtt_ms,
                adapter: a.adapter,
                egress_ip: a.egress_ip,
                weight,
            });
        }
        self.proxy
            .set_mode(ProxyMode::from_str_lossy(&settings.operating_mode));
        self.proxy
            .set_gaming_bg_limit_mbps(settings.gaming_bg_limit_mbps);
        self.proxy.set_domain_rules(
            settings
                .domain_rules
                .iter()
                .map(|(pattern, adapter_ip)| ProxyDomainRule {
                    pattern: pattern.clone(),
                    adapter_ip: adapter_ip.clone(),
                })
                .collect(),
        );
        self.proxy.update_adapters(choices);
    }

    pub fn is_proxy_running(&self) -> bool {
        self.proxy_rt.lock().map(|g| g.is_some()).unwrap_or(false)
    }

    pub fn is_system_proxy_active(&self) -> bool {
        let port = self.settings.read().unwrap().http_proxy_port;
        crate::net::sys_proxy::is_system_proxy_active_for(&format!("127.0.0.1:{port}"))
    }

    pub fn operating_mode(&self) -> String {
        self.settings.read().unwrap().operating_mode.clone()
    }

    pub fn set_operating_mode(&self, mode: ProxyMode) {
        {
            let mut s = self.settings.write().unwrap();
            s.operating_mode = mode.as_str().to_string();
            let _ = s.save_default();
        }
        self.logs.info(
            "mode",
            format!("Switched operating mode to {}", mode.as_str()),
        );
        self.sync_proxy_choices();
    }

    pub async fn set_system_proxy_enabled(&self, enabled: bool) -> LoomResult<bool> {
        let port = self.settings.read().unwrap().http_proxy_port;
        let http_addr_str = format!("127.0.0.1:{port}");
        let http_addr: SocketAddr = http_addr_str
            .parse()
            .map_err(|_| LoomError::Config("Invalid HTTP proxy port".into()))?;
        if enabled {
            if !self.is_proxy_running() {
                let _ = self.toggle_proxy()?;
            }
            if let Err(err) = verify_proxy_health(http_addr, Duration::from_secs(6)).await {
                self.logs.error(
                    "sys-proxy",
                    format!("Refused to enable Windows system proxy (health check failed): {err}"),
                );
                return Err(LoomError::Network(format!(
                    "Proxy health check failed — Windows settings were NOT changed: {err}"
                )));
            }
            crate::net::sys_proxy::apply_system_proxy(&http_addr_str)?;
            {
                let mut s = self.settings.write().unwrap();
                s.manage_system_proxy = true;
                let _ = s.save_default();
            }
            self.logs.info(
                "sys-proxy",
                format!(
                    "Health check passed; enabled reversible Windows HKCU proxy -> {http_addr_str}"
                ),
            );
            Ok(true)
        } else {
            let _ = crate::net::sys_proxy::restore_system_proxy()?;
            {
                let mut s = self.settings.write().unwrap();
                s.manage_system_proxy = false;
                let _ = s.save_default();
            }
            self.logs
                .info("sys-proxy", "Restored original Windows proxy settings");
            Ok(false)
        }
    }

    fn stop_proxy_internal(&self) {
        let mut guard = self.proxy_rt.lock().unwrap();
        if let Some(rt) = guard.take() {
            let _ = rt.stop_tx.send(true);
        }
        let _ = crate::net::sys_proxy::restore_system_proxy();
    }

    fn start_proxy_internal(&self) -> LoomResult<()> {
        let mut guard = self.proxy_rt.lock().unwrap();
        if guard.is_some() {
            return Ok(());
        }
        let settings = self.settings.read().unwrap().clone();
        let http_addr: SocketAddr = format!("127.0.0.1:{}", settings.http_proxy_port)
            .parse()
            .map_err(|_| LoomError::Config("Invalid HTTP proxy port".into()))?;
        let socks_addr: SocketAddr = format!("127.0.0.1:{}", settings.socks5_proxy_port)
            .parse()
            .map_err(|_| LoomError::Config("Invalid SOCKS5 proxy port".into()))?;
        // Bind BOTH sockets synchronously so port conflicts surface immediately instead of
        // silently failing inside a spawned task.
        let std_http = std::net::TcpListener::bind(http_addr).map_err(|e| {
            LoomError::Network(format!(
                "Could not bind HTTP proxy on {http_addr} ({e}). Check if another app uses this port."
            ))
        })?;
        std_http.set_nonblocking(true)?;
        let http_listener = TcpListener::from_std(std_http)?;

        let std_socks = std::net::TcpListener::bind(socks_addr).map_err(|e| {
            LoomError::Network(format!(
                "Could not bind SOCKS5 proxy on {socks_addr} ({e}). Check if another app uses this port."
            ))
        })?;
        std_socks.set_nonblocking(true)?;
        let socks_listener = TcpListener::from_std(std_socks)?;

        self.sync_proxy_choices();

        let (stop_tx, stop_rx) = watch::channel(false);
        let p_http = self.proxy.clone();
        let rx_http = stop_rx.clone();
        tokio::spawn(async move {
            let _ = p_http.serve_http_listener(http_listener, rx_http).await;
        });
        let p_socks = self.proxy.clone();
        tokio::spawn(async move {
            let _ = p_socks.serve_socks5_listener(socks_listener, stop_rx).await;
        });

        *guard = Some(ProxyRuntime {
            stop_tx,
            http_addr: http_addr.to_string(),
            socks5_addr: socks_addr.to_string(),
        });
        Ok(())
    }

    pub fn toggle_proxy(&self) -> LoomResult<bool> {
        if self.is_proxy_running() {
            // User explicitly stopped the proxy: do NOT auto-restart until next launch.
            self.auto_start_suppressed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            self.stop_proxy_internal();
            {
                let mut s = self.settings.write().unwrap();
                s.manage_system_proxy = false;
                let _ = s.save_default();
            }
            self.set_startup_status("stopped_by_user", None);
            Ok(false)
        } else {
            self.auto_start_suppressed
                .store(false, std::sync::atomic::Ordering::SeqCst);
            self.start_proxy_internal()?;
            self.set_startup_status("ready", None);
            Ok(true)
        }
    }

    fn start_download(
        &self,
        url: String,
        filename: String,
        dir: String,
        resume: bool,
        keep_partial: bool,
    ) -> LoomResult<()> {
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(LoomError::Config(
                "URL must start with http:// or https://".into(),
            ));
        }
        {
            let st = self.download.lock().unwrap();
            if st.running {
                return Err(LoomError::Config(
                    "Another download is already running.".into(),
                ));
            }
        }
        let settings = self.settings.read().unwrap().clone();
        let target_dir = if dir.trim().is_empty() {
            settings.download_dir.clone()
        } else {
            dir.trim().to_string()
        };
        let raw_name = if filename.trim().is_empty() {
            url.split('/')
                .next_back()
                .and_then(|s| s.split('?').next())
                .and_then(|s| s.split('#').next())
                .filter(|s| !s.is_empty())
                .unwrap_or("temporal_loom_download.bin")
                .to_string()
        } else {
            filename.trim().to_string()
        };
        let fname = sanitize_filename(&raw_name);
        let output_path = Path::new(&target_dir)
            .join(&fname)
            .to_string_lossy()
            .to_string();

        let mut cfg = DownloadConfig::new(url.clone(), output_path.clone());
        cfg.chunk_size = settings.chunk_size_mb * 1024 * 1024;
        cfg.workers_per_adapter = settings.workers_per_adapter;
        cfg.connect_timeout = Duration::from_secs(settings.connect_timeout_secs);
        cfg.stall_timeout = Duration::from_secs(settings.stall_timeout_secs);
        cfg.enable_hedging = settings.enable_hedging;
        cfg.enable_asymmetry_gating = settings.enable_asymmetry_gating;
        cfg.resume_if_possible = resume;
        cfg.keep_partial_on_cancel = keep_partial;
        cfg.verify_sha256 = settings.verify_sha256;
        cfg.quiet = true;
        if !settings.auto_select_adapters {
            cfg.adapter_filter = settings
                .enabled_adapter_ips
                .iter()
                .filter_map(|s| s.parse::<IpAddr>().ok())
                .collect();
        }
        for (ip_s, mb) in &settings.data_quotas_mb {
            if let Ok(ip) = ip_s.parse::<IpAddr>() {
                cfg.adapter_quotas.push((ip, mb * 1024 * 1024));
            }
        }

        let (cancel_tx, cancel_rx) = watch::channel(false);
        *self.dl_cancel.lock().unwrap() = Some(cancel_tx);
        {
            let mut st = self.download.lock().unwrap();
            *st = DownloadUiState {
                running: true,
                state: if resume {
                    "Resuming / Checking…".into()
                } else {
                    "Downloading…".into()
                },
                output_path: output_path.clone(),
                ..Default::default()
            };
        }
        self.logs.info(
            "download",
            format!("Started {url} -> {output_path} (resume={resume})"),
        );

        let dl_state = Arc::clone(&self.download);
        let dl_cancel = Arc::clone(&self.dl_cancel);
        let logs = self.logs.clone();
        let sink: Arc<dyn EventSink> = Arc::new(UiEventSink {
            dl: Arc::clone(&dl_state),
        });
        tokio::spawn(async move {
            let result = match prepare_online_adapters(&cfg).await {
                Ok(online) => {
                    run_download_with_adapters(&cfg, online, None, cancel_rx, true, sink).await
                }
                Err(e) => Err(e),
            };
            *dl_cancel.lock().unwrap() = None;
            let mut st = dl_state.lock().unwrap();
            st.running = false;
            match result {
                Ok(rep) => {
                    st.state = "Completed (Verified)".into();
                    st.downloaded_bytes = rep.file_size;
                    st.total_bytes = rep.file_size;
                    st.avg_bps = rep.avg_mbytes_per_sec * 1_048_576.0;
                    st.instant_bps = 0.0;
                    st.elapsed_secs = rep.elapsed_secs;
                    st.simultaneous_pct = rep.simultaneous_utilization_pct;
                    st.sha256 = rep.sha256.clone();
                    st.error = None;
                    st.adapters = rep
                        .adapters
                        .iter()
                        .map(|a| DownloadAdapterShare {
                            alias: a.alias.clone(),
                            ipv4: a.ipv4.clone(),
                            app_bytes: a.app_bytes,
                            share_pct: a.share_pct,
                            avg_mbs: a.avg_mbytes_per_sec,
                            retries: a.retries,
                        })
                        .collect();
                    logs.info(
                        "download",
                        format!(
                            "Complete: {:.2} MiB in {:.2}s ({:.2} MB/s)",
                            rep.file_size as f64 / 1_048_576.0,
                            rep.elapsed_secs,
                            rep.avg_mbytes_per_sec
                        ),
                    );
                }
                Err(err) => {
                    st.state = if matches!(err, LoomError::Cancelled) {
                        if keep_partial {
                            "Paused (Resumable)".into()
                        } else {
                            "Cancelled".into()
                        }
                    } else {
                        "Failed".into()
                    };
                    st.instant_bps = 0.0;
                    st.error = Some(friendly_error(&err));
                    logs.error("download", err.to_string());
                }
            }
        });
        Ok(())
    }

    pub fn state_json(&self) -> String {
        let settings = self.settings.read().unwrap().clone();
        let adapters = self.adapters.read().unwrap().clone();
        let dl = self.download.lock().unwrap().clone();
        let logs = self.logs.snapshot();
        let (proxy_running, http_addr, socks_addr) = {
            let g = self.proxy_rt.lock().unwrap();
            match g.as_ref() {
                Some(rt) => (true, rt.http_addr.clone(), rt.socks5_addr.clone()),
                None => (
                    false,
                    format!("127.0.0.1:{}", settings.http_proxy_port),
                    format!("127.0.0.1:{}", settings.socks5_proxy_port),
                ),
            }
        };
        let proxy = self.proxy.snapshot(proxy_running, &http_addr, &socks_addr);
        let cur_ts = now_secs();

        let total_rx_bps: f64 = adapters.iter().map(|a| a.rx_bps).sum();
        let total_tx_bps: f64 = adapters.iter().map(|a| a.tx_bps).sum();

        let mut out = String::with_capacity(6144);
        let _ = write!(
            out,
            "{{\"version\":\"{VERSION}\",\"total_rx_bps\":{total_rx_bps:.1},\"total_tx_bps\":{total_tx_bps:.1},\"adapters\":["
        );
        for (i, a) in adapters.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let enabled = settings.adapter_is_enabled(&a.adapter.ipv4);
            let rtt_s = a
                .metrics
                .rtt_ms
                .map(|v| format!("{v:.1}"))
                .unwrap_or_else(|| "null".into());
            let jitter_s = a
                .metrics
                .jitter_ms
                .map(|v| format!("{v:.1}"))
                .unwrap_or_else(|| "null".into());
            let if_s = a
                .adapter
                .if_index
                .map(|v| v.to_string())
                .unwrap_or_else(|| "null".into());
            let met_s = a
                .adapter
                .route_metric
                .map(|v| v.to_string())
                .unwrap_or_else(|| "null".into());
            let age_secs = cur_ts.saturating_sub(a.last_updated_secs);
            let hist_s: Vec<String> = a.rx_history.iter().map(|v| format!("{v:.0}")).collect();
            let v6_s: Vec<String> = a
                .adapter
                .ipv6_addrs
                .iter()
                .map(|v| format!("\"{}\"", json_esc(&v.to_string())))
                .collect();
            let priority = settings.adapter_priority(&a.adapter.ipv4);
            let _ = write!(
                out,
                "{{\"alias\":\"{}\",\"ipv4\":\"{}\",\"ipv6\":[{}],\"if_index\":{if_s},\"metric\":{met_s},\"priority\":{priority},\"unicast_if\":{},\"enabled\":{enabled},\"egress_ip\":\"{}\",\"colo\":\"{}\",\"rx_bps\":{:.1},\"tx_bps\":{:.1},\"session_rx_bytes\":{},\"session_tx_bytes\":{},\"rtt_ms\":{rtt_s},\"jitter_ms\":{jitter_s},\"loss_pct\":{:.1},\"stability\":{},\"status\":\"{}\",\"age_secs\":{age_secs},\"rx_history\":[{}]}}",
                json_esc(&a.adapter.short_label()),
                json_esc(&a.adapter.ipv4.to_string()),
                v6_s.join(","),
                a.unicast_if,
                json_esc(a.egress_ip.as_deref().unwrap_or("")),
                json_esc(a.colo.as_deref().unwrap_or("")),
                a.rx_bps,
                a.tx_bps,
                a.session_rx_bytes,
                a.session_tx_bytes,
                a.metrics.packet_loss_pct,
                a.metrics.stability_score,
                a.metrics.status,
                hist_s.join(",")
            );
        }
        let disc = self.disconnected.read().unwrap().clone();
        let _ = write!(out, "],\"disconnected\":[");
        for (i, d) in disc.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"alias\":\"{}\",\"description\":\"{}\",\"if_index\":{}}}",
                json_esc(&d.short_label()),
                json_esc(&d.description),
                d.if_index
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "null".into())
            );
        }
        let _ = write!(
            out,
            "],\"download\":{{\"running\":{},\"state\":\"{}\",\"output_path\":\"{}\",\"downloaded_bytes\":{},\"total_bytes\":{},\"instant_bps\":{:.1},\"avg_bps\":{:.1},\"simultaneous_pct\":{:.1},\"elapsed_secs\":{:.2},\"sha256\":{},\"error\":{},\"adapters\":[",
            dl.running,
            json_esc(&dl.state),
            json_esc(&dl.output_path),
            dl.downloaded_bytes,
            dl.total_bytes,
            dl.instant_bps,
            dl.avg_bps,
            dl.simultaneous_pct,
            dl.elapsed_secs,
            dl.sha256
                .as_deref()
                .map(|s| format!("\"{}\"", json_esc(s)))
                .unwrap_or_else(|| "null".into()),
            dl.error
                .as_deref()
                .map(|s| format!("\"{}\"", json_esc(s)))
                .unwrap_or_else(|| "null".into()),
        );
        for (i, ad) in dl.adapters.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"alias\":\"{}\",\"ipv4\":\"{}\",\"app_bytes\":{},\"share_pct\":{:.1},\"avg_mbs\":{:.2},\"retries\":{}}}",
                json_esc(&ad.alias),
                json_esc(&ad.ipv4),
                ad.app_bytes,
                ad.share_pct,
                ad.avg_mbs,
                ad.retries
            );
        }
        let _ = write!(
            out,
            "]}},\"proxy\":{{\"running\":{},\"http_addr\":\"{}\",\"socks5_addr\":\"{}\",\"active_connections\":{},\"total_connections\":{},\"total_failovers\":{},\"per_adapter\":[",
            proxy.running,
            json_esc(&proxy.http_addr),
            json_esc(&proxy.socks5_addr),
            proxy.active_connections,
            proxy.total_connections,
            proxy.total_failovers
        );
        for (i, p) in proxy.per_adapter.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"alias\":\"{}\",\"ipv4\":\"{}\",\"egress_ip\":\"{}\",\"connections\":{},\"rx_bytes\":{},\"tx_bytes\":{},\"failovers\":{},\"cooling_down\":{}}}",
                json_esc(&p.alias),
                json_esc(&p.ipv4),
                json_esc(p.egress_ip.as_deref().unwrap_or("")),
                p.connections,
                p.rx_bytes,
                p.tx_bytes,
                p.failovers,
                p.cooling_down
            );
        }
        let _ = write!(out, "],\"recent_flows\":[");
        for (i, f) in proxy.recent_flows.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"ts\":{},\"protocol\":\"{}\",\"target\":\"{}\",\"adapter\":\"{}\",\"ipv4\":\"{}\",\"egress_ip\":\"{}\",\"failover\":{},\"status\":\"{}\"}}",
                f.timestamp_secs,
                f.protocol,
                json_esc(&f.target),
                json_esc(&f.adapter_alias),
                json_esc(&f.adapter_ipv4),
                json_esc(f.egress_ip.as_deref().unwrap_or("")),
                f.failover,
                f.status
            );
        }
        let sys_proxy_active = crate::net::sys_proxy::is_system_proxy_active_for(&http_addr);
        let autostart_enabled = crate::net::sys_proxy::is_autostart_enabled();
        let sticky_json = self
            .proxy
            .gaming_sticky_alias()
            .map(|s| format!("\"{}\"", json_esc(&s)))
            .unwrap_or_else(|| "null".into());
        let startup_state = self.proxy_startup_state.read().unwrap().clone();
        let startup_err_json = self
            .proxy_startup_error
            .read()
            .unwrap()
            .as_deref()
            .map(|s| format!("\"{}\"", json_esc(s)))
            .unwrap_or_else(|| "null".into());
        let _ = write!(
            out,
            "]}},\"sys_proxy_active\":{sys_proxy_active},\"autostart_enabled\":{autostart_enabled},\"gaming_sticky_alias\":{sticky_json},\"proxy_startup_state\":\"{}\",\"proxy_startup_error\":{startup_err_json},\"settings\":{},\"logs\":[",
            json_esc(&startup_state),
            settings.to_json().trim()
        );
        for (i, l) in logs.iter().rev().take(80).enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"timestamp_secs\":{},\"level\":\"{}\",\"source\":\"{}\",\"message\":\"{}\"}}",
                l.timestamp_secs,
                l.level,
                l.source,
                json_esc(&l.message)
            );
        }
        out.push_str("]}");
        out
    }
}

impl Default for AppState {
    fn default() -> Self {
        Self::new()
    }
}

struct AutoStartGuard(Arc<std::sync::atomic::AtomicBool>);

impl Drop for AutoStartGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

fn sanitize_filename(name: &str) -> String {
    let base = Path::new(name)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let cleaned: String = base
        .chars()
        .filter(|&c| {
            !matches!(
                c,
                '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' | '\0'..='\x1f'
            )
        })
        .collect();
    let trimmed = cleaned.trim().trim_matches('.');
    if trimmed.is_empty() {
        "temporal_loom_download.bin".to_string()
    } else {
        trimmed.to_string()
    }
}

fn friendly_error(err: &LoomError) -> String {
    match err {
        LoomError::RangeNotSupported(_) => {
            "This server does not allow split (HTTP Range) downloads. Try a direct file link."
                .into()
        }
        LoomError::ValidatorMismatch(_) => {
            "The file on the server changed during download, so Temporal Loom stopped to prevent corruption."
                .into()
        }
        LoomError::RateLimited { .. } => {
            "The server temporarily rate-limited requests (HTTP 429/503). Wait a moment and retry."
                .into()
        }
        LoomError::NoAdapters(_) => {
            "No online network connections are enabled. Check your Wi-Fi/USB tethering and click Refresh Adapters."
                .into()
        }
        LoomError::QuotaExceeded(_) => {
            "All active connections reached their configured data usage limit.".into()
        }
        LoomError::Integrity(msg) => {
            format!("Safety check failed before saving the file ({msg}). No corrupted file was kept.")
        }
        LoomError::Io(io_err) => {
            format!("Could not write the file to disk ({io_err}). Check free space and folder permissions.")
        }
        LoomError::Cancelled => "Download stopped cleanly.".into(),
        other => other.to_string(),
    }
}

pub async fn run_desktop_server(
    preferred_port: u16,
    mut cancel_rx: watch::Receiver<bool>,
) -> LoomResult<(AppState, String, tokio::task::JoinHandle<()>)> {
    let listener = match TcpListener::bind(("127.0.0.1", preferred_port)).await {
        Ok(l) => l,
        Err(_) => TcpListener::bind(("127.0.0.1", 0)).await?,
    };
    let addr = listener.local_addr()?;
    let url = format!("http://{addr}/");

    let state = AppState::new();
    if let Ok(mut b) = state.base_url.write() {
        *b = url.clone();
    }
    state
        .logs
        .info("app", format!("Temporal Loom desktop UI started on {url}"));

    // Run adapter discovery + automatic proxy startup in the background so `/api/state`
    // immediately reports "starting" -> "ready" (and UI stays responsive).
    let init_state = state.clone();
    tokio::spawn(async move {
        init_state.refresh_adapters().await;
        init_state.maybe_auto_start_proxy().await;
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            init_state.monitor_tick().await;
        }
    });

    let srv_state = state.clone();
    let handle = tokio::spawn(async move {
        loop {
            if *cancel_rx.borrow() {
                break;
            }
            let mut accept_fut = std::pin::pin!(listener.accept());
            let mut cancel_fut = std::pin::pin!(wait_cancel(&mut cancel_rx));
            let accepted = std::future::poll_fn(|cx| {
                use std::task::Poll;
                if let Poll::Ready(res) = accept_fut.as_mut().poll(cx) {
                    return Poll::Ready(Some(res));
                }
                if cancel_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                Poll::Pending
            })
            .await;
            let Some(Ok((stream, _))) = accepted else {
                break;
            };
            let st = srv_state.clone();
            tokio::spawn(async move {
                let _ = handle_http(stream, st).await;
            });
        }
    });

    Ok((state, url, handle))
}

pub async fn run_desktop_app(
    preferred_port: u16,
    open_window: bool,
    cancel_rx: watch::Receiver<bool>,
) -> LoomResult<()> {
    let (_state, url, handle) = run_desktop_server(preferred_port, cancel_rx).await?;
    println!("Temporal Loom v{VERSION} Desktop UI running at {url}");
    println!("Press Ctrl-C in this window to stop.");
    if open_window {
        launch_app_window(&url);
    }
    let _ = handle.await;
    Ok(())
}

async fn wait_cancel(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

pub fn launch_app_window(url: &str) {
    if !cfg!(windows) {
        return;
    }
    let edge_paths = [
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    ];
    for edge in edge_paths {
        if Path::new(edge).exists() {
            let _ = Command::new(edge)
                .arg(format!("--app={url}"))
                .arg("--window-size=1240,840")
                .spawn();
            return;
        }
    }
    let _ = Command::new("cmd").args(["/C", "start", "", url]).spawn();
}

pub fn launch_popup_window(url: &str) {
    if !cfg!(windows) {
        return;
    }
    let edge_paths = [
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    ];
    for edge in edge_paths {
        if Path::new(edge).exists() {
            let _ = Command::new(edge)
                .arg(format!("--app={url}"))
                .arg("--window-size=380,535")
                .spawn();
            return;
        }
    }
    let _ = Command::new("cmd").args(["/C", "start", "", url]).spawn();
}

async fn handle_http(mut stream: TcpStream, state: AppState) -> LoomResult<()> {
    let mut buf = Vec::with_capacity(8192);
    let mut tmp = [0u8; 4096];
    let header_end = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if buf.len() > 64 * 1024 {
                return Err(LoomError::Http("Request header too large".into()));
            }
            let n = stream.read(&mut tmp).await?;
            if n == 0 {
                return Err(LoomError::Network("Client closed".into()));
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4) {
                return Ok(pos);
            }
        }
    })
    .await
    .map_err(|_| LoomError::Network("GUI HTTP request timed out".into()))??;

    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let content_len = head
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
        .min(64 * 1024);
    if buf.len() < header_end + content_len {
        let _ = tokio::time::timeout(Duration::from_secs(10), async {
            while buf.len() < header_end + content_len {
                let n = stream.read(&mut tmp).await?;
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
            }
            Ok::<(), std::io::Error>(())
        })
        .await;
    }
    let body_end = (header_end + content_len).min(buf.len());
    let body = String::from_utf8_lossy(&buf[header_end..body_end]).to_string();
    let first = head.lines().next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("GET");
    let path = parts.next().unwrap_or("/");
    let body = body.as_str();

    match (method, path) {
        ("GET", "/") | ("GET", "/index.html") => {
            write_resp(
                &mut stream,
                "200 OK",
                "text/html; charset=utf-8",
                INDEX_HTML,
            )
            .await
        }
        ("GET", "/popup") => {
            write_resp(
                &mut stream,
                "200 OK",
                "text/html; charset=utf-8",
                POPUP_HTML,
            )
            .await
        }
        ("POST", "/api/open-dashboard") => {
            let url = state.base_url.read().unwrap().clone();
            launch_app_window(&url);
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/mode") => {
            let m = extract_json_str(body, "mode").unwrap_or_default();
            state.set_operating_mode(ProxyMode::from_str_lossy(&m));
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/gaming-limit") => {
            let mbps = extract_json_str(body, "mbps")
                .and_then(|s| s.parse::<u32>().ok())
                .unwrap_or(0)
                .min(1000);
            {
                let mut s = state.settings.write().unwrap();
                s.gaming_bg_limit_mbps = mbps;
                let _ = s.save_default();
            }
            state.proxy.set_gaming_bg_limit_mbps(mbps);
            state.logs.info(
                "gaming",
                if mbps == 0 {
                    "Background download limit disabled in Gaming Mode".into()
                } else {
                    format!("Gaming Mode background download limit set to {mbps} Mbps")
                },
            );
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/auto-select") => {
            let enabled = body.contains("\"enabled\":true");
            {
                let mut s = state.settings.write().unwrap();
                s.auto_select_adapters = enabled;
                if !enabled && s.enabled_adapter_ips.is_empty() {
                    s.enabled_adapter_ips = state
                        .adapters
                        .read()
                        .unwrap()
                        .iter()
                        .map(|a| a.adapter.ipv4.to_string())
                        .collect();
                }
                let _ = s.save_default();
            }
            state.sync_proxy_choices();
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/system-proxy") => {
            let want = body.contains("\"enabled\":true");
            match state.set_system_proxy_enabled(want).await {
                Ok(active) => {
                    let resp = format!("{{\"active\":{active}}}");
                    write_resp(&mut stream, "200 OK", "application/json", &resp).await
                }
                Err(e) => {
                    write_resp(&mut stream, "400 Bad Request", "text/plain", &e.to_string()).await
                }
            }
        }
        ("POST", "/api/autostart") => {
            let want = body.contains("\"enabled\":true");
            match crate::net::sys_proxy::set_autostart_enabled(want) {
                Ok(()) => {
                    let resp = format!(
                        "{{\"enabled\":{}}}",
                        crate::net::sys_proxy::is_autostart_enabled()
                    );
                    write_resp(&mut stream, "200 OK", "application/json", &resp).await
                }
                Err(e) => {
                    write_resp(&mut stream, "400 Bad Request", "text/plain", &e.to_string()).await
                }
            }
        }
        ("GET", "/api/state") => {
            let json = state.state_json();
            write_resp(&mut stream, "200 OK", "application/json", &json).await
        }
        ("POST", "/api/adapters/refresh") => {
            state.refresh_adapters().await;
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/adapters/toggle") => {
            let ip = extract_json_str(body, "ip").unwrap_or_default();
            let enabled = body.contains("\"enabled\":true");
            {
                let mut s = state.settings.write().unwrap();
                if s.auto_select_adapters {
                    s.auto_select_adapters = false;
                    s.enabled_adapter_ips = state
                        .adapters
                        .read()
                        .unwrap()
                        .iter()
                        .map(|a| a.adapter.ipv4.to_string())
                        .collect();
                }
                if enabled {
                    if !s.enabled_adapter_ips.contains(&ip) {
                        s.enabled_adapter_ips.push(ip);
                    }
                } else {
                    s.enabled_adapter_ips.retain(|x| x != &ip);
                }
                let _ = s.save_default();
            }
            state.sync_proxy_choices();
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/adapters/priority") => {
            let ip = extract_json_str(body, "ip").unwrap_or_default();
            let prio = extract_json_str(body, "priority")
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(10)
                .clamp(1, 99);
            if ip.parse::<IpAddr>().is_ok() {
                let mut s = state.settings.write().unwrap();
                s.adapter_priorities.insert(ip, prio);
                let _ = s.save_default();
            }
            state.sync_proxy_choices();
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/proxy/toggle") => match state.toggle_proxy() {
            Ok(running) => {
                let body = format!("{{\"running\":{running}}}");
                write_resp(&mut stream, "200 OK", "application/json", &body).await
            }
            Err(e) => {
                write_resp(&mut stream, "400 Bad Request", "text/plain", &e.to_string()).await
            }
        },
        ("POST", "/api/download/start") => {
            let url = extract_json_str(body, "url").unwrap_or_default();
            let filename = extract_json_str(body, "filename").unwrap_or_default();
            let dir = extract_json_str(body, "dir").unwrap_or_default();
            let resume = body.contains("\"resume\":true");
            let keep_partial = body.contains("\"keep_partial\":true");
            match state.start_download(url, filename, dir, resume, keep_partial) {
                Ok(()) => {
                    write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
                }
                Err(e) => {
                    write_resp(&mut stream, "400 Bad Request", "text/plain", &e.to_string()).await
                }
            }
        }
        ("POST", "/api/download/cancel") => {
            if let Some(tx) = state.dl_cancel.lock().unwrap().as_ref() {
                let _ = tx.send(true);
            }
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/open-folder") => {
            let dir = state.settings.read().unwrap().download_dir.clone();
            if cfg!(windows) {
                let _ = Command::new("explorer.exe").arg(&dir).spawn();
            }
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/logs/clear") => {
            state.logs.clear();
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        ("POST", "/api/settings") => {
            let parsed = AppSettings::from_json(body);
            if parsed.http_proxy_port == parsed.socks5_proxy_port {
                return write_resp(
                    &mut stream,
                    "400 Bad Request",
                    "text/plain",
                    "HTTP and SOCKS5 proxy ports must be different.",
                )
                .await;
            }
            let ports_changed = {
                let mut cur = state.settings.write().unwrap();
                let changed = cur.http_proxy_port != parsed.http_proxy_port
                    || cur.socks5_proxy_port != parsed.socks5_proxy_port;
                cur.auto_select_adapters = parsed.auto_select_adapters;
                cur.enable_hedging = parsed.enable_hedging;
                cur.enable_asymmetry_gating = parsed.enable_asymmetry_gating;
                cur.verify_sha256 = parsed.verify_sha256;
                cur.chunk_size_mb = parsed.chunk_size_mb;
                cur.workers_per_adapter = parsed.workers_per_adapter;
                cur.http_proxy_port = parsed.http_proxy_port;
                cur.socks5_proxy_port = parsed.socks5_proxy_port;
                if !parsed.download_dir.is_empty() {
                    cur.download_dir = parsed.download_dir;
                }
                cur.relay_endpoint = parsed.relay_endpoint;
                cur.operating_mode = parsed.operating_mode;
                cur.domain_rules = parsed.domain_rules;
                cur.gaming_bg_limit_mbps = parsed.gaming_bg_limit_mbps;
                cur.auto_start_proxy_on_launch = parsed.auto_start_proxy_on_launch;
                let _ = cur.save_default();
                changed
            };
            if ports_changed && (state.is_proxy_running() || state.is_system_proxy_active()) {
                let _ = state.set_system_proxy_enabled(false).await;
                if state.is_proxy_running() {
                    let _ = state.toggle_proxy();
                }
                state.logs.warn(
                    "settings",
                    "Proxy ports changed — stopped proxy and restored Windows settings to avoid orphaned port.",
                );
            }
            state.logs.info("settings", "Updated and saved settings");
            state.sync_proxy_choices();
            write_resp(&mut stream, "200 OK", "application/json", "{\"ok\":true}").await
        }
        _ => write_resp(&mut stream, "404 Not Found", "text/plain", "Not found").await,
    }
}

async fn write_resp(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &str,
) -> LoomResult<()> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    Ok(())
}

fn extract_json_str(body: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\":");
    let start = body.find(&needle)? + needle.len();
    let rest = body[start..].trim_start();
    let inner = rest.strip_prefix('"')?;
    let mut out = String::new();
    let mut escaped = false;
    for ch in inner.chars() {
        if escaped {
            out.push('\\');
            out.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            return Some(json_unesc(&out));
        } else {
            out.push(ch);
        }
    }
    None
}
