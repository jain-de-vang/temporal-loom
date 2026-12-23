use crate::error::{LoomError, LoomResult};
use std::net::IpAddr;
use std::time::Duration;

pub const APP_NAME: &str = "Temporal Loom";
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub const DEFAULT_CHUNK_SIZE_BYTES: u64 = 4 * 1024 * 1024;
pub const MIN_TAIL_SUBCHUNK_BYTES: u64 = 512 * 1024;
pub const DEFAULT_WORKERS_PER_ADAPTER: usize = 2;
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 8;
pub const DEFAULT_STALL_TIMEOUT_SECS: u64 = 8;
pub const DEFAULT_MAX_CHUNK_RETRIES: usize = 6;
pub const DEFAULT_PROBE_BYTES: u64 = 1024 * 1024;
pub const DEFAULT_BENCH_TRIALS: usize = 3;

#[derive(Debug, Clone)]
pub struct DownloadConfig {
    pub url: String,
    pub output_path: String,
    pub chunk_size: u64,
    pub workers_per_adapter: usize,
    pub connect_timeout: Duration,
    pub stall_timeout: Duration,
    pub max_chunk_retries: usize,
    pub speed_probe: bool,
    pub probe_bytes: u64,
    pub adaptive_allocation: bool,
    pub adaptive_workers: bool,
    pub enable_hedging: bool,
    pub enable_asymmetry_gating: bool,
    pub resume_if_possible: bool,
    pub adapter_filter: Vec<IpAddr>,
    /// Optional per-adapter transfer caps expressed as (IP, max_bytes).
    pub adapter_quotas: Vec<(IpAddr, u64)>,
    pub max_bytes: Option<u64>,
    pub quiet: bool,
    pub verbose: bool,
    pub verify_sha256: bool,
    pub keep_partial_on_cancel: bool,
}

impl DownloadConfig {
    pub fn new(url: String, output_path: String) -> Self {
        Self {
            url,
            output_path,
            chunk_size: DEFAULT_CHUNK_SIZE_BYTES,
            workers_per_adapter: DEFAULT_WORKERS_PER_ADAPTER,
            connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
            stall_timeout: Duration::from_secs(DEFAULT_STALL_TIMEOUT_SECS),
            max_chunk_retries: DEFAULT_MAX_CHUNK_RETRIES,
            speed_probe: true,
            probe_bytes: DEFAULT_PROBE_BYTES,
            adaptive_allocation: true,
            adaptive_workers: true,
            enable_hedging: true,
            enable_asymmetry_gating: true,
            resume_if_possible: false,
            adapter_filter: Vec::new(),
            adapter_quotas: Vec::new(),
            max_bytes: None,
            quiet: false,
            verbose: false,
            verify_sha256: true,
            keep_partial_on_cancel: false,
        }
    }

    pub fn validate(&self) -> LoomResult<()> {
        if !(self.url.starts_with("http://") || self.url.starts_with("https://")) {
            return Err(LoomError::Config(format!(
                "URL must start with http:// or https://, got '{}'",
                self.url
            )));
        }
        if self.output_path.trim().is_empty() {
            return Err(LoomError::Config("Output path cannot be empty.".into()));
        }
        if self.chunk_size < 16 * 1024 {
            return Err(LoomError::Config(
                "Chunk size must be at least 16 KiB.".into(),
            ));
        }
        if self.workers_per_adapter == 0 || self.workers_per_adapter > 32 {
            return Err(LoomError::Config(
                "Workers per adapter must be between 1 and 32.".into(),
            ));
        }
        if self.connect_timeout.is_zero() || self.stall_timeout.is_zero() {
            return Err(LoomError::Config("Timeouts must be > 0 seconds.".into()));
        }
        Ok(())
    }

    pub fn quota_for(&self, ip: &IpAddr) -> Option<u64> {
        self.adapter_quotas
            .iter()
            .find(|(addr, _)| addr == ip)
            .map(|(_, limit)| *limit)
    }
}

#[derive(Debug, Clone)]
pub struct BenchmarkConfig {
    pub url: String,
    pub trials: usize,
    pub chunk_size: u64,
    pub worker_counts: Vec<usize>,
    pub adapter_filter: Vec<IpAddr>,
    pub max_mb: Option<u64>,
    pub cooldown_secs: u64,
    pub json_output: Option<String>,
    pub keep_files: bool,
    pub connect_timeout: Duration,
    pub stall_timeout: Duration,
}

impl BenchmarkConfig {
    pub fn new(url: String) -> Self {
        Self {
            url,
            trials: DEFAULT_BENCH_TRIALS,
            chunk_size: DEFAULT_CHUNK_SIZE_BYTES,
            worker_counts: vec![1, 2, 3, 4],
            adapter_filter: Vec::new(),
            max_mb: None,
            cooldown_secs: 0,
            json_output: None,
            keep_files: false,
            connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
            stall_timeout: Duration::from_secs(DEFAULT_STALL_TIMEOUT_SECS),
        }
    }

    pub fn validate(&self) -> LoomResult<()> {
        if !(self.url.starts_with("http://") || self.url.starts_with("https://")) {
            return Err(LoomError::Config(format!(
                "URL must start with http:// or https://, got '{}'",
                self.url
            )));
        }
        if self.trials == 0 || self.trials > 20 {
            return Err(LoomError::Config("Trials must be between 1 and 20.".into()));
        }
        if self.chunk_size < 16 * 1024 {
            return Err(LoomError::Config(
                "Chunk size must be at least 16 KiB.".into(),
            ));
        }
        if self.worker_counts.is_empty() || self.worker_counts.iter().any(|&w| w == 0 || w > 32) {
            return Err(LoomError::Config(
                "Worker counts must be non-empty values between 1 and 32.".into(),
            ));
        }
        Ok(())
    }
}
