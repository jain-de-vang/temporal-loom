//! Persistent user settings stored in `%LOCALAPPDATA%\TemporalLoom\settings.json`
//! (with zero external JSON dependencies).

use crate::error::{LoomError, LoomResult};
use std::collections::HashMap;
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct AppSettings {
    /// Automatically include all healthy adapters; when false, use `enabled_adapter_ips`.
    pub auto_select_adapters: bool,
    pub enabled_adapter_ips: Vec<String>,
    pub chunk_size_mb: u64,
    pub workers_per_adapter: usize,
    pub connect_timeout_secs: u64,
    pub stall_timeout_secs: u64,
    pub enable_hedging: bool,
    pub enable_asymmetry_gating: bool,
    pub verify_sha256: bool,
    pub http_proxy_port: u16,
    pub socks5_proxy_port: u16,
    pub download_dir: String,
    pub relay_endpoint: String,
    pub data_quotas_mb: HashMap<String, u64>,
    /// Operating mode for the load balancer proxy: "balanced", "gaming", or "failover".
    pub operating_mode: String,
    /// Per-adapter priority (lower number = higher priority, default 10).
    pub adapter_priorities: HashMap<String, u16>,
    /// Optional domain routing rules (`pattern` -> `adapter_ip`), e.g. `*.github.com=192.168.10.5`.
    pub domain_rules: Vec<(String, String)>,
    /// Whether the user explicitly opted in to managing Windows HKCU system proxy.
    pub manage_system_proxy: bool,
    /// Optional background download rate cap (Mbps) while in Gaming Mode (`0` = unlimited).
    pub gaming_bg_limit_mbps: u32,
    /// Automatically initialize the Multi-WAN proxy and Windows system proxy on launch
    /// (separate from "Start with Windows").
    pub auto_start_proxy_on_launch: bool,
}

impl Default for AppSettings {
    fn default() -> Self {
        let default_dl = default_downloads_dir();
        Self {
            auto_select_adapters: true,
            enabled_adapter_ips: Vec::new(),
            chunk_size_mb: 4,
            workers_per_adapter: 2,
            connect_timeout_secs: 8,
            stall_timeout_secs: 8,
            enable_hedging: true,
            enable_asymmetry_gating: true,
            verify_sha256: true,
            http_proxy_port: 8899,
            socks5_proxy_port: 1080,
            download_dir: default_dl,
            relay_endpoint: String::new(),
            data_quotas_mb: HashMap::new(),
            operating_mode: "balanced".to_string(),
            adapter_priorities: HashMap::new(),
            domain_rules: Vec::new(),
            manage_system_proxy: false,
            gaming_bg_limit_mbps: 0,
            auto_start_proxy_on_launch: true,
        }
    }
}

pub fn default_downloads_dir() -> String {
    if let Ok(profile) = std::env::var("USERPROFILE") {
        let path = Path::new(&profile).join("Downloads");
        if path.exists() {
            return path.to_string_lossy().to_string();
        }
        return profile;
    }
    ".".to_string()
}

pub fn settings_path() -> PathBuf {
    if let Ok(local) = std::env::var("LOCALAPPDATA") {
        return Path::new(&local).join("TemporalLoom").join("settings.json");
    }
    PathBuf::from("temporal_loom_settings.json")
}

impl AppSettings {
    pub fn load_default() -> Self {
        Self::load_from(&settings_path()).unwrap_or_default()
    }

    pub fn load_from(path: &Path) -> LoomResult<Self> {
        let text = fs::read_to_string(path)?;
        Ok(Self::from_json(&text))
    }

    pub fn save_default(&self) -> LoomResult<()> {
        self.save_to(&settings_path())
    }

    pub fn save_to(&self, path: &Path) -> LoomResult<()> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, self.to_json()).map_err(LoomError::Io)
    }

    pub fn adapter_is_enabled(&self, ip: &IpAddr) -> bool {
        if self.auto_select_adapters {
            return true;
        }
        let s = ip.to_string();
        self.enabled_adapter_ips.iter().any(|e| e == &s)
    }

    pub fn adapter_priority(&self, ip: &IpAddr) -> u16 {
        let s = ip.to_string();
        self.adapter_priorities.get(&s).copied().unwrap_or(10)
    }

    pub fn to_json(&self) -> String {
        let enabled: Vec<String> = self
            .enabled_adapter_ips
            .iter()
            .map(|s| format!("\"{}\"", json_esc(s)))
            .collect();
        let mut quotas: Vec<String> = self
            .data_quotas_mb
            .iter()
            .map(|(k, v)| format!("\"{}\": {v}", json_esc(k)))
            .collect();
        quotas.sort();
        let mut prios: Vec<String> = self
            .adapter_priorities
            .iter()
            .map(|(k, v)| format!("\"{}\": {v}", json_esc(k)))
            .collect();
        prios.sort();
        let rules: Vec<String> = self
            .domain_rules
            .iter()
            .map(|(pat, ip)| format!("\"{}={}\"", json_esc(pat), json_esc(ip)))
            .collect();
        format!(
            "{{\n  \"auto_select_adapters\": {},\n  \"enabled_adapter_ips\": [{}],\n  \"chunk_size_mb\": {},\n  \"workers_per_adapter\": {},\n  \"connect_timeout_secs\": {},\n  \"stall_timeout_secs\": {},\n  \"enable_hedging\": {},\n  \"enable_asymmetry_gating\": {},\n  \"verify_sha256\": {},\n  \"http_proxy_port\": {},\n  \"socks5_proxy_port\": {},\n  \"download_dir\": \"{}\",\n  \"relay_endpoint\": \"{}\",\n  \"data_quotas_mb\": {{{}}},\n  \"operating_mode\": \"{}\",\n  \"adapter_priorities\": {{{}}},\n  \"domain_rules\": [{}],\n  \"manage_system_proxy\": {},\n  \"gaming_bg_limit_mbps\": {},\n  \"auto_start_proxy_on_launch\": {}\n}}\n",
            self.auto_select_adapters,
            enabled.join(", "),
            self.chunk_size_mb,
            self.workers_per_adapter,
            self.connect_timeout_secs,
            self.stall_timeout_secs,
            self.enable_hedging,
            self.enable_asymmetry_gating,
            self.verify_sha256,
            self.http_proxy_port,
            self.socks5_proxy_port,
            json_esc(&self.download_dir),
            json_esc(&self.relay_endpoint),
            quotas.join(", "),
            json_esc(&self.operating_mode),
            prios.join(", "),
            rules.join(", "),
            self.manage_system_proxy,
            self.gaming_bg_limit_mbps,
            self.auto_start_proxy_on_launch
        )
    }

    /// Forgiving flat-JSON parser handling both multi-line pretty JSON and compact single-line JSON.
    pub fn from_json(text: &str) -> Self {
        let mut s = Self::default();
        if let Some(v) = find_bool(text, "auto_select_adapters") {
            s.auto_select_adapters = v;
        }
        if let Some(v) = find_bool(text, "enable_hedging") {
            s.enable_hedging = v;
        }
        if let Some(v) = find_bool(text, "enable_asymmetry_gating") {
            s.enable_asymmetry_gating = v;
        }
        if let Some(v) = find_bool(text, "verify_sha256") {
            s.verify_sha256 = v;
        }
        if let Some(v) = find_u64(text, "chunk_size_mb") {
            s.chunk_size_mb = v.clamp(1, 64);
        }
        if let Some(v) = find_u64(text, "workers_per_adapter") {
            s.workers_per_adapter = (v as usize).clamp(1, 16);
        }
        if let Some(v) = find_u64(text, "connect_timeout_secs") {
            s.connect_timeout_secs = v.clamp(2, 60);
        }
        if let Some(v) = find_u64(text, "stall_timeout_secs") {
            s.stall_timeout_secs = v.clamp(2, 60);
        }
        if let Some(v) = find_u64(text, "http_proxy_port")
            && (1024..=65535).contains(&v)
        {
            s.http_proxy_port = v as u16;
        }
        if let Some(v) = find_u64(text, "socks5_proxy_port")
            && (1024..=65535).contains(&v)
        {
            s.socks5_proxy_port = v as u16;
        }
        if let Some(v) = find_str(text, "download_dir") {
            s.download_dir = v;
        }
        if let Some(v) = find_str(text, "relay_endpoint") {
            s.relay_endpoint = v;
        }
        if let Some(arr) = find_delimited(text, "enabled_adapter_ips", '[', ']') {
            s.enabled_adapter_ips = arr
                .split(',')
                .map(|p| json_unesc(p.trim().trim_matches('"')))
                .filter(|p| !p.is_empty())
                .collect();
        }
        if let Some(obj) = find_delimited(text, "data_quotas_mb", '{', '}') {
            let mut map = HashMap::new();
            for pair in obj.split(',') {
                if let Some((ip_s, mb_s)) = pair.split_once(':') {
                    let ip = json_unesc(ip_s.trim().trim_matches('"'));
                    if let Ok(mb) = mb_s.trim().parse::<u64>()
                        && !ip.is_empty()
                        && mb > 0
                    {
                        map.insert(ip, mb);
                    }
                }
            }
            s.data_quotas_mb = map;
        }
        if let Some(v) = find_bool(text, "auto_start_proxy_on_launch") {
            s.auto_start_proxy_on_launch = v;
        }
        if let Some(v) = find_u64(text, "gaming_bg_limit_mbps") {
            s.gaming_bg_limit_mbps = (v as u32).min(1000);
        }
        if let Some(v) = find_bool(text, "manage_system_proxy") {
            s.manage_system_proxy = v;
        }
        if let Some(v) = find_str(text, "operating_mode") {
            let mode = v.trim().to_ascii_lowercase();
            if matches!(mode.as_str(), "balanced" | "gaming" | "failover") {
                s.operating_mode = mode;
            }
        }
        if let Some(obj) = find_delimited(text, "adapter_priorities", '{', '}') {
            let mut map = HashMap::new();
            for pair in obj.split(',') {
                if let Some((ip_s, p_s)) = pair.split_once(':') {
                    let ip = json_unesc(ip_s.trim().trim_matches('"'));
                    if let Ok(p) = p_s.trim().parse::<u16>()
                        && !ip.is_empty()
                        && (1..=99).contains(&p)
                    {
                        map.insert(ip, p);
                    }
                }
            }
            s.adapter_priorities = map;
        }
        if let Some(arr) = find_delimited(text, "domain_rules", '[', ']') {
            let mut rules = Vec::new();
            for item in arr.split(',') {
                let raw = json_unesc(item.trim().trim_matches('"'));
                if let Some((pat, ip)) = raw.split_once('=') {
                    let p = pat.trim().to_ascii_lowercase();
                    let a = ip.trim().to_string();
                    if !p.is_empty() && a.parse::<IpAddr>().is_ok() {
                        rules.push((p, a));
                    }
                }
            }
            s.domain_rules = rules;
        }
        s
    }
}

fn find_value_slice<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("\"{key}\"");
    let pos = text.find(&needle)? + needle.len();
    let after_colon = text[pos..].trim_start().strip_prefix(':')?;
    Some(after_colon.trim_start())
}

fn find_bool(text: &str, key: &str) -> Option<bool> {
    let v = find_value_slice(text, key)?;
    if v.starts_with("true") {
        Some(true)
    } else if v.starts_with("false") {
        Some(false)
    } else {
        None
    }
}

fn find_u64(text: &str, key: &str) -> Option<u64> {
    let v = find_value_slice(text, key)?;
    let digits: String = v.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse::<u64>().ok()
}

fn find_str(text: &str, key: &str) -> Option<String> {
    let v = find_value_slice(text, key)?.strip_prefix('"')?;
    let mut out = String::new();
    let mut escaped = false;
    for ch in v.chars() {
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

fn find_delimited<'a>(text: &'a str, key: &str, open: char, close: char) -> Option<&'a str> {
    let v = find_value_slice(text, key)?.strip_prefix(open)?;
    let end = v.find(close)?;
    Some(&v[..end])
}

pub fn json_esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {}
            c => out.push(c),
        }
    }
    out
}

pub fn json_unesc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some(other) => out.push(other),
                None => {}
            }
        } else {
            out.push(ch);
        }
    }
    out
}
