use std::net::{IpAddr, Ipv4Addr};
use std::process::Command;

#[derive(Debug, Clone)]
pub struct NetworkAdapter {
    pub if_index: Option<u32>,
    pub alias: String,
    pub description: String,
    pub ipv4: IpAddr,
    pub gateway: Option<IpAddr>,
    pub route_metric: Option<u32>,
    pub prefix_len: Option<u8>,
    pub is_up: bool,
}

impl NetworkAdapter {
    pub fn display_name(&self) -> String {
        if self.alias.is_empty() {
            self.ipv4.to_string()
        } else {
            format!("{} ({})", self.alias, self.ipv4)
        }
    }

    pub fn short_label(&self) -> String {
        if self.alias.is_empty() {
            self.ipv4.to_string()
        } else {
            self.alias.clone()
        }
    }
}

pub fn is_usable_ipv4(ip: Ipv4Addr) -> bool {
    !ip.is_loopback() && !ip.is_unspecified() && !ip.is_multicast() && !ip.is_link_local()
}

/// Discovers active IPv4 network adapters on Windows (supports unlimited adapters).
/// Uses structured PowerShell NetTCPIP cmdlets first (locale-independent), falling back
/// to `ipconfig /all` parsing when CIM queries are restricted.
pub fn discover_adapters() -> Vec<NetworkAdapter> {
    if !cfg!(windows) {
        return Vec::new();
    }
    let structured = discover_via_powershell();
    if !structured.is_empty() {
        return dedupe_and_sort(structured);
    }
    dedupe_and_sort(discover_via_ipconfig())
}

fn dedupe_and_sort(mut adapters: Vec<NetworkAdapter>) -> Vec<NetworkAdapter> {
    let mut seen = Vec::new();
    adapters.retain(|a| match a.ipv4 {
        IpAddr::V4(v4) if is_usable_ipv4(v4) && !seen.contains(&v4) => {
            seen.push(v4);
            true
        }
        _ => false,
    });
    adapters.sort_by(|a, b| {
        a.route_metric
            .unwrap_or(u32::MAX)
            .cmp(&b.route_metric.unwrap_or(u32::MAX))
            .then_with(|| a.alias.cmp(&b.alias))
    });
    adapters
}

fn discover_via_powershell() -> Vec<NetworkAdapter> {
    let script = r#"
$ErrorActionPreference = 'SilentlyContinue'
$routes = @{}
Get-NetRoute -AddressFamily IPv4 -DestinationPrefix '0.0.0.0/0' | ForEach-Object {
    $idx = $_.InterfaceIndex
    $m = $_.RouteMetric + $_.InterfaceMetric
    if (-not $routes.ContainsKey($idx) -or $m -lt $routes[$idx].Metric) {
        $routes[$idx] = @{ Gw = $_.NextHop; Metric = $m }
    }
}
$adapters = @{}
Get-NetAdapter | ForEach-Object {
    $adapters[$_.ifIndex] = @{ Desc = $_.InterfaceDescription; Status = $_.Status }
}
Get-NetIPAddress -AddressFamily IPv4 | Where-Object { $_.AddressState -eq 'Preferred' } | ForEach-Object {
    $idx = $_.InterfaceIndex
    $gw = if ($routes.ContainsKey($idx)) { $routes[$idx].Gw } else { '' }
    $metric = if ($routes.ContainsKey($idx)) { $routes[$idx].Metric } else { '' }
    $desc = if ($adapters.ContainsKey($idx)) { $adapters[$idx].Desc } else { '' }
    $status = if ($adapters.ContainsKey($idx)) { $adapters[$idx].Status } else { 'Up' }
    Write-Output "$idx|$($_.InterfaceAlias)|$desc|$($_.IPAddress)|$gw|$metric|$($_.PrefixLength)|$status"
}
"#;
    let output = match Command::new("powershell")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .output()
    {
        Ok(o) if o.status.success() => o,
        _ => return Vec::new(),
    };

    let mut result = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let parts: Vec<&str> = line.trim().split('|').collect();
        if parts.len() < 8 {
            continue;
        }
        let Ok(ip) = parts[3].trim().parse::<Ipv4Addr>() else {
            continue;
        };
        if !is_usable_ipv4(ip) || !parts[7].trim().eq_ignore_ascii_case("Up") {
            continue;
        }
        result.push(NetworkAdapter {
            if_index: parts[0].trim().parse::<u32>().ok(),
            alias: parts[1].trim().to_string(),
            description: parts[2].trim().to_string(),
            ipv4: IpAddr::V4(ip),
            gateway: parts[4]
                .trim()
                .parse::<IpAddr>()
                .ok()
                .filter(|g| !g.is_unspecified()),
            route_metric: parts[5].trim().parse::<u32>().ok(),
            prefix_len: parts[6].trim().parse::<u8>().ok(),
            is_up: true,
        });
    }
    result
}

pub fn discover_via_ipconfig() -> Vec<NetworkAdapter> {
    match Command::new("ipconfig").arg("/all").output() {
        Ok(o) => parse_ipconfig_all(&String::from_utf8_lossy(&o.stdout)),
        Err(_) => Vec::new(),
    }
}

pub fn parse_ipconfig_all(text: &str) -> Vec<NetworkAdapter> {
    let mut adapters = Vec::new();
    let mut alias = String::new();
    let mut desc = String::new();
    let mut ip: Option<Ipv4Addr> = None;
    let mut gw: Option<IpAddr> = None;
    let mut disconnected = false;

    let flush = |alias: &mut String,
                 desc: &mut String,
                 ip: &mut Option<Ipv4Addr>,
                 gw: &mut Option<IpAddr>,
                 disc: &mut bool,
                 out: &mut Vec<NetworkAdapter>| {
        if let Some(v4) = ip.take() {
            if !*disc && is_usable_ipv4(v4) {
                out.push(NetworkAdapter {
                    if_index: None,
                    alias: alias.trim().to_string(),
                    description: desc.trim().to_string(),
                    ipv4: IpAddr::V4(v4),
                    gateway: gw.take(),
                    route_metric: None,
                    prefix_len: None,
                    is_up: true,
                });
            }
        }
        alias.clear();
        desc.clear();
        *gw = None;
        *disc = false;
    };

    for raw in text.lines() {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !raw.starts_with(' ') && !raw.starts_with('\t') && trimmed.ends_with(':') {
            flush(
                &mut alias,
                &mut desc,
                &mut ip,
                &mut gw,
                &mut disconnected,
                &mut adapters,
            );
            let header = trimmed.trim_end_matches(':');
            alias = header
                .split("adapter ")
                .nth(1)
                .unwrap_or(header)
                .trim()
                .to_string();
            continue;
        }
        if let Some((key, val)) = trimmed.split_once(':') {
            let key_clean = key.replace('.', "").trim().to_ascii_lowercase();
            let val_clean = val.trim();
            if key_clean.contains("media state")
                && val_clean.to_ascii_lowercase().contains("disconnected")
            {
                disconnected = true;
            } else if key_clean == "description" {
                desc = val_clean.to_string();
            } else if key_clean.starts_with("ipv4 address") || key_clean.starts_with("ipv4-adress")
            {
                let token = val_clean.split('(').next().unwrap_or(val_clean).trim();
                if let Ok(v4) = token.parse::<Ipv4Addr>() {
                    if is_usable_ipv4(v4) {
                        ip = Some(v4);
                    }
                }
            } else if key_clean == "default gateway" && !val_clean.is_empty() {
                if let Ok(parsed) = val_clean.parse::<IpAddr>() {
                    if !parsed.is_unspecified() {
                        gw = Some(parsed);
                    }
                }
            }
        }
    }
    flush(
        &mut alias,
        &mut desc,
        &mut ip,
        &mut gw,
        &mut disconnected,
        &mut adapters,
    );
    adapters
}

/// Filters adapters to an explicit IP allow-list (synthesizing entries for explicitly named
/// IPs if discovery returned empty, e.g. in sandboxed or custom environments).
pub fn filter_adapters(discovered: Vec<NetworkAdapter>, filter: &[IpAddr]) -> Vec<NetworkAdapter> {
    if filter.is_empty() {
        return discovered;
    }
    filter
        .iter()
        .map(|ip| {
            discovered
                .iter()
                .find(|a| a.ipv4 == *ip)
                .cloned()
                .unwrap_or_else(|| NetworkAdapter {
                    if_index: None,
                    alias: ip.to_string(),
                    description: "User-specified IP".into(),
                    ipv4: *ip,
                    gateway: None,
                    route_metric: None,
                    prefix_len: None,
                    is_up: true,
                })
        })
        .collect()
}
