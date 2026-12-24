use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::process::Command;

#[derive(Debug, Clone)]
pub struct NetworkAdapter {
    pub if_index: Option<u32>,
    pub alias: String,
    pub description: String,
    pub ipv4: IpAddr,
    pub ipv6_addrs: Vec<IpAddr>,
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

pub fn is_usable_ipv6(ip: Ipv6Addr) -> bool {
    // Exclude loopback (::1), unspecified (::), multicast (ff00::/8), and link-local (fe80::/10).
    let first_seg = ip.segments()[0];
    let is_link_local = (first_seg & 0xffc0) == 0xfe80;
    let is_multicast = (first_seg & 0xff00) == 0xff00;
    !ip.is_loopback() && !ip.is_unspecified() && !is_link_local && !is_multicast
}

/// Discovers active, connected IPv4 network adapters on Windows (supports unlimited adapters),
/// enriched with usable IPv6 addresses when present.
pub fn discover_adapters() -> Vec<NetworkAdapter> {
    if !cfg!(windows) {
        return Vec::new();
    }
    let structured = discover_via_powershell(false);
    if !structured.is_empty() {
        return dedupe_and_sort(structured);
    }
    dedupe_and_sort(discover_via_ipconfig())
}

/// Discovers both connected (`is_up: true`) and disconnected (`is_up: false`) hardware/network
/// adapters on Windows for inspection and desktop UI status display.
pub fn discover_all_adapters() -> Vec<NetworkAdapter> {
    if !cfg!(windows) {
        return Vec::new();
    }
    let structured = discover_via_powershell(true);
    if !structured.is_empty() {
        let mut up: Vec<NetworkAdapter> = structured.iter().filter(|a| a.is_up).cloned().collect();
        let down: Vec<NetworkAdapter> = structured.into_iter().filter(|a| !a.is_up).collect();
        up = dedupe_and_sort(up);
        up.extend(down);
        return up;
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

fn discover_via_powershell(include_disconnected: bool) -> Vec<NetworkAdapter> {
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
$v6 = @{}
Get-NetIPAddress -AddressFamily IPv6 | Where-Object { $_.AddressState -eq 'Preferred' } | ForEach-Object {
    $idx = $_.InterfaceIndex
    if (-not $v6.ContainsKey($idx)) { $v6[$idx] = @() }
    $v6[$idx] += $_.IPAddress
}
$adapters = @{}
Get-NetAdapter | ForEach-Object {
    $adapters[$_.ifIndex] = @{ Alias = $_.Name; Desc = $_.InterfaceDescription; Status = $_.Status }
}
$seenUp = @{}
Get-NetIPAddress -AddressFamily IPv4 | Where-Object { $_.AddressState -eq 'Preferred' } | ForEach-Object {
    $idx = $_.InterfaceIndex
    $gw = if ($routes.ContainsKey($idx)) { $routes[$idx].Gw } else { '' }
    $metric = if ($routes.ContainsKey($idx)) { $routes[$idx].Metric } else { '' }
    $desc = if ($adapters.ContainsKey($idx)) { $adapters[$idx].Desc } else { '' }
    $status = if ($adapters.ContainsKey($idx)) { $adapters[$idx].Status } else { 'Up' }
    $v6list = if ($v6.ContainsKey($idx)) { ($v6[$idx] -join ',') } else { '' }
    if ($status -eq 'Up') { $seenUp[$idx] = $true }
    Write-Output "A|$idx|$($_.InterfaceAlias)|$desc|$($_.IPAddress)|$gw|$metric|$($_.PrefixLength)|$status|$v6list"
}
Get-NetAdapter | Where-Object { $_.Status -ne 'Up' } | ForEach-Object {
    $idx = $_.ifIndex
    Write-Output "D|$idx|$($_.Name)|$($_.InterfaceDescription)|0.0.0.0|||0|$($_.Status)|"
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
    let mut v6_seen: HashMap<u32, Vec<IpAddr>> = HashMap::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let parts: Vec<&str> = line.trim().split('|').collect();
        if parts.len() < 10 {
            continue;
        }
        let kind = parts[0].trim();
        let if_index = parts[1].trim().parse::<u32>().ok();
        let alias = parts[2].trim().to_string();
        let description = parts[3].trim().to_string();
        let status = parts[8].trim();

        if kind == "D" {
            if include_disconnected {
                result.push(NetworkAdapter {
                    if_index,
                    alias,
                    description,
                    ipv4: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                    ipv6_addrs: Vec::new(),
                    gateway: None,
                    route_metric: None,
                    prefix_len: None,
                    is_up: false,
                });
            }
            continue;
        }

        let Ok(ip) = parts[4].trim().parse::<Ipv4Addr>() else {
            continue;
        };
        if !is_usable_ipv4(ip) || !status.eq_ignore_ascii_case("Up") {
            continue;
        }
        let mut ipv6_addrs = Vec::new();
        for tok in parts[9].split(',') {
            let cleaned = tok.split('%').next().unwrap_or(tok).trim();
            if let Ok(v6) = cleaned.parse::<Ipv6Addr>() {
                if is_usable_ipv6(v6) {
                    let addr = IpAddr::V6(v6);
                    if !ipv6_addrs.contains(&addr) {
                        ipv6_addrs.push(addr);
                    }
                }
            }
        }
        if let Some(idx) = if_index {
            v6_seen.insert(idx, ipv6_addrs.clone());
        }
        result.push(NetworkAdapter {
            if_index,
            alias,
            description,
            ipv4: IpAddr::V4(ip),
            ipv6_addrs,
            gateway: parts[5]
                .trim()
                .parse::<IpAddr>()
                .ok()
                .filter(|g| !g.is_unspecified()),
            route_metric: parts[6].trim().parse::<u32>().ok(),
            prefix_len: parts[7].trim().parse::<u8>().ok(),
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
    let mut ipv6s: Vec<IpAddr> = Vec::new();
    let mut gw: Option<IpAddr> = None;
    let mut disconnected = false;

    let flush = |alias: &mut String,
                 desc: &mut String,
                 ip: &mut Option<Ipv4Addr>,
                 ipv6s: &mut Vec<IpAddr>,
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
                    ipv6_addrs: std::mem::take(ipv6s),
                    gateway: gw.take(),
                    route_metric: None,
                    prefix_len: None,
                    is_up: true,
                });
            }
        }
        alias.clear();
        desc.clear();
        ipv6s.clear();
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
                &mut ipv6s,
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
            } else if key_clean.starts_with("ipv6 address") {
                let token = val_clean
                    .split('(')
                    .next()
                    .unwrap_or(val_clean)
                    .split('%')
                    .next()
                    .unwrap_or(val_clean)
                    .trim();
                if let Ok(v6) = token.parse::<Ipv6Addr>() {
                    if is_usable_ipv6(v6) {
                        ipv6s.push(IpAddr::V6(v6));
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
        &mut ipv6s,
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
                    ipv6_addrs: Vec::new(),
                    gateway: None,
                    route_metric: None,
                    prefix_len: None,
                    is_up: true,
                })
        })
        .collect()
}
