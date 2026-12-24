# Windows System-Wide Multi-WAN Traffic Architecture

Temporal Loom `v1.1.0-alpha.1` transitions from a manual URL downloader into a lightweight, **Net-merge-style Windows system-tray multi-WAN manager**.

## Comparison of Windows Interception Architectures

| Architecture | Chrome / Edge / Firefox | Steam / Epic / Downloaders | Single-Stream Aggregation | Admin / Driver / VPS Required? | Status |
| --- | --- | --- | --- | --- | --- |
| **1. Opt-in Windows HKCU System Proxy (`127.0.0.1:8899`)** | **Yes** — Chrome, Edge, WinINET, Windows Store, Electron apps (Firefox: "Use system proxy"). | **Partial** — HTTP/HTTPS CDN requests from launchers/downloaders using system proxy are load-balanced; raw UDP games bypass safely. | **No** — distributes *separate* TCP connections (parallel multi-connection downloads use both links). | **No admin, no driver, no firewall/route edits.** | **Implemented & active (opt-in, reversible).** |
| **2. Windows Filtering Platform (WFP) Callout** | Yes | Yes (TCP & UDP) | No (still per-flow without a relay). | **Yes** — EV-signed kernel driver + Admin. | Future option (requires approval). |
| **3. Virtual Network Adapter (WinTUN)** | Yes | Yes (all L3 traffic) | Only with a remote relay. | **Yes** — WinTUN driver + Admin. | Future option (requires approval). |
| **4. Remote Linux Relay + Multipath Tunnel** | Yes | Yes | **Yes** — bonds single streams across all links. | **Yes** — paid VPS + WinTUN + Admin. | Prototype in `relay/`; not deployed. |

## Safety & Reversibility of HKCU System Proxy Mode

- **Disabled by default:** Temporal Loom never alters Windows proxy settings until you explicitly enable **"Manage Windows system proxy"** in the tray popup, tray menu, or Advanced Dashboard.
- **Exact backup snapshot:** Saves previous `ProxyEnable`, `ProxyServer`, and `ProxyOverride` values to `%LOCALAPPDATA%\TemporalLoom\proxy_backup.json` *before* writing `127.0.0.1:8899`.
- **LAN & loopback bypass:** Keeps `<local>;localhost;127.*;10.*;172.16–31.*;192.168.*` direct.
- **Automatic restoration:** Restores exact original settings on **Stop**, **Quit**, **Ctrl-C**, Windows logoff/shutdown (`WM_QUERYENDSESSION`), and **crash recovery** on next launch.
- **Instant propagation:** Calls `InternetSetOptionW` (`INTERNET_OPTION_SETTINGS_CHANGED` + `INTERNET_OPTION_REFRESH`).

## Honest Limitation

Distributing separate TCP connections (Net-merge-style load balancing) accelerates **multi-connection workloads** (parallel browser downloads, multiple tabs, Steam/download managers fetching multiple files or chunks simultaneously) and adds **automatic failover**. It does **not** combine bandwidth for a single un-split TCP download stream — true single-stream bonding requires deploying the Linux relay in `relay/`.
