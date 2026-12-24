# Temporal Loom — Beginner User Guide (Windows 11)

Welcome! You do **not** need programming or networking knowledge to use Temporal Loom.

## 1. Install or Run (No Admin Rights Needed)

### Option A — Portable (Starts in System Tray)
1. Double-click **`Start Temporal Loom.bat`** (or **`temporal-loom.exe`**).
2. Temporal Loom starts quietly in the **Windows system tray** (bottom-right taskbar area, near the clock — click `^` if hidden).
3. **Left-click** the Temporal Loom icon to open the compact control popup:
   - Live combined Download / Upload speeds and each connection's health/status
   - **Start / Stop**, **Mode** (`Balanced` / `Gaming` / `Failover`), and **Automatic / Manual** adapter toggles
   - **Manage Windows system proxy** (opt-in: routes Chrome, Edge, Windows Store & proxy-aware apps across your links and restores your exact previous Windows proxy settings automatically on Stop, Quit, or restart)
   - **Start with Windows** (opt-in, off by default)
   - **Advanced Dashboard** button (opens full graphs, Download Manager, flow log, settings, logs, and Relay Bonding info)
4. **Right-click** the tray icon for quick controls or **Quit (Restores Windows Proxy)**.

### Option B — Per-User Windows Installer
1. Double-click **`Install Temporal Loom.bat`**.
2. Temporal Loom installs into `%LOCALAPPDATA%\Programs\TemporalLoom` and adds shortcuts on your **Desktop** and **Start Menu**.
   - **No administrator password, firewall rule, or driver installation is required.**
3. To remove it later, double-click **`Uninstall Temporal Loom.bat`** (your saved settings in `%LOCALAPPDATA%\TemporalLoom\settings.json` are kept unless you delete that folder).

---

## 2. What Temporal Loom Can (and Cannot) Do

- **Works Now — Accelerated Downloads:** Splits compatible direct-download links (HTTP Range servers) across multiple internet connections (e.g., Wi-Fi + Jio USB tethering), pins each adapter's sockets with Windows `IP_UNICAST_IF`, adapts to speed/latency/loss, supports safe resume, and verifies **SHA-256** integrity before saving the final file.
- **Works Now — Multi-WAN Load Balancing Proxy:** Spreads *separate* browser/app connections across healthy connections using Windows `IP_UNICAST_IF` with 5-second failure cooldown and automatic failover.
- **Not Active Yet — Single-Connection System-Wide Bonding (like Speedify):** Combining two connections for a *single* un-split game stream or video call requires a remote Linux relay VPS and a virtual network driver (WinTUN). A prototype relay is included in `relay/` with setup notes in `relay/DEPLOY.md`, **but it is not deployed yet**.

---

## 3. Using the Desktop App

### Overview Tab
- **Combined Download / Upload:** Live total speed across all adapters with a 60-second graph.
- **Connection Cards:** One card per detected connection (e.g., `Wi-Fi`, `Ethernet 2` / USB tethering), showing:
  - Live Download & Upload rates + mini traffic sparkline
  - **RTT / Jitter** (lower is better for browsing/gaming)
  - **Loss / Stability** (`0–100%`)
  - **Age / Stale badge** (warns if probe data is older than 10 seconds)
  - **Enabled / Paused** button to turn any connection on or off manually
- Click **Refresh Adapters** after plugging in or unplugging a USB phone tether or Ethernet cable.

### Download Manager Tab
1. Paste a **direct-download link** (for a file server that supports byte-range downloads).
2. Optionally type a filename (special characters and folder paths are stripped safely) and choose a destination folder (defaults to your `Downloads` folder).
3. Keep **Verify SHA-256** enabled in Settings.
4. Optional resume controls:
   - **Keep partial file when cancelling:** Saves `<file>.tlmeta` and `<file>.tlpart` when you pause/cancel.
   - **Resume safely if possible:** Re-checks the server's `ETag`/`Last-Modified` and exact file size before resuming; if the remote file changed, it automatically restarts fresh to avoid corruption.
5. Click **Accelerate Download** and watch live speed, simultaneous usage %, and per-adapter share bars.

### Load Balancer Proxy Tab
1. Click **Start Load Balancer** (or **Start Proxy**).
2. Configure any browser or app to use one of these **loopback-only** local addresses:
   - **HTTP / HTTPS Proxy:** `127.0.0.1:8899`
   - **SOCKS5 Proxy:** `127.0.0.1:1080`
3. Temporal Loom spreads *separate connections* across your healthy adapters, puts failing links on a 5-second cooldown, and fails over automatically.
4. Watch **Recent Proxied Connections** to see which adapter and public egress IP carried each connection (or click the copy button to test with `curl.exe`).

### Settings & Logs Tab
- Adjust chunk size (`1–64 MiB`), workers per adapter (`1–16`), proxy ports (must be different), default download folder, hedging, ultra-slow peer gating (`<10%`), and SHA-256 verification.
- Settings save automatically to `%LOCALAPPDATA%\TemporalLoom\settings.json`.
- **Diagnostic Logs** shows live events and errors in plain text.

---

## 4. Optional Command-Line Usage

```powershell
# Inspect detected adapters, IP_UNICAST_IF support, latency, and public egress IPs
.\temporal-loom.exe adapters

# Multi-WAN download with IP_UNICAST_IF pinning
.\temporal-loom.exe "https://fsn1-speed.hetzner.com/100MB.bin" "test.bin" --chunk-mb 8 --workers 2

# Resume an interrupted download safely
.\temporal-loom.exe "https://fsn1-speed.hetzner.com/100MB.bin" "test.bin" --chunk-mb 8 --workers 2 --resume

# Run standalone multi-WAN proxy (HTTP 8899 / SOCKS5 1080)
.\temporal-loom.exe proxy

# Repeatable multi-trial benchmark with cooldown and per-trial JSON report
.\temporal-loom.exe bench "https://fsn1-speed.hetzner.com/100MB.bin" --trials 3 --chunk-mb 8 --worker-counts 2 --cooldown-secs 8 --json "bench.json"
```

---

## 5. Quick Troubleshooting

- **Only one adapter shows up:** Make sure USB tethering or Wi-Fi is connected and has internet access, then click **Refresh Adapters**.
- **Server does not allow split downloads:** That server lacks HTTP Range support; use a direct download link from a Range-capable server.
- **Rate-limited (HTTP 429/503):** Reduce workers per adapter to `1` or `2` and wait a minute before retrying.
- **Slow link dragging down fast link:** Keep **Ultra-slow peer gating (<10%)** enabled in Settings.
- **Proxy stops passing traffic:** Check that both adapters show `Healthy` / `Ready` and no firewall blocks outbound HTTPS for `temporal-loom.exe`.
