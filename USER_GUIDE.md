# Temporal Loom — Beginner User Guide (Windows 11)

Welcome! You do **not** need programming or networking knowledge to use Temporal Loom.

## 1. How to Start Temporal Loom

1. Double-click **`Start Temporal Loom.bat`** (or **`temporal-loom.exe`** directly).
2. A dark-mode desktop window will open automatically.
   - Leave the small console window open while using the app.
   - Press `Ctrl+C` in the console window to stop cleanly (press twice to force exit).
3. No administrator password, firewall change, or driver installation is required.

## 2. Understanding the Tabs

### Overview
- Shows **Combined Download** and **Combined Upload** speeds with a live 60-second graph.
- Displays a card for every detected connection (e.g., **Wi-Fi** and **Ethernet 2 / USB Tethering**):
  - **Download / Upload** live speed
  - **Latency (ms)** — lower is better for browsing/gaming
  - **Loss / Stability** — percentage of failed probes and stability score (`0–100%`)
  - **Enabled / Paused** button — click to turn any connection on or off manually!
- Click **Refresh Adapters** after plugging in or unplugging a phone/cable.

### Download Manager
- Paste a **direct-download link** (for a server that supports byte-range downloads).
- Optionally enter a filename and folder (defaults to your `Downloads` folder).
- Click **Accelerate Download**.
- Temporal Loom splits the file across healthy connections, automatically adapts based on throughput/latency/loss, retries errors, and verifies **SHA-256** integrity *before* saving the final file.
- **Resume safely:** Keep **Keep partial file when cancelling** checked; if you pause/cancel, Temporal Loom saves a `<file>.tlmeta` manifest and verifies `ETag`/`Last-Modified` and file size before resuming!

### Load Balancer Proxy
- Click **Start Load Balancer** (or **Start Proxy**).
- Runs two local proxies on your PC:
  - **HTTP / HTTPS:** `127.0.0.1:8899`
  - **SOCKS5:** `127.0.0.1:1080`
- Any app or browser configured to use one of these proxies automatically spreads *separate connections* across your healthy internet connections, cools down failing links for 5 seconds, and fails over automatically!
- Watch the **Recent Proxied Connections** table to verify which WAN adapter and public egress IP carried each connection.

### Settings & Logs
- Adjust chunk size, workers per connection, proxy ports, default download folder, hedging, slow-link gating, and SHA-256 verification.
- Settings are saved automatically to `%LOCALAPPDATA%\TemporalLoom\settings.json`.
- **Diagnostic Logs** shows live events and errors in plain text.

### Relay Bonding (Future / Prototype)
- **Important honest note:** Combining two connections for a *single* un-split app or game (like Speedify) requires a remote Linux server (VPS).
- A prototype relay is included in `relay/` with setup notes in `relay/DEPLOY.md`, **but it is not deployed or active yet**.

## 3. Useful Command-Line Commands (Optional)

```powershell
# Check all connections and IP_UNICAST_IF binding
.\temporal-loom.exe adapters

# Download a file from the terminal
.\temporal-loom.exe "https://fsn1-speed.hetzner.com/100MB.bin" "test.bin" --chunk-mb 8 --workers 2

# Run the standalone multi-WAN proxy
.\temporal-loom.exe proxy

# Benchmark connections with a cooldown between trials
.\temporal-loom.exe bench "https://fsn1-speed.hetzner.com/100MB.bin" --trials 2 --chunk-mb 8 --cooldown-secs 8 --json "bench.json"
```
