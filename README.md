# Temporal Loom (`v1.0.0-beta.1`)

A clean-slate, modular Rust multi-WAN internet manager, HTTP download accelerator, load-balancing proxy, and Windows 11 desktop app.

> **Important distinction:** Temporal Loom accelerates HTTP byte-range downloads across multiple adapters and load-balances separate TCP connections through its local proxy in user space — **both pinned via Windows `IP_UNICAST_IF`**. It is **not** true single-connection system-wide packet bonding yet. True general-purpose bonding (like Speedify) requires a remote Linux relay VPS and a virtual adapter/routing backend (prototype relay in `relay/`).

## Highlights

- **Desktop web UI (`src/gui/`)**: dark-mode local dashboard (`Start Temporal Loom.bat`) with combined live graphs, per-adapter mini sparklines, staleness/age indicators, RTT/jitter/loss/stability, enable/pause toggles, Download Manager with safe resume and per-adapter share bars, Load Balancer Proxy flow table, settings, and diagnostic logs.
- **Load Balancer Proxy (`src/proxy/`)**: user-space HTTP/HTTPS `CONNECT` + `SOCKS5` proxy pinned via Windows `IP_UNICAST_IF` with health-weighted selection, 5 s dial-failure cooldown, automatic failover, and a live 25-entry recent-flow ring buffer showing adapter + egress IP.
- **Async shared-runtime architecture** (`reqwest 0.12` + `tokio 1`, `rustls-tls`, zero extra dependencies).
- **Reusable per-adapter HTTP client pools** with `connect_timeout` and per-read stall detection (`read_timeout`), never whole-request wall-clock deadlines.
- **Composite adaptive scheduler**: dynamic work-stealing using `effective_bps()` (EWMA throughput × latency × packet loss × consecutive-failure factors), cold-start 1-worker cap, configurable asymmetry gating (`<10%` of fastest healthy peer, `--no-asymmetry-gating`), slow-link mid-queue chunk splitting, byte-offset chunk resume, fast `300 ms` extreme-asymmetry rescue hedging, and per-adapter data quotas (`--quota-mb`).
- **Windows `IP_UNICAST_IF` socket pinning for downloads & proxy** (`src/net/win_bind.rs`, `src/net/binding.rs`): HTTP download clients route through a private, `BCryptGenRandom`-authenticated per-adapter loopback tunnel whose outbound TCP sockets set Winsock option `31` (`IP_UNICAST_IF`) in network byte order **and** `bind(adapter.ipv4)` — zero new dependencies, zero admin rights, no route changes. End-to-end TLS stays inside `reqwest`/`rustls` with zero proxy bypasses for real network adapters.
- **Failover & rate-limit safety**: separate HTTP `429`/`503` `Retry-After` backoff and a 30 s circuit breaker after 5 consecutive failures.
- **Strict integrity & safe resume pipeline**: HTTP `206` + `Content-Range` start/end/**total** validation, independent `ETag`/`Last-Modified`/`If-Range` checks, `Content-Encoding: identity` enforcement, HTTP `410`/`416` fast abort, contiguous coverage check, cross-session safe resume (`<output>.tlmeta`, `--resume`), and SHA-256 verification on `<output>.tlpart` **before** atomic `fs::rename`.
- **Repeatable benchmark suite**: caches the initial server probe once, supports `--cooldown-secs`, exports per-trial `trials[]` with per-adapter bytes, adapter identity/egress, retries, SHA-256, and `aggregation_verified` (only true when `>=2` adapters transferred bytes), plus median/min/max summaries and OS adapter Rx byte deltas.
- **Persistent settings & logs** (`src/settings.rs`, `src/logs.rs`): stored in `%LOCALAPPDATA%\TemporalLoom\settings.json`.
- **Library + Binary split**: `temporal_loom` library crate exposes clean `EventSink` telemetry for CLI, tests, and the desktop UI.

## Usage

```powershell
# Build release binary
cargo build --release

# Launch the desktop app (or double-click "Start Temporal Loom.bat")
.\target\release\temporal-loom.exe gui

# Run the standalone multi-WAN load-balancing proxy (HTTP 8899 / SOCKS5 1080)
.\target\release\temporal-loom.exe proxy

# List active Windows IPv4 adapters, metrics, latency, IP_UNICAST_IF support, and egress IPs/colos
.\target\release\temporal-loom.exe adapters

# Multi-WAN download (default: 4 MiB chunks, up to 2 workers/adapter)
.\target\release\temporal-loom.exe "https://fsn1-speed.hetzner.com/100MB.bin" "out.bin"

# Custom chunk size, workers, safe resume, quota, and verbose per-chunk trace
.\target\release\temporal-loom.exe "https://fsn1-speed.hetzner.com/100MB.bin" "out.bin" `
  --chunk-mb 8 --workers 2 --resume --quota-mb 10.193.238.99=60 --verbose

# Repeatable benchmark suite with cooldown and per-trial JSON report
.\target\release\temporal-loom.exe bench "https://fsn1-speed.hetzner.com/100MB.bin" `
  --trials 3 --chunk-mb 8 --worker-counts 1,2,3 --cooldown-secs 5 --json "bench.json"
```

## Windows Notes

- Runs in **standard user space** — no administrator rights, kernel drivers, firewall changes, or security relaxations required.
- Adapter binding uses Windows `IP_UNICAST_IF` (`setsockopt` opt `31`, network byte order) **plus** `bind(adapter.ipv4)` for HTTP health checks, Range downloads, benchmarks, and the local proxy (via `src/net/win_bind.rs` and the authenticated per-adapter loopback tunnel in `src/net/binding.rs`). Duplicate public egress IPs are automatically detected and warned about.
- Press `Ctrl-C` once for graceful cancellation and `.tlpart` cleanup (or `.tlmeta` save when keeping partials); press `Ctrl-C` twice to force exit.
- Install per-user with `Install Temporal Loom.bat` (creates Desktop/Start Menu shortcuts in `%LOCALAPPDATA%\Programs\TemporalLoom`) or run portably with `Start Temporal Loom.bat`.

## Tests

```powershell
cargo fmt --check
cargo test
```
