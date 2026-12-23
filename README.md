# Temporal Loom (Rebuild)

A clean-slate, modular Rust multi-WAN download accelerator and multipath foundation for Windows 11.

> **Important distinction:** Temporal Loom currently accelerates HTTP byte-range downloads across multiple network adapters in user space. It is **not** system-wide packet bonding yet. True general-purpose bonding (like Speedify) requires a remote relay endpoint and an OS virtual adapter/routing backend, designed as future interfaces in `src/platform/`.

## Highlights

- **Async shared-runtime architecture** (`reqwest 0.12` + `tokio 1`, `rustls-tls`, zero extra dependencies).
- **Reusable per-adapter HTTP client pools** with `connect_timeout` and per-read stall detection (`read_timeout`), never whole-request wall-clock deadlines.
- **Dynamic work-stealing scheduler** with cold-start 1-worker cap, adaptive worker scaling, ultra-slow peer asymmetry gating (`<10%` of fastest healthy peer), slow-link mid-queue chunk splitting, byte-offset chunk resume, fast `300 ms` extreme-asymmetry rescue hedging, and per-adapter data quotas (`--quota-mb`).
- **Windows `IP_UNICAST_IF` socket pinning layer** (`src/net/win_bind.rs`): sets Winsock option `31` in network byte order in standard user space without admin rights or route changes. Verified live via `adapters`.
- **Failover & rate-limit safety**: separate HTTP `429`/`503` `Retry-After` backoff and a 30 s circuit breaker after 5 consecutive failures.
- **Strict integrity pipeline**: HTTP `206` + `Content-Range` start/end/**total** validation, independent `ETag`/`Last-Modified`/`If-Range` checks, `Content-Encoding: identity` enforcement, HTTP `410`/`416` fast abort, contiguous coverage check, SHA-256 verification on `<output>.tlpart` **before** atomic `fs::rename`.
- **Repeatable benchmark suite**: caches the initial server probe once, supports `--cooldown-secs`, reports median/min/max time, MB/s, Mbps, simultaneous utilization %, OS adapter Rx byte deltas, retries, and SHA-256 consistency.
- **Library + Binary split**: `temporal_loom` library crate exposes clean `EventSink` telemetry for a future Windows desktop UI.

## Usage

```powershell
# Build release binary
cargo build --release

# List active Windows IPv4 adapters, metrics, latency, and egress IPs/colos
.\target\release\temporal-loom.exe adapters

# Multi-WAN download (default: 4 MiB chunks, up to 2 workers/adapter)
.\target\release\temporal-loom.exe "https://fsn1-speed.hetzner.com/100MB.bin" "out.bin"

# Custom chunk size, workers, quota, and verbose per-chunk trace
.\target\release\temporal-loom.exe "https://fsn1-speed.hetzner.com/100MB.bin" "out.bin" `
  --chunk-mb 8 --workers 2 --quota-mb 10.193.238.99=60 --verbose

# Repeatable benchmark suite with cooldown and JSON report
.\target\release\temporal-loom.exe bench "https://fsn1-speed.hetzner.com/100MB.bin" `
  --trials 3 --chunk-mb 8 --worker-counts 1,2,3 --cooldown-secs 5 --json "bench.json"
```

## Windows Notes

- Runs in **standard user space** — no administrator rights, kernel drivers, firewall changes, or security relaxations required.
- Adapter binding currently uses source IPv4 binding (`local_address`). Duplicate public egress IPs are automatically detected and warned about. Strict `IP_UNICAST_IF` socket pinning is planned as the next transport hardening milestone.
- Press `Ctrl-C` once for graceful cancellation and `.tlpart` cleanup; press `Ctrl-C` twice to force exit.

## Tests

```powershell
cargo fmt --check
cargo test
```
