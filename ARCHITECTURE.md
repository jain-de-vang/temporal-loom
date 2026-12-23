# Architecture — Temporal Loom Rebuild

## Module Layout

```text
src/
├── lib.rs            # Public library crate exports (for CLI, tests, GUI/daemon)
├── main.rs           # Thin binary entrypoint + Windows double-Ctrl-C handler
├── cli.rs            # Argument parser and usage printer (--resume, --no-asymmetry-gating, gui, proxy)
├── config.rs         # Validated DownloadConfig and BenchmarkConfig
├── error.rs          # Typed LoomError with variant-preserving propagation
├── settings.rs       # Persistent JSON settings (%LOCALAPPDATA%\TemporalLoom\settings.json)
├── logs.rs           # Thread-safe ring-buffer diagnostic log store
├── net/
│   ├── discovery.rs  # Windows NetTCPIP discovery + locale-independent ipconfig fallback
│   ├── binding.rs    # Reusable per-adapter async reqwest::Client + authenticated IP_UNICAST_IF loopback tunnel
│   ├── win_bind.rs   # Windows IP_UNICAST_IF (setsockopt opt 31, network byte order) TCP pinning
│   ├── health.rs     # Concurrent connectivity, egress/colo check, OS Rx/Tx counters
│   └── monitor.rs    # Lock-free throughput/EWMA + effective_bps() (RTT/loss/failure), Retry-After, circuit breaker, quotas
├── http/
│   └── probe.rs      # Range probe, Content-Range/416 parser, strong ETag / If-Range
├── storage/
│   ├── writer.rs     # Pre-allocated .tlpart positional writer, open_existing(), pre-rename SHA-256, rename
│   └── resume.rs     # Safe cross-session .tlmeta manifest guarded by strong ETag/Last-Modified and exact size
├── engine/
│   ├── scheduler.rs  # Dynamic work-stealing (effective_bps), asymmetry gating, splitting, hedging, pre-completed ranges
│   ├── worker.rs     # Streaming async worker with strict RFC validation & cancellation
│   └── runner.rs     # Orchestrator, safe resume check, EventSink telemetry, report builder
├── proxy/
│   └── mod.rs        # Local HTTP/HTTPS CONNECT + SOCKS5 multi-WAN proxy with cooldown, failover, RecentProxyFlow log
├── gui/
│   ├── mod.rs        # Local HTTP state/control API, pure TCP probe history, sparklines, plain-English error mapper
│   └── index.html    # Dark-mode desktop web dashboard
├── bench/
│   └── mod.rs        # Single-probe multi-trial median benchmark harness + per-trial aggregation_verified JSON export
└── platform/
    └── mod.rs        # Future interfaces: RoutingPolicy, AppRoutingRule, RelayTransport, TunnelBackend
relay/                # Standalone Linux multipath bonding relay prototype (not deployed)
```

## Download Lifecycle

1. Discover active IPv4 adapters and concurrently verify internet access, latency, and public egress IP/colo (warn if multiple adapters share one egress IP).
2. Build one reusable async `reqwest::Client` per adapter (no whole-request `.timeout(...)`; uses `connect_timeout` + per-read `read_timeout`). On Windows, each adapter client routes outbound traffic through a private, token-authenticated (`BCryptGenRandom`) loopback tunnel whose sockets are strictly pinned with `IP_UNICAST_IF` (opt `31`, network byte order) + `bind(adapter.ipv4)`.
3. Probe server once (`Range: bytes=0-0`), follow redirects once, validate HTTP `206` and `Content-Range`, capture `total_size`, strong `ETag`, and `Last-Modified`.
4. Optionally measure concurrent post-TTFB throughput across adapters to seed EWMA estimates.
5. Pre-allocate `<output>.tlpart` via `set_len(download_size)` — or, if `--resume` is enabled and `<output>.tlmeta` matches the server's strong `ETag`/`Last-Modified` and exact file size, reopen `.tlpart` and seed only uncompleted ranges into the scheduler. Spawn bounded workers (`adapters × workers_per_adapter`).
6. Workers pull from `ChunkScheduler` (scored by `effective_bps()`: EWMA throughput penalized by RTT, packet loss, and consecutive failures), validate every `206` response (`Content-Encoding`, `Content-Range` start/end/total, `ETag`, `Last-Modified`), stream directly to exact offsets via `seek_write`, and advance resume offsets.
7. Before finalizing, run `verify_full_coverage(size)` and compute SHA-256 on `.tlpart`; only then atomically replace `output_path` via `fs::rename` and delete `.tlmeta`. On cancel with `keep_partial_on_cancel`, save `.tlmeta` so safe resume can continue later.

## Key Concurrency & Integrity Invariants

- Lost wakeups prevented by calling `scheduler.notified()` *before* `next_work()`.
- Server `HTTP 429`/`503` `Retry-After` cooldowns are stored separately from transient failure cooldowns and never cleared by unrelated chunk completions.
- Speculative hedge failures do not consume primary retry budget unless no primary remains.
- Hard fatal errors (`ValidatorMismatch`, `RangeNotSupported`, `Integrity`, `Io`) cannot be swallowed by peer-cancellation races.
- Dropped global cancel senders never trigger spurious cancellation (`wait_for_true`).
- No incomplete or unverified file is ever renamed to the final destination path.
- Ultra-slow peer gating (`<10%` of fastest healthy peer) prevents extreme asymmetry from slowing downloads or exhausting rate limits; cold-start caps unmeasured adapters at 1 worker slot; active stalls decay EWMA (`0.85×` per empty tick).
- Extreme asymmetry (`>=4×` faster idle peer) triggers fast rescue hedging after `300 ms` (vs `650 ms` standard).
- `win_bind.rs` verifies and provides user-space Windows `IP_UNICAST_IF` (`IPPROTO_IP`, option `31`, network byte order) socket pinning for future custom `hyper` connectors, local proxies, and relay transports.

- Safe resume never trusts stale `.tlpart` files: `ResumeManifest::can_safely_resume()` requires a matching strong `ETag` or `Last-Modified`, exact total/download size, and exact `.tlpart` length.
- Proxy flows track adapter + public egress IP in a 25-entry ring buffer; dial failures put an adapter on a 5 s cooldown (falling back to all adapters if every adapter is cooling).
- Benchmark reports never claim aggregation unless `>=2` adapters actually transferred `app_bytes > 0` in that trial (`aggregation_verified: bool`).

- Hedging never duplicates a healthy, actively progressing chunk onto a slower peer; it fires only on stalls (`>=650 ms` no progress), cooldowns, extreme asymmetry (`>=4×` faster peer), or when a genuinely faster peer is estimated to beat the primary even after connect/TTFB overhead.
- Download filenames in the desktop UI are sanitized against path traversal and invalid Windows characters; HTTP proxy and GUI listeners enforce handshake read timeouts and strip sensitive hop-by-hop headers (`Proxy-Authorization`, `Proxy-Connection`, `Connection`, `Keep-Alive`).
- Per-adapter `IP_UNICAST_IF` loopback tunnels bind `127.0.0.1:0` only and require a constant-time-verified `BCryptGenRandom` Basic auth token (`407` otherwise).

## Remaining Limitations (Not Yet Implemented)

1. Remote multipath bonding relay deployment (VPS + TLS/auth) & WinTUN virtual adapter backend for true single-connection system-wide packet bonding.
2. Signed MSI/NSIS installer (currently distributed as a portable Win64 zip containing a zero-admin per-user `Install Temporal Loom.bat` / `Uninstall Temporal Loom.bat` installer).
3. DNS resolution inside the `IP_UNICAST_IF` tunnel and proxy still uses the system resolver (`tokio::net::lookup_host`); per-interface DNS is a future hardening item.
