# Architecture — Temporal Loom Rebuild

## Module Layout

```text
src/
├── lib.rs            # Public library crate exports (for CLI, tests, future GUI/daemon)
├── main.rs           # Thin binary entrypoint + Windows double-Ctrl-C handler
├── cli.rs            # Argument parser and usage printer
├── config.rs         # Validated DownloadConfig and BenchmarkConfig
├── error.rs          # Typed LoomError with variant-preserving propagation
├── net/
│   ├── discovery.rs  # Windows NetTCPIP discovery + locale-independent ipconfig fallback
│   ├── binding.rs    # Reusable per-adapter async reqwest::Client builder
│   ├── win_bind.rs   # Windows IP_UNICAST_IF (setsockopt opt 31, network byte order) TCP pinning
│   ├── health.rs     # Concurrent connectivity, egress/colo check, OS Rx counters
│   └── monitor.rs    # Lock-free throughput/EWMA + stall decay, Retry-After, circuit breaker, quotas
├── http/
│   └── probe.rs      # Range probe, Content-Range/416 parser, strong ETag / If-Range
├── storage/
│   └── writer.rs     # Pre-allocated .tlpart positional writer, pre-rename SHA-256, rename
├── engine/
│   ├── scheduler.rs  # Dynamic work-stealing, static mode, slow-link splitting, hedging
│   ├── worker.rs     # Streaming async worker with strict RFC validation & cancellation
│   └── runner.rs     # Orchestrator, EventSink telemetry, report builder
├── bench/
│   └── mod.rs        # Single-probe multi-trial median benchmark harness + JSON export
└── platform/
    └── mod.rs        # Future interfaces: RoutingPolicy, AppRoutingRule, RelayTransport, TunnelBackend
```

## Download Lifecycle

1. Discover active IPv4 adapters and concurrently verify internet access, latency, and public egress IP/colo (warn if multiple adapters share one egress IP).
2. Build one reusable async `reqwest::Client` per adapter (no whole-request `.timeout(...)`; uses `connect_timeout` + per-read `read_timeout`).
3. Probe server once (`Range: bytes=0-0`), follow redirects once, validate HTTP `206` and `Content-Range`, capture `total_size`, strong `ETag`, and `Last-Modified`.
4. Optionally measure concurrent post-TTFB throughput across adapters to seed EWMA estimates.
5. Pre-allocate `<output>.tlpart` via `set_len(download_size)` and spawn bounded workers (`adapters × workers_per_adapter`).
6. Workers pull from `ChunkScheduler`, validate every `206` response (`Content-Encoding`, `Content-Range` start/end/total, `ETag`, `Last-Modified`), stream directly to exact offsets via `seek_write`, and advance resume offsets.
7. Before finalizing, run `verify_full_coverage(size)` and compute SHA-256 on `.tlpart`; only then atomically replace `output_path` via `fs::rename`.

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

## Future Roadmap (Not Yet Implemented)

1. Strict Windows `IP_UNICAST_IF` (`setsockopt` opt `31`) custom `hyper` connector.
2. Application-specific routing & local SOCKS5/HTTP multi-WAN proxy.
3. Remote multipath bonding relay (MPQUIC / UDP tunnel + FEC + reordering) + WinTUN backend.
4. Windows desktop UI consuming `EngineEvent` via IPC / Tauri / WinUI.
