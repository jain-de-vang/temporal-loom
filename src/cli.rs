use crate::config::{
    APP_NAME, BenchmarkConfig, DEFAULT_BENCH_TRIALS, DEFAULT_CHUNK_SIZE_BYTES,
    DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_MAX_CHUNK_RETRIES, DEFAULT_PROBE_BYTES,
    DEFAULT_STALL_TIMEOUT_SECS, DEFAULT_WORKERS_PER_ADAPTER, DownloadConfig, VERSION,
};
use crate::error::{LoomError, LoomResult};
use std::net::IpAddr;
use std::time::Duration;

#[derive(Debug, Clone)]
pub enum CliCommand {
    Help,
    Tray {
        port: u16,
        hide_console: bool,
        open_popup: bool,
    },
    Gui {
        port: u16,
        open_window: bool,
    },
    Proxy {
        http_port: u16,
        socks5_port: u16,
    },
    Adapters,
    Download(DownloadConfig),
    Benchmark(BenchmarkConfig),
}

pub fn parse_args(args: &[String]) -> LoomResult<CliCommand> {
    if args.len() < 2 {
        // Double-clicking temporal-loom.exe starts minimized in the Windows system tray.
        return Ok(CliCommand::Tray {
            port: 47320,
            hide_console: true,
            open_popup: false,
        });
    }
    match args[1].as_str() {
        "-h" | "--help" | "help" => Ok(CliCommand::Help),
        "tray" => {
            let mut port = 47320u16;
            let mut hide_console = true;
            let mut open_popup = false;
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--port" => {
                        let v = next_val(args, &mut i, "--port")?;
                        port = v
                            .parse()
                            .map_err(|_| LoomError::Config(format!("Invalid --port: {v}")))?;
                    }
                    "--show-console" => hide_console = false,
                    "--open-popup" => open_popup = true,
                    other => {
                        return Err(LoomError::Config(format!("Unknown tray option: {other}")));
                    }
                }
                i += 1;
            }
            Ok(CliCommand::Tray {
                port,
                hide_console,
                open_popup,
            })
        }
        "gui" | "ui" | "app" => {
            let mut port = 47320u16;
            let mut open_window = true;
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--port" => {
                        let v = next_val(args, &mut i, "--port")?;
                        port = v
                            .parse()
                            .map_err(|_| LoomError::Config(format!("Invalid --port: {v}")))?;
                    }
                    "--no-open" => open_window = false,
                    other => {
                        return Err(LoomError::Config(format!("Unknown gui option: {other}")));
                    }
                }
                i += 1;
            }
            Ok(CliCommand::Gui { port, open_window })
        }
        "proxy" => {
            let mut http_port = 8899u16;
            let mut socks5_port = 1080u16;
            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--http-port" => {
                        let v = next_val(args, &mut i, "--http-port")?;
                        http_port = v
                            .parse()
                            .map_err(|_| LoomError::Config(format!("Invalid --http-port: {v}")))?;
                    }
                    "--socks5-port" => {
                        let v = next_val(args, &mut i, "--socks5-port")?;
                        socks5_port = v.parse().map_err(|_| {
                            LoomError::Config(format!("Invalid --socks5-port: {v}"))
                        })?;
                    }
                    other => {
                        return Err(LoomError::Config(format!("Unknown proxy option: {other}")));
                    }
                }
                i += 1;
            }
            Ok(CliCommand::Proxy {
                http_port,
                socks5_port,
            })
        }
        "adapters" | "list-adapters" => Ok(CliCommand::Adapters),
        "bench" | "benchmark" => parse_benchmark_args(&args[2..]),
        "download" => parse_download_args(&args[2..]),
        _ => parse_download_args(&args[1..]),
    }
}

fn parse_download_args(args: &[String]) -> LoomResult<CliCommand> {
    let mut positional = Vec::new();
    let mut chunk_size = DEFAULT_CHUNK_SIZE_BYTES;
    let mut workers = DEFAULT_WORKERS_PER_ADAPTER;
    let mut connect_secs = DEFAULT_CONNECT_TIMEOUT_SECS;
    let mut stall_secs = DEFAULT_STALL_TIMEOUT_SECS;
    let mut retries = DEFAULT_MAX_CHUNK_RETRIES;
    let mut speed_probe = true;
    let mut probe_bytes = DEFAULT_PROBE_BYTES;
    let mut adaptive_allocation = true;
    let mut adaptive_workers = true;
    let mut enable_hedging = true;
    let mut enable_asymmetry_gating = true;
    let mut resume_if_possible = false;
    let mut adapter_filter = Vec::new();
    let mut adapter_quotas = Vec::new();
    let mut max_bytes = None;
    let mut quiet = false;
    let mut verbose = false;
    let mut verify_sha256 = true;
    let mut keep_partial_on_cancel = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(CliCommand::Help),
            "--chunk-mb" => {
                let val = next_val(args, &mut i, "--chunk-mb")?;
                let mb: f64 = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --chunk-mb: {val}")))?;
                chunk_size = (mb * 1024.0 * 1024.0) as u64;
            }
            "--chunk-kb" => {
                let val = next_val(args, &mut i, "--chunk-kb")?;
                let kb: u64 = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --chunk-kb: {val}")))?;
                chunk_size = kb * 1024;
            }
            "--workers" => {
                let val = next_val(args, &mut i, "--workers")?;
                workers = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --workers: {val}")))?;
            }
            "--connect-timeout" => {
                let val = next_val(args, &mut i, "--connect-timeout")?;
                connect_secs = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --connect-timeout: {val}")))?;
            }
            "--stall-timeout" => {
                let val = next_val(args, &mut i, "--stall-timeout")?;
                stall_secs = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --stall-timeout: {val}")))?;
            }
            "--retries" => {
                let val = next_val(args, &mut i, "--retries")?;
                retries = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --retries: {val}")))?;
            }
            "--probe-kb" => {
                let val = next_val(args, &mut i, "--probe-kb")?;
                let kb: u64 = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --probe-kb: {val}")))?;
                probe_bytes = kb * 1024;
            }
            "--no-probe" => speed_probe = false,
            "--static-split" => {
                adaptive_allocation = false;
                adaptive_workers = false;
            }
            "--no-adaptive-workers" => adaptive_workers = false,
            "--no-hedging" => enable_hedging = false,
            "--no-asymmetry-gating" => enable_asymmetry_gating = false,
            "--resume" => resume_if_possible = true,
            "--no-sha256" => verify_sha256 = false,
            "--keep-partial" => keep_partial_on_cancel = true,
            "--quiet" => quiet = true,
            "--verbose" => verbose = true,
            "--ip" => {
                let val = next_val(args, &mut i, "--ip")?;
                let ip: IpAddr = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid IP address: {val}")))?;
                if !adapter_filter.contains(&ip) {
                    adapter_filter.push(ip);
                }
            }
            "--quota-mb" => {
                let val = next_val(args, &mut i, "--quota-mb")?;
                let (ip_s, mb_s) = val.split_once('=').ok_or_else(|| {
                    LoomError::Config(format!("--quota-mb expects <IP>=<MB>, got '{val}'"))
                })?;
                let ip: IpAddr = ip_s
                    .trim()
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid IP in --quota-mb: {ip_s}")))?;
                let mb: u64 = mb_s
                    .trim()
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid MB in --quota-mb: {mb_s}")))?;
                adapter_quotas.push((ip, mb * 1024 * 1024));
            }
            "--max-mb" => {
                let val = next_val(args, &mut i, "--max-mb")?;
                let mb: u64 = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --max-mb: {val}")))?;
                max_bytes = Some(mb * 1024 * 1024);
            }
            flag if flag.starts_with('-') => {
                return Err(LoomError::Config(format!("Unknown option: {flag}")));
            }
            value => positional.push(value.to_string()),
        }
        i += 1;
    }

    if positional.len() < 2 {
        return Err(LoomError::Config(
            "Expected <DIRECT_DOWNLOAD_URL> <OUTPUT_FILE>. Run with --help for usage.".into(),
        ));
    }

    let mut cfg = DownloadConfig::new(positional[0].clone(), positional[1].clone());
    cfg.chunk_size = chunk_size;
    cfg.workers_per_adapter = workers;
    cfg.connect_timeout = Duration::from_secs(connect_secs);
    cfg.stall_timeout = Duration::from_secs(stall_secs);
    cfg.max_chunk_retries = retries;
    cfg.speed_probe = speed_probe;
    cfg.probe_bytes = probe_bytes;
    cfg.adaptive_allocation = adaptive_allocation;
    cfg.adaptive_workers = adaptive_workers;
    cfg.enable_hedging = enable_hedging;
    cfg.enable_asymmetry_gating = enable_asymmetry_gating;
    cfg.resume_if_possible = resume_if_possible;
    cfg.adapter_filter = adapter_filter;
    cfg.adapter_quotas = adapter_quotas;
    cfg.max_bytes = max_bytes;
    cfg.quiet = quiet;
    cfg.verbose = verbose;
    cfg.verify_sha256 = verify_sha256;
    cfg.keep_partial_on_cancel = keep_partial_on_cancel;
    cfg.validate()?;
    Ok(CliCommand::Download(cfg))
}

fn parse_benchmark_args(args: &[String]) -> LoomResult<CliCommand> {
    let mut url: Option<String> = None;
    let mut trials = DEFAULT_BENCH_TRIALS;
    let mut chunk_size = DEFAULT_CHUNK_SIZE_BYTES;
    let mut worker_counts = vec![1, 2, 3, 4];
    let mut adapter_filter = Vec::new();
    let mut max_mb = None;
    let mut cooldown_secs = 0u64;
    let mut json_output = None;
    let mut keep_files = false;
    let mut connect_secs = DEFAULT_CONNECT_TIMEOUT_SECS;
    let mut stall_secs = DEFAULT_STALL_TIMEOUT_SECS;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(CliCommand::Help),
            "--trials" => {
                let val = next_val(args, &mut i, "--trials")?;
                trials = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --trials: {val}")))?;
            }
            "--chunk-mb" => {
                let val = next_val(args, &mut i, "--chunk-mb")?;
                let mb: f64 = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --chunk-mb: {val}")))?;
                chunk_size = (mb * 1024.0 * 1024.0) as u64;
            }
            "--worker-counts" => {
                let val = next_val(args, &mut i, "--worker-counts")?;
                let mut parsed = Vec::new();
                for part in val.split(',') {
                    let count: usize = part.trim().parse().map_err(|_| {
                        LoomError::Config(format!("Invalid worker count in '{val}'"))
                    })?;
                    parsed.push(count);
                }
                worker_counts = parsed;
            }
            "--ip" => {
                let val = next_val(args, &mut i, "--ip")?;
                let ip: IpAddr = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid IP address: {val}")))?;
                if !adapter_filter.contains(&ip) {
                    adapter_filter.push(ip);
                }
            }
            "--max-mb" => {
                let val = next_val(args, &mut i, "--max-mb")?;
                max_mb = Some(
                    val.parse()
                        .map_err(|_| LoomError::Config(format!("Invalid --max-mb: {val}")))?,
                );
            }
            "--cooldown-secs" => {
                let val = next_val(args, &mut i, "--cooldown-secs")?;
                cooldown_secs = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --cooldown-secs: {val}")))?;
            }
            "--json" => {
                json_output = Some(next_val(args, &mut i, "--json")?);
            }
            "--keep-files" => keep_files = true,
            "--connect-timeout" => {
                let val = next_val(args, &mut i, "--connect-timeout")?;
                connect_secs = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --connect-timeout: {val}")))?;
            }
            "--stall-timeout" => {
                let val = next_val(args, &mut i, "--stall-timeout")?;
                stall_secs = val
                    .parse()
                    .map_err(|_| LoomError::Config(format!("Invalid --stall-timeout: {val}")))?;
            }
            flag if flag.starts_with('-') => {
                return Err(LoomError::Config(format!("Unknown bench option: {flag}")));
            }
            value => {
                if url.is_none() {
                    url = Some(value.to_string());
                } else {
                    return Err(LoomError::Config(format!("Unexpected argument: {value}")));
                }
            }
        }
        i += 1;
    }

    let url = url.ok_or_else(|| {
        LoomError::Config("Expected <DIRECT_DOWNLOAD_URL> for bench command.".into())
    })?;
    let mut cfg = BenchmarkConfig::new(url);
    cfg.trials = trials;
    cfg.chunk_size = chunk_size;
    cfg.worker_counts = worker_counts;
    cfg.adapter_filter = adapter_filter;
    cfg.max_mb = max_mb;
    cfg.cooldown_secs = cooldown_secs;
    cfg.json_output = json_output;
    cfg.keep_files = keep_files;
    cfg.connect_timeout = Duration::from_secs(connect_secs);
    cfg.stall_timeout = Duration::from_secs(stall_secs);
    cfg.validate()?;
    Ok(CliCommand::Benchmark(cfg))
}

fn next_val(args: &[String], index: &mut usize, flag: &str) -> LoomResult<String> {
    *index += 1;
    args.get(*index)
        .cloned()
        .ok_or_else(|| LoomError::Config(format!("Missing value for {flag}")))
}

pub fn print_usage() {
    println!("{APP_NAME} v{VERSION} — Multi-WAN Download Accelerator & Benchmark");
    println!();
    println!("USAGE:");
    println!("  temporal-loom                            Start minimized in Windows system tray");
    println!("  temporal-loom tray [--port P] [--open-popup] [--show-console]");
    println!("  temporal-loom gui [--port P] [--no-open] Open advanced dashboard directly");
    println!("  temporal-loom proxy [--http-port P] [--socks5-port P]");
    println!("  temporal-loom <URL> <OUTPUT_FILE> [OPTIONS]");
    println!("  temporal-loom download <URL> <OUTPUT_FILE> [OPTIONS]");
    println!("  temporal-loom bench <URL> [BENCH_OPTIONS]");
    println!("  temporal-loom adapters");
    println!();
    println!("DOWNLOAD OPTIONS:");
    println!("  --chunk-mb <F>          Chunk size in MiB (default: 4)");
    println!("  --chunk-kb <N>          Chunk size in KiB");
    println!("  --workers <N>           Max concurrent workers per adapter (default: 2)");
    println!("  --connect-timeout <S>   TCP/TLS connect timeout in seconds (default: 8)");
    println!("  --stall-timeout <S>     Per-read idle/stall timeout in seconds (default: 8)");
    println!("  --retries <N>           Max retry rounds per chunk (default: 6)");
    println!("  --probe-kb <N>          Warmup speed-probe size per adapter (default: 1024)");
    println!("  --no-probe              Skip upfront speed probe; rely on live EWMA");
    println!("  --static-split          Disable adaptive work-stealing & worker scaling");
    println!("  --no-adaptive-workers   Keep fixed worker count on every adapter");
    println!("  --no-hedging            Disable tail-chunk hedging across idle adapters");
    println!("  --no-asymmetry-gating   Allow ultra-slow peers (<10%) to pull chunks");
    println!("  --resume                Safely resume from matching .tlpart + .tlmeta");
    println!("  --no-sha256             Skip final SHA-256 hash computation");
    println!("  --keep-partial          Keep .tlpart file on Ctrl-C cancellation");
    println!("  --ip <IPV4>             Use only specified local adapter IP (repeatable)");
    println!("  --quota-mb <IP>=<MB>    Stop assigning new chunks to IP after MB transferred");
    println!("  --max-mb <N>            Download only the first N MiB (testing)");
    println!("  --verbose               Print per-chunk completion, hedge, and error logs");
    println!("  --quiet                 Suppress live progress output");
    println!();
    println!("BENCH OPTIONS:");
    println!("  --trials <N>            Trials per mode (median reported, default: 3)");
    println!("  --chunk-mb <F>          Chunk size in MiB (default: 4)");
    println!("  --worker-counts <LIST>  Comma-separated counts (default: 1,2,3,4)");
    println!("  --cooldown-secs <S>     Pause S seconds between trials (avoids CDN 429s)");
    println!("  --ip <IPV4>             Restrict adapters to specified IPs (repeatable)");
    println!("  --max-mb <N>            Benchmark only the first N MiB of remote file");
    println!("  --json <FILE>           Write JSON benchmark summary to FILE");
    println!("  --keep-files            Keep downloaded files after SHA-256 check");
    println!();
    println!("NOTE:");
    println!("  HTTP byte-range acceleration splits supported downloads across adapters.");
    println!("  True system-wide multipath bonding requires a remote relay (src/platform).");
}
