use crate::config::{APP_NAME, DownloadConfig, VERSION};
use crate::engine::scheduler::ChunkScheduler;
use crate::engine::worker::{WorkerContext, race2, run_worker};
use crate::error::{LoomError, LoomResult};
use crate::http::{RemoteFileInfo, probe_remote_file};
use crate::net::{
    NetworkAdapter, SpeedMonitor, build_adapter_clients, check_connectivity_all,
    detect_duplicate_egress, discover_adapters, filter_adapters, probe_speeds_concurrent,
    snapshot_adapter_rx_bytes,
};
use crate::storage::{ManagedOffsetWriter, ResumeManifest, part_path_for};
use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Structured events emitted by the engine so CLI, logs, or a future Windows desktop UI
/// can render progress and health telemetry without coupling to stdout.
#[derive(Debug, Clone)]
pub enum EngineEvent {
    Progress {
        downloaded_bytes: u64,
        total_bytes: u64,
        instant_bps: f64,
        simultaneous_pct: f64,
    },
    Warning(String),
}

pub trait EventSink: Send + Sync {
    fn on_event(&self, event: EngineEvent);
}

pub struct NoopSink;

impl EventSink for NoopSink {
    fn on_event(&self, _event: EngineEvent) {}
}

struct StdoutProgressSink;

impl EventSink for StdoutProgressSink {
    fn on_event(&self, event: EngineEvent) {
        match event {
            EngineEvent::Progress {
                downloaded_bytes,
                total_bytes,
                instant_bps,
                simultaneous_pct,
            } => {
                let pct = if total_bytes > 0 {
                    (downloaded_bytes as f64 * 100.0) / total_bytes as f64
                } else {
                    0.0
                };
                print!(
                    "\rProgress: {:6.2}% ({:.2}/{:.2} MiB) | {:6.2} MB/s | SimUtil: {:5.1}%   ",
                    pct,
                    downloaded_bytes as f64 / 1_048_576.0,
                    total_bytes as f64 / 1_048_576.0,
                    instant_bps / 1_048_576.0,
                    simultaneous_pct
                );
                let _ = std::io::stdout().flush();
            }
            EngineEvent::Warning(msg) => {
                eprintln!("Warning: {msg}");
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct AdapterDownloadReport {
    pub alias: String,
    pub ipv4: String,
    pub egress_ip: Option<String>,
    pub colo: Option<String>,
    pub app_bytes: u64,
    pub os_rx_delta_bytes: Option<u64>,
    pub share_pct: f64,
    pub avg_mbps: f64,
    pub avg_mbytes_per_sec: f64,
    pub peak_mbytes_per_sec: f64,
    pub chunks_completed: u64,
    pub hedges_won: u64,
    pub retries: u64,
    pub failures: u64,
    pub quota_bytes: Option<u64>,
    pub circuit_open: bool,
}

#[derive(Debug, Clone)]
pub struct DownloadReport {
    pub final_url: String,
    pub output_path: String,
    pub file_size: u64,
    pub elapsed_secs: f64,
    pub avg_mbytes_per_sec: f64,
    pub avg_mbps: f64,
    pub simultaneous_utilization_pct: f64,
    pub total_chunks: usize,
    pub total_retries: u64,
    pub total_failures: u64,
    pub total_hedges_won: u64,
    pub sha256: Option<String>,
    pub duplicate_egress_warnings: Vec<String>,
    pub adapters: Vec<AdapterDownloadReport>,
}

pub async fn prepare_online_adapters(
    cfg: &DownloadConfig,
) -> LoomResult<Vec<(NetworkAdapter, Option<String>, Option<String>)>> {
    let discovered = discover_adapters();
    let candidates = filter_adapters(discovered, &cfg.adapter_filter);
    if candidates.is_empty() {
        return Err(LoomError::NoAdapters(
            "No usable IPv4 network adapters detected.".into(),
        ));
    }

    if !cfg.quiet {
        println!(
            "Testing internet access on {} adapter(s)...",
            candidates.len()
        );
    }
    let checks = check_connectivity_all(&candidates, cfg.connect_timeout).await;
    let mut online = Vec::new();
    for res in checks {
        if res.online {
            if !cfg.quiet {
                let extra = match (&res.egress_ip, &res.colo) {
                    (Some(ip), Some(colo)) => {
                        format!(" | egress {ip} ({colo}) | {} ms", res.latency_ms)
                    }
                    (Some(ip), None) => format!(" | egress {ip} | {} ms", res.latency_ms),
                    _ => format!(" | {} ms", res.latency_ms),
                };
                println!("  [OK]   {}{extra}", res.adapter.display_name());
            }
            online.push((res.adapter, res.egress_ip, res.colo));
        } else if !cfg.quiet {
            println!(
                "  [SKIP] {} | {}",
                res.adapter.display_name(),
                res.error.unwrap_or_else(|| "no internet".into())
            );
        }
    }

    if online.is_empty() {
        return Err(LoomError::NoAdapters(
            "No adapter passed the internet connectivity check.".into(),
        ));
    }
    Ok(online)
}

pub async fn run_download(
    cfg: &DownloadConfig,
    cancel_rx: watch::Receiver<bool>,
) -> LoomResult<DownloadReport> {
    cfg.validate()?;
    if !cfg.quiet {
        println!("========================================");
        println!("  {APP_NAME} v{VERSION}");
        println!("========================================");
    }
    let online = prepare_online_adapters(cfg).await?;
    let sink: Arc<dyn EventSink> = if cfg.quiet {
        Arc::new(NoopSink)
    } else {
        Arc::new(StdoutProgressSink)
    };
    run_download_with_adapters(cfg, online, None, cancel_rx, true, sink).await
}

pub async fn run_download_with_adapters(
    cfg: &DownloadConfig,
    online: Vec<(NetworkAdapter, Option<String>, Option<String>)>,
    pre_probed: Option<RemoteFileInfo>,
    cancel_rx: watch::Receiver<bool>,
    collect_os_stats: bool,
    sink: Arc<dyn EventSink>,
) -> LoomResult<DownloadReport> {
    if online.is_empty() {
        return Err(LoomError::NoAdapters("Adapter list is empty.".into()));
    }

    let dup_warnings = detect_duplicate_egress(&online);
    for w in &dup_warnings {
        sink.on_event(EngineEvent::Warning(w.clone()));
    }

    let adapters: Vec<NetworkAdapter> = online.iter().map(|(a, _, _)| a.clone()).collect();
    let clients = build_adapter_clients(
        &adapters,
        cfg.connect_timeout,
        cfg.stall_timeout,
        cfg.workers_per_adapter,
    )?;
    if !cfg.quiet {
        let strat_list: Vec<String> = clients
            .iter()
            .map(|c| format!("{}={}", c.adapter.short_label(), c.strategy.as_str()))
            .collect();
        println!("Socket binding: {}", strat_list.join(", "));
    }

    let mut remote = match pre_probed {
        Some(info) => info,
        None => {
            if !cfg.quiet {
                println!("\nProbing download server...");
            }
            probe_remote_file(&cfg.url, &clients, cfg.connect_timeout, cfg.stall_timeout).await?
        }
    };

    if let Some(limit) = cfg.max_bytes {
        remote.size = remote.total_size.min(limit);
    } else {
        remote.size = remote.total_size;
    }
    if remote.size == 0 {
        return Err(LoomError::Http("Remote file size is 0 bytes.".into()));
    }
    if !cfg.quiet {
        println!(
            "  Size: {} bytes ({:.2} MiB)",
            remote.size,
            remote.size as f64 / 1_048_576.0
        );
        if let Some(tag) = &remote.if_range {
            println!("  Validator (If-Range): {tag}");
        } else {
            println!(
                "  Warning: server omitted ETag/Last-Modified; content changes cannot be detected."
            );
        }
        if let Some(ip) = remote.probed_via {
            println!("  Probed via: {ip}");
        }
    }

    let quotas: Vec<Option<u64>> = adapters.iter().map(|a| cfg.quota_for(&a.ipv4)).collect();
    let speed = SpeedMonitor::with_quotas(quotas);

    if cfg.speed_probe && clients.len() > 1 && remote.size >= cfg.probe_bytes * 2 {
        if !cfg.quiet {
            println!(
                "\nMeasuring initial throughput ({} KiB per adapter, concurrent)...",
                cfg.probe_bytes / 1024
            );
        }
        let estimates = probe_speeds_concurrent(
            &clients,
            &remote.final_url,
            remote.size,
            cfg.probe_bytes,
            remote.if_range.as_deref(),
        )
        .await;
        for (i, est) in estimates.into_iter().enumerate() {
            if let Some(bps) = est {
                speed.seed_ewma(i, bps);
                if !cfg.quiet {
                    println!(
                        "  {} ~ {:.2} MB/s ({:.2} Mbps)",
                        adapters[i].display_name(),
                        bps / 1_048_576.0,
                        bps * 8.0 / 1_000_000.0
                    );
                }
            } else if !cfg.quiet {
                println!(
                    "  {} ~ probe failed (will adapt live)",
                    adapters[i].display_name()
                );
            }
        }
    }

    let rx_before: HashMap<String, u64> = if collect_os_stats {
        snapshot_adapter_rx_bytes()
    } else {
        HashMap::new()
    };

    // Check for a safe resumable partial download when enabled.
    let mut pre_completed: Vec<(u64, u64)> = Vec::new();
    let mut resumed_bytes = 0u64;
    let mut effective_chunk_size = cfg.chunk_size;
    let writer = if cfg.resume_if_possible {
        let part_path = part_path_for(&cfg.output_path);
        match (
            ResumeManifest::load(&cfg.output_path),
            std::fs::metadata(&part_path).ok(),
        ) {
            (Some(manifest), Some(meta)) => match manifest.can_safely_resume(&remote, meta.len()) {
                Ok(()) => {
                    effective_chunk_size = manifest.chunk_size;
                    pre_completed = manifest.completed_ranges;
                    resumed_bytes = pre_completed
                        .iter()
                        .map(|(s, e)| e.saturating_sub(*s) + 1)
                        .sum();
                    if !cfg.quiet {
                        println!(
                            "  Resuming safely: {} completed chunk(s) ({:.2} MiB) verified via ETag/Last-Modified",
                            pre_completed.len(),
                            resumed_bytes as f64 / 1_048_576.0
                        );
                    }
                    ManagedOffsetWriter::open_existing(
                        &cfg.output_path,
                        remote.size,
                        cfg.keep_partial_on_cancel,
                    )?
                }
                Err(reason) => {
                    sink.on_event(EngineEvent::Warning(format!(
                        "Cannot safely resume ({reason}); restarting fresh download."
                    )));
                    ResumeManifest::remove(&cfg.output_path);
                    ManagedOffsetWriter::create(
                        &cfg.output_path,
                        remote.size,
                        cfg.keep_partial_on_cancel,
                    )?
                }
            },
            _ => ManagedOffsetWriter::create(
                &cfg.output_path,
                remote.size,
                cfg.keep_partial_on_cancel,
            )?,
        }
    } else {
        ManagedOffsetWriter::create(&cfg.output_path, remote.size, cfg.keep_partial_on_cancel)?
    };
    let write_handle = writer.handle();

    let scheduler = ChunkScheduler::new_with_options(
        remote.size,
        effective_chunk_size,
        clients.len(),
        Arc::clone(&speed),
        cfg.max_chunk_retries,
        cfg.workers_per_adapter,
        cfg.adaptive_allocation,
        cfg.adaptive_workers,
        cfg.enable_hedging,
        cfg.enable_asymmetry_gating,
        &pre_completed,
    );
    let total_chunks = scheduler.chunk_count();

    if !cfg.quiet {
        let mode = if cfg.adaptive_allocation {
            "adaptive work-stealing"
        } else {
            "static split"
        };
        println!(
            "\nDownloading {total_chunks} chunks ({:.2} MiB each) | {} adapter(s) | up to {} workers/adapter | {mode}{}...",
            cfg.chunk_size as f64 / 1_048_576.0,
            clients.len(),
            cfg.workers_per_adapter,
            if cfg.enable_hedging { " + hedging" } else { "" }
        );
    }

    let remote_arc = Arc::new(remote);
    let download_started = Instant::now();

    let (prog_stop_tx, mut prog_stop_rx) = watch::channel(false);
    let prog_speed = Arc::clone(&speed);
    let prog_sched = Arc::clone(&scheduler);
    let prog_sink = Arc::clone(&sink);
    let total_size = remote_arc.size;
    let quiet = cfg.quiet;
    let prog_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        let mut ticks = 0u64;
        loop {
            let tick_fut = std::pin::pin!(interval.tick());
            let stop_fut = std::pin::pin!(prog_stop_rx.changed());
            if !race2(tick_fut, stop_fut).await {
                break;
            }
            let mask = prog_sched.active_mask();
            let instant_bps = prog_speed.sample_tick_with_active(&mask);
            ticks += 1;
            if ticks.is_multiple_of(3) {
                prog_sink.on_event(EngineEvent::Progress {
                    downloaded_bytes: (prog_speed.total_bytes() + resumed_bytes).min(total_size),
                    total_bytes: total_size,
                    instant_bps,
                    simultaneous_pct: prog_speed.simultaneous_utilization_pct(),
                });
            }
        }
        if !quiet {
            println!(
                "\rProgress: 100.00% ({:.2}/{:.2} MiB) | SimUtil: {:5.1}%                ",
                (prog_speed.total_bytes() + resumed_bytes).min(total_size) as f64 / 1_048_576.0,
                total_size as f64 / 1_048_576.0,
                prog_speed.simultaneous_utilization_pct()
            );
        }
    });

    let mut cancel_watch = cancel_rx.clone();
    let cancel_sched = Arc::clone(&scheduler);
    let cancel_bridge = tokio::spawn(async move {
        while cancel_watch.changed().await.is_ok() {
            if *cancel_watch.borrow() {
                cancel_sched.cancel_all("Cancelled by user");
                break;
            }
        }
    });

    let mut worker_handles = Vec::with_capacity(clients.len() * cfg.workers_per_adapter);
    for (adapter_index, bound) in clients.iter().enumerate() {
        for worker_slot in 0..cfg.workers_per_adapter {
            let ctx = WorkerContext {
                adapter_index,
                worker_slot,
                bound: bound.clone(),
                remote: Arc::clone(&remote_arc),
                scheduler: Arc::clone(&scheduler),
                speed: Arc::clone(&speed),
                writer: write_handle.clone(),
                global_cancel: cancel_rx.clone(),
                verbose: cfg.verbose,
                started_at: download_started,
            };
            worker_handles.push(tokio::spawn(run_worker(ctx)));
        }
    }

    for h in worker_handles {
        let _ = h.await;
    }

    let elapsed_secs = download_started.elapsed().as_secs_f64().max(0.001);
    let _ = prog_stop_tx.send(true);
    let _ = prog_task.await;
    cancel_bridge.abort();

    if *cancel_rx.borrow() {
        if cfg.keep_partial_on_cancel {
            let manifest = ResumeManifest {
                url: cfg.url.clone(),
                total_size: remote_arc.total_size,
                download_size: remote_arc.size,
                etag: remote_arc.etag.clone(),
                last_modified: remote_arc.last_modified.clone(),
                chunk_size: effective_chunk_size,
                completed_ranges: scheduler.completed_ranges(),
            };
            let _ = manifest.save(&cfg.output_path);
        } else {
            drop(write_handle);
            writer.cleanup();
            ResumeManifest::remove(&cfg.output_path);
        }
        return Err(LoomError::Cancelled);
    }

    if let Some(fatal) = scheduler.take_fatal_error() {
        drop(write_handle);
        writer.cleanup();
        ResumeManifest::remove(&cfg.output_path);
        return Err(fatal);
    }

    let rx_after: HashMap<String, u64> = if collect_os_stats {
        snapshot_adapter_rx_bytes()
    } else {
        HashMap::new()
    };

    if let Err(err) = scheduler.verify_full_coverage(remote_arc.size) {
        drop(write_handle);
        writer.cleanup();
        ResumeManifest::remove(&cfg.output_path);
        return Err(err);
    }

    let sha256 = match writer.verify_sha256_before_finalize(cfg.verify_sha256) {
        Ok(hash) => hash,
        Err(err) => {
            drop(write_handle);
            writer.cleanup();
            ResumeManifest::remove(&cfg.output_path);
            return Err(err);
        }
    };

    drop(write_handle);
    let actual_size = writer.finalize()?;
    ResumeManifest::remove(&cfg.output_path);

    let snapshots = speed.snapshots(elapsed_secs);
    let total_app_bytes: u64 = snapshots.iter().map(|s| s.bytes_transferred).sum();
    let mut adapter_reports = Vec::with_capacity(clients.len());
    let mut total_retries = 0u64;
    let mut total_failures = 0u64;
    let mut total_hedges_won = 0u64;

    for (i, snap) in snapshots.into_iter().enumerate() {
        let (adapter, egress_ip, colo) = &online[i];
        let os_rx_delta_bytes = match (rx_before.get(&adapter.alias), rx_after.get(&adapter.alias))
        {
            (Some(b), Some(a)) if a >= b => Some(a - b),
            _ => None,
        };
        let share_pct = if total_app_bytes > 0 {
            snap.bytes_transferred as f64 * 100.0 / total_app_bytes as f64
        } else {
            0.0
        };
        total_retries += snap.retries;
        total_failures += snap.failures;
        total_hedges_won += snap.hedges_won;

        adapter_reports.push(AdapterDownloadReport {
            alias: adapter.alias.clone(),
            ipv4: adapter.ipv4.to_string(),
            egress_ip: egress_ip.clone(),
            colo: colo.clone(),
            app_bytes: snap.bytes_transferred,
            os_rx_delta_bytes,
            share_pct,
            avg_mbps: snap.avg_bps * 8.0 / 1_000_000.0,
            avg_mbytes_per_sec: snap.avg_bps / 1_048_576.0,
            peak_mbytes_per_sec: snap.peak_bps / 1_048_576.0,
            chunks_completed: snap.chunks_completed,
            hedges_won: snap.hedges_won,
            retries: snap.retries,
            failures: snap.failures,
            quota_bytes: snap.quota_bytes,
            circuit_open: snap.circuit_open,
        });
    }

    let avg_mbytes_per_sec = (actual_size as f64 / elapsed_secs) / 1_048_576.0;
    let avg_mbps = (actual_size as f64 * 8.0 / elapsed_secs) / 1_000_000.0;

    Ok(DownloadReport {
        final_url: remote_arc.final_url.clone(),
        output_path: cfg.output_path.clone(),
        file_size: actual_size,
        elapsed_secs,
        avg_mbytes_per_sec,
        avg_mbps,
        simultaneous_utilization_pct: speed.simultaneous_utilization_pct(),
        total_chunks,
        total_retries,
        total_failures,
        total_hedges_won,
        sha256,
        duplicate_egress_warnings: dup_warnings,
        adapters: adapter_reports,
    })
}

pub fn print_download_report(report: &DownloadReport) {
    println!("\n========================================");
    println!("  DOWNLOAD COMPLETE");
    println!("========================================");
    println!("Output:        {}", report.output_path);
    println!("Final URL:     {}", report.final_url);
    println!(
        "Size:          {} bytes ({:.2} MiB)",
        report.file_size,
        report.file_size as f64 / 1_048_576.0
    );
    println!("Elapsed:       {:.2} s", report.elapsed_secs);
    println!(
        "Throughput:    {:.2} MB/s ({:.2} Mbps)",
        report.avg_mbytes_per_sec, report.avg_mbps
    );
    println!(
        "Simultaneous:  {:.1}% of active intervals",
        report.simultaneous_utilization_pct
    );
    println!(
        "Chunks:        {} | Retries: {} | Failures: {} | Hedges won: {}",
        report.total_chunks, report.total_retries, report.total_failures, report.total_hedges_won
    );
    if let Some(hash) = &report.sha256 {
        println!("SHA-256:       {hash}");
    }
    println!("\nPer-adapter breakdown:");
    for a in &report.adapters {
        let os_note = match a.os_rx_delta_bytes {
            Some(delta) => format!(", OS Rx {:.2} MiB", delta as f64 / 1_048_576.0),
            None => String::new(),
        };
        let egress_note = match (&a.egress_ip, &a.colo) {
            (Some(ip), Some(colo)) => format!(" [{ip}/{colo}]"),
            (Some(ip), None) => format!(" [{ip}]"),
            _ => String::new(),
        };
        let cb_note = if a.circuit_open {
            " [CIRCUIT-OPEN]"
        } else {
            ""
        };
        println!(
            "  {} ({}){egress_note}{cb_note}: {:.2} MiB ({:.1}%){os_note} | {:.2} MB/s ({:.2} Mbps) avg | {:.2} MB/s peak | {} chunks ({} hedged) | {} retries | {} fails",
            a.alias,
            a.ipv4,
            a.app_bytes as f64 / 1_048_576.0,
            a.share_pct,
            a.avg_mbytes_per_sec,
            a.avg_mbps,
            a.peak_mbytes_per_sec,
            a.chunks_completed,
            a.hedges_won,
            a.retries,
            a.failures
        );
    }
}
