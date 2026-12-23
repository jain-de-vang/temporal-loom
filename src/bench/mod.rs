use crate::config::{APP_NAME, BenchmarkConfig, DownloadConfig, VERSION};
use crate::engine::{
    DownloadReport, NoopSink, prepare_online_adapters, run_download_with_adapters,
};
use crate::error::{LoomError, LoomResult};
use crate::http::probe_remote_file;
use crate::net::{NetworkAdapter, build_adapter_clients};
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct BenchmarkAdapterTrial {
    pub alias: String,
    pub ipv4: String,
    pub egress_ip: Option<String>,
    pub colo: Option<String>,
    pub app_bytes: u64,
    pub os_rx_delta_bytes: Option<u64>,
    pub share_pct: f64,
    pub chunks_completed: u64,
    pub hedges_won: u64,
    pub retries: u64,
    pub failures: u64,
}

#[derive(Debug, Clone)]
pub struct BenchmarkTrialRecord {
    pub mode_label: String,
    pub trial_index: usize,
    pub elapsed_secs: f64,
    pub avg_mbytes_per_sec: f64,
    pub avg_mbps: f64,
    pub sim_util_pct: f64,
    pub retries: u64,
    pub failures: u64,
    pub hedges_won: u64,
    pub file_size: u64,
    pub sha256: String,
    /// True strictly when >= 2 adapters transferred > 0 bytes during this trial.
    pub aggregation_verified: bool,
    pub adapters: Vec<BenchmarkAdapterTrial>,
}

#[derive(Debug, Clone)]
pub struct BenchmarkModeSummary {
    pub label: String,
    pub trials_ok: usize,
    pub median_secs: f64,
    pub min_secs: f64,
    pub max_secs: f64,
    pub median_mbytes_per_sec: f64,
    pub median_mbps: f64,
    pub median_sim_util_pct: f64,
    pub total_retries: u64,
    pub total_failures: u64,
    pub total_hedges_won: u64,
    pub aggregation_verified_trials: usize,
    pub file_size: u64,
    pub sha256: String,
    pub hash_consistent: bool,
    pub per_adapter_median_mib: Vec<(String, f64)>,
    pub trials: Vec<BenchmarkTrialRecord>,
}

#[derive(Debug, Clone)]
struct BenchmarkCase {
    label: String,
    adapters: Vec<(NetworkAdapter, Option<String>, Option<String>)>,
    workers_per_adapter: usize,
    adaptive_allocation: bool,
    adaptive_workers: bool,
    enable_hedging: bool,
    speed_probe: bool,
}

fn median(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        (values[mid - 1] + values[mid]) / 2.0
    }
}

pub async fn run_benchmark(
    cfg: &BenchmarkConfig,
    cancel_rx: watch::Receiver<bool>,
) -> LoomResult<Vec<BenchmarkModeSummary>> {
    cfg.validate()?;
    println!("========================================");
    println!("  {APP_NAME} v{VERSION} — BENCHMARK SUITE");
    println!("========================================");
    println!("URL:            {}", cfg.url);
    println!("Trials/mode:    {}", cfg.trials);
    println!(
        "Chunk size:     {:.2} MiB",
        cfg.chunk_size as f64 / 1_048_576.0
    );
    println!("Worker counts:  {:?}", cfg.worker_counts);
    if cfg.cooldown_secs > 0 {
        println!("Cooldown/trial: {} s", cfg.cooldown_secs);
    }
    if let Some(mb) = cfg.max_mb {
        println!("Size limit:     {mb} MiB (prefix range)");
    }

    let mut base_cfg = DownloadConfig::new(cfg.url.clone(), "bench_probe.tmp".into());
    base_cfg.adapter_filter = cfg.adapter_filter.clone();
    base_cfg.connect_timeout = cfg.connect_timeout;
    base_cfg.stall_timeout = cfg.stall_timeout;
    base_cfg.quiet = false;

    let online = prepare_online_adapters(&base_cfg).await?;

    // Probe ONCE and reuse RemoteFileInfo across all modes/trials to reduce CDN 429 risk.
    let probe_adapters: Vec<NetworkAdapter> = online.iter().map(|(a, _, _)| a.clone()).collect();
    let probe_clients =
        build_adapter_clients(&probe_adapters, cfg.connect_timeout, cfg.stall_timeout, 1)?;
    let cached_remote = probe_remote_file(
        &cfg.url,
        &probe_clients,
        cfg.connect_timeout,
        cfg.stall_timeout,
    )
    .await?;
    println!(
        "Cached probe:   {} bytes ({:.2} MiB) | ETag={}\n",
        cached_remote.total_size,
        cached_remote.total_size as f64 / 1_048_576.0,
        cached_remote.etag.as_deref().unwrap_or("none")
    );

    let mut cases = Vec::new();
    for entry in &online {
        cases.push(BenchmarkCase {
            label: format!("Single: {}", entry.0.display_name()),
            adapters: vec![entry.clone()],
            workers_per_adapter: 2,
            adaptive_allocation: true,
            adaptive_workers: false,
            enable_hedging: false,
            speed_probe: false,
        });
    }

    if online.len() >= 2 {
        cases.push(BenchmarkCase {
            label: "Combined static (w=2, no hedge)".into(),
            adapters: online.clone(),
            workers_per_adapter: 2,
            adaptive_allocation: false,
            adaptive_workers: false,
            enable_hedging: false,
            speed_probe: false,
        });

        for &w in &cfg.worker_counts {
            cases.push(BenchmarkCase {
                label: format!("Combined adaptive (w={w})"),
                adapters: online.clone(),
                workers_per_adapter: w,
                adaptive_allocation: true,
                adaptive_workers: true,
                enable_hedging: true,
                speed_probe: false,
            });
        }
    }

    let mut reference_sha256: Option<String> = None;
    let mut summaries = Vec::new();
    let noop_sink: Arc<dyn crate::engine::EventSink> = Arc::new(NoopSink);

    for (case_idx, case) in cases.iter().enumerate() {
        if *cancel_rx.borrow() {
            return Err(LoomError::Cancelled);
        }
        println!(
            "\n--- Mode {}/{}: {} ---",
            case_idx + 1,
            cases.len(),
            case.label
        );

        let mut trial_reports: Vec<DownloadReport> = Vec::new();
        for trial in 1..=cfg.trials {
            if *cancel_rx.borrow() {
                return Err(LoomError::Cancelled);
            }
            if cfg.cooldown_secs > 0 && (case_idx > 0 || trial > 1) {
                tokio::time::sleep(Duration::from_secs(cfg.cooldown_secs)).await;
            }
            let out_path = PathBuf::from(format!("tl_bench_m{}_t{}.bin", case_idx + 1, trial));
            let mut dl_cfg =
                DownloadConfig::new(cfg.url.clone(), out_path.to_string_lossy().into());
            dl_cfg.chunk_size = cfg.chunk_size;
            dl_cfg.workers_per_adapter = case.workers_per_adapter;
            dl_cfg.connect_timeout = cfg.connect_timeout;
            dl_cfg.stall_timeout = cfg.stall_timeout;
            dl_cfg.adaptive_allocation = case.adaptive_allocation;
            dl_cfg.adaptive_workers = case.adaptive_workers;
            dl_cfg.enable_hedging = case.enable_hedging;
            dl_cfg.speed_probe = case.speed_probe;
            dl_cfg.max_bytes = cfg.max_mb.map(|mb| mb * 1024 * 1024);
            dl_cfg.quiet = true;
            dl_cfg.verify_sha256 = true;

            match run_download_with_adapters(
                &dl_cfg,
                case.adapters.clone(),
                Some(cached_remote.clone()),
                cancel_rx.clone(),
                true,
                Arc::clone(&noop_sink),
            )
            .await
            {
                Ok(rep) => {
                    let hash_short = rep
                        .sha256
                        .as_deref()
                        .map(|h| &h[..h.len().min(12)])
                        .unwrap_or("n/a");
                    println!(
                        "  Trial {trial}/{}: {:6.2} s | {:5.2} MB/s ({:5.2} Mbps) | SimUtil {:5.1}% | retries={} fails={} | sha256={hash_short}...",
                        cfg.trials,
                        rep.elapsed_secs,
                        rep.avg_mbytes_per_sec,
                        rep.avg_mbps,
                        rep.simultaneous_utilization_pct,
                        rep.total_retries,
                        rep.total_failures
                    );
                    if reference_sha256.is_none() {
                        reference_sha256 = rep.sha256.clone();
                    }
                    trial_reports.push(rep);
                }
                Err(e) => {
                    eprintln!("  Trial {trial}/{} FAILED: {e}", cfg.trials);
                }
            }

            if !cfg.keep_files {
                let _ = fs::remove_file(&out_path);
            }
        }

        if trial_reports.is_empty() {
            eprintln!("  [ERROR] All trials failed for mode '{}'", case.label);
            continue;
        }

        let mut secs: Vec<f64> = trial_reports.iter().map(|r| r.elapsed_secs).collect();
        let mut mbs: Vec<f64> = trial_reports.iter().map(|r| r.avg_mbytes_per_sec).collect();
        let mut mbps: Vec<f64> = trial_reports.iter().map(|r| r.avg_mbps).collect();
        let mut sim: Vec<f64> = trial_reports
            .iter()
            .map(|r| r.simultaneous_utilization_pct)
            .collect();

        let min_secs = secs.iter().cloned().fold(f64::INFINITY, f64::min);
        let max_secs = secs.iter().cloned().fold(0.0, f64::max);
        let median_secs = median(&mut secs);
        let median_mbytes_per_sec = median(&mut mbs);
        let median_mbps = median(&mut mbps);
        let median_sim_util_pct = median(&mut sim);
        let total_retries = trial_reports.iter().map(|r| r.total_retries).sum();
        let total_failures = trial_reports.iter().map(|r| r.total_failures).sum();
        let total_hedges_won = trial_reports.iter().map(|r| r.total_hedges_won).sum();
        let file_size = trial_reports[0].file_size;
        let sha256 = trial_reports[0].sha256.clone().unwrap_or_default();
        let hash_consistent = trial_reports
            .iter()
            .all(|r| r.sha256.as_deref() == reference_sha256.as_deref());

        let trial_records: Vec<BenchmarkTrialRecord> = trial_reports
            .iter()
            .enumerate()
            .map(|(t_idx, r)| {
                let active_adapters = r.adapters.iter().filter(|a| a.app_bytes > 0).count();
                let aggregation_verified = active_adapters >= 2;
                BenchmarkTrialRecord {
                    mode_label: case.label.clone(),
                    trial_index: t_idx + 1,
                    elapsed_secs: r.elapsed_secs,
                    avg_mbytes_per_sec: r.avg_mbytes_per_sec,
                    avg_mbps: r.avg_mbps,
                    sim_util_pct: r.simultaneous_utilization_pct,
                    retries: r.total_retries,
                    failures: r.total_failures,
                    hedges_won: r.total_hedges_won,
                    file_size: r.file_size,
                    sha256: r.sha256.clone().unwrap_or_default(),
                    aggregation_verified,
                    adapters: r
                        .adapters
                        .iter()
                        .map(|a| BenchmarkAdapterTrial {
                            alias: a.alias.clone(),
                            ipv4: a.ipv4.clone(),
                            egress_ip: a.egress_ip.clone(),
                            colo: a.colo.clone(),
                            app_bytes: a.app_bytes,
                            os_rx_delta_bytes: a.os_rx_delta_bytes,
                            share_pct: a.share_pct,
                            chunks_completed: a.chunks_completed,
                            hedges_won: a.hedges_won,
                            retries: a.retries,
                            failures: a.failures,
                        })
                        .collect(),
                }
            })
            .collect();
        let aggregation_verified_trials = trial_records
            .iter()
            .filter(|t| t.aggregation_verified)
            .count();

        let mut per_adapter_median_mib = Vec::new();
        for (idx, (adapter, _, _)) in case.adapters.iter().enumerate() {
            let mut mib_vals: Vec<f64> = trial_reports
                .iter()
                .filter_map(|r| r.adapters.get(idx))
                .map(|a| a.app_bytes as f64 / 1_048_576.0)
                .collect();
            per_adapter_median_mib.push((adapter.short_label(), median(&mut mib_vals)));
        }

        summaries.push(BenchmarkModeSummary {
            label: case.label.clone(),
            trials_ok: trial_reports.len(),
            median_secs,
            min_secs,
            max_secs,
            median_mbytes_per_sec,
            median_mbps,
            median_sim_util_pct,
            total_retries,
            total_failures,
            total_hedges_won,
            aggregation_verified_trials,
            file_size,
            sha256,
            hash_consistent,
            per_adapter_median_mib,
            trials: trial_records,
        });
    }

    print_summary_table(&summaries);

    if let Some(json_path) = &cfg.json_output {
        let json = serialize_summaries_json(&cfg.url, cfg.trials, &summaries);
        fs::write(json_path, json)?;
        println!("\nSaved JSON benchmark report to: {json_path}");
    }

    Ok(summaries)
}

fn print_summary_table(summaries: &[BenchmarkModeSummary]) {
    println!(
        "\n=============================================================================================="
    );
    println!("  MEDIAN BENCHMARK SUMMARY");
    println!(
        "=============================================================================================="
    );
    println!(
        "{:<36} {:>7} {:>8} {:>9} {:>8} {:>6} {:>6} {:>5} {:>4}",
        "Mode", "Med(s)", "MB/s", "Mbps", "SimUtil%", "Retry", "Hedge", "Hash", "Ok"
    );
    println!("{}", "-".repeat(97));
    for s in summaries {
        println!(
            "{:<36} {:>7.2} {:>8.2} {:>9.2} {:>7.1}% {:>6} {:>6} {:>5} {:>4}",
            truncate(&s.label, 36),
            s.median_secs,
            s.median_mbytes_per_sec,
            s.median_mbps,
            s.median_sim_util_pct,
            s.total_retries,
            s.total_hedges_won,
            if s.hash_consistent { "OK" } else { "DIFF!" },
            s.trials_ok
        );
        if s.per_adapter_median_mib.len() > 1 {
            let parts: Vec<String> = s
                .per_adapter_median_mib
                .iter()
                .map(|(name, mib)| format!("{name}: {mib:.2} MiB"))
                .collect();
            let agg_tag = if s.aggregation_verified_trials > 0 {
                format!(
                    "multi-WAN verified {}/{} trials",
                    s.aggregation_verified_trials, s.trials_ok
                )
            } else {
                "single-link only (not aggregated)".to_string()
            };
            println!(
                "    Per-adapter median: {} | {}",
                parts.join(" | "),
                agg_tag
            );
        }
    }
    if let Some(first) = summaries.first() {
        println!(
            "\nFile size: {} bytes | Reference SHA-256: {}",
            first.file_size, first.sha256
        );
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        s.chars().take(max - 1).collect::<String>() + "…"
    }
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out
}

pub fn serialize_summaries_json(
    url: &str,
    trials: usize,
    summaries: &[BenchmarkModeSummary],
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "{{");
    let _ = writeln!(out, "  \"version\": \"{VERSION}\",");
    let _ = writeln!(out, "  \"url\": \"{}\",", json_escape(url));
    let _ = writeln!(out, "  \"trials_per_mode\": {trials},");
    let _ = writeln!(out, "  \"modes\": [");
    for (i, s) in summaries.iter().enumerate() {
        let _ = writeln!(out, "    {{");
        let _ = writeln!(out, "      \"label\": \"{}\",", json_escape(&s.label));
        let _ = writeln!(out, "      \"trials_ok\": {},", s.trials_ok);
        let _ = writeln!(out, "      \"median_secs\": {:.4},", s.median_secs);
        let _ = writeln!(out, "      \"min_secs\": {:.4},", s.min_secs);
        let _ = writeln!(out, "      \"max_secs\": {:.4},", s.max_secs);
        let _ = writeln!(
            out,
            "      \"median_mbytes_per_sec\": {:.4},",
            s.median_mbytes_per_sec
        );
        let _ = writeln!(out, "      \"median_mbps\": {:.4},", s.median_mbps);
        let _ = writeln!(
            out,
            "      \"median_sim_util_pct\": {:.2},",
            s.median_sim_util_pct
        );
        let _ = writeln!(out, "      \"total_retries\": {},", s.total_retries);
        let _ = writeln!(out, "      \"total_failures\": {},", s.total_failures);
        let _ = writeln!(out, "      \"total_hedges_won\": {},", s.total_hedges_won);
        let _ = writeln!(
            out,
            "      \"aggregation_verified_trials\": {},",
            s.aggregation_verified_trials
        );
        let _ = writeln!(out, "      \"file_size\": {},", s.file_size);
        let _ = writeln!(out, "      \"sha256\": \"{}\",", json_escape(&s.sha256));
        let _ = writeln!(out, "      \"hash_consistent\": {},", s.hash_consistent);
        let _ = write!(out, "      \"per_adapter_median_mib\": {{");
        for (j, (name, mib)) in s.per_adapter_median_mib.iter().enumerate() {
            if j > 0 {
                let _ = write!(out, ", ");
            }
            let _ = write!(out, "\"{}\": {:.2}", json_escape(name), mib);
        }
        let _ = writeln!(out, "}},");
        let _ = writeln!(out, "      \"trials\": [");
        for (ti, t) in s.trials.iter().enumerate() {
            let _ = write!(
                out,
                "        {{\"trial\": {}, \"elapsed_secs\": {:.4}, \"avg_mbytes_per_sec\": {:.4}, \"avg_mbps\": {:.4}, \"sim_util_pct\": {:.2}, \"retries\": {}, \"failures\": {}, \"hedges_won\": {}, \"file_size\": {}, \"sha256\": \"{}\", \"aggregation_verified\": {}, \"adapters\": [",
                t.trial_index,
                t.elapsed_secs,
                t.avg_mbytes_per_sec,
                t.avg_mbps,
                t.sim_util_pct,
                t.retries,
                t.failures,
                t.hedges_won,
                t.file_size,
                json_escape(&t.sha256),
                t.aggregation_verified
            );
            for (ai, a) in t.adapters.iter().enumerate() {
                if ai > 0 {
                    let _ = write!(out, ", ");
                }
                let os_s = a
                    .os_rx_delta_bytes
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "null".into());
                let eg_s = a
                    .egress_ip
                    .as_deref()
                    .map(|v| format!("\"{}\"", json_escape(v)))
                    .unwrap_or_else(|| "null".into());
                let co_s = a
                    .colo
                    .as_deref()
                    .map(|v| format!("\"{}\"", json_escape(v)))
                    .unwrap_or_else(|| "null".into());
                let _ = write!(
                    out,
                    "{{\"alias\": \"{}\", \"ipv4\": \"{}\", \"egress_ip\": {eg_s}, \"colo\": {co_s}, \"app_bytes\": {}, \"os_rx_delta_bytes\": {os_s}, \"share_pct\": {:.2}, \"chunks\": {}, \"hedged\": {}, \"retries\": {}, \"failures\": {}}}",
                    json_escape(&a.alias),
                    json_escape(&a.ipv4),
                    a.app_bytes,
                    a.share_pct,
                    a.chunks_completed,
                    a.hedges_won,
                    a.retries,
                    a.failures
                );
            }
            let _ = write!(out, "]}}");
            if ti + 1 < s.trials.len() {
                let _ = writeln!(out, ",");
            } else {
                let _ = writeln!(out);
            }
        }
        let _ = writeln!(out, "      ]");
        if i + 1 < summaries.len() {
            let _ = writeln!(out, "    }},");
        } else {
            let _ = writeln!(out, "    }}");
        }
    }
    let _ = writeln!(out, "  ]");
    let _ = writeln!(out, "}}");
    out
}
