use sha2::{Digest, Sha256};
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use temporal_loom::bench::{
    BenchmarkAdapterTrial, BenchmarkModeSummary, BenchmarkTrialRecord, serialize_summaries_json,
};
use temporal_loom::cli::{CliCommand, parse_args};
use temporal_loom::config::DownloadConfig;
use temporal_loom::engine::{ChunkScheduler, NextWork, NoopSink, run_download_with_adapters};
use temporal_loom::error::LoomError;
use temporal_loom::http::{is_strong_etag, parse_content_range, parse_unsatisfiable_total};
use temporal_loom::net::{
    NetworkAdapter, SpeedMonitor, detect_duplicate_egress, parse_cloudflare_trace,
    parse_ipconfig_all,
};
use temporal_loom::storage::{ManagedOffsetWriter, compute_sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn synthetic_payload(size: usize) -> Vec<u8> {
    (0..size)
        .map(|i| ((i.wrapping_mul(31) ^ (i >> 7) ^ 0xA5) & 0xFF) as u8)
        .collect()
}

fn temp_output(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join("temporal_loom_rebuild_tests");
    let _ = std::fs::create_dir_all(&dir);
    dir.join(format!("{name}_{}.bin", std::process::id()))
}

fn loopback_adapter(alias: &str) -> NetworkAdapter {
    NetworkAdapter {
        if_index: Some(1),
        alias: alias.to_string(),
        description: "Loopback test adapter".to_string(),
        ipv4: IpAddr::V4(Ipv4Addr::LOCALHOST),
        ipv6_addrs: Vec::new(),
        gateway: None,
        route_metric: Some(1),
        prefix_len: Some(8),
        is_up: true,
    }
}

#[derive(Clone, Default)]
struct ServerBehavior {
    fail_first_n_range_reqs: Arc<AtomicUsize>,
    truncate_first_chunk: Arc<AtomicBool>,
    stall_first_chunk_ms: u64,
    stalled_once: Arc<AtomicBool>,
    flip_etag_after: Option<usize>,
    change_total_size_after: Option<usize>,
    send_gzip_encoding_on_range: bool,
    send_416_new_total_after: Option<(usize, u64)>,
    weak_etag_flip_last_modified_after: Option<usize>,
    probe_status_override: Option<u16>,
    omit_validators: bool,
    ignore_ranges: bool,
    request_counter: Arc<AtomicUsize>,
    range_delay_ms: u64,
}

async fn spawn_test_server(
    data: Vec<u8>,
    behavior: ServerBehavior,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test server");
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}/payload.bin");
    let data = Arc::new(data);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let data = Arc::clone(&data);
            let behavior = behavior.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                loop {
                    let n = match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let mut range_header: Option<(u64, u64)> = None;
                    for line in req.lines() {
                        if let Some((k, v)) = line.split_once(':')
                            && k.eq_ignore_ascii_case("range")
                            && let Some(spec) = v.trim().strip_prefix("bytes=")
                            && let Some((s, e)) = spec.split_once('-')
                            && let (Ok(start), Ok(end)) = (s.parse::<u64>(), e.parse::<u64>())
                        {
                            range_header = Some((start, end));
                        }
                    }

                    let total = data.len() as u64;
                    if behavior.ignore_ranges || range_header.is_none() {
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
                        );
                        let _ = socket.write_all(header.as_bytes()).await;
                        let _ = socket.write_all(&data).await;
                        break;
                    }

                    let (start, req_end) = range_header.unwrap();
                    let end = req_end.min(total - 1);
                    let len = (end - start + 1) as usize;
                    let req_num = behavior.request_counter.fetch_add(1, Ordering::SeqCst) + 1;
                    let is_probe = start == 0 && end == 0;

                    if is_probe {
                        if let Some(code) = behavior.probe_status_override {
                            let resp = format!(
                                "HTTP/1.1 {code} Probe Override\r\nContent-Length: 0\r\nRetry-After: 3\r\nConnection: close\r\n\r\n"
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            break;
                        }
                    } else {
                        if let Some((threshold, new_total)) = behavior.send_416_new_total_after
                            && req_num >= threshold
                        {
                            let resp = format!(
                                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{new_total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            );
                            let _ = socket.write_all(resp.as_bytes()).await;
                            break;
                        }
                        let rem_fail = behavior.fail_first_n_range_reqs.load(Ordering::SeqCst);
                        if rem_fail > 0
                            && behavior
                                .fail_first_n_range_reqs
                                .compare_exchange(
                                    rem_fail,
                                    rem_fail - 1,
                                    Ordering::SeqCst,
                                    Ordering::SeqCst,
                                )
                                .is_ok()
                        {
                            let resp = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                            let _ = socket.write_all(resp.as_bytes()).await;
                            break;
                        }
                    }

                    let reported_total = match behavior.change_total_size_after {
                        Some(threshold) if !is_probe && req_num >= threshold => total + 4096,
                        _ => total,
                    };

                    let mut extra = String::new();
                    if !behavior.omit_validators {
                        if let Some(threshold) = behavior.weak_etag_flip_last_modified_after {
                            extra.push_str("ETag: W/\"weak-same\"\r\n");
                            let lm = if !is_probe && req_num >= threshold {
                                "Wed, 23 Dec 2026 00:00:00 GMT"
                            } else {
                                "Tue, 22 Dec 2026 00:00:00 GMT"
                            };
                            extra.push_str(&format!("Last-Modified: {lm}\r\n"));
                        } else {
                            let etag = match behavior.flip_etag_after {
                                Some(threshold) if !is_probe && req_num >= threshold => {
                                    "\"v2-changed\""
                                }
                                _ => "\"v1-stable\"",
                            };
                            extra.push_str(&format!("ETag: {etag}\r\n"));
                        }
                    }
                    if !is_probe && behavior.send_gzip_encoding_on_range {
                        extra.push_str("Content-Encoding: gzip\r\n");
                    }

                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{reported_total}\r\nContent-Length: {len}\r\n{extra}Connection: keep-alive\r\n\r\n"
                    );
                    if socket.write_all(header.as_bytes()).await.is_err() {
                        break;
                    }
                    if !is_probe
                        && behavior.stall_first_chunk_ms > 0
                        && !behavior.stalled_once.swap(true, Ordering::SeqCst)
                    {
                        let first = (len / 4).max(1);
                        let _ = socket
                            .write_all(&data[start as usize..start as usize + first])
                            .await;
                        tokio::time::sleep(Duration::from_millis(behavior.stall_first_chunk_ms))
                            .await;
                        break;
                    }
                    if !is_probe && behavior.truncate_first_chunk.swap(false, Ordering::SeqCst) {
                        let partial = (len / 2).max(1);
                        let _ = socket
                            .write_all(&data[start as usize..start as usize + partial])
                            .await;
                        break;
                    }
                    if !is_probe && behavior.range_delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(behavior.range_delay_ms)).await;
                    }
                    if socket
                        .write_all(&data[start as usize..=end as usize])
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
        }
    });

    (url, handle)
}

#[test]
fn unit_parsers_and_cli() {
    let ok = parse_content_range("bytes 0-1023/2048").unwrap();
    assert_eq!((ok.start, ok.end, ok.total), (0, 1023, 2048));
    assert!(parse_content_range("bytes 0-0/*").is_err());
    assert!(parse_content_range("bytes 10-5/100").is_err());
    assert_eq!(parse_unsatisfiable_total("bytes */4096"), Some(4096));
    assert!(is_strong_etag("\"abc\""));
    assert!(!is_strong_etag("W/\"abc\""));
    assert_eq!(
        parse_cloudflare_trace("ip=152.59.49.160\ncolo=PNQ\n"),
        (Some("152.59.49.160".into()), Some("PNQ".into()))
    );

    let parsed = parse_ipconfig_all(
        "Ethernet adapter Eth:\n   Media State . . . : Media disconnected\n   IPv4 Address . . . : 10.0.0.2(Preferred)\n\nWireless LAN adapter Wi-Fi:\n   IPv4 Address . . . : 192.168.10.5(Preferred)\n   Default Gateway . . . : 192.168.10.1\n",
    );
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].alias, "Wi-Fi");

    match parse_args(&[
        "tl".into(),
        "https://example.com/file.bin".into(),
        "out.bin".into(),
        "--quota-mb".into(),
        "10.193.238.99=50".into(),
        "--workers".into(),
        "3".into(),
    ])
    .unwrap()
    {
        CliCommand::Download(cfg) => {
            assert_eq!(cfg.workers_per_adapter, 3);
            assert_eq!(
                cfg.quota_for(&"10.193.238.99".parse().unwrap()),
                Some(50 * 1024 * 1024)
            );
        }
        _ => panic!("expected Download"),
    }

    match parse_args(&[
        "tl".into(),
        "bench".into(),
        "https://example.com/file.bin".into(),
        "--cooldown-secs".into(),
        "5".into(),
        "--worker-counts".into(),
        "1,2,4".into(),
    ])
    .unwrap()
    {
        CliCommand::Benchmark(cfg) => {
            assert_eq!(cfg.cooldown_secs, 5);
            assert_eq!(cfg.worker_counts, vec![1, 2, 4]);
        }
        _ => panic!("expected Benchmark"),
    }
}

#[test]
fn unit_duplicate_egress_warning_and_json_export() {
    let warnings = detect_duplicate_egress(&[
        (
            loopback_adapter("A"),
            Some("1.2.3.4".into()),
            Some("BOM".into()),
        ),
        (
            loopback_adapter("B"),
            Some("1.2.3.4".into()),
            Some("BOM".into()),
        ),
    ]);
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("1.2.3.4"));

    let json = serialize_summaries_json(
        "https://example.com/a.bin",
        3,
        &[BenchmarkModeSummary {
            label: "Combined adaptive (w=2)".into(),
            trials_ok: 3,
            median_secs: 20.09,
            min_secs: 19.5,
            max_secs: 21.1,
            median_mbytes_per_sec: 4.98,
            median_mbps: 41.75,
            median_sim_util_pct: 54.6,
            total_retries: 0,
            total_failures: 0,
            total_hedges_won: 1,
            aggregation_verified_trials: 3,
            file_size: 104_857_600,
            sha256: "abc123".into(),
            hash_consistent: true,
            per_adapter_median_mib: vec![("Ethernet 2".into(), 75.0), ("Wi-Fi".into(), 25.0)],
            trials: vec![BenchmarkTrialRecord {
                mode_label: "Combined adaptive (w=2)".into(),
                trial_index: 1,
                elapsed_secs: 20.09,
                avg_mbytes_per_sec: 4.98,
                avg_mbps: 41.75,
                sim_util_pct: 54.6,
                retries: 0,
                failures: 0,
                hedges_won: 1,
                file_size: 104_857_600,
                sha256: "abc123".into(),
                aggregation_verified: true,
                adapters: vec![BenchmarkAdapterTrial {
                    alias: "Ethernet 2".into(),
                    ipv4: "10.193.238.192".into(),
                    egress_ip: Some("152.56.178.173".into()),
                    colo: Some("BOM".into()),
                    app_bytes: 78_643_200,
                    os_rx_delta_bytes: Some(80_000_000),
                    share_pct: 75.0,
                    chunks_completed: 10,
                    hedges_won: 1,
                    retries: 0,
                    failures: 0,
                }],
            }],
        }],
    );
    assert!(json.contains("\"median_secs\": 20.0900"));
    assert!(json.contains("\"hash_consistent\": true"));
    assert!(json.contains("\"aggregation_verified\": true"));
    assert!(json.contains("\"os_rx_delta_bytes\": 80000000"));
}

#[test]
fn scheduler_workers_stealing_splitting_hedging_cooldown_and_quota() {
    let speed = SpeedMonitor::with_quotas(vec![Some(1024), None]);
    let sched = ChunkScheduler::new(
        64 * 1024 * 1024,
        4 * 1024 * 1024,
        2,
        Arc::clone(&speed),
        4,
        4,
        true,
        true,
        true,
    );
    assert_eq!(sched.allowed_workers(0), 1);
    speed.seed_ewma(0, 4.0 * 1_048_576.0);
    speed.seed_ewma(1, 1.0 * 1_048_576.0);
    assert_eq!(sched.allowed_workers(0), 4);
    assert_eq!(sched.allowed_workers(1), 2);

    // Exhaust adapter 0 quota -> must pause adapter 0 while adapter 1 keeps working.
    speed.record_bytes(0, 1024);
    assert!(matches!(sched.next_work(0, 0), NextWork::Wait(_)));
    assert!(matches!(sched.next_work(1, 0), NextWork::Task(_)));

    // Slow-link mid-queue chunk splitting (0.8 MB/s = 16% of 5 MB/s -> not asymmetry-gated,
    // still > 2.5s projected transfer time on an 8 MiB chunk so it splits cleanly!).
    let split_speed = SpeedMonitor::new(2);
    split_speed.seed_ewma(0, 5.0 * 1_048_576.0);
    split_speed.seed_ewma(1, 0.8 * 1_048_576.0);
    let split_sched = ChunkScheduler::new(
        32 * 1024 * 1024,
        8 * 1024 * 1024,
        2,
        split_speed,
        4,
        2,
        true,
        true,
        true,
    );
    let slow_task = match split_sched.next_work(1, 0) {
        NextWork::Task(t) => t,
        other => panic!("expected task, got {other:?}"),
    };
    assert!((slow_task.req_end - slow_task.req_start + 1) <= 2 * 1024 * 1024 + 1024);
    assert_eq!(split_sched.chunk_count(), 5);

    // Hedging threshold + rate-limit cooldown preservation.
    let h_speed = SpeedMonitor::new(2);
    h_speed.seed_ewma(0, 5.0 * 1_048_576.0);
    h_speed.seed_ewma(1, 1.0 * 1_048_576.0);
    let h_sched = ChunkScheduler::new(
        512 * 1024,
        512 * 1024,
        2,
        Arc::clone(&h_speed),
        4,
        2,
        true,
        false,
        true,
    );
    let p = match h_sched.next_work(1, 0) {
        NextWork::Task(t) => t,
        other => panic!("expected primary, got {other:?}"),
    };
    assert!(matches!(h_sched.next_work(0, 0), NextWork::Wait(_)));
    std::thread::sleep(Duration::from_millis(700));
    let h = match h_sched.next_work(0, 0) {
        NextWork::Task(t) => t,
        other => panic!("expected hedge, got {other:?}"),
    };
    assert!(h.is_hedge && h.chunk_id == p.chunk_id);
    assert!(h_sched.claim_hedge_win(h.chunk_id, h.attempt_id));
    h_sched.release_hedge_worker(0, true);
    assert_eq!(h_sched.active_workers(0), 0);

    h_speed.record_failure_with_cooldown(0, true, Some(2_000));
    h_speed.record_chunk_completed(0, false);
    assert!(h_speed.cooldown_remaining(0).is_some());
}

#[test]
fn integration_full_fault_matrix() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let sink: Arc<dyn temporal_loom::engine::EventSink> = Arc::new(NoopSink);

        // 1. Multi-chunk recovery from 500 + truncation + stalled read.
        let data = synthetic_payload(384 * 1024 + 99);
        let expected_hash = sha256_hex(&data);
        let behavior = ServerBehavior {
            fail_first_n_range_reqs: Arc::new(AtomicUsize::new(2)),
            truncate_first_chunk: Arc::new(AtomicBool::new(true)),
            stall_first_chunk_ms: 2_000,
            stalled_once: Arc::new(AtomicBool::new(false)),
            ..Default::default()
        };
        let (url, srv) = spawn_test_server(data.clone(), behavior).await;
        let out = temp_output("rebuild_recovery");
        let mut cfg = DownloadConfig::new(url, out.to_string_lossy().into());
        cfg.chunk_size = 64 * 1024;
        cfg.workers_per_adapter = 2;
        cfg.stall_timeout = Duration::from_millis(500);
        cfg.connect_timeout = Duration::from_secs(2);
        cfg.quiet = true;
        cfg.speed_probe = false;
        let (_tx, rx) = watch::channel(false);
        let rep = run_download_with_adapters(
            &cfg,
            vec![
                (loopback_adapter("A"), None, None),
                (loopback_adapter("B"), None, None),
            ],
            None,
            rx,
            false,
            Arc::clone(&sink),
        )
        .await
        .expect("recovery succeeds");
        assert_eq!(rep.sha256.as_deref(), Some(expected_hash.as_str()));
        assert_eq!(compute_sha256(&out).unwrap().1, expected_hash);
        let _ = std::fs::remove_file(&out);
        srv.abort();

        // 2. Total size change without validators -> ValidatorMismatch.
        let (url, srv) = spawn_test_server(
            synthetic_payload(256 * 1024),
            ServerBehavior {
                omit_validators: true,
                change_total_size_after: Some(3),
                ..Default::default()
            },
        )
        .await;
        let out = temp_output("rebuild_total_mismatch");
        let mut cfg = DownloadConfig::new(url, out.to_string_lossy().into());
        cfg.chunk_size = 64 * 1024;
        cfg.workers_per_adapter = 1;
        cfg.quiet = true;
        cfg.speed_probe = false;
        let (_tx, rx) = watch::channel(false);
        let err = run_download_with_adapters(
            &cfg,
            vec![(loopback_adapter("A"), None, None)],
            None,
            rx,
            false,
            Arc::clone(&sink),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, LoomError::ValidatorMismatch(_)));
        assert!(!out.exists());
        srv.abort();

        // 3. Unexpected Content-Encoding: gzip -> Integrity.
        let (url, srv) = spawn_test_server(
            synthetic_payload(128 * 1024),
            ServerBehavior {
                send_gzip_encoding_on_range: true,
                ..Default::default()
            },
        )
        .await;
        let out = temp_output("rebuild_gzip");
        let mut cfg = DownloadConfig::new(url, out.to_string_lossy().into());
        cfg.chunk_size = 64 * 1024;
        cfg.workers_per_adapter = 1;
        cfg.quiet = true;
        cfg.speed_probe = false;
        let (_tx, rx) = watch::channel(false);
        let err = run_download_with_adapters(
            &cfg,
            vec![(loopback_adapter("A"), None, None)],
            None,
            rx,
            false,
            Arc::clone(&sink),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, LoomError::Integrity(_)));
        assert!(!out.exists());
        srv.abort();

        // 4. HTTP 416 shrunk file -> immediate ValidatorMismatch without retry storm.
        let b416 = ServerBehavior {
            send_416_new_total_after: Some((3, 65536)),
            ..Default::default()
        };
        let req_cnt = Arc::clone(&b416.request_counter);
        let (url, srv) = spawn_test_server(synthetic_payload(256 * 1024), b416).await;
        let out = temp_output("rebuild_416");
        let mut cfg = DownloadConfig::new(url, out.to_string_lossy().into());
        cfg.chunk_size = 64 * 1024;
        cfg.workers_per_adapter = 1;
        cfg.quiet = true;
        cfg.speed_probe = false;
        let (_tx, rx) = watch::channel(false);
        let err = run_download_with_adapters(
            &cfg,
            vec![(loopback_adapter("A"), None, None)],
            None,
            rx,
            false,
            Arc::clone(&sink),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, LoomError::ValidatorMismatch(_)));
        assert!(req_cnt.load(Ordering::SeqCst) <= 4);
        srv.abort();

        // 5. Weak ETag + changed Last-Modified -> ValidatorMismatch.
        let (url, srv) = spawn_test_server(
            synthetic_payload(256 * 1024),
            ServerBehavior {
                weak_etag_flip_last_modified_after: Some(3),
                ..Default::default()
            },
        )
        .await;
        let out = temp_output("rebuild_weak_lm");
        let mut cfg = DownloadConfig::new(url, out.to_string_lossy().into());
        cfg.chunk_size = 64 * 1024;
        cfg.workers_per_adapter = 1;
        cfg.quiet = true;
        cfg.speed_probe = false;
        let (_tx, rx) = watch::channel(false);
        let err = run_download_with_adapters(
            &cfg,
            vec![(loopback_adapter("A"), None, None)],
            None,
            rx,
            false,
            Arc::clone(&sink),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, LoomError::ValidatorMismatch(_)));
        srv.abort();

        // 6. Probe HTTP 404 / 429 classification.
        for (code, want_rl) in [(404u16, false), (429u16, true)] {
            let (url, srv) = spawn_test_server(
                synthetic_payload(4096),
                ServerBehavior {
                    probe_status_override: Some(code),
                    ..Default::default()
                },
            )
            .await;
            let mut cfg =
                DownloadConfig::new(url, temp_output("rebuild_probe").to_string_lossy().into());
            cfg.quiet = true;
            cfg.speed_probe = false;
            let (_tx, rx) = watch::channel(false);
            let err = run_download_with_adapters(
                &cfg,
                vec![(loopback_adapter("A"), None, None)],
                None,
                rx,
                false,
                Arc::clone(&sink),
            )
            .await
            .unwrap_err();
            if want_rl {
                assert!(matches!(err, LoomError::RateLimited { .. }));
            } else {
                assert!(matches!(err, LoomError::Http(_)));
            }
            srv.abort();
        }

        // 7. Cancellation cleans up `.tlpart`.
        let (url, srv) = spawn_test_server(
            synthetic_payload(512 * 1024),
            ServerBehavior {
                range_delay_ms: 400,
                ..Default::default()
            },
        )
        .await;
        let out = temp_output("rebuild_cancel");
        let mut cfg = DownloadConfig::new(url, out.to_string_lossy().into());
        cfg.chunk_size = 64 * 1024;
        cfg.workers_per_adapter = 2;
        cfg.quiet = true;
        cfg.speed_probe = false;
        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            let _ = tx.send(true);
        });
        let err = run_download_with_adapters(
            &cfg,
            vec![(loopback_adapter("A"), None, None)],
            None,
            rx,
            false,
            Arc::clone(&sink),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, LoomError::Cancelled));
        assert!(!out.exists());
        srv.abort();

        // 8. Dead adapter failover -> healthy peer finishes 100%.
        let payload = synthetic_payload(256 * 1024);
        let expected_hash = sha256_hex(&payload);
        let (url, srv) = spawn_test_server(payload.clone(), ServerBehavior::default()).await;
        let out = temp_output("rebuild_failover");
        let dead = NetworkAdapter {
            if_index: Some(99),
            alias: "Dead".into(),
            description: "Unbindable".into(),
            ipv4: IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)),
            ipv6_addrs: Vec::new(),
            gateway: None,
            route_metric: Some(500),
            prefix_len: Some(24),
            is_up: true,
        };
        let mut cfg = DownloadConfig::new(url, out.to_string_lossy().into());
        cfg.chunk_size = 64 * 1024;
        cfg.workers_per_adapter = 2;
        cfg.connect_timeout = Duration::from_millis(500);
        cfg.quiet = true;
        cfg.speed_probe = false;
        let (_tx, rx) = watch::channel(false);
        let rep = run_download_with_adapters(
            &cfg,
            vec![
                (dead, None, None),
                (loopback_adapter("Healthy"), None, None),
            ],
            None,
            rx,
            false,
            Arc::clone(&sink),
        )
        .await
        .expect("healthy peer finishes");
        assert_eq!(rep.sha256.as_deref(), Some(expected_hash.as_str()));
        assert_eq!(rep.adapters[0].app_bytes, 0);
        assert_eq!(rep.adapters[1].app_bytes, payload.len() as u64);
        let _ = std::fs::remove_file(&out);
        srv.abort();
    });
}

#[test]
fn storage_verify_before_rename_and_atomic_overwrite() {
    let out = temp_output("rebuild_atomic");
    std::fs::write(&out, b"original-data").unwrap();
    let payload = synthetic_payload(4096);
    let expected = sha256_hex(&payload);

    let writer = ManagedOffsetWriter::create(&out, payload.len() as u64, false).unwrap();
    writer.handle().write_all_at(0, &payload).unwrap();
    let hash = writer.verify_sha256_before_finalize(true).unwrap().unwrap();
    assert_eq!(hash, expected);
    // Original file still intact until finalize() renames.
    assert_eq!(std::fs::read(&out).unwrap(), b"original-data");
    writer.finalize().unwrap();
    assert_eq!(compute_sha256(&out).unwrap().1, expected);
    let _ = std::fs::remove_file(&out);
}

#[test]
fn scheduler_asymmetry_gating_fast_rescue_and_ewma_decay() {
    // 1. Ultra-slow peer (<10% of healthy fast peer) is gated until fast peer cools down/hits quota.
    let speed = SpeedMonitor::with_quotas(vec![Some(1024), None]);
    let sched = ChunkScheduler::new(
        16 * 1024 * 1024,
        4 * 1024 * 1024,
        2,
        Arc::clone(&speed),
        4,
        3,
        true,
        true,
        true,
    );
    speed.seed_ewma(0, 6.0 * 1_048_576.0);
    speed.seed_ewma(1, 0.2 * 1_048_576.0); // 3.3% of peer -> gated!
    assert!(sched.is_asymmetry_gated(1));
    assert_eq!(sched.allowed_workers(1), 0);
    assert!(matches!(sched.next_work(1, 0), NextWork::Wait(_)));

    // Once fast peer hits quota, slow peer automatically un-gates and takes over.
    speed.record_bytes(0, 1024);
    assert!(!sched.is_asymmetry_gated(1));
    assert!(matches!(sched.next_work(1, 0), NextWork::Task(_)));

    // 2. EWMA decays on active stall ticks so stalled links do not stay artificially fast.
    let decay_speed = SpeedMonitor::new(2);
    decay_speed.seed_ewma(0, 4.0 * 1_048_576.0);
    decay_speed.sample_tick_with_active(&[true, false]);
    assert!(decay_speed.ewma_bps(0) < 4.0 * 1_048_576.0);

    // 3. Extreme asymmetry triggers fast rescue hedge after ~300 ms (instead of 650 ms).
    let hedge_speed = SpeedMonitor::new(2);
    hedge_speed.seed_ewma(0, 5.0 * 1_048_576.0);
    hedge_speed.seed_ewma(1, 0.5 * 1_048_576.0); // 10x asymmetry (still >=10% so not gated, >=4x for fast rescue).
    let hedge_sched = ChunkScheduler::new(
        512 * 1024,
        512 * 1024,
        2,
        hedge_speed,
        4,
        2,
        true,
        false,
        true,
    );
    let _p = match hedge_sched.next_work(1, 0) {
        NextWork::Task(t) => t,
        other => panic!("expected primary, got {other:?}"),
    };
    assert!(matches!(hedge_sched.next_work(0, 0), NextWork::Wait(_)));
    std::thread::sleep(Duration::from_millis(350));
    let h = match hedge_sched.next_work(0, 0) {
        NextWork::Task(t) => t,
        other => panic!("expected fast rescue hedge, got {other:?}"),
    };
    assert!(h.is_hedge);
}

#[test]
fn windows_pinned_tcp_connect_loopback() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dest = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let _ = s.write_all(b"pong").await;
        });

        let mut stream = temporal_loom::net::connect_tcp_pinned(
            dest,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            None,
            Duration::from_secs(2),
        )
        .await
        .expect("pinned loopback TCP connect succeeds");
        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"pong");
        let _ = accept.await;
    });
}

#[test]
fn settings_round_trip_pretty_and_compact_json() {
    use temporal_loom::settings::AppSettings;

    let mut s = AppSettings {
        auto_select_adapters: false,
        enabled_adapter_ips: vec!["192.168.10.5".into(), "10.193.238.192".into()],
        chunk_size_mb: 8,
        workers_per_adapter: 3,
        download_dir: r"C:\Users\Test\Downloads".into(),
        gaming_bg_limit_mbps: 5,
        ..Default::default()
    };
    s.data_quotas_mb.insert("10.193.238.192".into(), 500);

    let pretty = s.to_json();
    let parsed = AppSettings::from_json(&pretty);
    assert!(!parsed.auto_select_adapters);
    assert_eq!(parsed.enabled_adapter_ips.len(), 2);
    assert_eq!(parsed.chunk_size_mb, 8);
    assert_eq!(parsed.workers_per_adapter, 3);
    assert_eq!(parsed.gaming_bg_limit_mbps, 5);
    assert!(parsed.auto_start_proxy_on_launch);
    assert_eq!(parsed.data_quotas_mb.get("10.193.238.192"), Some(&500));
    assert_eq!(parsed.download_dir, r"C:\Users\Test\Downloads");

    let disabled = AppSettings::from_json(r#"{"auto_start_proxy_on_launch":false}"#);
    assert!(!disabled.auto_start_proxy_on_launch);

    // Compact single-line JSON (as posted by the desktop UI JS).
    let compact = r#"{"auto_select_adapters":true,"enable_hedging":false,"chunk_size_mb":12,"workers_per_adapter":4,"http_proxy_port":9090,"socks5_proxy_port":1090,"download_dir":"D:\\DL"}"#;
    let cp = AppSettings::from_json(compact);
    assert!(cp.auto_select_adapters);
    assert!(!cp.enable_hedging);
    assert_eq!(cp.chunk_size_mb, 12);
    assert_eq!(cp.workers_per_adapter, 4);
    assert_eq!(cp.http_proxy_port, 9090);
    assert_eq!(cp.socks5_proxy_port, 1090);
    assert_eq!(cp.download_dir, r"D:\DL");
}

#[test]
fn health_probe_history_scores_latency_loss_and_offline() {
    use temporal_loom::net::ProbeHistory;

    let mut h = ProbeHistory::default();
    assert_eq!(h.metrics().status, "Checking");

    for rtt in [20.0, 22.0, 21.0, 23.0] {
        h.record(Some(rtt));
    }
    let m = h.metrics();
    assert_eq!(m.status, "Healthy");
    assert_eq!(m.packet_loss_pct, 0.0);
    assert!(m.stability_score >= 95);

    let mut bad = ProbeHistory::default();
    bad.record(None);
    bad.record(None);
    assert_eq!(bad.metrics().status, "Offline");
    assert_eq!(bad.metrics().packet_loss_pct, 100.0);
}

#[test]
fn proxy_http_connect_and_socks5_with_automatic_failover() {
    use temporal_loom::logs::LogBuffer;
    use temporal_loom::proxy::{MultiWanProxy, ProxyAdapterChoice};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // Echo TCP server.
        let echo_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo_listener.local_addr().unwrap();
        let echo_task = tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = echo_listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf).await
                        && n > 0
                    {
                        let _ = s.write_all(&buf[..n]).await;
                    }
                });
            }
        });

        let dead = NetworkAdapter {
            if_index: Some(99),
            alias: "Dead".into(),
            description: "Unbindable".into(),
            ipv4: IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)),
            ipv6_addrs: Vec::new(),
            gateway: None,
            route_metric: Some(500),
            prefix_len: Some(24),
            is_up: true,
        };
        let proxy = MultiWanProxy::new(Duration::from_millis(400), LogBuffer::new());
        proxy.update_adapters(vec![
            ProxyAdapterChoice {
                adapter: dead,
                egress_ip: None,
                weight: 1,
                priority: 10,
                rtt_ms: None,
            },
            ProxyAdapterChoice {
                adapter: loopback_adapter("Healthy"),
                egress_ip: Some("127.0.0.1".into()),
                weight: 1,
                priority: 10,
                rtt_ms: Some(1.0),
            },
        ]);

        let (stop_tx, stop_rx) = watch::channel(false);
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        drop(http_listener);
        let socks_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socks_addr = socks_listener.local_addr().unwrap();
        drop(socks_listener);

        let p1 = proxy.clone();
        let rx1 = stop_rx.clone();
        let h1 = tokio::spawn(async move { p1.run_http_proxy(http_addr, rx1).await });
        let p2 = proxy.clone();
        let h2 = tokio::spawn(async move { p2.run_socks5_proxy(socks_addr, stop_rx).await });
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Test HTTP CONNECT through proxy (must failover seamlessly if Dead is picked first).
        let mut hc = tokio::net::TcpStream::connect(http_addr).await.unwrap();
        let req = format!("CONNECT {echo_addr} HTTP/1.1\r\nHost: {echo_addr}\r\n\r\n");
        hc.write_all(req.as_bytes()).await.unwrap();
        let mut resp = [0u8; 64];
        let n = hc.read(&mut resp).await.unwrap();
        assert!(String::from_utf8_lossy(&resp[..n]).contains("200 Connection Established"));
        hc.write_all(b"hello-http").await.unwrap();
        let mut echo = [0u8; 10];
        hc.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"hello-http");

        // Test SOCKS5 CONNECT through proxy.
        let mut sc = tokio::net::TcpStream::connect(socks_addr).await.unwrap();
        sc.write_all(&[0x05, 0x01, 0x00]).await.unwrap();
        let mut greet_resp = [0u8; 2];
        sc.read_exact(&mut greet_resp).await.unwrap();
        assert_eq!(greet_resp, [0x05, 0x00]);
        let port_be = echo_addr.port().to_be_bytes();
        sc.write_all(&[0x05, 0x01, 0x00, 0x01, 127, 0, 0, 1, port_be[0], port_be[1]])
            .await
            .unwrap();
        let mut conn_resp = [0u8; 10];
        sc.read_exact(&mut conn_resp).await.unwrap();
        assert_eq!(conn_resp[1], 0x00);
        sc.write_all(b"hello-socks").await.unwrap();
        let mut secho = [0u8; 11];
        sc.read_exact(&mut secho).await.unwrap();
        assert_eq!(&secho, b"hello-socks");

        let snap = proxy.snapshot(true, &http_addr.to_string(), &socks_addr.to_string());
        assert_eq!(snap.total_connections, 2);
        assert!(
            snap.total_failovers >= 1,
            "expected at least one automatic failover from Dead -> Healthy"
        );

        let _ = stop_tx.send(true);
        let _ = h1.await;
        let _ = h2.await;
        echo_task.abort();
    });
}

#[test]
fn gui_state_json_has_expected_sections() {
    let state = temporal_loom::gui::AppState::new();
    let json = state.state_json();
    assert!(json.contains("\"adapters\":["));
    assert!(json.contains("\"download\":{"));
    assert!(json.contains("\"proxy\":{"));
    assert!(json.contains("\"settings\":{"));
    assert!(json.contains("\"logs\":["));
    assert!(json.contains("\"recent_flows\":["));
}

#[test]
fn effective_bps_penalizes_high_latency_loss_and_failures() {
    let sm = SpeedMonitor::new(2);
    sm.seed_ewma(0, 4.0 * 1_048_576.0);
    sm.seed_ewma(1, 4.0 * 1_048_576.0);
    sm.seed_health(0, Some(30.0), 0.0);
    sm.seed_health(1, Some(900.0), 30.0);
    sm.record_failure(1, false);
    assert!(sm.effective_bps(0) > sm.effective_bps(1) * 1.5);
}

#[test]
fn safe_resume_manifest_round_trip_and_validator_guard() {
    use temporal_loom::http::RemoteFileInfo;
    use temporal_loom::storage::ResumeManifest;

    let out = temp_output("resume_manifest");
    let manifest = ResumeManifest {
        url: "https://example.com/big.bin".into(),
        total_size: 1024,
        download_size: 1024,
        etag: Some("\"v1\"".into()),
        last_modified: Some("Tue, 22 Dec 2026 00:00:00 GMT".into()),
        chunk_size: 512,
        completed_ranges: vec![(0, 511)],
    };
    manifest.save(&out).unwrap();
    let loaded = ResumeManifest::load(&out).expect("load saved manifest");
    assert_eq!(loaded, manifest);

    let matching = RemoteFileInfo {
        final_url: manifest.url.clone(),
        size: 1024,
        total_size: 1024,
        etag: Some("\"v1\"".into()),
        last_modified: manifest.last_modified.clone(),
        if_range: Some("\"v1\"".into()),
        probed_via: None,
    };
    assert!(loaded.can_safely_resume(&matching, 1024).is_ok());

    let mut changed = matching.clone();
    changed.etag = Some("\"v2\"".into());
    assert!(loaded.can_safely_resume(&changed, 1024).is_err());

    ResumeManifest::remove(&out);
    assert!(ResumeManifest::load(&out).is_none());
}

#[test]
fn integration_resume_completes_only_missing_chunks_and_verifies_sha256() {
    use temporal_loom::storage::ResumeManifest;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let data = synthetic_payload(256 * 1024);
        let expected_hash = sha256_hex(&data);
        let behavior = ServerBehavior::default();
        let req_cnt = Arc::clone(&behavior.request_counter);
        let (url, srv) = spawn_test_server(data.clone(), behavior).await;
        let out = temp_output("resume_e2e");

        // Pre-populate first 2 chunks (0..131072) into `.tlpart` and record manifest.
        let writer = ManagedOffsetWriter::create(&out, data.len() as u64, true).unwrap();
        writer
            .handle()
            .write_all_at(0, &data[..128 * 1024])
            .unwrap();
        drop(writer);
        let manifest = ResumeManifest {
            url: url.clone(),
            total_size: data.len() as u64,
            download_size: data.len() as u64,
            etag: Some("\"v1-stable\"".into()),
            last_modified: None,
            chunk_size: 64 * 1024,
            completed_ranges: vec![(0, 65535), (65536, 131071)],
        };
        manifest.save(&out).unwrap();

        let mut cfg = DownloadConfig::new(url, out.to_string_lossy().into());
        cfg.chunk_size = 64 * 1024;
        cfg.workers_per_adapter = 2;
        cfg.resume_if_possible = true;
        cfg.quiet = true;
        cfg.speed_probe = false;
        let (_tx, rx) = watch::channel(false);
        let sink: Arc<dyn temporal_loom::engine::EventSink> = Arc::new(NoopSink);
        let rep = run_download_with_adapters(
            &cfg,
            vec![(loopback_adapter("A"), None, None)],
            None,
            rx,
            false,
            sink,
        )
        .await
        .expect("resume finishes remaining chunks");

        assert_eq!(rep.sha256.as_deref(), Some(expected_hash.as_str()));
        // Probe (1) + only 2 missing chunks (2..3) = 3 requests total!
        assert_eq!(req_cnt.load(Ordering::SeqCst), 3);
        assert!(ResumeManifest::load(&out).is_none());
        let _ = std::fs::remove_file(&out);
        srv.abort();
    });
}

#[test]
fn hedge_does_not_duplicate_healthy_chunk_from_slower_peer() {
    let speed = SpeedMonitor::new(2);
    speed.seed_ewma(0, 4.0 * 1_048_576.0);
    speed.seed_ewma(1, 1.5 * 1_048_576.0);
    let sched = ChunkScheduler::new(
        8 * 1024 * 1024,
        8 * 1024 * 1024,
        2,
        speed,
        4,
        1,
        true,
        false,
        true,
    );
    let p = match sched.next_work(0, 0) {
        NextWork::Task(t) => t,
        other => panic!("expected primary task, got {other:?}"),
    };
    std::thread::sleep(Duration::from_millis(750));
    assert!(sched.advance_primary_offset(p.chunk_id, p.attempt_id, 2 * 1024 * 1024));
    assert!(
        matches!(sched.next_work(1, 0), NextWork::Wait(_)),
        "slower peer must not wastefully hedge a healthy progressing chunk"
    );
}

#[test]
fn adapter_client_without_if_index_falls_back_to_local_address() {
    use temporal_loom::net::build_adapter_client;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut ad = loopback_adapter("LoopbackNoIf");
        ad.if_index = None;
        let bound =
            build_adapter_client(&ad, Duration::from_secs(3), Duration::from_secs(3), 2).unwrap();
        assert_eq!(bound.strategy.as_str(), "local_address");
    });
}

#[test]
fn ipv6_filtering_and_ipconfig_ipv6_parsing() {
    use std::net::Ipv6Addr;
    use temporal_loom::net::is_usable_ipv6;

    assert!(!is_usable_ipv6(Ipv6Addr::LOCALHOST));
    assert!(!is_usable_ipv6(Ipv6Addr::UNSPECIFIED));
    assert!(!is_usable_ipv6("fe80::1".parse().unwrap()));
    assert!(!is_usable_ipv6("ff02::1".parse().unwrap()));
    assert!(is_usable_ipv6("2409:40c2:1234::1".parse().unwrap()));

    let parsed = parse_ipconfig_all(
        "Wireless LAN adapter Wi-Fi:\n   IPv4 Address. . . . . . . . . . . : 192.168.10.5(Preferred)\n   IPv6 Address. . . . . . . . . . . : 2409:40c2:1234::1(Preferred)\n   Link-local IPv6 Address . . . . . : fe80::1%4(Preferred)\n   Default Gateway . . . . . . . . . : 192.168.10.1\n",
    );
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].ipv6_addrs.len(), 1);
    assert_eq!(parsed[0].ipv6_addrs[0].to_string(), "2409:40c2:1234::1");
}

#[test]
fn proxy_modes_gaming_failover_and_domain_rules() {
    use temporal_loom::logs::LogBuffer;
    use temporal_loom::proxy::{MultiWanProxy, ProxyAdapterChoice, ProxyDomainRule, ProxyMode};

    let mut a = loopback_adapter("Jio");
    a.ipv4 = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    let mut b = loopback_adapter("WiFi");
    b.ipv4 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2));

    let proxy = MultiWanProxy::new(Duration::from_secs(2), LogBuffer::new());
    proxy.update_adapters(vec![
        ProxyAdapterChoice {
            adapter: a,
            egress_ip: Some("1.1.1.1".into()),
            weight: 1,
            priority: 1,
            rtt_ms: Some(120.0),
        },
        ProxyAdapterChoice {
            adapter: b,
            egress_ip: Some("2.2.2.2".into()),
            weight: 1,
            priority: 5,
            rtt_ms: Some(25.0),
        },
    ]);

    // Gaming mode picks lowest RTT (WiFi = 25 ms).
    proxy.set_mode(ProxyMode::Gaming);
    let g = proxy.preview_route_order("game.example.com");
    assert_eq!(g[0].alias, "WiFi");

    // Failover mode picks lowest priority number (Jio = P1).
    proxy.set_mode(ProxyMode::Failover);
    let f = proxy.preview_route_order("work.example.com");
    assert_eq!(f[0].alias, "Jio");

    // Domain rule pins matching host regardless of mode, keeping failover fallback second.
    proxy.set_domain_rules(vec![ProxyDomainRule {
        pattern: "*.github.com".into(),
        adapter_ip: "192.168.1.2".into(),
    }]);
    let r = proxy.preview_route_order("api.github.com");
    assert_eq!(r[0].alias, "WiFi");
    assert_eq!(r[1].alias, "Jio");
}

#[test]
fn proxy_balanced_interleaved_wrr_spreads_consecutive_requests() {
    use temporal_loom::logs::LogBuffer;
    use temporal_loom::proxy::{MultiWanProxy, ProxyAdapterChoice, ProxyMode};

    let mut a = loopback_adapter("Ethernet 2");
    a.ipv4 = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    let mut b = loopback_adapter("Wi-Fi");
    b.ipv4 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2));

    let proxy = MultiWanProxy::new(Duration::from_secs(2), LogBuffer::new());
    proxy.set_mode(ProxyMode::Balanced);

    // Equal high weights (3, 3) MUST strictly alternate instead of bursting 3+3.
    proxy.update_adapters(vec![
        ProxyAdapterChoice {
            adapter: a.clone(),
            egress_ip: Some("1.1.1.1".into()),
            weight: 3,
            priority: 10,
            rtt_ms: Some(30.0),
        },
        ProxyAdapterChoice {
            adapter: b.clone(),
            egress_ip: Some("2.2.2.2".into()),
            weight: 3,
            priority: 10,
            rtt_ms: Some(30.0),
        },
    ]);
    let picks: Vec<String> = (0..6)
        .map(|_| {
            proxy.preview_route_order("speed.cloudflare.com")[0]
                .alias
                .clone()
        })
        .collect();
    assert_eq!(
        picks,
        vec![
            "Ethernet 2",
            "Wi-Fi",
            "Ethernet 2",
            "Wi-Fi",
            "Ethernet 2",
            "Wi-Fi"
        ]
    );

    // Unequal weights (3, 1) on a fresh cursor must hit both adapters in the first two requests.
    let proxy2 = MultiWanProxy::new(Duration::from_secs(2), LogBuffer::new());
    proxy2.set_mode(ProxyMode::Balanced);
    proxy2.update_adapters(vec![
        ProxyAdapterChoice {
            adapter: a,
            egress_ip: Some("1.1.1.1".into()),
            weight: 3,
            priority: 10,
            rtt_ms: Some(30.0),
        },
        ProxyAdapterChoice {
            adapter: b,
            egress_ip: Some("2.2.2.2".into()),
            weight: 1,
            priority: 10,
            rtt_ms: Some(30.0),
        },
    ]);
    let unequal: Vec<String> = (0..4)
        .map(|_| {
            proxy2.preview_route_order("speed.cloudflare.com")[0]
                .alias
                .clone()
        })
        .collect();
    assert_eq!(
        unequal,
        vec!["Ethernet 2", "Wi-Fi", "Ethernet 2", "Ethernet 2"]
    );
}

#[test]
fn sys_proxy_backup_round_trip_and_tray_cli_parsing() {
    use temporal_loom::net::sys_proxy::{DEFAULT_PROXY_BYPASS, ProxyBackup};

    let b = ProxyBackup {
        had_proxy_enable: true,
        proxy_enable: 0,
        proxy_server: Some("corp.proxy:8080".into()),
        proxy_override: None,
        applied_server: "127.0.0.1:8899".into(),
    };
    let loaded = ProxyBackup::from_json(&b.to_json()).expect("parse backup json");
    assert_eq!(loaded, b);
    assert!(DEFAULT_PROXY_BYPASS.contains("<local>"));
    assert!(DEFAULT_PROXY_BYPASS.contains("127.*"));
    assert!(DEFAULT_PROXY_BYPASS.contains("192.168.*"));

    // Default invocation (no args) starts minimized in the Windows system tray.
    match parse_args(&["temporal-loom.exe".into()]).unwrap() {
        CliCommand::Tray {
            port,
            hide_console,
            open_popup,
        } => {
            assert_eq!(port, 47320);
            assert!(hide_console);
            assert!(!open_popup);
        }
        other => panic!("expected Tray default, got {other:?}"),
    }

    match parse_args(&[
        "tl".into(),
        "tray".into(),
        "--port".into(),
        "47399".into(),
        "--open-popup".into(),
        "--show-console".into(),
    ])
    .unwrap()
    {
        CliCommand::Tray {
            port,
            hide_console,
            open_popup,
        } => {
            assert_eq!(port, 47399);
            assert!(!hide_console);
            assert!(open_popup);
        }
        other => panic!("expected Tray explicit, got {other:?}"),
    }
}

#[test]
fn proxy_handles_large_headers_origin_form_and_never_sends_empty_error() {
    use temporal_loom::logs::LogBuffer;
    use temporal_loom::proxy::{MultiWanProxy, ProxyAdapterChoice};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let srv = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv_addr = srv.local_addr().unwrap();
        let srv_task = tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = srv.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 32 * 1024];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    if n > 0 {
                        let resp = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK";
                        let _ = s.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let proxy = MultiWanProxy::new(Duration::from_secs(2), LogBuffer::new());
        proxy.update_adapters(vec![ProxyAdapterChoice {
            adapter: loopback_adapter("Loop"),
            egress_ip: Some("127.0.0.1".into()),
            weight: 1,
            priority: 1,
            rtt_ms: Some(1.0),
        }]);
        let plist = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let paddr = plist.local_addr().unwrap();
        let (stop_tx, stop_rx) = watch::channel(false);
        let ptask = tokio::spawn(async move { proxy.serve_http_listener(plist, stop_rx).await });

        // 1. Origin-form HTTP with Host header (was returning 0 bytes!).
        let mut c1 = tokio::net::TcpStream::connect(paddr).await.unwrap();
        let req1 = format!("GET /test HTTP/1.1\r\nHost: {srv_addr}\r\nConnection: close\r\n\r\n");
        c1.write_all(req1.as_bytes()).await.unwrap();
        let mut out1 = Vec::new();
        c1.read_to_end(&mut out1).await.unwrap();
        let s1 = String::from_utf8_lossy(&out1);
        assert!(s1.starts_with("HTTP/1.1 200 OK"), "origin-form failed: {s1}");

        // 2. 12 KiB HTTP header (exceeded old 8 KiB cap and caused reset!).
        let mut c2 = tokio::net::TcpStream::connect(paddr).await.unwrap();
        let pad = "a".repeat(12 * 1024);
        let req2 = format!(
            "GET http://{srv_addr}/big HTTP/1.1\r\nHost: {srv_addr}\r\nX-Pad: {pad}\r\nConnection: close\r\n\r\n"
        );
        c2.write_all(req2.as_bytes()).await.unwrap();
        let mut out2 = Vec::new();
        c2.read_to_end(&mut out2).await.unwrap();
        let s2 = String::from_utf8_lossy(&out2);
        assert!(s2.starts_with("HTTP/1.1 200 OK"), "12KB header failed: {s2}");

        // 3. Invalid request must return HTTP 400 (NEVER 0 bytes / ERR_EMPTY_RESPONSE!).
        let mut c3 = tokio::net::TcpStream::connect(paddr).await.unwrap();
        c3.write_all(b"GET /nohost HTTP/1.1\r\n\r\n").await.unwrap();
        let mut out3 = Vec::new();
        c3.read_to_end(&mut out3).await.unwrap();
        let s3 = String::from_utf8_lossy(&out3);
        assert!(s3.starts_with("HTTP/1.1 400"), "expected 400, got: {s3}");

        let _ = stop_tx.send(true);
        let _ = ptask.await;
        srv_task.abort();
    });
}

#[test]
fn proxy_survives_adapter_disconnect_all_offline_and_reconnect() {
    use temporal_loom::logs::LogBuffer;
    use temporal_loom::proxy::{MultiWanProxy, ProxyAdapterChoice};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let srv = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv_addr = srv.local_addr().unwrap();
        let srv_task = tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = srv.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    if s.read(&mut buf).await.unwrap_or(0) > 0 {
                        let _ = s
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK",
                            )
                            .await;
                    }
                });
            }
        });

        let dead = NetworkAdapter {
            if_index: Some(99),
            alias: "Dead".into(),
            description: "Unplugged".into(),
            ipv4: IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)),
            ipv6_addrs: Vec::new(),
            gateway: None,
            route_metric: Some(500),
            prefix_len: Some(24),
            is_up: true,
        };
        let proxy = MultiWanProxy::new(Duration::from_millis(300), LogBuffer::new());
        let plist = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let paddr = plist.local_addr().unwrap();
        let (stop_tx, stop_rx) = watch::channel(false);
        let p_run = proxy.clone();
        let ptask = tokio::spawn(async move { p_run.serve_http_listener(plist, stop_rx).await });

        let do_get = |host: String| async move {
            let mut c = tokio::net::TcpStream::connect(paddr).await.unwrap();
            let req = format!("GET http://{host}/ HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
            c.write_all(req.as_bytes()).await.unwrap();
            let mut out = Vec::new();
            c.read_to_end(&mut out).await.unwrap();
            String::from_utf8_lossy(&out).to_string()
        };

        // 1. Dead + Healthy -> fails over cleanly without crash.
        proxy.update_adapters(vec![
            ProxyAdapterChoice {
                adapter: dead,
                egress_ip: None,
                weight: 1,
                priority: 1,
                rtt_ms: None,
            },
            ProxyAdapterChoice {
                adapter: loopback_adapter("Healthy"),
                egress_ip: Some("127.0.0.1".into()),
                weight: 1,
                priority: 2,
                rtt_ms: Some(1.0),
            },
        ]);
        let r1 = do_get(srv_addr.to_string()).await;
        assert!(r1.starts_with("HTTP/1.1 200 OK"), "failover failed: {r1}");

        // 2. All adapters disconnected -> returns HTTP 502 (NEVER crashes or sends 0 bytes).
        proxy.update_adapters(vec![]);
        let r2 = do_get(srv_addr.to_string()).await;
        assert!(r2.starts_with("HTTP/1.1 502"), "expected 502 when offline: {r2}");

        // 3. Adapter reconnects -> recovers immediately.
        proxy.update_adapters(vec![ProxyAdapterChoice {
            adapter: loopback_adapter("Healthy"),
            egress_ip: Some("127.0.0.1".into()),
            weight: 1,
            priority: 1,
            rtt_ms: Some(1.0),
        }]);
        let r3 = do_get(srv_addr.to_string()).await;
        assert!(r3.starts_with("HTTP/1.1 200 OK"), "reconnect failed: {r3}");

        let _ = stop_tx.send(true);
        let _ = ptask.await;
        srv_task.abort();
    });
}

#[test]
fn gaming_mode_anti_flap_hysteresis_and_bulk_host_detection() {
    use temporal_loom::logs::LogBuffer;
    use temporal_loom::proxy::{
        MultiWanProxy, ProxyAdapterChoice, ProxyMode, is_bulk_download_host,
    };

    assert!(is_bulk_download_host("cache1.steamcontent.com"));
    assert!(is_bulk_download_host("speed.cloudflare.com"));
    assert!(is_bulk_download_host("fsn1-speed.hetzner.com"));
    assert!(!is_bulk_download_host("www.google.com"));
    assert!(!is_bulk_download_host("brave.com"));

    let mut jio = loopback_adapter("Ethernet 2");
    jio.ipv4 = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    let mut wifi = loopback_adapter("Wi-Fi");
    wifi.ipv4 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2));

    let proxy = MultiWanProxy::new(Duration::from_secs(2), LogBuffer::new());
    proxy.set_mode(ProxyMode::Gaming);
    proxy.set_gaming_bg_limit_mbps(5);

    // Initial pick: Wi-Fi is lower RTT (30 ms vs 40 ms).
    proxy.update_adapters(vec![
        ProxyAdapterChoice {
            adapter: jio.clone(),
            egress_ip: Some("1.1.1.1".into()),
            weight: 1,
            priority: 1,
            rtt_ms: Some(40.0),
        },
        ProxyAdapterChoice {
            adapter: wifi.clone(),
            egress_ip: Some("2.2.2.2".into()),
            weight: 1,
            priority: 2,
            rtt_ms: Some(30.0),
        },
    ]);
    assert_eq!(
        proxy.preview_route_order("game.example.com")[0].alias,
        "Wi-Fi"
    );
    assert_eq!(proxy.gaming_sticky_alias().as_deref(), Some("Wi-Fi"));

    // Small jitter reversal (Wi-Fi 35 ms vs Jio 31 ms) MUST NOT flap away from sticky Wi-Fi!
    proxy.update_adapters(vec![
        ProxyAdapterChoice {
            adapter: jio.clone(),
            egress_ip: Some("1.1.1.1".into()),
            weight: 1,
            priority: 1,
            rtt_ms: Some(31.0),
        },
        ProxyAdapterChoice {
            adapter: wifi.clone(),
            egress_ip: Some("2.2.2.2".into()),
            weight: 1,
            priority: 2,
            rtt_ms: Some(35.0),
        },
    ]);
    assert_eq!(
        proxy.preview_route_order("game.example.com")[0].alias,
        "Wi-Fi"
    );

    // Meaningful degradation (Wi-Fi 120 ms vs Jio 25 ms: >15 ms AND >20% worse) MUST switch!
    proxy.update_adapters(vec![
        ProxyAdapterChoice {
            adapter: jio,
            egress_ip: Some("1.1.1.1".into()),
            weight: 1,
            priority: 1,
            rtt_ms: Some(25.0),
        },
        ProxyAdapterChoice {
            adapter: wifi,
            egress_ip: Some("2.2.2.2".into()),
            weight: 1,
            priority: 2,
            rtt_ms: Some(120.0),
        },
    ]);
    assert_eq!(
        proxy.preview_route_order("game.example.com")[0].alias,
        "Ethernet 2"
    );
    assert_eq!(proxy.gaming_sticky_alias().as_deref(), Some("Ethernet 2"));
}
