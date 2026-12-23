use sha2::{Digest, Sha256};
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use temporal_loom::bench::{BenchmarkModeSummary, serialize_summaries_json};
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
                        if let Some((k, v)) = line.split_once(':') {
                            if k.eq_ignore_ascii_case("range") {
                                if let Some(spec) = v.trim().strip_prefix("bytes=") {
                                    if let Some((s, e)) = spec.split_once('-') {
                                        if let (Ok(start), Ok(end)) =
                                            (s.parse::<u64>(), e.parse::<u64>())
                                        {
                                            range_header = Some((start, end));
                                        }
                                    }
                                }
                            }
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
                        if let Some((threshold, new_total)) = behavior.send_416_new_total_after {
                            if req_num >= threshold {
                                let resp = format!(
                                    "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{new_total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                );
                                let _ = socket.write_all(resp.as_bytes()).await;
                                break;
                            }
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
            file_size: 104_857_600,
            sha256: "abc123".into(),
            hash_consistent: true,
            per_adapter_median_mib: vec![("Ethernet 2".into(), 75.0), ("Wi-Fi".into(), 25.0)],
        }],
    );
    assert!(json.contains("\"median_secs\": 20.0900"));
    assert!(json.contains("\"hash_consistent\": true"));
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
