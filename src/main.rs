use std::env;
use std::process::ExitCode;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use temporal_loom::bench::run_benchmark;
use temporal_loom::cli::{CliCommand, parse_args, print_usage};
use temporal_loom::config::{APP_NAME, VERSION};
use temporal_loom::engine::{print_download_report, run_download};
use temporal_loom::error::LoomResult;
use temporal_loom::net::{check_connectivity_all, discover_adapters};
use tokio::sync::watch;

static CTRL_C_TX: OnceLock<watch::Sender<bool>> = OnceLock::new();
static CANCEL_REQUESTED: AtomicBool = AtomicBool::new(false);

#[cfg(windows)]
fn install_ctrl_c_handler(tx: watch::Sender<bool>) {
    let _ = CTRL_C_TX.set(tx);
    unsafe extern "system" {
        fn SetConsoleCtrlHandler(
            handler: Option<unsafe extern "system" fn(ctrl_type: u32) -> i32>,
            add: i32,
        ) -> i32;
    }
    unsafe extern "system" fn handler(_ctrl_type: u32) -> i32 {
        if CANCEL_REQUESTED.swap(true, Ordering::SeqCst) {
            return 0;
        }
        if let Some(tx) = CTRL_C_TX.get() {
            eprintln!(
                "\nInterrupt received — cancelling active downloads and cleaning up (press Ctrl-C again to force exit)..."
            );
            let _ = tx.send(true);
            return 1;
        }
        0
    }
    unsafe {
        let _ = SetConsoleCtrlHandler(Some(handler), 1);
    }
}

#[cfg(not(windows))]
fn install_ctrl_c_handler(tx: watch::Sender<bool>) {
    let _ = CTRL_C_TX.set(tx);
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let command = match parse_args(&args) {
        Ok(cmd) => cmd,
        Err(err) => {
            eprintln!("Error: {err}");
            return ExitCode::FAILURE;
        }
    };

    if matches!(command, CliCommand::Help) {
        print_usage();
        return ExitCode::SUCCESS;
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("Failed to initialize async runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    // Crash safety: if a prior session exited abruptly while managing the Windows HKCU proxy,
    // restore the user's exact original proxy settings before starting.
    if temporal_loom::net::sys_proxy::recover_stale_proxy_if_needed() {
        eprintln!("Recovered and restored previous Windows proxy settings from last session.");
    }

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let tray_cancel_tx = cancel_tx.clone();
    install_ctrl_c_handler(cancel_tx);

    let result: LoomResult<()> = runtime.block_on(async move {
        match command {
            CliCommand::Help => Ok(()),
            CliCommand::Tray {
                port,
                hide_console,
                open_popup,
            } => {
                temporal_loom::tray::run_tray_app(
                    port,
                    hide_console,
                    open_popup,
                    tray_cancel_tx,
                    cancel_rx,
                )
                .await
            }
            CliCommand::Gui { port, open_window } => {
                temporal_loom::gui::run_desktop_app(port, open_window, cancel_rx).await
            }
            CliCommand::Proxy {
                http_port,
                socks5_port,
            } => {
                let logs = temporal_loom::logs::LogBuffer::new();
                let proxy =
                    temporal_loom::proxy::MultiWanProxy::new(Duration::from_secs(8), logs.clone());
                let adapters = discover_adapters();
                let checks = check_connectivity_all(&adapters, Duration::from_secs(5)).await;
                let choices: Vec<temporal_loom::proxy::ProxyAdapterChoice> = checks
                    .into_iter()
                    .filter(|c| c.online)
                    .map(|c| {
                        println!(
                            "  [ONLINE] {} (egress {})",
                            c.adapter.display_name(),
                            c.egress_ip.as_deref().unwrap_or("unknown")
                        );
                        temporal_loom::proxy::ProxyAdapterChoice {
                            adapter: c.adapter,
                            egress_ip: c.egress_ip,
                            weight: 1,
                            priority: 10,
                            rtt_ms: Some(c.latency_ms as f64),
                        }
                    })
                    .collect();
                if choices.is_empty() {
                    return Err(temporal_loom::error::LoomError::NoAdapters(
                        "No online adapters available for proxy.".into(),
                    ));
                }
                proxy.update_adapters(choices);
                let http_addr = format!("127.0.0.1:{http_port}").parse().unwrap();
                let socks_addr = format!("127.0.0.1:{socks5_port}").parse().unwrap();
                println!("Multi-WAN HTTP/CONNECT proxy: http://{http_addr}");
                println!("Multi-WAN SOCKS5 proxy:       socks5://{socks_addr}");
                println!("Press Ctrl-C to stop.");
                let p2 = proxy.clone();
                let rx2 = cancel_rx.clone();
                let h1 = tokio::spawn(async move { proxy.run_http_proxy(http_addr, cancel_rx).await });
                let h2 = tokio::spawn(async move { p2.run_socks5_proxy(socks_addr, rx2).await });
                let _ = h1.await;
                let _ = h2.await;
                Ok(())
            }
            CliCommand::Adapters => {
                println!("{APP_NAME} v{VERSION} — Detected Network Adapters");
                let all = temporal_loom::net::discover_all_adapters();
                let up: Vec<_> = all.iter().filter(|a| a.is_up).cloned().collect();
                let down: Vec<_> = all.iter().filter(|a| !a.is_up).cloned().collect();
                if up.is_empty() {
                    println!("No usable connected IPv4 network adapters found.");
                } else {
                    let checks = check_connectivity_all(&up, Duration::from_secs(6)).await;
                    for c in checks {
                        let gw = c
                            .adapter
                            .gateway
                            .map(|g| g.to_string())
                            .unwrap_or_else(|| "none".into());
                        let metric = c
                            .adapter
                            .route_metric
                            .map(|m| m.to_string())
                            .unwrap_or_else(|| "n/a".into());
                        let status = if c.online { "ONLINE" } else { "OFFLINE" };
                        let egress = match (&c.egress_ip, &c.colo) {
                            (Some(ip), Some(colo)) => format!("{ip} ({colo})"),
                            (Some(ip), None) => ip.clone(),
                            _ => "-".into(),
                        };
                        let v6 = if c.adapter.ipv6_addrs.is_empty() {
                            String::new()
                        } else {
                            format!(
                                " | ipv6={}",
                                c.adapter
                                    .ipv6_addrs
                                    .iter()
                                    .map(|a| a.to_string())
                                    .collect::<Vec<_>>()
                                    .join(",")
                            )
                        };
                        let unicast_if = match temporal_loom::net::probe_unicast_if_supported(
                            c.adapter.ipv4,
                            c.adapter.if_index,
                        ) {
                            Ok(true) => {
                                format!("IP_UNICAST_IF(idx={})", c.adapter.if_index.unwrap_or(0))
                            }
                            Ok(false) => "bind-only".into(),
                            Err(e) => format!("IP_UNICAST_IF-err({e})"),
                        };
                        println!(
                            "  [{status}] {} | gw={gw} metric={metric} | {unicast_if} | egress={egress} | {} ms{v6}",
                            c.adapter.display_name(),
                            c.latency_ms
                        );
                    }
                }
                if !down.is_empty() {
                    println!("\nDisconnected adapters ({}):", down.len());
                    for d in down {
                        println!(
                            "  [DISC]   {} (idx={}) — {}",
                            d.short_label(),
                            d.if_index
                                .map(|i| i.to_string())
                                .unwrap_or_else(|| "n/a".into()),
                            d.description
                        );
                    }
                }
                Ok(())
            }
            CliCommand::Download(cfg) => {
                let report = run_download(&cfg, cancel_rx).await?;
                print_download_report(&report);
                Ok(())
            }
            CliCommand::Benchmark(cfg) => {
                run_benchmark(&cfg, cancel_rx).await?;
                Ok(())
            }
        }
    });

    let _ = temporal_loom::net::sys_proxy::restore_system_proxy();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("\nError: {err}");
            ExitCode::FAILURE
        }
    }
}
