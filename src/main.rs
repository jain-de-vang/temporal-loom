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

    let (cancel_tx, cancel_rx) = watch::channel(false);
    install_ctrl_c_handler(cancel_tx);

    let result: LoomResult<()> = runtime.block_on(async move {
        match command {
            CliCommand::Help => Ok(()),
            CliCommand::Adapters => {
                println!("{APP_NAME} v{VERSION} — Detected Network Adapters");
                let adapters = discover_adapters();
                if adapters.is_empty() {
                    println!("No usable IPv4 network adapters found.");
                    return Ok(());
                }
                let checks = check_connectivity_all(&adapters, Duration::from_secs(6)).await;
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
                    let unicast_if = match temporal_loom::net::probe_unicast_if_supported(
                        c.adapter.ipv4,
                        c.adapter.if_index,
                    ) {
                        Ok(true) => format!("IP_UNICAST_IF(idx={})", c.adapter.if_index.unwrap_or(0)),
                        Ok(false) => "bind-only".into(),
                        Err(e) => format!("IP_UNICAST_IF-err({e})"),
                    };
                    println!(
                        "  [{status}] {} | gw={gw} metric={metric} | {unicast_if} | egress={egress} | {} ms",
                        c.adapter.display_name(),
                        c.latency_ms
                    );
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

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("\nError: {err}");
            ExitCode::FAILURE
        }
    }
}
