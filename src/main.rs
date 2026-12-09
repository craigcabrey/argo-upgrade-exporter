use argo_upgrade_exporter::config::{Config, OutputFormat};
use argo_upgrade_exporter::evaluator::{ScanReport, Scanner};
use argo_upgrade_exporter::helm::HelmClient;
use argo_upgrade_exporter::k8s::LiveK8sDiscoverer;
use argo_upgrade_exporter::metrics::MetricsState;
use argo_upgrade_exporter::registry::RegistryClient;
use argo_upgrade_exporter::server;
use clap::Parser;
use std::process::ExitCode;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::time::{interval_at, Instant, MissedTickBehavior};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

fn print_table(report: &ScanReport) {
    println!(
        "Tracked targets: {} helm, {} image | Duration: {:.2}s",
        report.tracked_helm, report.tracked_image, report.duration_secs
    );
    println!();
    println!("UPGRADES ({}):", report.upgrades.len());
    if report.upgrades.is_empty() {
        println!("  (none)");
    } else {
        println!(
            "  {:<28} {:<6} {:<28} {:<16} {:<14} {:<18} -> LATEST",
            "APP", "KIND", "NAME", "CATEGORY", "CONSTRAINT", "CURRENT"
        );
        for u in &report.upgrades {
            println!(
                "  {:<28} {:<6} {:<28} {:<16} {:<14} {:<18} -> {}",
                u.app,
                u.kind.as_str(),
                u.name,
                u.category.as_str(),
                u.constraint,
                u.current,
                u.latest
            );
        }
    }

    println!();
    println!("BROKEN REFS ({}):", report.broken_refs.len());
    if report.broken_refs.is_empty() {
        println!("  (none)");
    } else {
        for b in &report.broken_refs {
            println!(
                "  {:<28} {:<36} {:<14} {}",
                b.app,
                b.image,
                b.constraint,
                b.reason.as_str()
            );
        }
    }

    println!();
    println!("ERRORS ({}):", report.errors.len());
    if report.errors.is_empty() {
        println!("  (none)");
    } else {
        for e in &report.errors {
            println!("  [{}] {}: {}", e.source.as_str(), e.target, e.message);
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let config = Config::parse();
    let filter = EnvFilter::try_new(&config.log_level).unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let discoverer = match LiveK8sDiscoverer::from_kubeconfig().await {
        Ok(d) => d,
        Err(err) => {
            error!(error = %err, "failed to initialize Kubernetes client");
            eprintln!("Kubernetes client initialization failed: {err}");
            return ExitCode::from(1);
        }
    };

    let helm = match HelmClient::new(config.http_timeout_std(), config.concurrency) {
        Ok(h) => h,
        Err(err) => {
            error!(error = %err, "failed to initialize Helm HTTP client");
            return ExitCode::from(1);
        }
    };

    let registry = match RegistryClient::new(config.http_timeout_std(), config.concurrency) {
        Ok(r) => r,
        Err(err) => {
            error!(error = %err, "failed to initialize OCI registry client");
            return ExitCode::from(1);
        }
    };

    let metrics = Arc::new(MetricsState::new());
    let scanner = Arc::new(Scanner::new(
        config.clone(),
        discoverer,
        helm,
        registry,
        metrics.clone(),
    ));

    if config.once {
        match scanner.run_once().await {
            Ok(report) => {
                match config.format {
                    OutputFormat::Table => print_table(&report),
                    OutputFormat::Json => {
                        let json =
                            serde_json::to_string_pretty(&report).expect("serialize ScanReport");
                        println!("{json}");
                    }
                }
                return ExitCode::SUCCESS;
            }
            Err(err) => {
                error!(error = %err, "Kubernetes discovery failed");
                eprintln!("Kubernetes discovery failed: {err}");
                return ExitCode::from(1);
            }
        }
    }

    let listener = match TcpListener::bind(config.listen_addr).await {
        Ok(l) => l,
        Err(err) => {
            error!(addr = %config.listen_addr, error = %err, "failed to bind HTTP listener");
            return ExitCode::from(1);
        }
    };
    info!(addr = %config.listen_addr, interval = ?config.interval_std(), "starting argo-upgrade-exporter");

    let (tx, mut rx) = tokio::sync::watch::channel(false);
    let scan_task = tokio::spawn({
        let scanner = scanner.clone();
        let metrics = metrics.clone();
        let interval_dur = config.interval_std();
        async move {
            match scanner.run_once().await {
                Ok(report) => info!(
                    upgrades = report.upgrades.len(),
                    broken = report.broken_refs.len(),
                    errors = report.errors.len(),
                    duration_secs = report.duration_secs,
                    "initial scan completed"
                ),
                Err(err) => {
                    warn!(error = %err, "initial scan failed during Kubernetes discovery");
                    metrics.mark_ready().await;
                }
            }

            let mut ticker = interval_at(Instant::now() + interval_dur, interval_dur);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        match scanner.run_once().await {
                            Ok(report) => info!(
                                upgrades = report.upgrades.len(),
                                broken = report.broken_refs.len(),
                                errors = report.errors.len(),
                                duration_secs = report.duration_secs,
                                "periodic scan completed"
                            ),
                            Err(err) => warn!(error = %err, "periodic scan failed during Kubernetes discovery"),
                        }
                    }
                    _ = rx.changed() => {
                        if *rx.borrow() {
                            break;
                        }
                    }
                }
            }
        }
    });

    let serve_res = server::serve(listener, metrics, async move {
        shutdown_signal().await;
        let _ = tx.send(true);
    })
    .await;

    let _ = scan_task.await;
    if let Err(err) = serve_res {
        error!(error = %err, "HTTP server exited with error");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}
