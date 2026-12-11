use argo_upgrade_exporter::config::{Config, OutputFormat};
use argo_upgrade_exporter::evaluator::{ScanReport, Scanner};
use argo_upgrade_exporter::helm::HelmClient;
use argo_upgrade_exporter::k8s::LiveK8sDiscoverer;
use argo_upgrade_exporter::metrics::MetricsState;
use argo_upgrade_exporter::mqtt::MqttHandle;
use argo_upgrade_exporter::registry::RegistryClient;
use argo_upgrade_exporter::server;
use clap::Parser;
use std::fmt::Write as _;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::{interval_at, Instant, MissedTickBehavior};
use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

fn format_table(report: &ScanReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Tracked targets: {} helm, {} image | Duration: {:.2}s",
        report.tracked_helm, report.tracked_image, report.duration_secs
    );
    let _ = writeln!(out);
    let _ = writeln!(out, "UPGRADES ({}):", report.upgrades.len());
    if report.upgrades.is_empty() {
        let _ = writeln!(out, "  (none)");
    } else {
        let _ = writeln!(
            out,
            "  {:<28} {:<6} {:<28} {:<16} {:<14} {:<18} -> LATEST",
            "APP", "KIND", "NAME", "CATEGORY", "CONSTRAINT", "CURRENT"
        );
        for u in &report.upgrades {
            let _ = writeln!(
                out,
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

    let _ = writeln!(out);
    let _ = writeln!(out, "BROKEN REFS ({}):", report.broken_refs.len());
    if report.broken_refs.is_empty() {
        let _ = writeln!(out, "  (none)");
    } else {
        for b in &report.broken_refs {
            let _ = writeln!(
                out,
                "  {:<28} {:<36} {:<14} {}",
                b.app,
                b.image,
                b.constraint,
                b.reason.as_str()
            );
        }
    }

    let _ = writeln!(out);
    let _ = writeln!(out, "ERRORS ({}):", report.errors.len());
    if report.errors.is_empty() {
        let _ = writeln!(out, "  (none)");
    } else {
        for e in &report.errors {
            let _ = writeln!(out, "  [{}] {}: {}", e.source.as_str(), e.target, e.message);
        }
    }
    out
}

fn print_table(report: &ScanReport) {
    print!("{}", format_table(report));
}

async fn wait_for_shutdown(rx: &mut tokio::sync::watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    loop {
        match rx.changed().await {
            Ok(()) => {
                if *rx.borrow() {
                    return;
                }
            }
            Err(_) => return,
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
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .init();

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
        if config.mqtt_config().is_some() {
            debug!("MQTT configuration ignored in --once mode");
        }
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
    let interval_dur = config.interval_std().max(Duration::from_secs(1));
    if config.interval_std() < Duration::from_secs(1) {
        warn!(
            configured = ?config.interval_std(),
            effective = ?interval_dur,
            "check interval below 1s clamped to 1s"
        );
    }
    info!(addr = %config.listen_addr, interval = ?interval_dur, "starting argo-upgrade-exporter");

    let (tx, mut rx) = tokio::sync::watch::channel(false);
    let mqtt = if let Some(mqtt_cfg) = config.mqtt_config() {
        match MqttHandle::start(mqtt_cfg, metrics.clone(), rx.clone()) {
            Ok(handle) => Some(Arc::new(handle)),
            Err(err) => {
                error!(error = %err, "failed to initialize MQTT client");
                return ExitCode::from(1);
            }
        }
    } else {
        None
    };

    let scan_task = tokio::spawn({
        let scanner = scanner.clone();
        let metrics = metrics.clone();
        let mqtt = mqtt.clone();
        async move {
            tokio::select! {
                res = scanner.run_once() => {
                    match res {
                        Ok(report) => {
                            info!(
                                upgrades = report.upgrades.len(),
                                broken = report.broken_refs.len(),
                                errors = report.errors.len(),
                                duration_secs = report.duration_secs,
                                "initial scan completed"
                            );
                            if let Some(mqtt) = &mqtt {
                                mqtt.publish_report(&report).await;
                            }
                        }
                        Err(err) => {
                            warn!(error = %err, "initial scan failed during Kubernetes discovery");
                            metrics.mark_ready().await;
                        }
                    }
                }
                _ = wait_for_shutdown(&mut rx) => {
                    info!("shutdown requested during initial scan, exiting scan task");
                    return;
                }
            }

            let mut ticker = interval_at(Instant::now() + interval_dur, interval_dur);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        tokio::select! {
                            res = scanner.run_once() => {
                                match res {
                                    Ok(report) => {
                                        info!(
                                            upgrades = report.upgrades.len(),
                                            broken = report.broken_refs.len(),
                                            errors = report.errors.len(),
                                            duration_secs = report.duration_secs,
                                            "periodic scan completed"
                                        );
                                        if let Some(mqtt) = &mqtt {
                                            mqtt.publish_report(&report).await;
                                        }
                                    }
                                    Err(err) => warn!(error = %err, "periodic scan failed during Kubernetes discovery"),
                                }
                            }
                            _ = wait_for_shutdown(&mut rx) => {
                                info!("shutdown requested during periodic scan, exiting scan task");
                                break;
                            }
                        }
                    }
                    _ = wait_for_shutdown(&mut rx) => {
                        break;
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
    if let Some(mqtt) = mqtt {
        mqtt.shutdown().await;
    }
    if let Err(err) = serve_res {
        error!(error = %err, "HTTP server exited with error");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;
    use argo_upgrade_exporter::evaluator::{
        BrokenRefFinding, ErrorSource, ScanErrorRecord, UpgradeCategory, UpgradeFinding,
        UpgradeKind,
    };
    use argo_upgrade_exporter::registry::BrokenReason;

    #[test]
    fn format_table_handles_empty_report() {
        let report = ScanReport {
            tracked_helm: 0,
            tracked_image: 0,
            duration_secs: 0.12,
            ..Default::default()
        };
        let out = format_table(&report);
        assert!(out.contains("Tracked targets: 0 helm, 0 image | Duration: 0.12s"));
        assert!(out.contains("UPGRADES (0):\n  (none)"));
        assert!(out.contains("BROKEN REFS (0):\n  (none)"));
        assert!(out.contains("ERRORS (0):\n  (none)"));
    }

    #[test]
    fn format_table_renders_upgrades_broken_refs_and_errors() {
        let report = ScanReport {
            upgrades: vec![
                UpgradeFinding {
                    app: "cilium".to_string(),
                    kind: UpgradeKind::Helm,
                    name: "cilium".to_string(),
                    constraint: "1.15.x".to_string(),
                    category: UpgradeCategory::Major,
                    current: "1.15.4".to_string(),
                    latest: "1.16.1".to_string(),
                    current_major: 1,
                    latest_major: 1,
                },
                UpgradeFinding {
                    app: "immich".to_string(),
                    kind: UpgradeKind::Image,
                    name: "ghcr.io/immich-app/immich-server".to_string(),
                    constraint: "1.112.x".to_string(),
                    category: UpgradeCategory::PinnedBehind,
                    current: "1.112.0".to_string(),
                    latest: "1.114.0".to_string(),
                    current_major: 1,
                    latest_major: 1,
                },
            ],
            broken_refs: vec![BrokenRefFinding {
                app: "broken-app".to_string(),
                image: "ghcr.io/org/missing:1.0.0".to_string(),
                constraint: "~1.0".to_string(),
                reason: BrokenReason::Http404,
            }],
            errors: vec![ScanErrorRecord {
                source: ErrorSource::Helm,
                target: "https://charts.example.com".to_string(),
                message: "request timed out".to_string(),
            }],
            tracked_helm: 3,
            tracked_image: 5,
            duration_secs: 1.5,
            timestamp_secs: 1_700_000_000,
            ..Default::default()
        };

        let out = format_table(&report);
        assert!(out.contains("Tracked targets: 3 helm, 5 image | Duration: 1.50s"));
        assert!(out.contains("UPGRADES (2):"));
        assert!(out.contains("APP"));
        assert!(out.contains("cilium"));
        assert!(out.contains("1.15.4"));
        assert!(out.contains("-> 1.16.1"));
        assert!(out.contains("pinned_behind"));
        assert!(out.contains("ghcr.io/immich-app/immich-server"));
        assert!(out.contains("BROKEN REFS (1):"));
        assert!(out.contains("broken-app"));
        assert!(out.contains("ghcr.io/org/missing:1.0.0"));
        assert!(out.contains("http_404"));
        assert!(out.contains("ERRORS (1):"));
        assert!(out.contains("[helm] https://charts.example.com: request timed out"));
    }

    #[tokio::test]
    async fn wait_for_shutdown_exits_on_channel_close_or_true() {
        let (tx, mut rx) = tokio::sync::watch::channel(false);
        drop(tx);
        tokio::time::timeout(Duration::from_secs(1), wait_for_shutdown(&mut rx))
            .await
            .expect("closed channel should exit wait_for_shutdown immediately");

        let (tx2, mut rx2) = tokio::sync::watch::channel(false);
        let _ = tx2.send(true);
        tokio::time::timeout(Duration::from_secs(1), wait_for_shutdown(&mut rx2))
            .await
            .expect("true signal should exit wait_for_shutdown immediately");
    }
}
