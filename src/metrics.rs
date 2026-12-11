use crate::evaluator::{
    BrokenRefFinding, ErrorSource, ScanErrorRecord, ScanReport, TargetEvalResult, TargetEvaluation,
    TargetKey, TrackedTarget, UpgradeFinding, UpgradeKind,
};
use crate::k8s::K8sError;
use prometheus_client::encoding::text::encode;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicU64;
use tokio::sync::RwLock;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct UpgradeAvailableLabels {
    app: String,
    kind: String,
    name: String,
    constraint: String,
    category: String,
    current_major: String,
    latest_major: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct UpgradeInfoLabels {
    app: String,
    kind: String,
    name: String,
    constraint: String,
    current: String,
    latest: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct BrokenRefLabels {
    app: String,
    image: String,
    constraint: String,
    reason: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TrackedLabels {
    kind: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ErrorLabels {
    source: String,
}

#[derive(Clone, Debug, Default)]
struct CachedTargetState {
    tracked: Option<TrackedTarget>,
    upgrade: Option<UpgradeFinding>,
    broken: Option<BrokenRefFinding>,
    consecutive_transient_failures: u32,
}

struct InnerMetrics {
    ready: bool,
    cached_targets: HashMap<TargetKey, CachedTargetState>,
    last_report: ScanReport,
    upgrade_available: Family<UpgradeAvailableLabels, Gauge>,
    upgrade_info: Family<UpgradeInfoLabels, Gauge>,
    ref_broken: Family<BrokenRefLabels, Gauge>,
    last_success_timestamp_seconds: Gauge<f64, AtomicU64>,
    scrape_duration_seconds: Gauge<f64, AtomicU64>,
    tracked_total: Family<TrackedLabels, Gauge>,
    errors: Family<ErrorLabels, Counter>,
    registry: Registry,
}

pub struct MetricsState {
    inner: RwLock<InnerMetrics>,
}

impl Default for MetricsState {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsState {
    pub fn new() -> Self {
        let mut registry = Registry::default();
        let upgrade_available = Family::<UpgradeAvailableLabels, Gauge>::default();
        let upgrade_info = Family::<UpgradeInfoLabels, Gauge>::default();
        let ref_broken = Family::<BrokenRefLabels, Gauge>::default();
        let last_success_timestamp_seconds = Gauge::<f64, AtomicU64>::default();
        let scrape_duration_seconds = Gauge::<f64, AtomicU64>::default();
        let tracked_total = Family::<TrackedLabels, Gauge>::default();
        let errors = Family::<ErrorLabels, Counter>::default();

        registry.register(
            "argo_upgrade_available",
            "Pending Argo CD Helm chart or ImageUpdater major/pinned upgrades (without patch-churn labels)",
            upgrade_available.clone(),
        );
        registry.register(
            "argo_upgrade_info",
            "Exact current and latest versions for pending Argo CD upgrades",
            upgrade_info.clone(),
        );
        registry.register(
            "argo_image_updater_ref_broken",
            "Broken Argo CD ImageUpdater image references",
            ref_broken.clone(),
        );
        registry.register(
            "argo_upgrade_exporter_last_success_timestamp_seconds",
            "Unix epoch seconds of the most recent completed scan without a top-level Kubernetes failure",
            last_success_timestamp_seconds.clone(),
        );
        registry.register(
            "argo_upgrade_exporter_scrape_duration_seconds",
            "Duration in seconds of the most recent scan",
            scrape_duration_seconds.clone(),
        );
        registry.register(
            "argo_upgrade_exporter_tracked_total",
            "Total Helm chart and container image targets evaluated in the latest scan",
            tracked_total.clone(),
        );
        registry.register(
            "argo_upgrade_exporter_errors",
            "Cumulative transient or discovery errors by source",
            errors.clone(),
        );

        Self {
            inner: RwLock::new(InnerMetrics {
                ready: false,
                cached_targets: HashMap::new(),
                last_report: ScanReport::default(),
                upgrade_available,
                upgrade_info,
                ref_broken,
                last_success_timestamp_seconds,
                scrape_duration_seconds,
                tracked_total,
                errors,
                registry,
            }),
        }
    }

    pub async fn apply_scan_results(
        &self,
        evals: Vec<TargetEvaluation>,
        tracked_helm: u64,
        tracked_image: u64,
        duration_secs: f64,
        timestamp_secs: i64,
    ) -> ScanReport {
        let mut guard = self.inner.write().await;

        let mut active_keys = HashSet::with_capacity(evals.len());
        let mut scan_errors: Vec<ScanErrorRecord> = Vec::new();
        let mut image_updater_apps: Vec<String> = Vec::new();

        for eval in evals {
            active_keys.insert(eval.key.clone());
            if eval.kind == UpgradeKind::Image {
                image_updater_apps.push(eval.key.app.clone());
            }
            match eval.result {
                TargetEvalResult::Evaluated { tracked, upgrade } => {
                    guard.cached_targets.insert(
                        eval.key,
                        CachedTargetState {
                            tracked,
                            upgrade,
                            broken: None,
                            consecutive_transient_failures: 0,
                        },
                    );
                }
                TargetEvalResult::Broken(broken) => {
                    guard.cached_targets.insert(
                        eval.key,
                        CachedTargetState {
                            tracked: None,
                            upgrade: None,
                            broken: Some(broken),
                            consecutive_transient_failures: 0,
                        },
                    );
                }
                TargetEvalResult::TransientError(err) => {
                    guard
                        .errors
                        .get_or_create(&ErrorLabels {
                            source: err.source.as_str().to_string(),
                        })
                        .inc();
                    scan_errors.push(err);

                    let should_evict = match guard.cached_targets.get_mut(&eval.key) {
                        Some(entry) => {
                            entry.consecutive_transient_failures += 1;
                            entry.consecutive_transient_failures >= 4
                        }
                        None => false,
                    };
                    if should_evict {
                        guard.cached_targets.remove(&eval.key);
                    }
                }
            }
        }

        // Prune targets that no longer exist in Argo CD discovery.
        guard.cached_targets.retain(|k, _| active_keys.contains(k));

        guard.upgrade_available.clear();
        guard.upgrade_info.clear();
        guard.ref_broken.clear();
        guard.tracked_total.clear();

        image_updater_apps.sort();
        image_updater_apps.dedup();

        let mut upgrades = Vec::new();
        let mut broken_refs = Vec::new();
        let mut tracked_targets = Vec::new();

        for cached in guard.cached_targets.values() {
            if let Some(tr) = &cached.tracked {
                tracked_targets.push(tr.clone());
            }
            if let Some(up) = &cached.upgrade {
                upgrades.push(up.clone());
            }
            if let Some(br) = &cached.broken {
                broken_refs.push(br.clone());
            }
        }

        tracked_targets.sort_by(|a, b| {
            (&a.app, &a.name, &a.kind, &a.constraint).cmp(&(
                &b.app,
                &b.name,
                &b.kind,
                &b.constraint,
            ))
        });

        upgrades.sort_by(|a, b| {
            (&a.app, &a.name, &a.kind, &a.constraint).cmp(&(
                &b.app,
                &b.name,
                &b.kind,
                &b.constraint,
            ))
        });
        broken_refs.sort_by(|a, b| {
            (&a.app, &a.image, &a.constraint, a.reason.as_str()).cmp(&(
                &b.app,
                &b.image,
                &b.constraint,
                b.reason.as_str(),
            ))
        });
        scan_errors.sort_by(|a, b| {
            (a.source.as_str(), &a.target, &a.message).cmp(&(
                b.source.as_str(),
                &b.target,
                &b.message,
            ))
        });

        for up in &upgrades {
            guard
                .upgrade_available
                .get_or_create(&UpgradeAvailableLabels {
                    app: up.app.clone(),
                    kind: up.kind.as_str().to_string(),
                    name: up.name.clone(),
                    constraint: up.constraint.clone(),
                    category: up.category.as_str().to_string(),
                    current_major: up.current_major.to_string(),
                    latest_major: up.latest_major.to_string(),
                })
                .set(1);

            guard
                .upgrade_info
                .get_or_create(&UpgradeInfoLabels {
                    app: up.app.clone(),
                    kind: up.kind.as_str().to_string(),
                    name: up.name.clone(),
                    constraint: up.constraint.clone(),
                    current: up.current.clone(),
                    latest: up.latest.clone(),
                })
                .set(1);
        }

        for br in &broken_refs {
            guard
                .ref_broken
                .get_or_create(&BrokenRefLabels {
                    app: br.app.clone(),
                    image: br.image.clone(),
                    constraint: br.constraint.clone(),
                    reason: br.reason.as_str().to_string(),
                })
                .set(1);
        }

        guard
            .tracked_total
            .get_or_create(&TrackedLabels {
                kind: "helm".to_string(),
            })
            .set(tracked_helm as i64);
        guard
            .tracked_total
            .get_or_create(&TrackedLabels {
                kind: "image".to_string(),
            })
            .set(tracked_image as i64);

        guard
            .last_success_timestamp_seconds
            .set(timestamp_secs as f64);
        guard.scrape_duration_seconds.set(duration_secs);
        guard.ready = true;

        let report = ScanReport {
            upgrades,
            broken_refs,
            errors: scan_errors,
            tracked_helm,
            tracked_image,
            duration_secs,
            timestamp_secs,
            tracked_targets,
            image_updater_apps,
        };
        guard.last_report = report.clone();
        report
    }

    pub async fn record_k8s_error(&self, _err: &K8sError) {
        self.record_error(ErrorSource::K8s).await;
    }

    pub async fn record_mqtt_error(&self) {
        self.record_error(ErrorSource::Mqtt).await;
    }

    async fn record_error(&self, source: ErrorSource) {
        let guard = self.inner.write().await;
        guard
            .errors
            .get_or_create(&ErrorLabels {
                source: source.as_str().to_string(),
            })
            .inc();
    }

    pub async fn mark_ready(&self) {
        self.inner.write().await.ready = true;
    }

    pub async fn is_ready(&self) -> bool {
        self.inner.read().await.ready
    }

    pub async fn render_openmetrics(&self) -> String {
        let guard = self.inner.read().await;
        let mut out = String::new();
        encode(&mut out, &guard.registry).expect("encode prometheus metrics");
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evaluator::{UpgradeCategory, UpgradeKind};
    use crate::registry::BrokenReason;

    #[tokio::test]
    async fn retains_findings_for_three_transient_failures_and_drops_on_fourth() {
        let state = MetricsState::new();
        let key = TargetKey {
            kind: UpgradeKind::Helm,
            app: "authentik".to_string(),
            name: "authentik".to_string(),
            constraint: "^2025.2".to_string(),
        };
        let finding = UpgradeFinding {
            app: "authentik".to_string(),
            kind: UpgradeKind::Helm,
            name: "authentik".to_string(),
            constraint: "^2025.2".to_string(),
            category: UpgradeCategory::Major,
            current: "2025.2.4".to_string(),
            latest: "2026.2.1".to_string(),
            current_major: 2025,
            latest_major: 2026,
        };

        let tracked = TrackedTarget {
            app: "authentik".to_string(),
            namespace: "authentik".to_string(),
            kind: UpgradeKind::Helm,
            name: "authentik".to_string(),
            constraint: "^2025.2".to_string(),
            current: "2025.2.4".to_string(),
            latest: "2026.2.1".to_string(),
            upgrade_category: Some(UpgradeCategory::Major),
            current_major: 2025,
            latest_major: 2026,
            repo_url: Some("https://charts.goauthentik.io".to_string()),
        };

        let r0 = state
            .apply_scan_results(
                vec![TargetEvaluation {
                    key: key.clone(),
                    kind: UpgradeKind::Helm,
                    result: TargetEvalResult::Evaluated {
                        tracked: Some(tracked),
                        upgrade: Some(finding),
                    },
                }],
                1,
                0,
                0.5,
                1000,
            )
            .await;
        assert_eq!(r0.upgrades.len(), 1);
        assert_eq!(r0.tracked_targets.len(), 1);

        for attempt in 1..=3 {
            let r = state
                .apply_scan_results(
                    vec![TargetEvaluation {
                        key: key.clone(),
                        kind: UpgradeKind::Helm,
                        result: TargetEvalResult::TransientError(ScanErrorRecord {
                            source: ErrorSource::Helm,
                            target: "authentik".to_string(),
                            message: "HTTP 500".to_string(),
                        }),
                    }],
                    1,
                    0,
                    0.2,
                    1000 + attempt,
                )
                .await;
            assert_eq!(r.upgrades.len(), 1, "should retain on failure #{attempt}");
            assert_eq!(
                r.tracked_targets.len(),
                1,
                "should retain tracked_targets on failure #{attempt}"
            );
        }

        let r4 = state
            .apply_scan_results(
                vec![TargetEvaluation {
                    key: key.clone(),
                    kind: UpgradeKind::Helm,
                    result: TargetEvalResult::TransientError(ScanErrorRecord {
                        source: ErrorSource::Helm,
                        target: "authentik".to_string(),
                        message: "HTTP 500".to_string(),
                    }),
                }],
                1,
                0,
                0.2,
                1004,
            )
            .await;
        assert_eq!(r4.upgrades.len(), 0, "should drop on 4th failure");
        assert_eq!(
            r4.tracked_targets.len(),
            0,
            "should drop tracked_targets on 4th failure"
        );

        state.record_mqtt_error().await;
        let text = state.render_openmetrics().await;
        assert!(text.contains("argo_upgrade_exporter_errors_total{source=\"helm\"} 4"));
        assert!(text.contains("argo_upgrade_exporter_errors_total{source=\"mqtt\"} 1"));
        assert!(!text.contains("_total_total"));
    }

    #[tokio::test]
    async fn emits_anti_churn_labels_broken_refs_and_prunes_vanished_targets() {
        let state = MetricsState::new();
        let up_key = TargetKey {
            kind: UpgradeKind::Image,
            app: "media".to_string(),
            name: "ghcr.io/org/app".to_string(),
            constraint: "^1.0".to_string(),
        };
        let br_key = TargetKey {
            kind: UpgradeKind::Image,
            app: "broken".to_string(),
            name: "ghcr.io/org/missing".to_string(),
            constraint: "^1.0".to_string(),
        };

        let r_initial = state
            .apply_scan_results(
                vec![
                    TargetEvaluation {
                        key: up_key.clone(),
                        kind: UpgradeKind::Image,
                        result: TargetEvalResult::Evaluated {
                            tracked: Some(TrackedTarget {
                                app: "media".to_string(),
                                namespace: "media".to_string(),
                                kind: UpgradeKind::Image,
                                name: "ghcr.io/org/app".to_string(),
                                constraint: "^1.0".to_string(),
                                current: "1.2.3".to_string(),
                                latest: "2.0.1".to_string(),
                                upgrade_category: Some(UpgradeCategory::Major),
                                current_major: 1,
                                latest_major: 2,
                                repo_url: None,
                            }),
                            upgrade: Some(UpgradeFinding {
                                app: "media".to_string(),
                                kind: UpgradeKind::Image,
                                name: "ghcr.io/org/app".to_string(),
                                constraint: "^1.0".to_string(),
                                category: UpgradeCategory::Major,
                                current: "1.2.3".to_string(),
                                latest: "2.0.1".to_string(),
                                current_major: 1,
                                latest_major: 2,
                            }),
                        },
                    },
                    TargetEvaluation {
                        key: br_key.clone(),
                        kind: UpgradeKind::Image,
                        result: TargetEvalResult::Broken(BrokenRefFinding {
                            app: "broken".to_string(),
                            image: "ghcr.io/org/missing".to_string(),
                            constraint: "^1.0".to_string(),
                            reason: BrokenReason::Http404,
                        }),
                    },
                ],
                0,
                2,
                0.75,
                2000,
            )
            .await;
        assert_eq!(r_initial.tracked_targets.len(), 1);
        assert_eq!(
            r_initial.image_updater_apps,
            vec!["broken".to_string(), "media".to_string()]
        );

        let text = state.render_openmetrics().await;
        let available_line = text
            .lines()
            .find(|l| l.starts_with("argo_upgrade_available{"))
            .expect("argo_upgrade_available sample present");
        assert!(!available_line.contains("current="));
        assert!(!available_line.contains("latest="));
        assert!(available_line.contains("current_major=\"1\""));
        assert!(available_line.contains("latest_major=\"2\""));

        let info_line = text
            .lines()
            .find(|l| l.starts_with("argo_upgrade_info{"))
            .expect("argo_upgrade_info sample present");
        assert!(info_line.contains("current=\"1.2.3\""));
        assert!(info_line.contains("latest=\"2.0.1\""));

        assert!(text.contains(
            "argo_image_updater_ref_broken{app=\"broken\",image=\"ghcr.io/org/missing\",constraint=\"^1.0\",reason=\"http_404\"} 1"
        ));
        assert!(text.contains("argo_upgrade_exporter_tracked_total{kind=\"helm\"} 0"));
        assert!(text.contains("argo_upgrade_exporter_tracked_total{kind=\"image\"} 2"));

        // Vanished target is pruned immediately when not in active_keys
        let r_pruned = state.apply_scan_results(vec![], 0, 0, 0.1, 2001).await;
        assert!(r_pruned.upgrades.is_empty());
        assert!(r_pruned.broken_refs.is_empty());
        assert!(r_pruned.tracked_targets.is_empty());
        assert!(r_pruned.image_updater_apps.is_empty());
    }

    #[tokio::test]
    async fn scan_report_sorts_upgrades_and_broken_refs_deterministically() {
        let state = MetricsState::new();
        let make_up = |app: &str, name: &str| TargetEvaluation {
            key: TargetKey {
                kind: UpgradeKind::Image,
                app: app.to_string(),
                name: name.to_string(),
                constraint: "1.x".to_string(),
            },
            kind: UpgradeKind::Image,
            result: TargetEvalResult::Evaluated {
                tracked: Some(TrackedTarget {
                    app: app.to_string(),
                    namespace: "default".to_string(),
                    kind: UpgradeKind::Image,
                    name: name.to_string(),
                    constraint: "1.x".to_string(),
                    current: "1.0.0".to_string(),
                    latest: "2.0.0".to_string(),
                    upgrade_category: Some(UpgradeCategory::Major),
                    current_major: 1,
                    latest_major: 2,
                    repo_url: None,
                }),
                upgrade: Some(UpgradeFinding {
                    app: app.to_string(),
                    kind: UpgradeKind::Image,
                    name: name.to_string(),
                    constraint: "1.x".to_string(),
                    category: UpgradeCategory::Major,
                    current: "1.0.0".to_string(),
                    latest: "2.0.0".to_string(),
                    current_major: 1,
                    latest_major: 2,
                }),
            },
        };
        let make_br = |app: &str, image: &str| TargetEvaluation {
            key: TargetKey {
                kind: UpgradeKind::Image,
                app: app.to_string(),
                name: image.to_string(),
                constraint: "1.x".to_string(),
            },
            kind: UpgradeKind::Image,
            result: TargetEvalResult::Broken(BrokenRefFinding {
                app: app.to_string(),
                image: image.to_string(),
                constraint: "1.x".to_string(),
                reason: BrokenReason::Http404,
            }),
        };

        let report = state
            .apply_scan_results(
                vec![
                    make_up("zeta", "ghcr.io/z/app"),
                    make_up("alpha", "ghcr.io/a/z-img"),
                    make_up("alpha", "ghcr.io/a/a-img"),
                    make_br("z-broken", "ghcr.io/z/missing"),
                    make_br("a-broken", "ghcr.io/a/z-missing"),
                    make_br("a-broken", "ghcr.io/a/a-missing"),
                ],
                0,
                6,
                0.5,
                3000,
            )
            .await;

        let up_pairs: Vec<(&str, &str)> = report
            .upgrades
            .iter()
            .map(|u| (u.app.as_str(), u.name.as_str()))
            .collect();
        assert_eq!(
            up_pairs,
            vec![
                ("alpha", "ghcr.io/a/a-img"),
                ("alpha", "ghcr.io/a/z-img"),
                ("zeta", "ghcr.io/z/app"),
            ]
        );

        let br_pairs: Vec<(&str, &str)> = report
            .broken_refs
            .iter()
            .map(|b| (b.app.as_str(), b.image.as_str()))
            .collect();
        assert_eq!(
            br_pairs,
            vec![
                ("a-broken", "ghcr.io/a/a-missing"),
                ("a-broken", "ghcr.io/a/z-missing"),
                ("z-broken", "ghcr.io/z/missing"),
            ]
        );
        let tr_pairs: Vec<(&str, &str)> = report
            .tracked_targets
            .iter()
            .map(|t| (t.app.as_str(), t.name.as_str()))
            .collect();
        assert_eq!(tr_pairs, up_pairs);

        assert_eq!(
            report.image_updater_apps,
            vec![
                "a-broken".to_string(),
                "alpha".to_string(),
                "z-broken".to_string(),
                "zeta".to_string(),
            ]
        );
    }
}
