use crate::config::Config;
use crate::helm::{
    oci_chart_reference, select_best_helm_candidate, HelmChartEntry, HelmClient, HelmError,
};
use crate::k8s::{HelmTarget, ImageTarget, K8sDiscoverer, K8sError, UpdateStrategy};
use crate::metrics::MetricsState;
use crate::registry::{BrokenReason, ImageRef, RegistryClient, RegistryError, TagMetadata};
use crate::semver_util::{Constraint, FlexVersion};
use chrono::Utc;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Instant;
use tokio::task::JoinSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UpgradeKind {
    Helm,
    Image,
}

impl UpgradeKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Helm => "helm",
            Self::Image => "image",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UpgradeCategory {
    Major,
    PinnedBehind,
}

impl UpgradeCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Major => "major",
            Self::PinnedBehind => "pinned_behind",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorSource {
    K8s,
    Helm,
    Registry,
    Mqtt,
}

impl ErrorSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::K8s => "k8s",
            Self::Helm => "helm",
            Self::Registry => "registry",
            Self::Mqtt => "mqtt",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TrackedTarget {
    pub app: String,
    pub namespace: String,
    pub kind: UpgradeKind,
    pub name: String,
    pub constraint: String,
    pub current: String,
    pub latest: String,
    pub upgrade_category: Option<UpgradeCategory>,
    pub current_major: u64,
    pub latest_major: u64,
    pub repo_url: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UpgradeFinding {
    pub app: String,
    pub kind: UpgradeKind,
    pub name: String,
    pub constraint: String,
    pub category: UpgradeCategory,
    pub current: String,
    pub latest: String,
    pub current_major: u64,
    pub latest_major: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BrokenRefFinding {
    pub app: String,
    pub image: String,
    pub constraint: String,
    pub reason: BrokenReason,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ScanErrorRecord {
    pub source: ErrorSource,
    pub target: String,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TargetKey {
    pub kind: UpgradeKind,
    pub app: String,
    pub name: String,
    pub constraint: String,
}

#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum TargetEvalResult {
    Evaluated {
        tracked: Option<TrackedTarget>,
        upgrade: Option<UpgradeFinding>,
    },
    Broken(BrokenRefFinding),
    TransientError(ScanErrorRecord),
}

#[derive(Clone, Debug)]
pub struct TargetEvaluation {
    pub key: TargetKey,
    pub kind: UpgradeKind,
    pub result: TargetEvalResult,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ScanReport {
    pub upgrades: Vec<UpgradeFinding>,
    pub broken_refs: Vec<BrokenRefFinding>,
    pub errors: Vec<ScanErrorRecord>,
    pub tracked_helm: u64,
    pub tracked_image: u64,
    pub duration_secs: f64,
    pub timestamp_secs: i64,
    #[serde(skip_serializing)]
    pub tracked_targets: Vec<TrackedTarget>,
    #[serde(skip_serializing)]
    pub image_updater_apps: Vec<String>,
}

fn classify_helm_from_entries(target: &HelmTarget, entries: &[HelmChartEntry]) -> TargetEvaluation {
    let key = TargetKey {
        kind: UpgradeKind::Helm,
        app: target.app.clone(),
        name: target.chart.clone(),
        constraint: target.target_revision.clone(),
    };
    let constraint = Constraint::parse(&target.target_revision);
    let Some(current) = target
        .current_revision
        .as_deref()
        .and_then(FlexVersion::parse)
    else {
        return TargetEvaluation {
            key,
            kind: UpgradeKind::Helm,
            result: TargetEvalResult::Evaluated {
                tracked: None,
                upgrade: None,
            },
        };
    };

    let finding = select_best_helm_candidate(entries, &current, &constraint).and_then(|latest| {
        if constraint.is_exact() {
            if latest > current {
                Some(UpgradeFinding {
                    app: target.app.clone(),
                    kind: UpgradeKind::Helm,
                    name: target.chart.clone(),
                    constraint: target.target_revision.clone(),
                    category: UpgradeCategory::PinnedBehind,
                    current: current.raw.clone(),
                    latest: latest.raw.clone(),
                    current_major: current.major,
                    latest_major: latest.major,
                })
            } else {
                None
            }
        } else if constraint.is_range() {
            if latest.major > current.major && !constraint.matches(&latest) {
                Some(UpgradeFinding {
                    app: target.app.clone(),
                    kind: UpgradeKind::Helm,
                    name: target.chart.clone(),
                    constraint: target.target_revision.clone(),
                    category: UpgradeCategory::Major,
                    current: current.raw.clone(),
                    latest: latest.raw.clone(),
                    current_major: current.major,
                    latest_major: latest.major,
                })
            } else {
                None
            }
        } else {
            None
        }
    });

    let tracked = TrackedTarget {
        app: target.app.clone(),
        namespace: target.namespace.clone(),
        kind: UpgradeKind::Helm,
        name: target.chart.clone(),
        constraint: target.target_revision.clone(),
        current: current.raw.clone(),
        latest: finding
            .as_ref()
            .map(|f| f.latest.clone())
            .unwrap_or_else(|| current.raw.clone()),
        upgrade_category: finding.as_ref().map(|f| f.category),
        current_major: current.major,
        latest_major: finding
            .as_ref()
            .map(|f| f.latest_major)
            .unwrap_or(current.major),
        repo_url: Some(target.repo_url.clone()),
    };

    TargetEvaluation {
        key,
        kind: UpgradeKind::Helm,
        result: TargetEvalResult::Evaluated {
            tracked: Some(tracked),
            upgrade: finding,
        },
    }
}

pub fn evaluate_helm_target(target: &HelmTarget, entries: &[HelmChartEntry]) -> TargetEvaluation {
    classify_helm_from_entries(target, entries)
}

pub async fn evaluate_oci_helm_target(
    target: &HelmTarget,
    registry: &RegistryClient,
) -> TargetEvaluation {
    let key = TargetKey {
        kind: UpgradeKind::Helm,
        app: target.app.clone(),
        name: target.chart.clone(),
        constraint: target.target_revision.clone(),
    };
    let ref_str = oci_chart_reference(&target.repo_url, &target.chart);
    let Ok(img_ref) = ImageRef::parse(&ref_str) else {
        return TargetEvaluation {
            key,
            kind: UpgradeKind::Helm,
            result: TargetEvalResult::TransientError(ScanErrorRecord {
                source: ErrorSource::Helm,
                target: format!("{}/{}", target.app, target.chart),
                message: format!("invalid OCI chart ref: {ref_str}"),
            }),
        };
    };

    match registry.list_tags(&img_ref).await {
        Ok(tags) => {
            let entries: Vec<HelmChartEntry> = tags
                .into_iter()
                .map(|t| HelmChartEntry {
                    version: t.replace('_', "+"),
                    deprecated: false,
                })
                .collect();
            classify_helm_from_entries(target, &entries)
        }
        Err(RegistryError::RefBroken(reason)) => TargetEvaluation {
            key,
            kind: UpgradeKind::Helm,
            result: TargetEvalResult::TransientError(ScanErrorRecord {
                source: ErrorSource::Helm,
                target: format!("{}/{}", target.app, target.chart),
                message: format!("OCI chart registry returned {reason}"),
            }),
        },
        Err(e) => TargetEvaluation {
            key,
            kind: UpgradeKind::Helm,
            result: TargetEvalResult::TransientError(ScanErrorRecord {
                source: ErrorSource::Helm,
                target: format!("{}/{}", target.app, target.chart),
                message: e.to_string(),
            }),
        },
    }
}

fn is_legacy_candidate(
    candidate_meta: &TagMetadata,
    current_meta: &TagMetadata,
    latest_meta: Option<&TagMetadata>,
) -> bool {
    if let (Some(cand_ts), Some(cur_ts)) = (candidate_meta.created_at, current_meta.created_at) {
        if cand_ts < cur_ts {
            return true;
        }
    }
    if let Some(lm) = latest_meta {
        if !lm.digest.is_empty() && candidate_meta.digest == lm.digest {
            return false;
        }
        if !lm.digest.is_empty() && lm.digest == current_meta.digest {
            if let (Some(cand_ts), Some(lat_ts)) = (candidate_meta.created_at, lm.created_at) {
                if cand_ts < lat_ts {
                    return true;
                }
            }
        }
    }
    false
}

fn build_image_tracked(
    target: &ImageTarget,
    display_name: &str,
    current_ver: &FlexVersion,
    finding: Option<&UpgradeFinding>,
) -> TrackedTarget {
    TrackedTarget {
        app: target.app.clone(),
        namespace: target.namespace.clone(),
        kind: UpgradeKind::Image,
        name: display_name.to_string(),
        constraint: target.constraint.clone(),
        current: current_ver.raw.clone(),
        latest: finding
            .map(|f| f.latest.clone())
            .unwrap_or_else(|| current_ver.raw.clone()),
        upgrade_category: finding.map(|f| f.category),
        current_major: current_ver.major,
        latest_major: finding.map(|f| f.latest_major).unwrap_or(current_ver.major),
        repo_url: None,
    }
}

pub async fn evaluate_image_target(
    target: &ImageTarget,
    registry: &RegistryClient,
) -> TargetEvaluation {
    let img_ref = match ImageRef::parse(&target.image_name) {
        Ok(r) => r,
        Err(e) => {
            return TargetEvaluation {
                key: TargetKey {
                    kind: UpgradeKind::Image,
                    app: target.app.clone(),
                    name: target.repository.clone(),
                    constraint: target.constraint.clone(),
                },
                kind: UpgradeKind::Image,
                result: TargetEvalResult::TransientError(ScanErrorRecord {
                    source: ErrorSource::Registry,
                    target: target.image_name.clone(),
                    message: e.to_string(),
                }),
            };
        }
    };

    let key = TargetKey {
        kind: UpgradeKind::Image,
        app: target.app.clone(),
        name: img_ref.display_name.clone(),
        constraint: target.constraint.clone(),
    };

    if target.update_strategy != UpdateStrategy::Semver {
        return TargetEvaluation {
            key,
            kind: UpgradeKind::Image,
            result: TargetEvalResult::Evaluated {
                tracked: None,
                upgrade: None,
            },
        };
    }

    let constraint = Constraint::parse(&target.constraint);
    let current_ver_opt = target.current_tag.as_deref().and_then(FlexVersion::parse);

    if constraint.is_non_semver() {
        return TargetEvaluation {
            key,
            kind: UpgradeKind::Image,
            result: TargetEvalResult::Broken(BrokenRefFinding {
                app: target.app.clone(),
                image: img_ref.display_name.clone(),
                constraint: target.constraint.clone(),
                reason: BrokenReason::NonSemverConstraint,
            }),
        };
    }

    let tags = match registry.list_tags(&img_ref).await {
        Ok(t) => t,
        Err(RegistryError::RefBroken(reason)) => {
            return TargetEvaluation {
                key,
                kind: UpgradeKind::Image,
                result: TargetEvalResult::Broken(BrokenRefFinding {
                    app: target.app.clone(),
                    image: img_ref.display_name.clone(),
                    constraint: target.constraint.clone(),
                    reason,
                }),
            };
        }
        Err(e) => {
            return TargetEvaluation {
                key,
                kind: UpgradeKind::Image,
                result: TargetEvalResult::TransientError(ScanErrorRecord {
                    source: ErrorSource::Registry,
                    target: img_ref.display_name.clone(),
                    message: e.to_string(),
                }),
            };
        }
    };

    let Some(current_ver) = current_ver_opt else {
        if let Some(raw_tag) = &target.current_tag {
            tracing::debug!(
                app = %target.app,
                image = %img_ref.display_name,
                tag = %raw_tag,
                constraint = %target.constraint,
                "skipping non-semver deployed tag under semver constraint"
            );
        }
        return TargetEvaluation {
            key,
            kind: UpgradeKind::Image,
            result: TargetEvalResult::Evaluated {
                tracked: None,
                upgrade: None,
            },
        };
    };

    let target_flavor = constraint.flavor.as_ref().or(current_ver.flavor.as_ref());
    let allow_prerelease = current_ver.is_prerelease();

    // Group candidates by major (> current_ver.major), keeping highest FlexVersion per major.
    let mut best_per_major: BTreeMap<u64, FlexVersion> = BTreeMap::new();
    for tag in &tags {
        let Some(v) = FlexVersion::parse(tag) else {
            continue;
        };
        if !allow_prerelease && v.is_prerelease() {
            continue;
        }
        if v.flavor.as_ref() != target_flavor {
            continue;
        }
        if v.major <= current_ver.major || constraint.matches(&v) {
            continue;
        }
        best_per_major
            .entry(v.major)
            .and_modify(|existing| {
                if v.cmp_candidate(existing) == std::cmp::Ordering::Greater {
                    *existing = v.clone();
                }
            })
            .or_insert(v);
    }

    if best_per_major.is_empty() {
        let tracked = build_image_tracked(target, &img_ref.display_name, &current_ver, None);
        return TargetEvaluation {
            key,
            kind: UpgradeKind::Image,
            result: TargetEvalResult::Evaluated {
                tracked: Some(tracked),
                upgrade: None,
            },
        };
    }

    let current_tag_str = target.current_tag.as_deref().unwrap_or(&current_ver.raw);
    let current_meta = match registry.get_tag_metadata(&img_ref, current_tag_str).await {
        Ok(m) => m,
        Err(RegistryError::Transient(msg)) => {
            return TargetEvaluation {
                key,
                kind: UpgradeKind::Image,
                result: TargetEvalResult::TransientError(ScanErrorRecord {
                    source: ErrorSource::Registry,
                    target: img_ref.display_name.clone(),
                    message: msg,
                }),
            };
        }
        Err(_) => {
            let tracked = build_image_tracked(target, &img_ref.display_name, &current_ver, None);
            return TargetEvaluation {
                key,
                kind: UpgradeKind::Image,
                result: TargetEvalResult::Evaluated {
                    tracked: Some(tracked),
                    upgrade: None,
                },
            };
        }
    };

    let latest_meta = if tags.iter().any(|t| t == "latest") {
        registry.get_tag_metadata(&img_ref, "latest").await.ok()
    } else {
        None
    };

    for (_major, candidate) in best_per_major.into_iter().rev().take(10) {
        let cand_meta = match registry.get_tag_metadata(&img_ref, &candidate.raw).await {
            Ok(m) => m,
            Err(RegistryError::Transient(msg)) => {
                return TargetEvaluation {
                    key,
                    kind: UpgradeKind::Image,
                    result: TargetEvalResult::TransientError(ScanErrorRecord {
                        source: ErrorSource::Registry,
                        target: img_ref.display_name.clone(),
                        message: msg,
                    }),
                };
            }
            Err(_) => continue,
        };

        if !is_legacy_candidate(&cand_meta, &current_meta, latest_meta.as_ref()) {
            let finding = UpgradeFinding {
                app: target.app.clone(),
                kind: UpgradeKind::Image,
                name: img_ref.display_name.clone(),
                constraint: target.constraint.clone(),
                category: UpgradeCategory::Major,
                current: current_ver.raw.clone(),
                latest: candidate.raw,
                current_major: current_ver.major,
                latest_major: candidate.major,
            };
            let tracked = build_image_tracked(
                target,
                &img_ref.display_name,
                &current_ver,
                Some(&finding),
            );
            return TargetEvaluation {
                key,
                kind: UpgradeKind::Image,
                result: TargetEvalResult::Evaluated {
                    tracked: Some(tracked),
                    upgrade: Some(finding),
                },
            };
        }
    }

    let tracked = build_image_tracked(target, &img_ref.display_name, &current_ver, None);
    TargetEvaluation {
        key,
        kind: UpgradeKind::Image,
        result: TargetEvalResult::Evaluated {
            tracked: Some(tracked),
            upgrade: None,
        },
    }
}

pub struct Scanner<D: K8sDiscoverer> {
    config: Config,
    discoverer: Arc<D>,
    helm: Arc<HelmClient>,
    registry: Arc<RegistryClient>,
    metrics: Arc<MetricsState>,
}

impl<D: K8sDiscoverer> Scanner<D> {
    pub fn new(
        config: Config,
        discoverer: D,
        helm: HelmClient,
        registry: RegistryClient,
        metrics: Arc<MetricsState>,
    ) -> Self {
        Self {
            config,
            discoverer: Arc::new(discoverer),
            helm: Arc::new(helm),
            registry: Arc::new(registry),
            metrics,
        }
    }

    pub async fn run_once(&self) -> Result<ScanReport, K8sError> {
        let started = Instant::now();
        let discovery = match self.discoverer.discover(&self.config.argo_namespace).await {
            Ok(d) => d,
            Err(err) => {
                self.metrics.record_k8s_error(&err).await;
                return Err(err);
            }
        };

        // Deduplicate HTTP Helm repo fetches across targets.
        let mut http_repos: Vec<String> = discovery
            .helm_targets
            .iter()
            .filter(|t| !t.is_oci)
            .map(|t| t.repo_url.clone())
            .collect();
        http_repos.sort();
        http_repos.dedup();

        let mut repo_set = JoinSet::new();
        for repo in http_repos {
            let helm = self.helm.clone();
            repo_set.spawn(async move {
                let res = helm.fetch_index(&repo).await;
                (repo, res)
            });
        }

        let mut fetched_indexes: HashMap<String, Result<Arc<crate::helm::HelmIndex>, HelmError>> =
            HashMap::new();
        while let Some(joined) = repo_set.join_next().await {
            match joined {
                Ok((repo, res)) => {
                    fetched_indexes.insert(repo, res);
                }
                Err(join_err) => {
                    tracing::warn!(error = %join_err, "helm repo fetch task failed");
                }
            }
        }

        let mut evaluations = Vec::new();
        let mut tracked_helm: u64 = 0;

        let mut oci_helm_set = JoinSet::new();
        for target in &discovery.helm_targets {
            tracked_helm += 1;
            if target.is_oci {
                let t = target.clone();
                let reg = self.registry.clone();
                oci_helm_set.spawn(async move { evaluate_oci_helm_target(&t, &reg).await });
            } else {
                let key = TargetKey {
                    kind: UpgradeKind::Helm,
                    app: target.app.clone(),
                    name: target.chart.clone(),
                    constraint: target.target_revision.clone(),
                };
                match fetched_indexes.get(&target.repo_url) {
                    Some(Ok(idx)) => {
                        let entries = idx
                            .entries
                            .get(&target.chart)
                            .map(Vec::as_slice)
                            .unwrap_or(&[]);
                        evaluations.push(evaluate_helm_target(target, entries));
                    }
                    Some(Err(err)) => {
                        evaluations.push(TargetEvaluation {
                            key,
                            kind: UpgradeKind::Helm,
                            result: TargetEvalResult::TransientError(ScanErrorRecord {
                                source: ErrorSource::Helm,
                                target: format!("{}/{}", target.app, target.chart),
                                message: err.to_string(),
                            }),
                        });
                    }
                    None => {
                        evaluations.push(TargetEvaluation {
                            key,
                            kind: UpgradeKind::Helm,
                            result: TargetEvalResult::Evaluated {
                                tracked: None,
                                upgrade: None,
                            },
                        });
                    }
                }
            }
        }
        while let Some(joined) = oci_helm_set.join_next().await {
            match joined {
                Ok(eval) => evaluations.push(eval),
                Err(join_err) => {
                    tracing::warn!(error = %join_err, "oci helm evaluation task failed");
                }
            }
        }

        let mut tracked_image: u64 = 0;
        let mut image_set = JoinSet::new();
        for target in discovery.image_targets {
            if target.scaled_to_zero && !self.config.include_scaled_zero {
                continue;
            }
            tracked_image += 1;
            let reg = self.registry.clone();
            image_set.spawn(async move { evaluate_image_target(&target, &reg).await });
        }
        while let Some(joined) = image_set.join_next().await {
            match joined {
                Ok(eval) => evaluations.push(eval),
                Err(join_err) => {
                    tracing::warn!(error = %join_err, "image evaluation task failed");
                }
            }
        }

        let duration_secs = started.elapsed().as_secs_f64();
        let timestamp_secs = Utc::now().timestamp();
        let report = self
            .metrics
            .apply_scan_results(
                evaluations,
                tracked_helm,
                tracked_image,
                duration_secs,
                timestamp_secs,
            )
            .await;

        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::k8s::DiscoveryResult;
    use clap::Parser;
    use std::time::Duration;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    struct MockDiscoverer {
        result: Result<DiscoveryResult, String>,
    }

    impl K8sDiscoverer for MockDiscoverer {
        async fn discover(&self, _argo_namespace: &str) -> Result<DiscoveryResult, K8sError> {
            match &self.result {
                Ok(res) => Ok(res.clone()),
                Err(msg) => Err(K8sError::Decode(serde::de::Error::custom(msg))),
            }
        }
    }

    async fn mount_tag(
        server: &MockServer,
        repo_path: &str,
        tag: &str,
        digest: &str,
        cfg_digest: &str,
        created: &str,
    ) {
        let m_path = format!("/v2/{repo_path}/manifests/{tag}");
        let b_path = format!("/v2/{repo_path}/blobs/{cfg_digest}");
        Mock::given(method("GET"))
            .and(path(m_path))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("Docker-Content-Digest", digest)
                    .set_body_json(serde_json::json!({
                        "config": { "digest": cfg_digest }
                    })),
            )
            .mount(server)
            .await;
        Mock::given(method("GET"))
            .and(path(b_path))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "created": created })),
            )
            .mount(server)
            .await;
    }

    #[test]
    fn classifies_helm_major_and_pinned_behind() {
        let target_major = HelmTarget {
            app: "authentik".to_string(),
            namespace: "authentik".to_string(),
            repo_url: "https://charts.goauthentik.io".to_string(),
            chart: "authentik".to_string(),
            target_revision: "^2025.2".to_string(),
            current_revision: Some("2025.2.4".to_string()),
            is_oci: false,
        };
        let entries = vec![
            HelmChartEntry {
                version: "2025.2.4".to_string(),
                deprecated: false,
            },
            HelmChartEntry {
                version: "2025.10.0".to_string(),
                deprecated: false,
            },
            HelmChartEntry {
                version: "2026.2.1".to_string(),
                deprecated: false,
            },
        ];
        let eval = evaluate_helm_target(&target_major, &entries);
        match eval.result {
            TargetEvalResult::Evaluated {
                tracked: Some(t),
                upgrade: Some(f),
            } => {
                assert_eq!(f.category, UpgradeCategory::Major);
                assert_eq!(f.current, "2025.2.4");
                assert_eq!(f.latest, "2026.2.1");
                assert_eq!(f.current_major, 2025);
                assert_eq!(f.latest_major, 2026);
                assert_eq!(t.namespace, "authentik");
                assert_eq!(t.latest, "2026.2.1");
                assert_eq!(t.upgrade_category, Some(UpgradeCategory::Major));
                assert_eq!(
                    t.repo_url.as_deref(),
                    Some("https://charts.goauthentik.io")
                );
            }
            other => panic!("unexpected result: {other:?}"),
        }

        let target_pin = HelmTarget {
            app: "multus".to_string(),
            namespace: "kube-system".to_string(),
            repo_url: "https://charts.example.io".to_string(),
            chart: "multus".to_string(),
            target_revision: "1.21.1".to_string(),
            current_revision: Some("1.21.1".to_string()),
            is_oci: false,
        };
        let pin_entries = vec![
            HelmChartEntry {
                version: "1.21.1".to_string(),
                deprecated: false,
            },
            HelmChartEntry {
                version: "1.21.4".to_string(),
                deprecated: false,
            },
        ];
        let eval_pin = evaluate_helm_target(&target_pin, &pin_entries);
        match eval_pin.result {
            TargetEvalResult::Evaluated {
                tracked: Some(t),
                upgrade: Some(f),
            } => {
                assert_eq!(f.category, UpgradeCategory::PinnedBehind);
                assert_eq!(f.latest, "1.21.4");
                assert_eq!(t.upgrade_category, Some(UpgradeCategory::PinnedBehind));
                assert_eq!(t.latest, "1.21.4");
            }
            other => panic!("unexpected result: {other:?}"),
        }

        let target_current = HelmTarget {
            app: "multus".to_string(),
            namespace: "kube-system".to_string(),
            repo_url: "https://charts.example.io".to_string(),
            chart: "multus".to_string(),
            target_revision: "1.21.4".to_string(),
            current_revision: Some("1.21.4".to_string()),
            is_oci: false,
        };
        let eval_current = evaluate_helm_target(&target_current, &pin_entries);
        match eval_current.result {
            TargetEvalResult::Evaluated {
                tracked: Some(t),
                upgrade: None,
            } => {
                assert_eq!(t.current, "1.21.4");
                assert_eq!(t.latest, "1.21.4");
                assert_eq!(t.upgrade_category, None);
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }

    #[tokio::test]
    async fn rejects_legacy_high_major_tags_via_created_timestamp() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/v2/linuxserver/sonarr/tags/list"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tags": ["4.0.11", "5.14", "latest"]
            })))
            .mount(&server)
            .await;

        mount_tag(
            &server,
            "linuxserver/sonarr",
            "4.0.11",
            "sha256:cur",
            "sha256:cfgcur",
            "2026-10-01T00:00:00Z",
        )
        .await;
        mount_tag(
            &server,
            "linuxserver/sonarr",
            "5.14",
            "sha256:old5",
            "sha256:cfg514",
            "2021-05-01T00:00:00Z",
        )
        .await;
        mount_tag(
            &server,
            "linuxserver/sonarr",
            "latest",
            "sha256:cur",
            "sha256:cfglatest",
            "2026-10-01T00:00:00Z",
        )
        .await;

        let registry = RegistryClient::new(Duration::from_secs(5), 4)
            .unwrap()
            .with_host_overrides(HashMap::from([("lscr.io".to_string(), server.uri())]));

        let target = ImageTarget {
            app: "sonarr".to_string(),
            namespace: "media".to_string(),
            image_name: "lscr.io/linuxserver/sonarr:4.x".to_string(),
            repository: "lscr.io/linuxserver/sonarr".to_string(),
            constraint: "4.x".to_string(),
            current_tag: Some("4.0.11".to_string()),
            update_strategy: UpdateStrategy::Semver,
            scaled_to_zero: false,
        };

        let eval = evaluate_image_target(&target, &registry).await;
        match eval.result {
            TargetEvalResult::Evaluated {
                tracked: Some(t),
                upgrade: None,
            } => {
                assert_eq!(t.current, "4.0.11");
                assert_eq!(t.latest, "4.0.11");
                assert_eq!(t.upgrade_category, None);
                assert_eq!(t.namespace, "media");
                assert_eq!(t.repo_url, None);
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }

    #[tokio::test]
    async fn detects_valid_image_major_upgrade_and_broken_refs() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/v2/org/app/tags/list"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tags": ["1.2.0", "2.0.1", "latest"]
            })))
            .mount(&server)
            .await;
        mount_tag(
            &server,
            "org/app",
            "1.2.0",
            "sha256:120",
            "sha256:cfg120",
            "2025-01-01T00:00:00Z",
        )
        .await;
        mount_tag(
            &server,
            "org/app",
            "2.0.1",
            "sha256:201",
            "sha256:cfg201",
            "2026-02-01T00:00:00Z",
        )
        .await;
        mount_tag(
            &server,
            "org/app",
            "latest",
            "sha256:201",
            "sha256:cfglatest",
            "2026-02-01T00:00:00Z",
        )
        .await;

        Mock::given(method("GET"))
            .and(path("/v2/org/missing/tags/list"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let registry = RegistryClient::new(Duration::from_secs(5), 4)
            .unwrap()
            .with_host_overrides(HashMap::from([("ghcr.io".to_string(), server.uri())]));

        let ok_target = ImageTarget {
            app: "my-app".to_string(),
            namespace: "apps".to_string(),
            image_name: "ghcr.io/org/app:^1.0".to_string(),
            repository: "ghcr.io/org/app".to_string(),
            constraint: "^1.0".to_string(),
            current_tag: Some("1.2.0".to_string()),
            update_strategy: UpdateStrategy::Semver,
            scaled_to_zero: false,
        };
        let eval_ok = evaluate_image_target(&ok_target, &registry).await;
        match eval_ok.result {
            TargetEvalResult::Evaluated {
                tracked: Some(t),
                upgrade: Some(f),
            } => {
                assert_eq!(f.category, UpgradeCategory::Major);
                assert_eq!(f.current, "1.2.0");
                assert_eq!(f.latest, "2.0.1");
                assert_eq!(f.current_major, 1);
                assert_eq!(f.latest_major, 2);
                assert_eq!(t.latest, "2.0.1");
                assert_eq!(t.upgrade_category, Some(UpgradeCategory::Major));
                assert_eq!(t.namespace, "apps");
                assert_eq!(t.repo_url, None);
            }
            other => panic!("expected upgrade finding, got {other:?}"),
        }

        let missing_target = ImageTarget {
            app: "broken-app".to_string(),
            namespace: "apps".to_string(),
            image_name: "ghcr.io/org/missing:^1.0".to_string(),
            repository: "ghcr.io/org/missing".to_string(),
            constraint: "^1.0".to_string(),
            current_tag: Some("1.0.0".to_string()),
            update_strategy: UpdateStrategy::Semver,
            scaled_to_zero: false,
        };
        let eval_broken = evaluate_image_target(&missing_target, &registry).await;
        match eval_broken.result {
            TargetEvalResult::Broken(b) => {
                assert_eq!(b.reason, BrokenReason::Http404);
                assert_eq!(b.image, "ghcr.io/org/missing");
            }
            other => panic!("expected broken ref, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn scanner_isolates_failing_repo_filters_scaled_zero_and_records_k8s_errors() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/good-repo/index.yaml"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                "entries:\n  traefik:\n    - version: 33.0.0\n    - version: 34.1.0\n",
            ))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/bad-repo/index.yaml"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/v2/oci/charts/mychart/tags/list"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tags": ["1.0.0_build1", "2.0.0"]
            })))
            .mount(&server)
            .await;

        let discovery = DiscoveryResult {
            helm_targets: vec![
                HelmTarget {
                    app: "traefik".to_string(),
                    namespace: "traefik".to_string(),
                    repo_url: format!("{}/good-repo", server.uri()),
                    chart: "traefik".to_string(),
                    target_revision: "^33.0".to_string(),
                    current_revision: Some("33.0.0".to_string()),
                    is_oci: false,
                },
                HelmTarget {
                    app: "broken-helm".to_string(),
                    namespace: "default".to_string(),
                    repo_url: format!("{}/bad-repo", server.uri()),
                    chart: "bad".to_string(),
                    target_revision: "^1.0".to_string(),
                    current_revision: Some("1.0.0".to_string()),
                    is_oci: false,
                },
                HelmTarget {
                    app: "oci-app".to_string(),
                    namespace: "default".to_string(),
                    repo_url: "oci://ghcr.io/oci/charts".to_string(),
                    chart: "mychart".to_string(),
                    target_revision: "^1.0".to_string(),
                    current_revision: Some("1.0.0+build1".to_string()),
                    is_oci: true,
                },
            ],
            image_targets: vec![ImageTarget {
                app: "scaled-zero-app".to_string(),
                namespace: "default".to_string(),
                image_name: "ghcr.io/org/zero:^1.0".to_string(),
                repository: "ghcr.io/org/zero".to_string(),
                constraint: "^1.0".to_string(),
                current_tag: Some("1.0.0".to_string()),
                update_strategy: UpdateStrategy::Semver,
                scaled_to_zero: true,
            }],
        };

        let config = Config::try_parse_from(["argo-upgrade-exporter"]).unwrap();
        let helm = HelmClient::new(Duration::from_secs(5), 4).unwrap();
        let registry = RegistryClient::new(Duration::from_secs(5), 4)
            .unwrap()
            .with_host_overrides(HashMap::from([("ghcr.io".to_string(), server.uri())]));
        let metrics = Arc::new(MetricsState::new());

        let scanner = Scanner::new(
            config.clone(),
            MockDiscoverer {
                result: Ok(discovery),
            },
            helm,
            registry,
            metrics.clone(),
        );

        let report = scanner.run_once().await.expect("scan should succeed");
        assert_eq!(report.tracked_helm, 3);
        assert_eq!(report.tracked_image, 0);
        assert_eq!(report.upgrades.len(), 2);
        assert_eq!(report.errors.len(), 1);
        assert_eq!(report.errors[0].source, ErrorSource::Helm);
        assert!(metrics.is_ready().await);

        let err_scanner = Scanner::new(
            config,
            MockDiscoverer {
                result: Err("boom".to_string()),
            },
            HelmClient::new(Duration::from_secs(5), 2).unwrap(),
            RegistryClient::new(Duration::from_secs(5), 2).unwrap(),
            metrics.clone(),
        );
        assert!(err_scanner.run_once().await.is_err());
        let text = metrics.render_openmetrics().await;
        assert!(text.contains("argo_upgrade_exporter_errors_total{source=\"k8s\"} 1"));
    }

    #[tokio::test]
    async fn skips_non_semver_deployed_tag_when_constraint_is_semver() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v2/linuxserver/plex/tags/list"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tags": ["latest", "v1.41.5", "v2.0.0"]
            })))
            .mount(&server)
            .await;

        let registry = RegistryClient::new(Duration::from_secs(5), 4)
            .unwrap()
            .with_host_overrides(HashMap::from([("lscr.io".to_string(), server.uri())]));

        let latest_deployed = ImageTarget {
            app: "plex".to_string(),
            namespace: "media".to_string(),
            image_name: "lscr.io/linuxserver/plex:v1.x".to_string(),
            repository: "lscr.io/linuxserver/plex".to_string(),
            constraint: "v1.x".to_string(),
            current_tag: Some("latest".to_string()),
            update_strategy: UpdateStrategy::Semver,
            scaled_to_zero: false,
        };
        let eval_latest = evaluate_image_target(&latest_deployed, &registry).await;
        assert!(matches!(
            eval_latest.result,
            TargetEvalResult::Evaluated {
                tracked: None,
                upgrade: None,
            }
        ));

        let bad_constraint = ImageTarget {
            app: "game".to_string(),
            namespace: "games".to_string(),
            image_name: "lscr.io/linuxserver/plex:master".to_string(),
            repository: "lscr.io/linuxserver/plex".to_string(),
            constraint: "master".to_string(),
            current_tag: Some("master".to_string()),
            update_strategy: UpdateStrategy::Semver,
            scaled_to_zero: false,
        };
        let eval_bad = evaluate_image_target(&bad_constraint, &registry).await;
        match eval_bad.result {
            TargetEvalResult::Broken(b) => {
                assert_eq!(b.reason, BrokenReason::NonSemverConstraint);
            }
            other => panic!("expected NonSemverConstraint, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn prefers_explicit_patch_tag_4_5_0_over_4_5() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v2/teslamate/teslamate/tags/list"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "tags": ["3.0.0", "4.5.0", "4.5"]
            })))
            .mount(&server)
            .await;

        mount_tag(
            &server,
            "teslamate/teslamate",
            "3.0.0",
            "sha256:300",
            "sha256:cfg300",
            "2025-01-01T00:00:00Z",
        )
        .await;
        mount_tag(
            &server,
            "teslamate/teslamate",
            "4.5.0",
            "sha256:450",
            "sha256:cfg450",
            "2026-03-01T00:00:00Z",
        )
        .await;

        let registry = RegistryClient::new(Duration::from_secs(5), 4)
            .unwrap()
            .with_host_overrides(HashMap::from([("ghcr.io".to_string(), server.uri())]));

        let target = ImageTarget {
            app: "teslamate".to_string(),
            namespace: "teslamate".to_string(),
            image_name: "ghcr.io/teslamate/teslamate:3.x".to_string(),
            repository: "ghcr.io/teslamate/teslamate".to_string(),
            constraint: "3.x".to_string(),
            current_tag: Some("3.0.0".to_string()),
            update_strategy: UpdateStrategy::Semver,
            scaled_to_zero: false,
        };
        let eval = evaluate_image_target(&target, &registry).await;
        match eval.result {
            TargetEvalResult::Evaluated {
                tracked: Some(t),
                upgrade: Some(f),
            } => {
                assert_eq!(f.latest, "4.5.0");
                assert_eq!(t.latest, "4.5.0");
            }
            other => panic!("expected 4.5.0 finding, got {other:?}"),
        }
    }
}
