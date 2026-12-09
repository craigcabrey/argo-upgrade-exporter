use crate::semver_util::{Constraint, FlexVersion};
use globset::Glob;
use k8s_openapi::api::apps::v1::{DaemonSet, Deployment, StatefulSet};
use kube::api::{Api, DynamicObject, ListParams};
use kube::core::GroupVersionKind;
use kube::discovery::ApiResource;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::future::Future;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpdateStrategy {
    Semver,
    Digest,
    Other(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HelmTarget {
    pub app: String,
    pub namespace: String,
    pub repo_url: String,
    pub chart: String,
    pub target_revision: String,
    pub current_revision: Option<String>,
    pub is_oci: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImageTarget {
    pub app: String,
    pub namespace: String,
    pub image_name: String,
    pub repository: String,
    pub constraint: String,
    pub current_tag: Option<String>,
    pub update_strategy: UpdateStrategy,
    pub scaled_to_zero: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiscoveryResult {
    pub helm_targets: Vec<HelmTarget>,
    pub image_targets: Vec<ImageTarget>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkloadKind {
    Deployment,
    StatefulSet,
    DaemonSet,
}

impl WorkloadKind {
    pub fn from_k8s_kind(kind: &str) -> Option<Self> {
        match kind {
            "Deployment" => Some(Self::Deployment),
            "StatefulSet" => Some(Self::StatefulSet),
            "DaemonSet" => Some(Self::DaemonSet),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct WorkloadInfo {
    pub name: String,
    pub namespace: String,
    pub labels: BTreeMap<String, String>,
    pub kind: WorkloadKind,
    pub replicas: Option<i32>,
    pub images: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ObjectMetadata {
    #[serde(default)]
    pub name: String,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ApplicationSource {
    #[serde(rename = "repoURL", default)]
    pub repo_url: String,
    #[serde(default)]
    pub chart: Option<String>,
    #[serde(default)]
    pub target_revision: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ApplicationDestination {
    #[serde(default)]
    pub namespace: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ApplicationSpec {
    #[serde(default)]
    pub source: Option<ApplicationSource>,
    #[serde(default)]
    pub sources: Vec<ApplicationSource>,
    #[serde(default)]
    pub destination: ApplicationDestination,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SyncStatus {
    #[serde(default)]
    pub revision: Option<String>,
    #[serde(default)]
    pub revisions: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct RevisionHistory {
    #[serde(default)]
    pub revision: Option<String>,
    #[serde(default)]
    pub revisions: Vec<String>,
    #[serde(default)]
    pub source: Option<ApplicationSource>,
    #[serde(default)]
    pub sources: Vec<ApplicationSource>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ApplicationSummary {
    #[serde(default)]
    pub images: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ArgoResourceStatus {
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub namespace: String,
    #[serde(default)]
    pub name: String,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ApplicationStatus {
    #[serde(default)]
    pub sync: SyncStatus,
    #[serde(default)]
    pub history: Vec<RevisionHistory>,
    #[serde(default)]
    pub summary: ApplicationSummary,
    #[serde(default)]
    pub resources: Vec<ArgoResourceStatus>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ArgoApplication {
    #[serde(default)]
    pub metadata: ObjectMetadata,
    #[serde(default)]
    pub spec: ApplicationSpec,
    #[serde(default)]
    pub status: ApplicationStatus,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct CommonUpdateSettings {
    #[serde(default)]
    pub update_strategy: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ImageUpdaterImage {
    #[serde(default)]
    pub image_name: String,
    #[serde(default)]
    pub common_update_settings: Option<CommonUpdateSettings>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ApplicationRef {
    #[serde(default)]
    pub name_pattern: String,
    #[serde(default)]
    pub common_update_settings: Option<CommonUpdateSettings>,
    #[serde(default)]
    pub images: Vec<ImageUpdaterImage>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ImageUpdaterSpec {
    #[serde(default)]
    pub common_update_settings: Option<CommonUpdateSettings>,
    #[serde(default)]
    pub application_refs: Vec<ApplicationRef>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ImageUpdaterResource {
    #[serde(default)]
    pub metadata: ObjectMetadata,
    #[serde(default)]
    pub spec: ImageUpdaterSpec,
}

#[derive(thiserror::Error, Debug)]
pub enum K8sError {
    #[error("kubernetes client error: {0}")]
    Client(#[from] kube::Error),
    #[error("failed to decode kubernetes object: {0}")]
    Decode(#[from] serde_json::Error),
}

pub trait K8sDiscoverer: Send + Sync {
    fn discover(
        &self,
        argo_namespace: &str,
    ) -> impl Future<Output = Result<DiscoveryResult, K8sError>> + Send;
}

pub fn extract_targets(
    apps: &[ArgoApplication],
    updaters: &[ImageUpdaterResource],
    workloads: &[WorkloadInfo],
) -> DiscoveryResult {
    let mut result = DiscoveryResult::default();

    for app in apps {
        let app_ns = app.spec.destination.namespace.clone().unwrap_or_default();
        let sources = app.spec.source.iter().map(|s| (None, s)).chain(
            app.spec
                .sources
                .iter()
                .enumerate()
                .map(|(i, s)| (Some(i), s)),
        );

        for (source_idx, src) in sources {
            if let Some(chart) = src.chart.as_ref().filter(|c| !c.trim().is_empty()) {
                let target_rev = src.target_revision.clone().unwrap_or_default();
                let current_rev = resolve_helm_current_revision(app, source_idx, &target_rev);
                result.helm_targets.push(HelmTarget {
                    app: app.metadata.name.clone(),
                    namespace: app_ns.clone(),
                    repo_url: src.repo_url.trim().to_string(),
                    chart: chart.trim().to_string(),
                    target_revision: target_rev,
                    current_revision: current_rev,
                    is_oci: is_oci_helm_url(&src.repo_url),
                });
            }
        }
    }

    for updater in updaters {
        let top_strategy = updater
            .spec
            .common_update_settings
            .as_ref()
            .and_then(|s| s.update_strategy.as_deref());

        for app_ref in &updater.spec.application_refs {
            let Ok(glob) = Glob::new(&app_ref.name_pattern) else {
                continue;
            };
            let matcher = glob.compile_matcher();
            let ref_strategy = app_ref
                .common_update_settings
                .as_ref()
                .and_then(|s| s.update_strategy.as_deref())
                .or(top_strategy);

            for app in apps.iter().filter(|a| matcher.is_match(&a.metadata.name)) {
                let app_ns = app.spec.destination.namespace.clone().unwrap_or_default();
                let matching_workloads = match_app_workloads(app, &app_ns, workloads);
                let scaled_to_zero = is_app_scaled_to_zero(&matching_workloads);

                for img in &app_ref.images {
                    let eff_strategy_raw = img
                        .common_update_settings
                        .as_ref()
                        .and_then(|s| s.update_strategy.as_deref())
                        .or(ref_strategy);
                    let strategy = parse_strategy(eff_strategy_raw);
                    if strategy == UpdateStrategy::Digest {
                        continue;
                    }

                    let (repo, constraint_opt) = split_image_repo_and_tag(&img.image_name);
                    let repo_key = canonical_repo_key(&repo);
                    let current_tag =
                        resolve_current_image_tag(app, &repo_key, &matching_workloads);

                    result.image_targets.push(ImageTarget {
                        app: app.metadata.name.clone(),
                        namespace: app_ns.clone(),
                        image_name: img.image_name.clone(),
                        repository: repo,
                        constraint: constraint_opt.unwrap_or_default(),
                        current_tag,
                        update_strategy: strategy,
                        scaled_to_zero,
                    });
                }
            }
        }
    }

    result
}

fn is_oci_helm_url(repo_url: &str) -> bool {
    let trimmed = repo_url.trim();
    trimmed.starts_with("oci://")
        || (!trimmed.starts_with("http://")
            && !trimmed.starts_with("https://")
            && !trimmed.is_empty())
}

fn resolve_helm_current_revision(
    app: &ArgoApplication,
    source_idx: Option<usize>,
    target_revision: &str,
) -> Option<String> {
    match source_idx {
        None => {
            if let Some(rev) = app.status.sync.revision.as_ref().filter(|s| !s.is_empty()) {
                return Some(rev.clone());
            }
            for entry in app.status.history.iter().rev() {
                if let Some(rev) = entry.revision.as_ref().filter(|s| !s.is_empty()) {
                    return Some(rev.clone());
                }
            }
        }
        Some(idx) => {
            if let Some(rev) = app.status.sync.revisions.get(idx).filter(|s| !s.is_empty()) {
                return Some(rev.clone());
            }
            for entry in app.status.history.iter().rev() {
                if let Some(rev) = entry.revisions.get(idx).filter(|s| !s.is_empty()) {
                    return Some(rev.clone());
                }
            }
        }
    }
    if !target_revision.is_empty() && Constraint::parse(target_revision).is_exact() {
        return Some(target_revision.to_string());
    }
    None
}

fn split_image_repo_and_tag(raw: &str) -> (String, Option<String>) {
    let without_digest = raw.split('@').next().unwrap_or(raw).trim();
    let last_slash = without_digest.rfind('/');
    let last_colon = without_digest.rfind(':');
    match (last_slash, last_colon) {
        (Some(s), Some(c)) if c > s => (
            without_digest[..c].to_string(),
            Some(without_digest[c + 1..].to_string()),
        ),
        (None, Some(c)) => (
            without_digest[..c].to_string(),
            Some(without_digest[c + 1..].to_string()),
        ),
        _ => (without_digest.to_string(), None),
    }
}

fn canonical_repo_key(repo: &str) -> String {
    let parts: Vec<&str> = repo.split('/').collect();
    if parts.len() == 1 {
        return format!("docker.io/library/{}", parts[0]);
    }
    let first = parts[0];
    if !first.contains('.') && !first.contains(':') && first != "localhost" {
        return format!("docker.io/{repo}");
    }
    if first == "docker.io" || first == "index.docker.io" || first == "registry-1.docker.io" {
        let rest = parts[1..].join("/");
        if parts.len() == 2 {
            return format!("docker.io/library/{rest}");
        }
        return format!("docker.io/{rest}");
    }
    repo.to_string()
}

fn parse_strategy(raw: Option<&str>) -> UpdateStrategy {
    match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("semver") => UpdateStrategy::Semver,
        Some("digest") => UpdateStrategy::Digest,
        Some(other) => UpdateStrategy::Other(other.to_string()),
    }
}

fn match_app_workloads<'a>(
    app: &ArgoApplication,
    app_ns: &str,
    workloads: &'a [WorkloadInfo],
) -> Vec<&'a WorkloadInfo> {
    let resource_workloads: Vec<(WorkloadKind, &str, &str)> = app
        .status
        .resources
        .iter()
        .filter_map(|r| {
            let kind = WorkloadKind::from_k8s_kind(&r.kind)?;
            if r.name.is_empty() {
                return None;
            }
            let ns = if r.namespace.is_empty() {
                app_ns
            } else {
                r.namespace.as_str()
            };
            Some((kind, ns, r.name.as_str()))
        })
        .collect();

    if !resource_workloads.is_empty() {
        return workloads
            .iter()
            .filter(|w| {
                resource_workloads.iter().any(|&(kind, ns, name)| {
                    w.kind == kind && w.name == name && (ns.is_empty() || w.namespace == ns)
                })
            })
            .collect();
    }

    workloads
        .iter()
        .filter(|w| workload_matches_app(w, &app.metadata.name, app_ns))
        .collect()
}

fn workload_matches_app(w: &WorkloadInfo, app_name: &str, app_ns: &str) -> bool {
    if !app_ns.is_empty() && w.namespace != app_ns {
        return false;
    }
    w.labels
        .get("argocd.argoproj.io/instance")
        .is_some_and(|v| v == app_name)
        || w.labels
            .get("app.kubernetes.io/instance")
            .is_some_and(|v| v == app_name)
}

fn is_app_scaled_to_zero(workloads: &[&WorkloadInfo]) -> bool {
    if workloads.is_empty() {
        return false;
    }
    if workloads.iter().any(|w| w.kind == WorkloadKind::DaemonSet) {
        return false;
    }
    let scalable: Vec<&&WorkloadInfo> = workloads
        .iter()
        .filter(|w| matches!(w.kind, WorkloadKind::Deployment | WorkloadKind::StatefulSet))
        .collect();
    !scalable.is_empty() && scalable.iter().all(|w| w.replicas == Some(0))
}

fn find_tag_in_images<'a>(
    images: impl IntoIterator<Item = &'a str>,
    repo_key: &str,
) -> Option<String> {
    let mut best_semver: Option<(FlexVersion, String)> = None;
    let mut first_non_semver: Option<String> = None;

    for raw in images {
        let (dep_repo, dep_tag) = split_image_repo_and_tag(raw);
        if canonical_repo_key(&dep_repo) == repo_key {
            if let Some(tag) = dep_tag.filter(|t| !t.is_empty()) {
                if let Some(v) = FlexVersion::parse(&tag) {
                    let replace = match &best_semver {
                        None => true,
                        Some((best_v, _)) => v.cmp_candidate(best_v) == std::cmp::Ordering::Greater,
                    };
                    if replace {
                        best_semver = Some((v, tag));
                    }
                } else if first_non_semver.is_none() {
                    first_non_semver = Some(tag);
                }
            }
        }
    }

    best_semver.map(|(_, tag)| tag).or(first_non_semver)
}

fn resolve_current_image_tag(
    app: &ArgoApplication,
    repo_key: &str,
    matching_workloads: &[&WorkloadInfo],
) -> Option<String> {
    find_tag_in_images(
        app.status.summary.images.iter().map(String::as_str),
        repo_key,
    )
    .or_else(|| {
        find_tag_in_images(
            matching_workloads
                .iter()
                .flat_map(|w| w.images.iter().map(String::as_str)),
            repo_key,
        )
    })
}

pub struct LiveK8sDiscoverer {
    client: kube::Client,
}

impl LiveK8sDiscoverer {
    pub fn new(client: kube::Client) -> Self {
        Self { client }
    }

    pub async fn from_kubeconfig() -> Result<Self, K8sError> {
        let client = kube::Client::try_default().await?;
        Ok(Self { client })
    }
}

fn collect_pod_images(pod_spec: Option<&k8s_openapi::api::core::v1::PodSpec>) -> Vec<String> {
    let Some(spec) = pod_spec else {
        return Vec::new();
    };
    spec.containers
        .iter()
        .filter_map(|c| c.image.clone())
        .collect()
}

fn decode_dynamic_objects<T: serde::de::DeserializeOwned>(
    items: Vec<DynamicObject>,
) -> Result<Vec<T>, serde_json::Error> {
    items
        .into_iter()
        .map(|obj| serde_json::from_value(serde_json::to_value(obj)?))
        .collect()
}

fn workload_from_meta(
    meta: k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
    kind: WorkloadKind,
    replicas: Option<i32>,
    pod_spec: Option<&k8s_openapi::api::core::v1::PodSpec>,
) -> WorkloadInfo {
    WorkloadInfo {
        name: meta.name.unwrap_or_default(),
        namespace: meta.namespace.unwrap_or_default(),
        labels: meta.labels.unwrap_or_default(),
        kind,
        replicas,
        images: collect_pod_images(pod_spec),
    }
}

impl K8sDiscoverer for LiveK8sDiscoverer {
    async fn discover(&self, argo_namespace: &str) -> Result<DiscoveryResult, K8sError> {
        let app_ar = ApiResource::from_gvk_with_plural(
            &GroupVersionKind::gvk("argoproj.io", "v1alpha1", "Application"),
            "applications",
        );
        let updater_ar = ApiResource::from_gvk_with_plural(
            &GroupVersionKind::gvk(
                "argocd-image-updater.argoproj.io",
                "v1alpha1",
                "ImageUpdater",
            ),
            "imageupdaters",
        );

        let apps_api: Api<DynamicObject> =
            Api::namespaced_with(self.client.clone(), argo_namespace, &app_ar);
        let updaters_api: Api<DynamicObject> =
            Api::namespaced_with(self.client.clone(), argo_namespace, &updater_ar);
        let deployments_api: Api<Deployment> = Api::all(self.client.clone());
        let statefulsets_api: Api<StatefulSet> = Api::all(self.client.clone());
        let daemonsets_api: Api<DaemonSet> = Api::all(self.client.clone());

        let lp = ListParams::default();
        let (app_list, updater_list, deployments, statefulsets, daemonsets) = tokio::try_join!(
            apps_api.list(&lp),
            updaters_api.list(&lp),
            deployments_api.list(&lp),
            statefulsets_api.list(&lp),
            daemonsets_api.list(&lp),
        )?;

        let apps: Vec<ArgoApplication> = decode_dynamic_objects(app_list.items)?;
        let updaters: Vec<ImageUpdaterResource> = decode_dynamic_objects(updater_list.items)?;

        let mut workloads = Vec::with_capacity(
            deployments.items.len() + statefulsets.items.len() + daemonsets.items.len(),
        );
        for dep in deployments.items {
            let replicas = dep.spec.replicas;
            let pod_spec = dep.spec.template.spec.as_ref();
            workloads.push(workload_from_meta(
                dep.metadata,
                WorkloadKind::Deployment,
                replicas,
                pod_spec,
            ));
        }
        for sts in statefulsets.items {
            let replicas = sts.spec.replicas;
            let pod_spec = sts.spec.template.spec.as_ref();
            workloads.push(workload_from_meta(
                sts.metadata,
                WorkloadKind::StatefulSet,
                replicas,
                pod_spec,
            ));
        }
        for ds in daemonsets.items {
            let pod_spec = ds.spec.template.spec.as_ref();
            workloads.push(workload_from_meta(
                ds.metadata,
                WorkloadKind::DaemonSet,
                None,
                pod_spec,
            ));
        }

        Ok(extract_targets(&apps, &updaters, &workloads))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_single_and_multi_source_helm_apps_with_precedence() {
        let single: ArgoApplication = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "authentik" },
            "spec": {
                "source": {
                    "repoURL": "https://charts.goauthentik.io",
                    "chart": "authentik",
                    "targetRevision": "^2025.2"
                },
                "destination": { "namespace": "authentik" }
            },
            "status": {
                "sync": { "revision": "2025.2.4" },
                "history": [{ "revision": "2025.2.0" }]
            }
        }))
        .unwrap();

        let multi: ArgoApplication = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "external-ingress" },
            "spec": {
                "sources": [
                    { "repoURL": "https://github.com/craigcabrey/cluster-config", "targetRevision": "main" },
                    { "repoURL": "oci://ghcr.io/traefik/helm", "chart": "traefik", "targetRevision": "34.x" }
                ],
                "destination": { "namespace": "traefik" }
            },
            "status": {
                "history": [{ "revisions": ["abc123", "34.4.0"] }]
            }
        }))
        .unwrap();

        let exact_fallback: ArgoApplication = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "multus" },
            "spec": {
                "source": {
                    "repoURL": "https://charts.example.io",
                    "chart": "multus",
                    "targetRevision": "1.21.1"
                },
                "destination": { "namespace": "kube-system" }
            }
        }))
        .unwrap();

        let res = extract_targets(&[single, multi, exact_fallback], &[], &[]);
        assert_eq!(res.helm_targets.len(), 3);

        assert_eq!(res.helm_targets[0].app, "authentik");
        assert_eq!(
            res.helm_targets[0].current_revision.as_deref(),
            Some("2025.2.4")
        );
        assert!(!res.helm_targets[0].is_oci);

        assert_eq!(res.helm_targets[1].app, "external-ingress");
        assert_eq!(res.helm_targets[1].chart, "traefik");
        assert_eq!(
            res.helm_targets[1].current_revision.as_deref(),
            Some("34.4.0")
        );
        assert!(res.helm_targets[1].is_oci);

        assert_eq!(res.helm_targets[2].app, "multus");
        assert_eq!(
            res.helm_targets[2].current_revision.as_deref(),
            Some("1.21.1")
        );
    }

    #[test]
    fn merges_image_updater_settings_matches_globs_and_detects_scaled_to_zero() {
        let sonarr: ArgoApplication = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "sonarr" },
            "spec": { "destination": { "namespace": "media" } },
            "status": { "summary": { "images": ["lscr.io/linuxserver/sonarr:4.0.11@sha256:deadbeef"] } }
        }))
        .unwrap();

        let game: ArgoApplication = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "dyson-sphere-program" },
            "spec": { "destination": { "namespace": "games" } }
        }))
        .unwrap();

        let updater: ImageUpdaterResource = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "prod" },
            "spec": {
                "commonUpdateSettings": { "updateStrategy": "semver" },
                "applicationRefs": [
                    {
                        "namePattern": "son*",
                        "images": [
                            { "imageName": "lscr.io/linuxserver/sonarr:4.x" },
                            {
                                "imageName": "ghcr.io/foo/sidecar:latest",
                                "commonUpdateSettings": { "updateStrategy": "digest" }
                            }
                        ]
                    },
                    {
                        "namePattern": "dyson-*",
                        "commonUpdateSettings": { "updateStrategy": "semver" },
                        "images": [
                            { "imageName": "ghcr.io/games/dsp:master" }
                        ]
                    }
                ]
            }
        }))
        .unwrap();

        let workloads = vec![WorkloadInfo {
            name: "dyson-sphere-program".to_string(),
            namespace: "games".to_string(),
            labels: BTreeMap::from([(
                "argocd.argoproj.io/instance".to_string(),
                "dyson-sphere-program".to_string(),
            )]),
            kind: WorkloadKind::StatefulSet,
            replicas: Some(0),
            images: vec!["ghcr.io/games/dsp:master".to_string()],
        }];

        let res = extract_targets(&[sonarr, game], &[updater], &workloads);
        // Digest strategy image is skipped; sonarr + dyson-sphere-program remain
        assert_eq!(res.image_targets.len(), 2);

        let sonarr_t = res
            .image_targets
            .iter()
            .find(|t| t.app == "sonarr")
            .unwrap();
        assert_eq!(sonarr_t.current_tag.as_deref(), Some("4.0.11"));
        assert_eq!(sonarr_t.constraint, "4.x");
        assert!(!sonarr_t.scaled_to_zero);
        assert_eq!(sonarr_t.update_strategy, UpdateStrategy::Semver);

        let game_t = res
            .image_targets
            .iter()
            .find(|t| t.app == "dyson-sphere-program")
            .unwrap();
        assert_eq!(game_t.current_tag.as_deref(), Some("master"));
        assert!(game_t.scaled_to_zero);
    }

    #[test]
    fn normalizes_docker_hub_repos_and_registry_ports() {
        assert_eq!(
            split_image_repo_and_tag("localhost:5000/my-app"),
            ("localhost:5000/my-app".to_string(), None)
        );
        assert_eq!(
            split_image_repo_and_tag("localhost:5000/my-app:1.2.3@sha256:abc"),
            (
                "localhost:5000/my-app".to_string(),
                Some("1.2.3".to_string())
            )
        );
        assert_eq!(canonical_repo_key("nginx"), "docker.io/library/nginx");
        assert_eq!(
            canonical_repo_key("docker.io/eclipse-mosquitto"),
            "docker.io/library/eclipse-mosquitto"
        );
        assert_eq!(
            canonical_repo_key("eclipse-mosquitto"),
            "docker.io/library/eclipse-mosquitto"
        );
        assert_eq!(
            canonical_repo_key("index.docker.io/eclipse-mosquitto"),
            "docker.io/library/eclipse-mosquitto"
        );
        assert_eq!(
            canonical_repo_key("index.docker.io/nginx"),
            "docker.io/library/nginx"
        );
        assert_eq!(
            canonical_repo_key("linuxserver/sonarr"),
            "docker.io/linuxserver/sonarr"
        );
        assert_eq!(
            canonical_repo_key("registry-1.docker.io/linuxserver/sonarr"),
            "docker.io/linuxserver/sonarr"
        );
        assert_eq!(canonical_repo_key("ghcr.io/org/app"), "ghcr.io/org/app");
    }

    #[test]
    fn scaled_to_zero_respects_daemonsets_and_none_replicas() {
        let app: ArgoApplication = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "worker" },
            "spec": { "destination": { "namespace": "default" } }
        }))
        .unwrap();
        let updater: ImageUpdaterResource = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "default" },
            "spec": {
                "applicationRefs": [{
                    "namePattern": "worker",
                    "images": [{ "imageName": "nginx:1.x" }]
                }]
            }
        }))
        .unwrap();

        let ds_and_zero_dep = vec![
            WorkloadInfo {
                name: "worker-dep".to_string(),
                namespace: "default".to_string(),
                labels: BTreeMap::from([(
                    "app.kubernetes.io/instance".to_string(),
                    "worker".to_string(),
                )]),
                kind: WorkloadKind::Deployment,
                replicas: Some(0),
                images: vec!["docker.io/library/nginx:1.25.0".to_string()],
            },
            WorkloadInfo {
                name: "worker-ds".to_string(),
                namespace: "default".to_string(),
                labels: BTreeMap::from([(
                    "app.kubernetes.io/instance".to_string(),
                    "worker".to_string(),
                )]),
                kind: WorkloadKind::DaemonSet,
                replicas: None,
                images: vec![],
            },
        ];
        let res = extract_targets(
            std::slice::from_ref(&app),
            std::slice::from_ref(&updater),
            &ds_and_zero_dep,
        );
        assert_eq!(res.image_targets.len(), 1);
        assert!(!res.image_targets[0].scaled_to_zero);
        assert_eq!(res.image_targets[0].current_tag.as_deref(), Some("1.25.0"));

        let default_replicas_dep = vec![WorkloadInfo {
            name: "worker-dep".to_string(),
            namespace: "default".to_string(),
            labels: BTreeMap::from([(
                "argocd.argoproj.io/instance".to_string(),
                "worker".to_string(),
            )]),
            kind: WorkloadKind::Deployment,
            replicas: None,
            images: vec![],
        }];
        let res2 = extract_targets(&[app], &[updater], &default_replicas_dep);
        assert!(!res2.image_targets[0].scaled_to_zero);
    }

    #[tokio::test]
    async fn live_discoverer_lists_crds_and_workloads() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path(
                "/apis/argoproj.io/v1alpha1/namespaces/argo-cd/applications",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "apiVersion": "argoproj.io/v1alpha1",
                "kind": "ApplicationList",
                "metadata": { "resourceVersion": "1" },
                "items": [{
                    "apiVersion": "argoproj.io/v1alpha1",
                    "kind": "Application",
                    "metadata": { "name": "redis", "namespace": "argo-cd" },
                    "spec": {
                        "source": {
                            "repoURL": "oci://registry-1.docker.io/bitnamicharts",
                            "chart": "redis",
                            "targetRevision": "^19.0"
                        },
                        "destination": { "namespace": "cache" }
                    },
                    "status": {
                        "sync": { "revision": "19.6.4" }
                    }
                }]
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path(
                "/apis/argocd-image-updater.argoproj.io/v1alpha1/namespaces/argo-cd/imageupdaters",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "apiVersion": "argocd-image-updater.argoproj.io/v1alpha1",
                "kind": "ImageUpdaterList",
                "metadata": { "resourceVersion": "1" },
                "items": [{
                    "apiVersion": "argocd-image-updater.argoproj.io/v1alpha1",
                    "kind": "ImageUpdater",
                    "metadata": { "name": "apps", "namespace": "argo-cd" },
                    "spec": {
                        "applicationRefs": [{
                            "namePattern": "redis",
                            "images": [{ "imageName": "ghcr.io/example/redis-exporter:1.x" }]
                        }]
                    }
                }]
            })))
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/apis/apps/v1/deployments"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "apiVersion": "apps/v1",
                "kind": "DeploymentList",
                "metadata": { "resourceVersion": "1" },
                "items": [{
                    "apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "metadata": {
                        "name": "redis-exporter",
                        "namespace": "cache",
                        "labels": { "argocd.argoproj.io/instance": "redis" }
                    },
                    "spec": {
                        "replicas": 0,
                        "selector": { "matchLabels": { "app": "redis" } },
                        "template": {
                            "spec": {
                                "containers": [{
                                    "name": "exporter",
                                    "image": "ghcr.io/example/redis-exporter:1.4.0"
                                }]
                            }
                        }
                    }
                }]
            })))
            .mount(&server)
            .await;

        for empty_path in ["/apis/apps/v1/statefulsets", "/apis/apps/v1/daemonsets"] {
            Mock::given(method("GET"))
                .and(path(empty_path))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "apiVersion": "apps/v1",
                    "kind": "List",
                    "metadata": { "resourceVersion": "1" },
                    "items": []
                })))
                .mount(&server)
                .await;
        }

        let cfg = kube::Config::new(server.uri().parse().unwrap());
        let client = kube::Client::try_from(cfg).unwrap();
        let discoverer = LiveK8sDiscoverer::new(client);
        let result = discoverer.discover("argo-cd").await.unwrap();

        assert_eq!(result.helm_targets.len(), 1);
        assert_eq!(result.helm_targets[0].chart, "redis");
        assert!(result.helm_targets[0].is_oci);
        assert_eq!(
            result.helm_targets[0].current_revision.as_deref(),
            Some("19.6.4")
        );

        assert_eq!(result.image_targets.len(), 1);
        assert_eq!(result.image_targets[0].app, "redis");
        assert_eq!(
            result.image_targets[0].current_tag.as_deref(),
            Some("1.4.0")
        );
        assert!(result.image_targets[0].scaled_to_zero);
    }

    #[test]
    fn matches_workloads_via_status_resources_when_helm_instance_label_differs() {
        let esphome: ArgoApplication = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "esphome" },
            "spec": { "destination": { "namespace": "home-automation" } },
            "status": {
                "resources": [
                    { "kind": "Service", "namespace": "home-automation", "name": "esphome" },
                    { "kind": "Deployment", "namespace": "home-automation", "name": "esphome" }
                ]
            }
        }))
        .unwrap();

        let updater: ImageUpdaterResource = serde_json::from_value(serde_json::json!({
            "metadata": { "name": "prod" },
            "spec": {
                "applicationRefs": [{
                    "namePattern": "esphome",
                    "images": [{ "imageName": "ghcr.io/esphome/esphome:x.x" }]
                }]
            }
        }))
        .unwrap();

        // Helm app-template sets app.kubernetes.io/instance: prod instead of esphome.
        let workloads = vec![WorkloadInfo {
            name: "esphome".to_string(),
            namespace: "home-automation".to_string(),
            labels: BTreeMap::from([(
                "app.kubernetes.io/instance".to_string(),
                "prod".to_string(),
            )]),
            kind: WorkloadKind::Deployment,
            replicas: Some(0),
            images: vec!["ghcr.io/esphome/esphome:2026.2.0".to_string()],
        }];

        let res = extract_targets(&[esphome], &[updater], &workloads);
        assert_eq!(res.image_targets.len(), 1);
        assert!(res.image_targets[0].scaled_to_zero);
        assert_eq!(
            res.image_targets[0].current_tag.as_deref(),
            Some("2026.2.0")
        );
    }

    #[test]
    fn find_tag_in_images_prefers_highest_semver_over_latest() {
        let mosquitto_images = [
            "docker.io/library/eclipse-mosquitto:latest",
            "docker.io/eclipse-mosquitto:2.0.23",
        ];
        assert_eq!(
            find_tag_in_images(mosquitto_images, "docker.io/library/eclipse-mosquitto").as_deref(),
            Some("2.0.23")
        );

        let homepage_images = [
            "ghcr.io/gethomepage/homepage:v1.8.0",
            "ghcr.io/gethomepage/homepage:v2.9.1",
            "ghcr.io/gethomepage/homepage:latest",
        ];
        assert_eq!(
            find_tag_in_images(homepage_images, "ghcr.io/gethomepage/homepage").as_deref(),
            Some("v2.9.1")
        );

        let non_semver_only = ["ghcr.io/games/dsp:latest", "ghcr.io/games/dsp:master"];
        assert_eq!(
            find_tag_in_images(non_semver_only, "ghcr.io/games/dsp").as_deref(),
            Some("latest")
        );
    }
}
