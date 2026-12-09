use crate::semver_util::{Constraint, FlexVersion};
use reqwest::header::{ETAG, IF_NONE_MATCH};
use reqwest::StatusCode;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock, Semaphore};

#[derive(thiserror::Error, Debug, Clone)]
pub enum HelmError {
    #[error("transient helm repository error for {repo}: {message}")]
    Transient { repo: String, message: String },
    #[error("helm chart {chart} not found in {repo}")]
    ChartNotFound { repo: String, chart: String },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct HelmChartEntry {
    pub version: String,
    #[serde(default)]
    pub deprecated: bool,
}

#[derive(Clone, Debug, Deserialize, Default)]
pub struct HelmIndex {
    #[serde(default)]
    pub entries: HashMap<String, Vec<HelmChartEntry>>,
}

#[derive(Clone)]
struct CachedIndex {
    etag: Option<String>,
    index: Arc<HelmIndex>,
}

pub struct HelmClient {
    http: reqwest::Client,
    semaphore: Arc<Semaphore>,
    cache: RwLock<HashMap<String, CachedIndex>>,
    in_flight: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

fn normalize_index_url(repo_url: &str) -> String {
    let trimmed = repo_url.trim().trim_end_matches('/');
    if trimmed.ends_with("/index.yaml") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/index.yaml")
    }
}

impl HelmClient {
    pub fn new(http_timeout: Duration, concurrency: usize) -> Result<Self, reqwest::Error> {
        let http = reqwest::Client::builder()
            .timeout(http_timeout)
            .user_agent("argo-upgrade-exporter/0.1")
            .build()?;
        Ok(Self {
            http,
            semaphore: Arc::new(Semaphore::new(concurrency.max(1))),
            cache: RwLock::new(HashMap::new()),
            in_flight: Mutex::new(HashMap::new()),
        })
    }

    pub async fn fetch_index(&self, repo_url: &str) -> Result<Arc<HelmIndex>, HelmError> {
        let index_url = normalize_index_url(repo_url);
        let lock = {
            let mut map = self.in_flight.lock().await;
            map.entry(index_url.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let _repo_guard = lock.lock().await;

        let cached = self.cache.read().await.get(&index_url).cloned();
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|e| HelmError::Transient {
                repo: repo_url.to_string(),
                message: e.to_string(),
            })?;

        let mut req = self.http.get(&index_url);
        if let Some(c) = &cached {
            if let Some(etag) = &c.etag {
                req = req.header(IF_NONE_MATCH, etag);
            }
        }

        let resp = req.send().await.map_err(|e| HelmError::Transient {
            repo: repo_url.to_string(),
            message: e.to_string(),
        })?;

        if resp.status() == StatusCode::NOT_MODIFIED {
            if let Some(c) = cached {
                return Ok(c.index);
            }
        }

        if !resp.status().is_success() {
            return Err(HelmError::Transient {
                repo: repo_url.to_string(),
                message: format!("HTTP {}", resp.status().as_u16()),
            });
        }

        let new_etag = resp
            .headers()
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let body = resp.bytes().await.map_err(|e| HelmError::Transient {
            repo: repo_url.to_string(),
            message: e.to_string(),
        })?;
        let parsed: HelmIndex =
            serde_yaml::from_slice(&body).map_err(|e| HelmError::Transient {
                repo: repo_url.to_string(),
                message: format!("YAML parse error: {e}"),
            })?;
        let arc_index = Arc::new(parsed);

        self.cache.write().await.insert(
            index_url,
            CachedIndex {
                etag: new_etag,
                index: arc_index.clone(),
            },
        );
        Ok(arc_index)
    }
}

pub fn select_best_helm_candidate(
    entries: &[HelmChartEntry],
    current: &FlexVersion,
    constraint: &Constraint,
) -> Option<FlexVersion> {
    let target_flavor = constraint.flavor.as_ref().or(current.flavor.as_ref());
    let allow_prerelease = current.is_prerelease();

    entries
        .iter()
        .filter(|e| !e.deprecated)
        .filter_map(|e| FlexVersion::parse(&e.version))
        .filter(|v| allow_prerelease || !v.is_prerelease())
        .filter(|v| v.flavor.as_ref() == target_flavor)
        .max_by(FlexVersion::cmp_candidate)
}

pub fn is_oci_repo_url(repo_url: &str) -> bool {
    let t = repo_url.trim();
    t.starts_with("oci://") || (!t.starts_with("http://") && !t.starts_with("https://"))
}

pub fn oci_chart_reference(repo_url: &str, chart: &str) -> String {
    let trimmed = repo_url
        .trim()
        .strip_prefix("oci://")
        .unwrap_or(repo_url.trim())
        .trim_end_matches('/');
    let chart_trimmed = chart.trim();
    if trimmed.ends_with(&format!("/{chart_trimmed}")) {
        trimmed.to_string()
    } else {
        format!("{trimmed}/{chart_trimmed}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_deprecated_prerelease_and_preserves_flavor() {
        let entries = vec![
            HelmChartEntry {
                version: "1.2.0".to_string(),
                deprecated: false,
            },
            HelmChartEntry {
                version: "1.3.0-rc.1".to_string(),
                deprecated: false,
            },
            HelmChartEntry {
                version: "2.0.0".to_string(),
                deprecated: true,
            },
            HelmChartEntry {
                version: "1.4.0-alpine".to_string(),
                deprecated: false,
            },
            HelmChartEntry {
                version: "1.2.5".to_string(),
                deprecated: false,
            },
        ];
        let current = FlexVersion::parse("1.2.0").unwrap();
        let constraint = Constraint::parse("^1.2");
        let best = select_best_helm_candidate(&entries, &current, &constraint).unwrap();
        assert_eq!(best.raw, "1.2.5");

        let current_alp = FlexVersion::parse("1.2.0-alpine").unwrap();
        let constraint_alp = Constraint::parse("1.2.0-alpine");
        let best_alp = select_best_helm_candidate(&entries, &current_alp, &constraint_alp).unwrap();
        assert_eq!(best_alp.raw, "1.4.0-alpine");
    }

    #[test]
    fn formats_oci_chart_reference() {
        assert_eq!(
            oci_chart_reference("oci://ghcr.io/traefik/helm/", "traefik"),
            "ghcr.io/traefik/helm/traefik"
        );
        assert_eq!(
            oci_chart_reference("oci://ghcr.io/org/charts/app", "app"),
            "ghcr.io/org/charts/app"
        );
    }

    #[test]
    fn detects_oci_and_normalizes_index_url() {
        assert!(is_oci_repo_url("oci://ghcr.io/org/charts"));
        assert!(is_oci_repo_url("ghcr.io/org/charts"));
        assert!(!is_oci_repo_url("https://charts.example.com/"));
        assert!(!is_oci_repo_url("http://charts.example.com"));

        assert_eq!(
            normalize_index_url("https://charts.example.com/"),
            "https://charts.example.com/index.yaml"
        );
        assert_eq!(
            normalize_index_url("https://charts.example.com/index.yaml"),
            "https://charts.example.com/index.yaml"
        );
    }

    #[test]
    fn prefers_more_explicit_helm_candidate_on_semver_tie() {
        let entries = vec![
            HelmChartEntry {
                version: "4.5.0".to_string(),
                deprecated: false,
            },
            HelmChartEntry {
                version: "4.5".to_string(),
                deprecated: false,
            },
        ];
        let current = FlexVersion::parse("3.0.0").unwrap();
        let constraint = Constraint::parse("^3.0");
        let best = select_best_helm_candidate(&entries, &current, &constraint).unwrap();
        assert_eq!(best.raw, "4.5.0");
    }
}
