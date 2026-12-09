use chrono::{DateTime, Utc};
use reqwest::header::{HeaderMap, ACCEPT, AUTHORIZATION, LINK, WWW_AUTHENTICATE};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, Semaphore};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BrokenReason {
    Http401,
    Http403,
    Http404,
    NonSemverConstraint,
}

impl BrokenReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Http401 => "http_401",
            Self::Http403 => "http_403",
            Self::Http404 => "http_404",
            Self::NonSemverConstraint => "non_semver_constraint",
        }
    }
}

impl fmt::Display for BrokenReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(thiserror::Error, Debug, Clone)]
pub enum RegistryError {
    #[error("broken registry ref ({0})")]
    RefBroken(BrokenReason),
    #[error("transient registry error: {0}")]
    Transient(String),
    #[error("invalid image reference: {0}")]
    InvalidRef(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImageRef {
    pub registry: String,
    pub canonical_registry: String,
    pub repository: String,
    pub tag: Option<String>,
    pub display_name: String,
}

impl ImageRef {
    pub fn parse(raw: &str) -> Result<Self, RegistryError> {
        let without_digest = raw.split('@').next().unwrap_or(raw).trim();
        if without_digest.is_empty() {
            return Err(RegistryError::InvalidRef(raw.to_string()));
        }

        let (repo_part, tag) = match (without_digest.rfind('/'), without_digest.rfind(':')) {
            (Some(s), Some(c)) if c > s => (
                &without_digest[..c],
                Some(without_digest[c + 1..].to_string()),
            ),
            (None, Some(c)) => (
                &without_digest[..c],
                Some(without_digest[c + 1..].to_string()),
            ),
            _ => (without_digest, None),
        };

        if repo_part.is_empty() {
            return Err(RegistryError::InvalidRef(raw.to_string()));
        }

        let parts: Vec<&str> = repo_part.split('/').collect();
        if parts.iter().any(|p| p.is_empty()) {
            return Err(RegistryError::InvalidRef(raw.to_string()));
        }

        let (registry, canonical_registry, repository) = if parts.len() == 1 {
            (
                "registry-1.docker.io".to_string(),
                "docker.io".to_string(),
                format!("library/{}", parts[0]),
            )
        } else {
            let first = parts[0];
            if !first.contains('.') && !first.contains(':') && first != "localhost" {
                (
                    "registry-1.docker.io".to_string(),
                    "docker.io".to_string(),
                    repo_part.to_string(),
                )
            } else if first == "docker.io"
                || first == "index.docker.io"
                || first == "registry-1.docker.io"
            {
                let rest = parts[1..].join("/");
                let repo = if parts.len() == 2 {
                    format!("library/{rest}")
                } else {
                    rest
                };
                (
                    "registry-1.docker.io".to_string(),
                    "docker.io".to_string(),
                    repo,
                )
            } else {
                (first.to_string(), first.to_string(), parts[1..].join("/"))
            }
        };

        let display_name = if canonical_registry == "docker.io" {
            if let Some(lib_name) = repository.strip_prefix("library/") {
                lib_name.to_string()
            } else {
                repository.clone()
            }
        } else {
            format!("{canonical_registry}/{repository}")
        };

        Ok(Self {
            registry,
            canonical_registry,
            repository,
            tag,
            display_name,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TagMetadata {
    pub digest: String,
    pub created_at: Option<DateTime<Utc>>,
}

#[derive(Clone)]
struct CachedMetadata {
    meta: TagMetadata,
    expires_at: Instant,
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    expires_at: Instant,
}

#[derive(Deserialize)]
struct TagsListResponse {
    #[serde(default)]
    tags: Option<Vec<String>>,
}

#[derive(Deserialize)]
struct BearerTokenResponse {
    token: Option<String>,
    access_token: Option<String>,
}

#[derive(Deserialize)]
struct PlatformSpec {
    os: Option<String>,
    architecture: Option<String>,
}

#[derive(Deserialize)]
struct ManifestListEntry {
    digest: String,
    platform: Option<PlatformSpec>,
}

#[derive(Deserialize)]
struct ManifestConfigRef {
    digest: String,
}

#[derive(Deserialize)]
struct OciManifestPayload {
    manifests: Option<Vec<ManifestListEntry>>,
    config: Option<ManifestConfigRef>,
}

#[derive(Deserialize)]
struct ImageConfigBlob {
    created: Option<DateTime<Utc>>,
}

struct BearerChallenge {
    realm: String,
    service: Option<String>,
    scope: Option<String>,
}

fn parse_www_authenticate(header_val: &str) -> Option<BearerChallenge> {
    let trimmed = header_val.trim();
    let (scheme, rest) = trimmed.split_once(char::is_whitespace)?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }

    let mut realm = None;
    let mut service = None;
    let mut scope = None;

    for part in split_auth_params(rest) {
        let Some((k, v)) = part.trim().split_once('=') else {
            continue;
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim().trim_matches('"').to_string();
        match key.as_str() {
            "realm" => realm = Some(val),
            "service" => service = Some(val),
            "scope" => scope = Some(val),
            _ => {}
        }
    }
    Some(BearerChallenge {
        realm: realm?,
        service,
        scope,
    })
}

fn split_auth_params(input: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut in_quotes = false;
    let mut escaped = false;
    let mut start = 0;

    for (idx, ch) in input.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_quotes => escaped = true,
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => {
                parts.push(&input[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    if start <= input.len() {
        parts.push(&input[start..]);
    }
    parts
}

fn parse_next_link(headers: &HeaderMap, base_url: &str) -> Option<String> {
    for val in headers.get_all(LINK) {
        let Ok(s) = val.to_str() else { continue };
        for segment in s.split(',') {
            let parts: Vec<&str> = segment.split(';').collect();
            let is_next = parts[1..].iter().any(|p| {
                let p = p.trim();
                p.eq_ignore_ascii_case("rel=\"next\"") || p.eq_ignore_ascii_case("rel=next")
            });
            if is_next {
                let raw_url = parts[0]
                    .trim()
                    .trim_start_matches('<')
                    .trim_end_matches('>');
                if raw_url.starts_with("http://") || raw_url.starts_with("https://") {
                    return Some(raw_url.to_string());
                }
                let base = base_url.trim_end_matches('/');
                if raw_url.starts_with('/') {
                    return Some(format!("{base}{raw_url}"));
                }
                return Some(format!("{base}/{raw_url}"));
            }
        }
    }
    None
}

fn select_platform_digest(entries: &[ManifestListEntry]) -> Option<&str> {
    let find_arch = |arch: &str| {
        entries.iter().find(|e| {
            e.platform.as_ref().is_some_and(|p| {
                p.os.as_deref() == Some("linux") && p.architecture.as_deref() == Some(arch)
            })
        })
    };
    find_arch("amd64")
        .or_else(|| find_arch("arm64"))
        .or_else(|| {
            entries.iter().find(|e| {
                e.platform.as_ref().and_then(|p| p.architecture.as_deref()) != Some("unknown")
            })
        })
        .or_else(|| entries.first())
        .map(|e| e.digest.as_str())
}

pub struct RegistryClient {
    http: reqwest::Client,
    semaphore: Arc<Semaphore>,
    metadata_cache: RwLock<HashMap<(String, String), CachedMetadata>>,
    token_cache: RwLock<HashMap<String, CachedToken>>,
    host_overrides: HashMap<String, String>,
}

impl RegistryClient {
    pub fn new(http_timeout: Duration, concurrency: usize) -> Result<Self, reqwest::Error> {
        let http = reqwest::Client::builder()
            .timeout(http_timeout)
            .user_agent("argo-upgrade-exporter/0.1")
            .build()?;
        Ok(Self {
            http,
            semaphore: Arc::new(Semaphore::new(concurrency.max(1))),
            metadata_cache: RwLock::new(HashMap::new()),
            token_cache: RwLock::new(HashMap::new()),
            host_overrides: HashMap::new(),
        })
    }

    pub fn with_host_overrides(mut self, overrides: HashMap<String, String>) -> Self {
        self.host_overrides = overrides;
        self
    }

    fn base_url(&self, image: &ImageRef) -> String {
        if let Some(over) = self
            .host_overrides
            .get(&image.canonical_registry)
            .or_else(|| self.host_overrides.get(&image.registry))
        {
            return over.trim_end_matches('/').to_string();
        }
        let scheme =
            if image.registry.starts_with("127.0.0.1") || image.registry.starts_with("localhost") {
                "http"
            } else {
                "https"
            };
        format!("{scheme}://{}", image.registry)
    }

    async fn get_cached_repo_token(&self, image: &ImageRef) -> Option<String> {
        let key = format!("repo:{}|{}", image.canonical_registry, image.repository);
        self.token_cache
            .read()
            .await
            .get(&key)
            .filter(|c| c.expires_at > Instant::now())
            .map(|c| c.token.clone())
    }

    async fn store_repo_token(&self, image: &ImageRef, token: &str) {
        let key = format!("repo:{}|{}", image.canonical_registry, image.repository);
        self.token_cache.write().await.insert(
            key,
            CachedToken {
                token: token.to_string(),
                expires_at: Instant::now() + Duration::from_secs(300),
            },
        );
    }

    async fn fetch_bearer_token(
        &self,
        challenge: &BearerChallenge,
        force_refresh: bool,
    ) -> Result<String, RegistryError> {
        let cache_key = format!(
            "{}|{}|{}",
            challenge.realm,
            challenge.service.as_deref().unwrap_or(""),
            challenge.scope.as_deref().unwrap_or("")
        );
        if !force_refresh {
            if let Some(cached) = self.token_cache.read().await.get(&cache_key) {
                if cached.expires_at > Instant::now() {
                    return Ok(cached.token.clone());
                }
            }
        }

        let mut req = self.http.get(&challenge.realm);
        let mut qp: Vec<(&str, &str)> = Vec::new();
        if let Some(svc) = &challenge.service {
            qp.push(("service", svc));
        }
        if let Some(scope) = &challenge.scope {
            qp.push(("scope", scope));
        }
        if !qp.is_empty() {
            req = req.query(&qp);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| RegistryError::Transient(format!("token request failed: {e}")))?;

        let status = resp.status();
        if status == StatusCode::UNAUTHORIZED {
            return Err(RegistryError::RefBroken(BrokenReason::Http401));
        }
        if status == StatusCode::FORBIDDEN {
            return Err(RegistryError::RefBroken(BrokenReason::Http403));
        }
        if !status.is_success() {
            return Err(RegistryError::Transient(format!(
                "token endpoint returned HTTP {}",
                status.as_u16()
            )));
        }

        let body: BearerTokenResponse = resp
            .json()
            .await
            .map_err(|e| RegistryError::Transient(format!("invalid token JSON: {e}")))?;
        let token = body
            .token
            .or(body.access_token)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| RegistryError::Transient("empty bearer token".to_string()))?;

        self.token_cache.write().await.insert(
            cache_key,
            CachedToken {
                token: token.clone(),
                expires_at: Instant::now() + Duration::from_secs(300),
            },
        );
        Ok(token)
    }

    async fn get_with_auth(
        &self,
        url: &str,
        accept: Option<&str>,
        cached_token: &mut Option<String>,
    ) -> Result<reqwest::Response, RegistryError> {
        let _permit = self
            .semaphore
            .acquire()
            .await
            .map_err(|e| RegistryError::Transient(e.to_string()))?;

        let send_once = |token: Option<&str>| {
            let mut req = self.http.get(url);
            if let Some(a) = accept {
                req = req.header(ACCEPT, a);
            }
            if let Some(t) = token {
                req = req.header(AUTHORIZATION, format!("Bearer {t}"));
            }
            req.send()
        };

        let resp = send_once(cached_token.as_deref())
            .await
            .map_err(|e| RegistryError::Transient(e.to_string()))?;

        if resp.status() == StatusCode::UNAUTHORIZED {
            if let Some(www) = resp
                .headers()
                .get(WWW_AUTHENTICATE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_www_authenticate)
            {
                let force_refresh = cached_token.is_some();
                let token = self.fetch_bearer_token(&www, force_refresh).await?;
                *cached_token = Some(token);
                let retry = send_once(cached_token.as_deref())
                    .await
                    .map_err(|e| RegistryError::Transient(e.to_string()))?;
                return Self::check_status(retry);
            }
            return Err(RegistryError::RefBroken(BrokenReason::Http401));
        }

        Self::check_status(resp)
    }

    fn check_status(resp: reqwest::Response) -> Result<reqwest::Response, RegistryError> {
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        match status {
            StatusCode::UNAUTHORIZED => Err(RegistryError::RefBroken(BrokenReason::Http401)),
            StatusCode::FORBIDDEN => Err(RegistryError::RefBroken(BrokenReason::Http403)),
            StatusCode::NOT_FOUND => Err(RegistryError::RefBroken(BrokenReason::Http404)),
            _ => Err(RegistryError::Transient(format!(
                "HTTP {}",
                status.as_u16()
            ))),
        }
    }

    pub async fn list_tags(&self, image: &ImageRef) -> Result<Vec<String>, RegistryError> {
        let base = self.base_url(image);
        let mut next_url = Some(format!("{base}/v2/{}/tags/list?n=1000", image.repository));
        let mut all_tags = Vec::new();
        let mut token = self.get_cached_repo_token(image).await;

        for _ in 0..100 {
            let Some(url) = next_url.take() else {
                break;
            };
            let resp = self.get_with_auth(&url, None, &mut token).await?;
            next_url = parse_next_link(resp.headers(), &base);
            let payload: TagsListResponse = resp
                .json()
                .await
                .map_err(|e| RegistryError::Transient(format!("tags/list JSON error: {e}")))?;
            if let Some(tags) = payload.tags {
                all_tags.extend(tags);
            }
        }
        if let Some(ref tok) = token {
            self.store_repo_token(image, tok).await;
        }
        Ok(all_tags)
    }

    pub async fn get_tag_metadata(
        &self,
        image: &ImageRef,
        tag: &str,
    ) -> Result<TagMetadata, RegistryError> {
        let cache_key = (
            format!("{}/{}", image.canonical_registry, image.repository),
            tag.to_string(),
        );
        if let Some(cached) = self.metadata_cache.read().await.get(&cache_key) {
            if cached.expires_at > Instant::now() {
                return Ok(cached.meta.clone());
            }
        }

        let base = self.base_url(image);
        let accept = concat!(
            "application/vnd.oci.image.index.v1+json, ",
            "application/vnd.docker.distribution.manifest.list.v2+json, ",
            "application/vnd.oci.image.manifest.v1+json, ",
            "application/vnd.docker.distribution.manifest.v2+json"
        );
        let manifest_url = format!("{base}/v2/{}/manifests/{tag}", image.repository);
        let mut token = self.get_cached_repo_token(image).await;
        let resp = self
            .get_with_auth(&manifest_url, Some(accept), &mut token)
            .await?;

        let top_digest = resp
            .headers()
            .get("Docker-Content-Digest")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let manifest: OciManifestPayload = resp
            .json()
            .await
            .map_err(|e| RegistryError::Transient(format!("manifest JSON error: {e}")))?;

        let config_digest = if let Some(cfg) = manifest.config {
            Some(cfg.digest)
        } else if let Some(list) = manifest.manifests {
            if let Some(child_digest) = select_platform_digest(&list) {
                let child_url = format!("{base}/v2/{}/manifests/{child_digest}", image.repository);
                let child_resp = self
                    .get_with_auth(&child_url, Some(accept), &mut token)
                    .await?;
                let child: OciManifestPayload = child_resp.json().await.map_err(|e| {
                    RegistryError::Transient(format!("child manifest JSON error: {e}"))
                })?;
                child.config.map(|c| c.digest)
            } else {
                None
            }
        } else {
            None
        };

        let created_at = if let Some(cfg_digest) = config_digest {
            let blob_url = format!("{base}/v2/{}/blobs/{cfg_digest}", image.repository);
            let blob_resp = self.get_with_auth(&blob_url, None, &mut token).await?;
            let cfg: ImageConfigBlob = blob_resp
                .json()
                .await
                .map_err(|e| RegistryError::Transient(format!("config blob JSON error: {e}")))?;
            cfg.created
        } else {
            None
        };

        let meta = TagMetadata {
            digest: top_digest,
            created_at,
        };
        let ttl = if tag == "latest" {
            Duration::from_secs(300)
        } else {
            Duration::from_secs(24 * 3600)
        };
        if let Some(ref tok) = token {
            self.store_repo_token(image, tok).await;
        }
        self.metadata_cache.write().await.insert(
            cache_key,
            CachedMetadata {
                meta: meta.clone(),
                expires_at: Instant::now() + ttl,
            },
        );
        Ok(meta)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_docker_hub_and_custom_registries() {
        let nginx = ImageRef::parse("nginx:1.25").unwrap();
        assert_eq!(nginx.registry, "registry-1.docker.io");
        assert_eq!(nginx.canonical_registry, "docker.io");
        assert_eq!(nginx.repository, "library/nginx");
        assert_eq!(nginx.tag.as_deref(), Some("1.25"));

        let ls = ImageRef::parse("linuxserver/sonarr:4.x").unwrap();
        assert_eq!(ls.registry, "registry-1.docker.io");
        assert_eq!(ls.repository, "linuxserver/sonarr");

        let ghcr = ImageRef::parse("ghcr.io/dweidenfeld/unpackerr:0.x").unwrap();
        assert_eq!(ghcr.registry, "ghcr.io");
        assert_eq!(ghcr.repository, "dweidenfeld/unpackerr");
        assert_eq!(ghcr.display_name, "ghcr.io/dweidenfeld/unpackerr");

        let port_reg = ImageRef::parse("localhost:5000/my-app:1.2.3@sha256:abc").unwrap();
        assert_eq!(port_reg.registry, "localhost:5000");
        assert_eq!(port_reg.canonical_registry, "localhost:5000");
        assert_eq!(port_reg.repository, "my-app");
        assert_eq!(port_reg.tag.as_deref(), Some("1.2.3"));
        assert_eq!(port_reg.display_name, "localhost:5000/my-app");

        let docker_explicit = ImageRef::parse("index.docker.io/nginx").unwrap();
        assert_eq!(docker_explicit.registry, "registry-1.docker.io");
        assert_eq!(docker_explicit.canonical_registry, "docker.io");
        assert_eq!(docker_explicit.repository, "library/nginx");
        assert_eq!(docker_explicit.tag, None);
        assert_eq!(docker_explicit.display_name, "nginx");

        assert!(matches!(
            ImageRef::parse(""),
            Err(RegistryError::InvalidRef(_))
        ));
        assert!(matches!(
            ImageRef::parse(":1.0"),
            Err(RegistryError::InvalidRef(_))
        ));
        assert!(matches!(
            ImageRef::parse("ghcr.io//app"),
            Err(RegistryError::InvalidRef(_))
        ));
    }
}
