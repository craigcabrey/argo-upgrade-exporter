use argo_upgrade_exporter::registry::{BrokenReason, ImageRef, RegistryClient, RegistryError};
use std::collections::HashMap;
use std::time::Duration;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn performs_bearer_token_exchange_paginated_tags_and_manifest_created_lookup() {
    let server = MockServer::start().await;
    let realm = format!("{}/token", server.uri());
    let www_auth =
        format!("Bearer realm=\"{realm}\",service=\"ghcr.io\",scope=\"repository:org/app:pull\"");

    // 1. Unauthenticated tags/list -> 401 with Www-Authenticate
    Mock::given(method("GET"))
        .and(path("/v2/org/app/tags/list"))
        .and(wiremock::matchers::header_exists("authorization"))
        .and(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "name": "org/app",
            "tags": ["2.0.0", "latest"]
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v2/org/app/tags/list"))
        .and(header("authorization", "Bearer secret-anon-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Link", "</v2/org/app/tags/list?page=2>; rel=\"next\"")
                .set_body_json(serde_json::json!({
                    "name": "org/app",
                    "tags": ["1.0.0", "1.1.0"]
                })),
        )
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v2/org/app/tags/list"))
        .respond_with(
            ResponseTemplate::new(401).insert_header("Www-Authenticate", www_auth.as_str()),
        )
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "token": "secret-anon-token" })),
        )
        .mount(&server)
        .await;

    // 2. Multi-arch manifest index -> child manifest -> config blob
    Mock::given(method("GET"))
        .and(path("/v2/org/app/manifests/2.0.0"))
        .and(header("authorization", "Bearer secret-anon-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Docker-Content-Digest", "sha256:index200")
                .set_body_json(serde_json::json!({
                    "mediaType": "application/vnd.oci.image.index.v1+json",
                    "manifests": [
                        {
                            "digest": "sha256:amd64manifest",
                            "platform": { "os": "linux", "architecture": "amd64" }
                        }
                    ]
                })),
        )
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v2/org/app/manifests/sha256:amd64manifest"))
        .and(header("authorization", "Bearer secret-anon-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Docker-Content-Digest", "sha256:amd64manifest")
                .set_body_json(serde_json::json!({
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "config": { "digest": "sha256:cfg200" }
                })),
        )
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v2/org/app/blobs/sha256:cfg200"))
        .and(header("authorization", "Bearer secret-anon-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "created": "2026-12-01T10:00:00Z"
        })))
        .mount(&server)
        .await;

    let client = RegistryClient::new(Duration::from_secs(5), 4)
        .unwrap()
        .with_host_overrides(HashMap::from([("ghcr.io".to_string(), server.uri())]));
    let image = ImageRef::parse("ghcr.io/org/app:1.x").unwrap();

    let tags = client.list_tags(&image).await.expect("list paginated tags");
    assert_eq!(tags, vec!["1.0.0", "1.1.0", "2.0.0", "latest"]);

    let meta = client
        .get_tag_metadata(&image, "2.0.0")
        .await
        .expect("get tag metadata");
    assert_eq!(meta.digest, "sha256:index200");
    assert_eq!(
        meta.created_at.unwrap().to_rfc3339(),
        "2026-12-01T10:00:00+00:00"
    );
}

#[tokio::test]
async fn maps_http_403_to_ref_broken() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v2/dweidenfeld/unpackerr/tags/list"))
        .respond_with(ResponseTemplate::new(403))
        .mount(&server)
        .await;

    let client = RegistryClient::new(Duration::from_secs(5), 2)
        .unwrap()
        .with_host_overrides(HashMap::from([("ghcr.io".to_string(), server.uri())]));
    let image = ImageRef::parse("ghcr.io/dweidenfeld/unpackerr:0.x").unwrap();

    let err = client.list_tags(&image).await.unwrap_err();
    assert!(matches!(
        err,
        RegistryError::RefBroken(BrokenReason::Http403)
    ));
}

#[tokio::test]
async fn maps_http_404_and_401_and_500_appropriately() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v2/org/missing/tags/list"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v2/org/unauth/tags/list"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v2/org/flaky/tags/list"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;

    let client = RegistryClient::new(Duration::from_secs(5), 2)
        .unwrap()
        .with_host_overrides(HashMap::from([("ghcr.io".to_string(), server.uri())]));

    let missing = ImageRef::parse("ghcr.io/org/missing:1.0").unwrap();
    assert!(matches!(
        client.list_tags(&missing).await.unwrap_err(),
        RegistryError::RefBroken(BrokenReason::Http404)
    ));

    let unauth = ImageRef::parse("ghcr.io/org/unauth:1.0").unwrap();
    assert!(matches!(
        client.list_tags(&unauth).await.unwrap_err(),
        RegistryError::RefBroken(BrokenReason::Http401)
    ));

    let flaky = ImageRef::parse("ghcr.io/org/flaky:1.0").unwrap();
    assert!(matches!(
        client.list_tags(&flaky).await.unwrap_err(),
        RegistryError::Transient(_)
    ));
}

#[tokio::test]
async fn caches_single_arch_tag_metadata_across_calls() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v2/org/single/manifests/1.2.3"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Docker-Content-Digest", "sha256:single123")
                .set_body_json(serde_json::json!({
                    "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "config": { "digest": "sha256:cfgsingle" }
                })),
        )
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v2/org/single/blobs/sha256:cfgsingle"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "created": "2026-11-15T08:30:00Z"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let client = RegistryClient::new(Duration::from_secs(5), 2)
        .unwrap()
        .with_host_overrides(HashMap::from([("ghcr.io".to_string(), server.uri())]));
    let image = ImageRef::parse("ghcr.io/org/single:1.2.3").unwrap();

    let first = client.get_tag_metadata(&image, "1.2.3").await.unwrap();
    let second = client.get_tag_metadata(&image, "1.2.3").await.unwrap();
    assert_eq!(first, second);
    assert_eq!(first.digest, "sha256:single123");
    assert_eq!(
        first.created_at.unwrap().to_rfc3339(),
        "2026-11-15T08:30:00+00:00"
    );
}
