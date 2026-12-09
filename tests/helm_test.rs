use argo_upgrade_exporter::helm::{HelmClient, HelmError};
use std::time::Duration;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn caches_helm_index_using_etag_and_304_not_modified() {
    let server = MockServer::start().await;
    let index_yaml = r#"
apiVersion: v1
entries:
  authentik:
    - version: "2025.2.4"
      deprecated: false
    - version: "2026.2.0"
      deprecated: false
"#;

    Mock::given(method("GET"))
        .and(path("/charts/index.yaml"))
        .and(header("if-none-match", "\"v1-etag\""))
        .respond_with(ResponseTemplate::new(304))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/charts/index.yaml"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("ETag", "\"v1-etag\"")
                .set_body_string(index_yaml),
        )
        .expect(1)
        .mount(&server)
        .await;

    let client = HelmClient::new(Duration::from_secs(5), 4).unwrap();
    let repo_url = format!("{}/charts", server.uri());

    let first = client.fetch_index(&repo_url).await.expect("first fetch");
    assert_eq!(first.entries["authentik"].len(), 2);

    let second = client
        .fetch_index(&repo_url)
        .await
        .expect("second fetch via 304");
    assert_eq!(second.entries["authentik"].len(), 2);
}

#[tokio::test]
async fn returns_transient_error_on_http_500() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/broken/index.yaml"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let client = HelmClient::new(Duration::from_secs(5), 2).unwrap();
    let err = client
        .fetch_index(&format!("{}/broken", server.uri()))
        .await
        .unwrap_err();
    assert!(matches!(err, HelmError::Transient { .. }));
}

#[tokio::test]
async fn deduplicates_concurrent_fetches_for_same_repo() {
    let server = MockServer::start().await;
    let index_yaml = r#"
apiVersion: v1
entries:
  traefik:
    - version: "34.0.0"
"#;

    Mock::given(method("GET"))
        .and(path("/dedup/index.yaml"))
        .and(header("if-none-match", "\"dedup-etag\""))
        .respond_with(ResponseTemplate::new(304))
        .expect(1)
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/dedup/index.yaml"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("ETag", "\"dedup-etag\"")
                .set_body_string(index_yaml)
                .set_delay(Duration::from_millis(50)),
        )
        .expect(1)
        .mount(&server)
        .await;

    let client = HelmClient::new(Duration::from_secs(5), 4).unwrap();
    let repo_url = format!("{}/dedup/index.yaml", server.uri());

    let (r1, r2) = tokio::join!(client.fetch_index(&repo_url), client.fetch_index(&repo_url));
    assert_eq!(r1.unwrap().entries["traefik"][0].version, "34.0.0");
    assert_eq!(r2.unwrap().entries["traefik"][0].version, "34.0.0");
}

#[tokio::test]
async fn returns_transient_error_on_invalid_yaml() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/bad-yaml/index.yaml"))
        .respond_with(ResponseTemplate::new(200).set_body_string(":::not valid yaml::: ["))
        .mount(&server)
        .await;

    let client = HelmClient::new(Duration::from_secs(5), 2).unwrap();
    let err = client
        .fetch_index(&format!("{}/bad-yaml", server.uri()))
        .await
        .unwrap_err();
    assert!(matches!(err, HelmError::Transient { .. }));
}
