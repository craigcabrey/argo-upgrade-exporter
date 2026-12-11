use argo_upgrade_exporter::evaluator::{
    BrokenRefFinding, TargetEvalResult, TargetEvaluation, TargetKey, UpgradeCategory,
    UpgradeFinding, UpgradeKind,
};
use argo_upgrade_exporter::metrics::MetricsState;
use argo_upgrade_exporter::registry::BrokenReason;
use argo_upgrade_exporter::server::{build_router, serve};
use axum::body::Body;
use axum::http::header::CONTENT_TYPE;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tower::ServiceExt;

#[tokio::test]
async fn healthz_readyz_and_metrics_follow_spec() {
    let state = Arc::new(MetricsState::new());
    let app = build_router(state.clone());

    let health_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health_resp.status(), StatusCode::OK);

    let ready_before = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready_before.status(), StatusCode::SERVICE_UNAVAILABLE);

    state
        .apply_scan_results(
            vec![
                TargetEvaluation {
                    key: TargetKey {
                        kind: UpgradeKind::Helm,
                        app: "authentik".to_string(),
                        name: "authentik".to_string(),
                        constraint: "^2025.2".to_string(),
                    },
                    kind: UpgradeKind::Helm,
                    result: TargetEvalResult::Evaluated {
                        tracked: None,
                        upgrade: Some(UpgradeFinding {
                            app: "authentik".to_string(),
                            kind: UpgradeKind::Helm,
                            name: "authentik".to_string(),
                            constraint: "^2025.2".to_string(),
                            category: UpgradeCategory::Major,
                            current: "2025.2.4".to_string(),
                            latest: "2026.2.1".to_string(),
                            current_major: 2025,
                            latest_major: 2026,
                        }),
                    },
                },
                TargetEvaluation {
                    key: TargetKey {
                        kind: UpgradeKind::Image,
                        app: "unpackerr".to_string(),
                        name: "ghcr.io/dweidenfeld/unpackerr".to_string(),
                        constraint: "0.x".to_string(),
                    },
                    kind: UpgradeKind::Image,
                    result: TargetEvalResult::Broken(BrokenRefFinding {
                        app: "unpackerr".to_string(),
                        image: "ghcr.io/dweidenfeld/unpackerr".to_string(),
                        constraint: "0.x".to_string(),
                        reason: BrokenReason::Http403,
                    }),
                },
            ],
            1,
            1,
            1.25,
            1_765_320_000,
        )
        .await;

    let ready_after = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready_after.status(), StatusCode::OK);

    let metrics_resp = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics_resp.status(), StatusCode::OK);
    assert_eq!(
        metrics_resp.headers().get(CONTENT_TYPE).unwrap(),
        "application/openmetrics-text; version=1.0.0; charset=utf-8"
    );
    let body = metrics_resp.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(body.to_vec()).unwrap();

    assert!(text.contains(
        "argo_upgrade_available{app=\"authentik\",kind=\"helm\",name=\"authentik\",constraint=\"^2025.2\",category=\"major\",current_major=\"2025\",latest_major=\"2026\"} 1"
    ));
    assert!(text.contains(
        "argo_upgrade_info{app=\"authentik\",kind=\"helm\",name=\"authentik\",constraint=\"^2025.2\",current=\"2025.2.4\",latest=\"2026.2.1\"} 1"
    ));
    assert!(text.contains(
        "argo_image_updater_ref_broken{app=\"unpackerr\",image=\"ghcr.io/dweidenfeld/unpackerr\",constraint=\"0.x\",reason=\"http_403\"} 1"
    ));
    assert!(text.contains("argo_upgrade_exporter_tracked_total{kind=\"helm\"} 1"));
    assert!(text.contains("argo_upgrade_exporter_tracked_total{kind=\"image\"} 1"));
    assert!(text.contains("argo_upgrade_exporter_scrape_duration_seconds 1.25"));
}

#[tokio::test]
async fn serve_responds_and_shuts_down_gracefully() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(MetricsState::new());
    let (tx, rx) = oneshot::channel::<()>();

    let server_task = tokio::spawn(serve(listener, state, async move {
        let _ = rx.await;
    }));

    let resp = reqwest::get(format!("http://{addr}/healthz"))
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(resp.text().await.unwrap(), "ok\n");

    let _ = tx.send(());
    server_task.await.unwrap().unwrap();
}
