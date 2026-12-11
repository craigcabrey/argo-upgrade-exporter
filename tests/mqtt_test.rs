use argo_upgrade_exporter::config::{Config, MqttConfig};
use argo_upgrade_exporter::evaluator::{ScanReport, Scanner};
use argo_upgrade_exporter::helm::HelmClient;
use argo_upgrade_exporter::k8s::{
    DiscoveryResult, HelmTarget, ImageTarget, K8sDiscoverer, K8sError, UpdateStrategy,
};
use argo_upgrade_exporter::metrics::MetricsState;
use argo_upgrade_exporter::mqtt::{MqttError, MqttMessage, MqttSyncEngine, MqttTransport};
use argo_upgrade_exporter::registry::RegistryClient;
use clap::Parser;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

struct MutableDiscoverer {
    discovery: Arc<Mutex<DiscoveryResult>>,
}

impl K8sDiscoverer for MutableDiscoverer {
    async fn discover(&self, _argo_namespace: &str) -> Result<DiscoveryResult, K8sError> {
        Ok(self.discovery.lock().await.clone())
    }
}

#[derive(Default)]
struct MockTransportState {
    messages: Vec<MqttMessage>,
    retained: BTreeMap<String, Vec<u8>>,
    fail_on_substring: Option<String>,
}

#[derive(Clone, Default)]
struct MockTransport {
    state: Arc<Mutex<MockTransportState>>,
}

impl MockTransport {
    async fn messages(&self) -> Vec<MqttMessage> {
        self.state.lock().await.messages.clone()
    }

    async fn clear_messages(&self) {
        self.state.lock().await.messages.clear();
    }

    async fn retained(&self) -> BTreeMap<String, Vec<u8>> {
        self.state.lock().await.retained.clone()
    }

    async fn set_fail_on(&self, sub: Option<&str>) {
        self.state.lock().await.fail_on_substring = sub.map(str::to_string);
    }
}

impl MqttTransport for MockTransport {
    async fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        retain: bool,
    ) -> Result<(), MqttError> {
        let mut guard = self.state.lock().await;
        if let Some(sub) = &guard.fail_on_substring {
            if topic.contains(sub) {
                return Err(MqttError::Client(format!("injected failure on {topic}")));
            }
        }
        if retain {
            guard.retained.insert(topic.clone(), payload.clone());
        }
        guard.messages.push(MqttMessage {
            topic,
            payload,
            retain,
        });
        Ok(())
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
    Mock::given(method("GET"))
        .and(path(format!("/v2/{repo_path}/manifests/{tag}")))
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
        .and(path(format!("/v2/{repo_path}/blobs/{cfg_digest}")))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({ "created": created })),
        )
        .mount(server)
        .await;
}

fn test_mqtt_config() -> MqttConfig {
    MqttConfig {
        host: "mqtt.local".to_string(),
        port: 1883,
        tls: false,
        username: None,
        password: None,
        client_id: "argo-upgrade-exporter".to_string(),
        discovery_prefix: "homeassistant".to_string(),
        base_topic: "argo_upgrade_exporter".to_string(),
        ha_status_topic: "homeassistant/status".to_string(),
    }
}

#[tokio::test]
async fn scanner_syncs_ha_discovery_states_pruning_and_republish() {
    let server = MockServer::start().await;

    let long_prerelease = format!("2026.2.1-rc.{}", "a".repeat(240));
    Mock::given(method("GET"))
        .and(path("/helm-repo/index.yaml"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "entries:\n  authentik:\n    - version: 2025.2.4-rc.1\n    - version: {long_prerelease}\n  traefik:\n    - version: 33.1.0\n"
        )))
        .mount(&server)
        .await;

    // Pending image upgrade: immich 1.112.0 -> 2.0.0
    Mock::given(method("GET"))
        .and(path("/v2/immich-app/immich-server/tags/list"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "tags": ["1.112.0", "2.0.0", "latest"]
        })))
        .mount(&server)
        .await;
    mount_tag(
        &server,
        "immich-app/immich-server",
        "1.112.0",
        "sha256:im1",
        "sha256:cfgim1",
        "2025-01-01T00:00:00Z",
    )
    .await;
    mount_tag(
        &server,
        "immich-app/immich-server",
        "2.0.0",
        "sha256:im2",
        "sha256:cfgim2",
        "2026-01-01T00:00:00Z",
    )
    .await;
    mount_tag(
        &server,
        "immich-app/immich-server",
        "latest",
        "sha256:im2",
        "sha256:cfgimlatest",
        "2026-01-01T00:00:00Z",
    )
    .await;

    // Up-to-date image target: sonarr 4.0.11
    Mock::given(method("GET"))
        .and(path("/v2/linuxserver/sonarr/tags/list"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "tags": ["4.0.11", "4.0.12"]
        })))
        .mount(&server)
        .await;

    // Broken image ref: missing 404
    Mock::given(method("GET"))
        .and(path("/v2/org/missing/tags/list"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;

    let initial_discovery = DiscoveryResult {
        helm_targets: vec![
            HelmTarget {
                app: "authentik".to_string(),
                namespace: "authentik".to_string(),
                repo_url: format!("{}/helm-repo", server.uri()),
                chart: "authentik".to_string(),
                target_revision: "^2025.2".to_string(),
                current_revision: Some("2025.2.4-rc.1".to_string()),
                is_oci: false,
            },
            HelmTarget {
                app: "traefik".to_string(),
                namespace: "traefik".to_string(),
                repo_url: format!("{}/helm-repo", server.uri()),
                chart: "traefik".to_string(),
                target_revision: "^33.0".to_string(),
                current_revision: Some("33.1.0".to_string()),
                is_oci: false,
            },
        ],
        image_targets: vec![
            ImageTarget {
                app: "immich".to_string(),
                namespace: "media".to_string(),
                image_name: "ghcr.io/immich-app/immich-server:^1.112".to_string(),
                repository: "ghcr.io/immich-app/immich-server".to_string(),
                constraint: "^1.112".to_string(),
                current_tag: Some("1.112.0".to_string()),
                update_strategy: UpdateStrategy::Semver,
                scaled_to_zero: false,
            },
            ImageTarget {
                app: "sonarr".to_string(),
                namespace: "media".to_string(),
                image_name: "ghcr.io/linuxserver/sonarr:4.x".to_string(),
                repository: "ghcr.io/linuxserver/sonarr".to_string(),
                constraint: "4.x".to_string(),
                current_tag: Some("4.0.11".to_string()),
                update_strategy: UpdateStrategy::Semver,
                scaled_to_zero: false,
            },
            ImageTarget {
                app: "broken-app".to_string(),
                namespace: "apps".to_string(),
                image_name: "ghcr.io/org/missing:^1.0".to_string(),
                repository: "ghcr.io/org/missing".to_string(),
                constraint: "^1.0".to_string(),
                current_tag: Some("1.0.0".to_string()),
                update_strategy: UpdateStrategy::Semver,
                scaled_to_zero: false,
            },
        ],
    };

    let discovery_state = Arc::new(Mutex::new(initial_discovery));
    let config = Config::try_parse_from(["argo-upgrade-exporter"]).unwrap();
    let helm = HelmClient::new(Duration::from_secs(5), 4).unwrap();
    let registry = RegistryClient::new(Duration::from_secs(5), 4)
        .unwrap()
        .with_host_overrides(HashMap::from([("ghcr.io".to_string(), server.uri())]));
    let metrics = Arc::new(MetricsState::new());
    let scanner = Scanner::new(
        config,
        MutableDiscoverer {
            discovery: discovery_state.clone(),
        },
        helm,
        registry,
        metrics,
    );

    let report = scanner.run_once().await.expect("initial scan succeeds");
    assert_eq!(report.tracked_targets.len(), 4);
    assert_eq!(report.upgrades.len(), 2);
    assert_eq!(report.broken_refs.len(), 1);

    let mqtt_cfg = test_mqtt_config();
    let transport = MockTransport::default();
    let mut engine = MqttSyncEngine::new(mqtt_cfg.clone(), transport.clone());
    engine
        .publish_report(&report)
        .await
        .expect("initial publish succeeds");

    let retained = transport.retained().await;
    assert_eq!(
        retained
            .get("argo_upgrade_exporter/status")
            .map(Vec::as_slice),
        Some(b"online".as_slice())
    );

    // 1. Validate all 4 update entity discovery configs and states
    let update_configs: Vec<(&String, Value)> = retained
        .iter()
        .filter(|(t, _)| t.starts_with("homeassistant/update/"))
        .map(|(t, p)| (t, serde_json::from_slice(p).unwrap()))
        .collect();
    assert_eq!(update_configs.len(), 4);

    let mut saw_authentik = false;
    let mut saw_traefik = false;
    let mut saw_immich = false;
    let mut saw_sonarr = false;

    for (_topic, cfg_json) in &update_configs {
        let obj = cfg_json.as_object().unwrap();
        assert!(obj.contains_key("unique_id"));
        assert!(obj.contains_key("availability"));
        assert!(obj.contains_key("origin"));
        assert!(!obj.contains_key("command_topic"));
        assert!(!obj.contains_key("payload_install"));
        assert_eq!(
            cfg_json["device"]["via_device"].as_str(),
            Some("argo_upgrade_exporter")
        );

        let state_topic = cfg_json["state_topic"].as_str().unwrap();
        let attrs_topic = cfg_json["json_attributes_topic"].as_str().unwrap();
        let state_json: Value = serde_json::from_slice(retained.get(state_topic).unwrap()).unwrap();
        let attrs_json: Value = serde_json::from_slice(retained.get(attrs_topic).unwrap()).unwrap();

        let summary = state_json["release_summary"].as_str().unwrap();
        assert!(
            summary.len() <= 255,
            "release_summary len {}",
            summary.len()
        );
        assert!(summary.chars().count() <= 255);

        match attrs_json["app"].as_str().unwrap() {
            "authentik" => {
                saw_authentik = true;
                assert_ne!(
                    state_json["installed_version"],
                    state_json["latest_version"]
                );
                assert_eq!(attrs_json["category"], "major");
                assert!(attrs_json["repo_url"].is_string());
            }
            "traefik" => {
                saw_traefik = true;
                assert_eq!(state_json["installed_version"], "33.1.0");
                assert_eq!(state_json["latest_version"], "33.1.0");
                assert_eq!(attrs_json["category"], "up_to_date");
            }
            "immich" => {
                saw_immich = true;
                assert_eq!(state_json["installed_version"], "1.112.0");
                assert_eq!(state_json["latest_version"], "2.0.0");
                assert_eq!(attrs_json["category"], "major");
                assert!(attrs_json.get("repo_url").is_none());
            }
            "sonarr" => {
                saw_sonarr = true;
                assert_eq!(state_json["installed_version"], "4.0.11");
                assert_eq!(state_json["latest_version"], "4.0.11");
                assert_eq!(attrs_json["category"], "up_to_date");
                assert!(attrs_json.get("repo_url").is_none());
            }
            other => panic!("unexpected app in update entity: {other}"),
        }
    }
    assert!(saw_authentik && saw_traefik && saw_immich && saw_sonarr);

    // 2. Validate binary_sensor discovery and ON/OFF states
    let broken_cfg: Value = serde_json::from_slice(
        retained
            .get("homeassistant/binary_sensor/argo_cd_broken-app/broken_refs/config")
            .unwrap(),
    )
    .unwrap();
    assert_eq!(broken_cfg["device_class"], "problem");
    assert_eq!(broken_cfg["entity_category"], "diagnostic");
    assert_eq!(
        retained
            .get("argo_upgrade_exporter/app/broken-app/broken_refs/state")
            .map(Vec::as_slice),
        Some(b"ON".as_slice())
    );
    assert_eq!(
        retained
            .get("argo_upgrade_exporter/app/immich/broken_refs/state")
            .map(Vec::as_slice),
        Some(b"OFF".as_slice())
    );
    assert_eq!(
        retained
            .get("argo_upgrade_exporter/app/sonarr/broken_refs/state")
            .map(Vec::as_slice),
        Some(b"OFF".as_slice())
    );

    // 3. Validate all 6 hub diagnostic sensors
    for sensor_id in [
        "pending_upgrades",
        "broken_refs",
        "tracked_targets",
        "last_scan",
        "scan_duration",
        "scan_errors",
    ] {
        let topic = format!("homeassistant/sensor/argo_upgrade_exporter/{sensor_id}/config");
        let cfg: Value = serde_json::from_slice(
            retained
                .get(&topic)
                .unwrap_or_else(|| panic!("missing hub sensor {topic}")),
        )
        .unwrap();
        assert_eq!(cfg["entity_category"], "diagnostic");
        assert_eq!(
            cfg["device"]["identifiers"],
            serde_json::json!(["argo_upgrade_exporter"])
        );
        let st_topic = cfg["state_topic"].as_str().unwrap();
        assert!(retained.contains_key(st_topic));
    }
    assert_eq!(
        retained
            .get("argo_upgrade_exporter/hub/pending_upgrades/state")
            .map(Vec::as_slice),
        Some(b"2".as_slice())
    );
    assert_eq!(
        retained
            .get("argo_upgrade_exporter/hub/broken_refs/state")
            .map(Vec::as_slice),
        Some(b"1".as_slice())
    );

    // Remember sonarr topics before removing sonarr
    let sonarr_update_discovery = retained
        .keys()
        .find(|t| t.starts_with("homeassistant/update/argo_cd_sonarr/"))
        .unwrap()
        .clone();
    let sonarr_update_state = serde_json::from_slice::<Value>(&retained[&sonarr_update_discovery])
        .unwrap()["state_topic"]
        .as_str()
        .unwrap()
        .to_string();
    let sonarr_update_attrs = serde_json::from_slice::<Value>(&retained[&sonarr_update_discovery])
        .unwrap()["json_attributes_topic"]
        .as_str()
        .unwrap()
        .to_string();
    let sonarr_bs_discovery =
        "homeassistant/binary_sensor/argo_cd_sonarr/broken_refs/config".to_string();
    let sonarr_bs_state = "argo_upgrade_exporter/app/sonarr/broken_refs/state".to_string();
    let sonarr_bs_attrs = "argo_upgrade_exporter/app/sonarr/broken_refs/attributes".to_string();

    // 4. Remove sonarr in a subsequent scan and verify empty retained payloads on vanished topics
    {
        let mut guard = discovery_state.lock().await;
        guard.image_targets.retain(|t| t.app != "sonarr");
    }
    transport.clear_messages().await;
    let report2 = scanner.run_once().await.expect("second scan succeeds");
    engine
        .publish_report(&report2)
        .await
        .expect("second publish succeeds");

    let msgs2 = transport.messages().await;
    for vanished_topic in [
        &sonarr_update_discovery,
        &sonarr_update_state,
        &sonarr_update_attrs,
        &sonarr_bs_discovery,
        &sonarr_bs_state,
        &sonarr_bs_attrs,
    ] {
        assert!(
            msgs2
                .iter()
                .any(|m| &m.topic == vanished_topic && m.retain && m.payload.is_empty()),
            "expected empty retained clear on vanished topic {vanished_topic}"
        );
    }

    // 5. Verify republish_latest emits "online" and all current discovery + state messages
    transport.clear_messages().await;
    engine
        .republish_latest()
        .await
        .expect("republish_latest succeeds");
    let repub_msgs = transport.messages().await;
    assert!(repub_msgs
        .iter()
        .any(|m| m.topic == "argo_upgrade_exporter/status" && m.retain && m.payload == b"online"));
    assert!(repub_msgs.iter().any(|m| m
        .topic
        .starts_with("homeassistant/update/argo_cd_authentik/")));
    assert!(repub_msgs
        .iter()
        .any(|m| m.topic == "argo_upgrade_exporter/hub/pending_upgrades/state"));
}

#[tokio::test]
async fn transient_publish_failure_records_mqtt_error_and_preserves_published_tracking() {
    let mqtt_cfg = test_mqtt_config();
    let transport = MockTransport::default();
    let metrics = Arc::new(MetricsState::new());
    let mut engine = MqttSyncEngine::new(mqtt_cfg, transport.clone());

    let report1 = ScanReport {
        image_updater_apps: vec!["alpha".to_string(), "beta".to_string()],
        tracked_image: 2,
        timestamp_secs: 1_700_000_000,
        duration_secs: 0.25,
        ..Default::default()
    };
    engine
        .publish_report(&report1)
        .await
        .expect("initial publish succeeds");
    let initial_published = engine.published_entities().clone();
    assert!(initial_published
        .contains_key("homeassistant/binary_sensor/argo_cd_beta/broken_refs/config"));

    // Next scan removes "beta", but fails transiently on publishing hub sensor
    transport.set_fail_on(Some("hub/pending_upgrades")).await;
    transport.clear_messages().await;

    let report2 = ScanReport {
        image_updater_apps: vec!["alpha".to_string()],
        tracked_image: 1,
        timestamp_secs: 1_700_000_010,
        duration_secs: 0.20,
        ..Default::default()
    };
    let err = engine.publish_report(&report2).await;
    assert!(err.is_err());
    metrics.record_mqtt_error().await;

    let openmetrics = metrics.render_openmetrics().await;
    assert!(openmetrics.contains("argo_upgrade_exporter_errors_total{source=\"mqtt\"} 1"));

    // Published tracking was NOT corrupted, and vanished "beta" was NOT pruned yet
    assert_eq!(engine.published_entities(), &initial_published);
    let failed_msgs = transport.messages().await;
    assert!(
        !failed_msgs
            .iter()
            .any(|m| m.topic.contains("argo_cd_beta") && m.payload.is_empty()),
        "must not prune vanished topics when publish fails"
    );

    // Once transient error clears, republish_latest succeeds and prunes "beta"
    transport.set_fail_on(None).await;
    transport.clear_messages().await;
    engine
        .republish_latest()
        .await
        .expect("recovery republish succeeds");
    assert!(!engine
        .published_entities()
        .contains_key("homeassistant/binary_sensor/argo_cd_beta/broken_refs/config"));
    let recovery_msgs = transport.messages().await;
    assert!(recovery_msgs.iter().any(|m| {
        m.topic == "homeassistant/binary_sensor/argo_cd_beta/broken_refs/config"
            && m.retain
            && m.payload.is_empty()
    }));
}
