use crate::config::MqttConfig;
use crate::evaluator::{BrokenRefFinding, ScanReport, TrackedTarget, UpgradeCategory, UpgradeKind};
use crate::metrics::MetricsState;
use chrono::{DateTime, Utc};
use rumqttc::{
    AsyncClient, Event, LastWill, MqttOptions, Outgoing, Packet, QoS, TlsConfiguration, Transport,
};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Mutex, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

const HUB_ID: &str = "argo_upgrade_exporter";
const EXPORTER_URL: &str = "https://github.com/craigcabrey/argo-upgrade-exporter";

#[derive(thiserror::Error, Debug)]
pub enum MqttError {
    #[error("MQTT client error: {0}")]
    Client(String),
    #[error("MQTT TLS configuration error: {0}")]
    Tls(String),
    #[error("MQTT JSON serialization error: {0}")]
    Serialize(#[from] serde_json::Error),
}

pub fn sanitize_id(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_underscore = false;

    for ch in raw.chars() {
        let lc = ch.to_ascii_lowercase();
        let valid = lc.is_ascii_lowercase() || lc.is_ascii_digit() || lc == '_' || lc == '-';
        if valid && lc != '_' {
            out.push(lc);
            prev_underscore = false;
        } else if !prev_underscore && !out.is_empty() {
            out.push('_');
            prev_underscore = true;
        }
    }

    let trimmed = out.trim_matches('_').to_string();
    if trimmed.is_empty() {
        "unknown".to_string()
    } else {
        trimmed
    }
}

pub fn fnv1a_64_hex8(parts: &[&str]) -> String {
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;

    let mut hash = FNV_OFFSET_BASIS;
    for (idx, part) in parts.iter().enumerate() {
        if idx > 0 {
            hash ^= 0u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        for &byte in part.as_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
    }

    let folded = ((hash ^ (hash >> 32)) & 0xffff_ffff) as u32;
    format!("{folded:08x}")
}

pub fn short_image_name(name: &str) -> String {
    if let Some((first, rest)) = name.split_once('/') {
        if !rest.is_empty() && (first.contains('.') || first.contains(':') || first == "localhost")
        {
            return rest.to_string();
        }
    }
    name.to_string()
}

pub fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    if max_chars <= 3 {
        return s.chars().take(max_chars).collect();
    }
    let mut out: String = s.chars().take(max_chars - 3).collect();
    out.push_str("...");
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MqttMessage {
    pub topic: String,
    pub payload: Vec<u8>,
    pub retain: bool,
}

#[derive(Clone, Debug, Default)]
pub struct HaSnapshot {
    pub messages: Vec<MqttMessage>,
    pub entity_topics: BTreeMap<String, Vec<String>>,
}

#[derive(Clone, Serialize)]
struct HaOrigin {
    name: &'static str,
    sw: &'static str,
    url: &'static str,
}

#[derive(Clone, Serialize)]
struct HaAvailability {
    topic: String,
    payload_available: &'static str,
    payload_not_available: &'static str,
}

#[derive(Clone, Serialize)]
struct HaDevice {
    identifiers: Vec<String>,
    name: String,
    manufacturer: &'static str,
    model: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sw_version: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    via_device: Option<&'static str>,
}

#[derive(Serialize)]
struct UpdateDiscovery<'a> {
    name: String,
    unique_id: String,
    state_topic: String,
    json_attributes_topic: String,
    availability: &'a [HaAvailability],
    device: &'a HaDevice,
    origin: &'a HaOrigin,
}

#[derive(Serialize)]
struct UpdateState<'a> {
    installed_version: &'a str,
    latest_version: &'a str,
    title: String,
    release_summary: String,
}

#[derive(Serialize)]
struct UpdateAttributes<'a> {
    app: &'a str,
    namespace: &'a str,
    kind: &'static str,
    name: &'a str,
    constraint: &'a str,
    category: &'static str,
    current_major: u64,
    latest_major: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    repo_url: Option<&'a str>,
}

#[derive(Serialize)]
struct BinarySensorDiscovery<'a> {
    name: &'static str,
    unique_id: String,
    device_class: &'static str,
    entity_category: &'static str,
    payload_on: &'static str,
    payload_off: &'static str,
    state_topic: String,
    json_attributes_topic: String,
    availability: &'a [HaAvailability],
    device: &'a HaDevice,
    origin: &'a HaOrigin,
}

#[derive(Serialize)]
struct BrokenRefsAttributes<'a> {
    app: &'a str,
    broken_count: usize,
    broken_refs: &'a [&'a BrokenRefFinding],
}

#[derive(Serialize)]
struct HubSensorDiscovery<'a> {
    name: &'static str,
    unique_id: String,
    entity_category: &'static str,
    state_topic: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    json_attributes_topic: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    device_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unit_of_measurement: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    state_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    icon: Option<&'static str>,
    availability: &'a [HaAvailability],
    device: &'a HaDevice,
    origin: &'a HaOrigin,
}

struct HubSensorSpec<'a> {
    object_id: &'static str,
    name: &'static str,
    device_class: Option<&'static str>,
    unit_of_measurement: Option<&'static str>,
    state_class: Option<&'static str>,
    icon: Option<&'static str>,
    state: String,
    attributes_json: Option<Vec<u8>>,
    availability: &'a [HaAvailability],
    device: &'a HaDevice,
    origin: &'a HaOrigin,
}

fn push_json_message<T: Serialize>(messages: &mut Vec<MqttMessage>, topic: String, value: &T) {
    let payload = serde_json::to_vec(value).expect("serialize HA MQTT payload");
    messages.push(MqttMessage {
        topic,
        payload,
        retain: true,
    });
}

fn app_device(app: &str, app_slug: &str) -> HaDevice {
    HaDevice {
        identifiers: vec![format!("{HUB_ID}_app_{app_slug}")],
        name: format!("Argo CD: {app}"),
        manufacturer: "Argo CD",
        model: "Application",
        sw_version: None,
        via_device: Some(HUB_ID),
    }
}

fn target_object_id(t: &TrackedTarget) -> String {
    let raw_slug = sanitize_id(&t.name);
    let capped = raw_slug
        .chars()
        .take(48)
        .collect::<String>()
        .trim_end_matches('_')
        .to_string();
    let name_slug = if capped.is_empty() {
        "unknown".to_string()
    } else {
        capped
    };
    let hash = fnv1a_64_hex8(&[&t.app, t.kind.as_str(), &t.name, &t.constraint]);
    format!("{}_{}_{}", t.kind.as_str(), name_slug, hash)
}

fn target_release_summary(t: &TrackedTarget) -> String {
    let raw = match t.upgrade_category {
        Some(UpgradeCategory::Major) => format!(
            "Major upgrade available: {} -> {} (constraint: {})",
            t.current, t.latest, t.constraint
        ),
        Some(UpgradeCategory::PinnedBehind) => format!(
            "Pinned version behind latest: {} -> {} (constraint: {})",
            t.current, t.latest, t.constraint
        ),
        None => format!("Up to date at {} (constraint: {})", t.current, t.constraint),
    };
    truncate_chars(&raw, 255)
}

fn push_hub_sensor(snapshot: &mut HaSnapshot, prefix: &str, base: &str, spec: HubSensorSpec<'_>) {
    let discovery_topic = format!("{prefix}/sensor/{HUB_ID}/{}/config", spec.object_id);
    let state_topic = format!("{base}/hub/{}/state", spec.object_id);
    let attrs_topic = spec
        .attributes_json
        .as_ref()
        .map(|_| format!("{base}/hub/{}/attributes", spec.object_id));

    let discovery = HubSensorDiscovery {
        name: spec.name,
        unique_id: format!("{HUB_ID}_hub_{}", spec.object_id),
        entity_category: "diagnostic",
        state_topic: state_topic.clone(),
        json_attributes_topic: attrs_topic.clone(),
        device_class: spec.device_class,
        unit_of_measurement: spec.unit_of_measurement,
        state_class: spec.state_class,
        icon: spec.icon,
        availability: spec.availability,
        device: spec.device,
        origin: spec.origin,
    };

    push_json_message(&mut snapshot.messages, discovery_topic.clone(), &discovery);
    snapshot.messages.push(MqttMessage {
        topic: state_topic.clone(),
        payload: spec.state.into_bytes(),
        retain: true,
    });

    let mut owned_topics = vec![discovery_topic.clone(), state_topic];
    if let (Some(topic), Some(payload)) = (attrs_topic, spec.attributes_json) {
        snapshot.messages.push(MqttMessage {
            topic: topic.clone(),
            payload,
            retain: true,
        });
        owned_topics.push(topic);
    }
    snapshot.entity_topics.insert(discovery_topic, owned_topics);
}

pub fn build_ha_snapshot(report: &ScanReport, cfg: &MqttConfig) -> HaSnapshot {
    let prefix = &cfg.discovery_prefix;
    let base = &cfg.base_topic;

    let origin = HaOrigin {
        name: "argo-upgrade-exporter",
        sw: env!("CARGO_PKG_VERSION"),
        url: EXPORTER_URL,
    };
    let availability = vec![HaAvailability {
        topic: format!("{base}/status"),
        payload_available: "online",
        payload_not_available: "offline",
    }];
    let hub_device = HaDevice {
        identifiers: vec![HUB_ID.to_string()],
        name: "Argo Upgrade Exporter".to_string(),
        manufacturer: "Argo CD",
        model: "Upgrade Exporter",
        sw_version: Some(env!("CARGO_PKG_VERSION")),
        via_device: None,
    };

    let mut snapshot = HaSnapshot::default();
    let mut app_devices: BTreeMap<String, (String, HaDevice)> = BTreeMap::new();
    let mut get_app_device = |app: &str| -> (String, HaDevice) {
        if let Some(entry) = app_devices.get(app) {
            return entry.clone();
        }
        let slug = sanitize_id(app);
        let dev = app_device(app, &slug);
        app_devices.insert(app.to_string(), (slug.clone(), dev.clone()));
        (slug, dev)
    };

    for t in &report.tracked_targets {
        let (app_slug, dev) = get_app_device(&t.app);
        let object_id = target_object_id(t);
        let discovery_topic = format!("{prefix}/update/argo_cd_{app_slug}/{object_id}/config");
        let state_topic = format!("{base}/update/{app_slug}/{object_id}/state");
        let attrs_topic = format!("{base}/update/{app_slug}/{object_id}/attributes");

        let display_name = match t.kind {
            UpgradeKind::Helm => format!("Helm: {}", t.name),
            UpgradeKind::Image => format!("Image: {}", short_image_name(&t.name)),
        };
        let discovery = UpdateDiscovery {
            name: display_name,
            unique_id: format!("{HUB_ID}_{app_slug}_{object_id}"),
            state_topic: state_topic.clone(),
            json_attributes_topic: attrs_topic.clone(),
            availability: &availability,
            device: &dev,
            origin: &origin,
        };
        let state = UpdateState {
            installed_version: &t.current,
            latest_version: &t.latest,
            title: match t.kind {
                UpgradeKind::Helm => format!("{} (Helm chart)", t.name),
                UpgradeKind::Image => t.name.clone(),
            },
            release_summary: target_release_summary(t),
        };
        let attrs = UpdateAttributes {
            app: &t.app,
            namespace: &t.namespace,
            kind: t.kind.as_str(),
            name: &t.name,
            constraint: &t.constraint,
            category: t
                .upgrade_category
                .map(|c| c.as_str())
                .unwrap_or("up_to_date"),
            current_major: t.current_major,
            latest_major: t.latest_major,
            repo_url: t.repo_url.as_deref(),
        };

        push_json_message(&mut snapshot.messages, discovery_topic.clone(), &discovery);
        push_json_message(&mut snapshot.messages, state_topic.clone(), &state);
        push_json_message(&mut snapshot.messages, attrs_topic.clone(), &attrs);

        snapshot.entity_topics.insert(
            discovery_topic.clone(),
            vec![discovery_topic, state_topic, attrs_topic],
        );
    }

    let mut broken_by_app: BTreeMap<&str, Vec<&BrokenRefFinding>> = BTreeMap::new();
    let mut diag_apps: BTreeSet<String> = report.image_updater_apps.iter().cloned().collect();
    for br in &report.broken_refs {
        diag_apps.insert(br.app.clone());
        broken_by_app.entry(br.app.as_str()).or_default().push(br);
    }

    for app in diag_apps {
        let (app_slug, dev) = get_app_device(&app);
        let discovery_topic =
            format!("{prefix}/binary_sensor/argo_cd_{app_slug}/broken_refs/config");
        let state_topic = format!("{base}/app/{app_slug}/broken_refs/state");
        let attrs_topic = format!("{base}/app/{app_slug}/broken_refs/attributes");

        let refs = broken_by_app
            .get(app.as_str())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let state_payload = if refs.is_empty() {
            b"OFF".to_vec()
        } else {
            b"ON".to_vec()
        };

        let discovery = BinarySensorDiscovery {
            name: "ImageUpdater Ref Broken",
            unique_id: format!("{HUB_ID}_{app_slug}_broken_refs"),
            device_class: "problem",
            entity_category: "diagnostic",
            payload_on: "ON",
            payload_off: "OFF",
            state_topic: state_topic.clone(),
            json_attributes_topic: attrs_topic.clone(),
            availability: &availability,
            device: &dev,
            origin: &origin,
        };
        let attrs = BrokenRefsAttributes {
            app: &app,
            broken_count: refs.len(),
            broken_refs: refs,
        };

        push_json_message(&mut snapshot.messages, discovery_topic.clone(), &discovery);
        snapshot.messages.push(MqttMessage {
            topic: state_topic.clone(),
            payload: state_payload,
            retain: true,
        });
        push_json_message(&mut snapshot.messages, attrs_topic.clone(), &attrs);

        snapshot.entity_topics.insert(
            discovery_topic.clone(),
            vec![discovery_topic, state_topic, attrs_topic],
        );
    }

    // 6 hub diagnostic sensors
    let major_count = report
        .upgrades
        .iter()
        .filter(|u| u.category == UpgradeCategory::Major)
        .count();
    let pinned_count = report
        .upgrades
        .iter()
        .filter(|u| u.category == UpgradeCategory::PinnedBehind)
        .count();
    let helm_up_count = report
        .upgrades
        .iter()
        .filter(|u| u.kind == UpgradeKind::Helm)
        .count();
    let image_up_count = report
        .upgrades
        .iter()
        .filter(|u| u.kind == UpgradeKind::Image)
        .count();

    push_hub_sensor(
        &mut snapshot,
        prefix,
        base,
        HubSensorSpec {
            object_id: "pending_upgrades",
            name: "Pending Upgrades",
            device_class: None,
            unit_of_measurement: None,
            state_class: Some("measurement"),
            icon: Some("mdi:package-up"),
            state: report.upgrades.len().to_string(),
            attributes_json: Some(
                serde_json::to_vec(&serde_json::json!({
                    "major": major_count,
                    "pinned_behind": pinned_count,
                    "helm": helm_up_count,
                    "image": image_up_count,
                }))
                .expect("serialize pending_upgrades attrs"),
            ),
            availability: &availability,
            device: &hub_device,
            origin: &origin,
        },
    );

    push_hub_sensor(
        &mut snapshot,
        prefix,
        base,
        HubSensorSpec {
            object_id: "broken_refs",
            name: "Broken ImageUpdater Refs",
            device_class: None,
            unit_of_measurement: None,
            state_class: Some("measurement"),
            icon: Some("mdi:alert-circle-outline"),
            state: report.broken_refs.len().to_string(),
            attributes_json: Some(
                serde_json::to_vec(&serde_json::json!({
                    "broken_refs": &report.broken_refs,
                }))
                .expect("serialize broken_refs attrs"),
            ),
            availability: &availability,
            device: &hub_device,
            origin: &origin,
        },
    );

    push_hub_sensor(
        &mut snapshot,
        prefix,
        base,
        HubSensorSpec {
            object_id: "tracked_targets",
            name: "Tracked Targets",
            device_class: None,
            unit_of_measurement: None,
            state_class: Some("measurement"),
            icon: Some("mdi:kubernetes"),
            state: (report.tracked_helm + report.tracked_image).to_string(),
            attributes_json: Some(
                serde_json::to_vec(&serde_json::json!({
                    "helm": report.tracked_helm,
                    "image": report.tracked_image,
                }))
                .expect("serialize tracked_targets attrs"),
            ),
            availability: &availability,
            device: &hub_device,
            origin: &origin,
        },
    );

    let last_scan_ts = DateTime::from_timestamp(report.timestamp_secs, 0)
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
        .to_rfc3339();
    push_hub_sensor(
        &mut snapshot,
        prefix,
        base,
        HubSensorSpec {
            object_id: "last_scan",
            name: "Last Scan",
            device_class: Some("timestamp"),
            unit_of_measurement: None,
            state_class: None,
            icon: None,
            state: last_scan_ts,
            attributes_json: None,
            availability: &availability,
            device: &hub_device,
            origin: &origin,
        },
    );

    push_hub_sensor(
        &mut snapshot,
        prefix,
        base,
        HubSensorSpec {
            object_id: "scan_duration",
            name: "Scan Duration",
            device_class: Some("duration"),
            unit_of_measurement: Some("s"),
            state_class: Some("measurement"),
            icon: None,
            state: format!("{:.2}", report.duration_secs),
            attributes_json: None,
            availability: &availability,
            device: &hub_device,
            origin: &origin,
        },
    );

    push_hub_sensor(
        &mut snapshot,
        prefix,
        base,
        HubSensorSpec {
            object_id: "scan_errors",
            name: "Scan Errors",
            device_class: None,
            unit_of_measurement: None,
            state_class: Some("measurement"),
            icon: Some("mdi:alert-outline"),
            state: report.errors.len().to_string(),
            attributes_json: Some(
                serde_json::to_vec(&serde_json::json!({
                    "errors": &report.errors,
                }))
                .expect("serialize scan_errors attrs"),
            ),
            availability: &availability,
            device: &hub_device,
            origin: &origin,
        },
    );

    snapshot
}

pub trait MqttTransport: Send + Sync {
    fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        retain: bool,
    ) -> impl Future<Output = Result<(), MqttError>> + Send;
}

#[derive(Clone)]
struct RumqttcTransport {
    client: AsyncClient,
}

impl MqttTransport for RumqttcTransport {
    async fn publish(
        &self,
        topic: String,
        payload: Vec<u8>,
        retain: bool,
    ) -> Result<(), MqttError> {
        self.client
            .publish(topic, QoS::AtLeastOnce, retain, payload)
            .await
            .map_err(|e| MqttError::Client(e.to_string()))
    }
}

pub struct MqttSyncEngine<T: MqttTransport> {
    cfg: MqttConfig,
    transport: T,
    published: BTreeMap<String, Vec<String>>,
    latest_report: Option<ScanReport>,
}

impl<T: MqttTransport> MqttSyncEngine<T> {
    pub fn new(cfg: MqttConfig, transport: T) -> Self {
        Self {
            cfg,
            transport,
            published: BTreeMap::new(),
            latest_report: None,
        }
    }

    pub fn published_entities(&self) -> &BTreeMap<String, Vec<String>> {
        &self.published
    }

    fn status_topic(&self) -> String {
        format!("{}/status", self.cfg.base_topic)
    }

    async fn publish_snapshot_and_prune(
        &mut self,
        snapshot: HaSnapshot,
    ) -> Result<(usize, usize), MqttError> {
        self.transport
            .publish(self.status_topic(), b"online".to_vec(), true)
            .await?;

        let message_count = snapshot.messages.len();
        for msg in snapshot.messages {
            self.transport
                .publish(msg.topic, msg.payload, msg.retain)
                .await?;
        }

        let vanished: Vec<(String, Vec<String>)> = self
            .published
            .iter()
            .filter(|(key, _)| !snapshot.entity_topics.contains_key(*key))
            .map(|(key, topics)| (key.clone(), topics.clone()))
            .collect();

        let mut pruned_count = 0usize;
        for (_key, topics) in &vanished {
            for topic in topics {
                self.transport
                    .publish(topic.clone(), Vec::new(), true)
                    .await?;
                pruned_count += 1;
            }
        }

        self.published = snapshot.entity_topics;
        Ok((message_count, pruned_count))
    }

    pub async fn publish_report(&mut self, report: &ScanReport) -> Result<(), MqttError> {
        self.latest_report = Some(report.clone());
        let snapshot = build_ha_snapshot(report, &self.cfg);
        let (messages, pruned) = self.publish_snapshot_and_prune(snapshot).await?;
        info!(messages, pruned, "published Home Assistant MQTT snapshot");
        Ok(())
    }

    pub async fn republish_latest(&mut self) -> Result<(), MqttError> {
        if let Some(report) = self.latest_report.clone() {
            let snapshot = build_ha_snapshot(&report, &self.cfg);
            let (messages, pruned) = self.publish_snapshot_and_prune(snapshot).await?;
            info!(messages, pruned, "published Home Assistant MQTT snapshot");
            Ok(())
        } else {
            self.transport
                .publish(self.status_topic(), b"online".to_vec(), true)
                .await
        }
    }

    pub async fn publish_offline(&self) -> Result<(), MqttError> {
        self.transport
            .publish(self.status_topic(), b"offline".to_vec(), true)
            .await
    }
}

fn should_resync_on_ha_status(
    ha_status_topic: &str,
    topic: &str,
    payload: &[u8],
    retain: bool,
) -> bool {
    if topic != ha_status_topic || retain {
        return false;
    }
    std::str::from_utf8(payload).map(str::trim) == Ok("online")
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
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

pub struct MqttHandle {
    client: AsyncClient,
    engine: Arc<Mutex<MqttSyncEngine<RumqttcTransport>>>,
    metrics: Arc<MetricsState>,
    stop_tx: watch::Sender<bool>,
    eventloop_task: Mutex<Option<JoinHandle<()>>>,
    resync_task: Mutex<Option<JoinHandle<()>>>,
}

impl MqttHandle {
    pub fn start(
        cfg: MqttConfig,
        metrics: Arc<MetricsState>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<Self, MqttError> {
        let mut options = MqttOptions::new(&cfg.client_id, &cfg.host, cfg.port);
        options.set_keep_alive(Duration::from_secs(30));
        options.set_clean_session(true);
        options.set_inflight(1024);
        options.set_max_packet_size(256 * 1024, 256 * 1024);
        options.set_last_will(LastWill::new(
            format!("{}/status", cfg.base_topic),
            b"offline".to_vec(),
            QoS::AtLeastOnce,
            true,
        ));

        if let Some(username) = &cfg.username {
            options.set_credentials(username, cfg.password.as_deref().unwrap_or(""));
        }

        if cfg.tls {
            let mut root_store = rustls::RootCertStore::empty();
            root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let tls_config = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| MqttError::Tls(e.to_string()))?
                .with_root_certificates(root_store)
                .with_no_client_auth();
            options.set_transport(Transport::tls_with_config(TlsConfiguration::Rustls(
                Arc::new(tls_config),
            )));
        }

        let (client, mut eventloop) = AsyncClient::new(options, 1024);
        let transport = RumqttcTransport {
            client: client.clone(),
        };
        let engine = Arc::new(Mutex::new(MqttSyncEngine::new(cfg.clone(), transport)));
        let resync_notify = Arc::new(Notify::new());
        let need_subscribe = Arc::new(AtomicBool::new(false));
        let (stop_tx, stop_rx) = watch::channel(false);

        let ha_status_topic = cfg.ha_status_topic.clone();
        let evt_notify = resync_notify.clone();
        let evt_need_subscribe = need_subscribe.clone();
        let evt_metrics = metrics.clone();
        let mut evt_shutdown = shutdown_rx.clone();
        let mut evt_stop = stop_rx.clone();

        let eventloop_task = tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            loop {
                tokio::select! {
                    _ = wait_for_shutdown(&mut evt_stop) => {
                        debug!("MQTT eventloop received stop signal");
                        break;
                    }
                    res = eventloop.poll() => {
                        match res {
                            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                                info!("MQTT connected to broker");
                                backoff = Duration::from_secs(1);
                                evt_need_subscribe.store(true, Ordering::Release);
                                evt_notify.notify_one();
                            }
                            Ok(Event::Incoming(Packet::Publish(publish))) => {
                                if should_resync_on_ha_status(
                                    &ha_status_topic,
                                    &publish.topic,
                                    publish.payload.as_ref(),
                                    publish.retain,
                                ) {
                                    info!(topic = %publish.topic, "Home Assistant came online, resyncing MQTT discovery");
                                    evt_notify.notify_one();
                                }
                            }
                            Ok(Event::Outgoing(Outgoing::Disconnect)) => {
                                debug!("MQTT disconnect packet flushed");
                                break;
                            }
                            Ok(_) => {}
                            Err(err) => {
                                warn!(error = %err, backoff_secs = backoff.as_secs(), "MQTT eventloop error");
                                evt_metrics.record_mqtt_error().await;
                                if *evt_shutdown.borrow() || *evt_stop.borrow() {
                                    break;
                                }
                                tokio::select! {
                                    _ = tokio::time::sleep(backoff) => {}
                                    _ = wait_for_shutdown(&mut evt_shutdown) => break,
                                    _ = wait_for_shutdown(&mut evt_stop) => break,
                                }
                                backoff = (backoff * 2).min(Duration::from_secs(30));
                            }
                        }
                    }
                }
            }
        });

        let resync_client = client.clone();
        let resync_engine = engine.clone();
        let resync_metrics = metrics.clone();
        let resync_need_subscribe = need_subscribe;
        let resync_ha_topic = cfg.ha_status_topic;
        let mut resync_shutdown = shutdown_rx;
        let mut resync_stop = stop_rx;

        let resync_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = wait_for_shutdown(&mut resync_shutdown) => break,
                    _ = wait_for_shutdown(&mut resync_stop) => break,
                    _ = resync_notify.notified() => {
                        if *resync_shutdown.borrow() || *resync_stop.borrow() {
                            break;
                        }
                        if resync_need_subscribe.swap(false, Ordering::AcqRel) {
                            if let Err(err) = resync_client.subscribe(&resync_ha_topic, QoS::AtLeastOnce).await {
                                resync_need_subscribe.store(true, Ordering::Release);
                                warn!(topic = %resync_ha_topic, error = %err, "failed to subscribe to HA status topic");
                                resync_metrics.record_mqtt_error().await;
                            }
                        }
                        let mut guard = resync_engine.lock().await;
                        if let Err(err) = guard.republish_latest().await {
                            warn!(error = %err, "failed to republish MQTT state on resync");
                            resync_metrics.record_mqtt_error().await;
                        }
                    }
                }
            }
        });

        Ok(Self {
            client,
            engine,
            metrics,
            stop_tx,
            eventloop_task: Mutex::new(Some(eventloop_task)),
            resync_task: Mutex::new(Some(resync_task)),
        })
    }

    pub async fn publish_report(&self, report: &ScanReport) {
        let mut guard = self.engine.lock().await;
        if let Err(err) = guard.publish_report(report).await {
            warn!(error = %err, "failed to publish scan report to MQTT");
            self.metrics.record_mqtt_error().await;
        }
    }

    pub async fn shutdown(&self) {
        let offline_res = tokio::time::timeout(Duration::from_secs(3), async {
            let guard = self.engine.lock().await;
            guard.publish_offline().await
        })
        .await;
        if let Ok(Err(err)) = offline_res {
            warn!(error = %err, "failed to publish MQTT offline status");
        }

        let _ = tokio::time::timeout(Duration::from_secs(2), self.client.disconnect()).await;

        if let Some(mut handle) = self.eventloop_task.lock().await.take() {
            if tokio::time::timeout(Duration::from_secs(2), &mut handle)
                .await
                .is_err()
            {
                let _ = self.stop_tx.send(true);
                handle.abort();
                let _ = handle.await;
            }
        }

        let _ = self.stop_tx.send(true);

        if let Some(mut handle) = self.resync_task.lock().await.take() {
            if tokio::time::timeout(Duration::from_secs(1), &mut handle)
                .await
                .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_id_normalizes_and_falls_back() {
        assert_eq!(sanitize_id("ghcr.io/Org/App-1"), "ghcr_io_org_app-1");
        assert_eq!(sanitize_id("___foo___bar___"), "foo_bar");
        assert_eq!(sanitize_id("///..."), "unknown");
        assert_eq!(sanitize_id(""), "unknown");
    }

    #[test]
    fn fnv1a_64_hex8_is_deterministic_and_separates_parts() {
        let a = fnv1a_64_hex8(&["app", "helm", "chart", "1.0.0"]);
        let b = fnv1a_64_hex8(&["app", "helm", "chart", "1.0.0"]);
        let c = fnv1a_64_hex8(&["apphelm", "chart", "1.0.0"]);
        assert_eq!(a.len(), 8);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn short_image_name_strips_registry_only() {
        assert_eq!(
            short_image_name("ghcr.io/immich-app/immich-server"),
            "immich-app/immich-server"
        );
        assert_eq!(short_image_name("localhost:5000/my/app"), "my/app");
        assert_eq!(short_image_name("localhost/app"), "app");
        assert_eq!(short_image_name("library/nginx"), "library/nginx");
        assert_eq!(short_image_name("nginx"), "nginx");
    }

    #[test]
    fn truncate_chars_respects_utf8_boundaries() {
        assert_eq!(truncate_chars("hello", 10), "hello");
        assert_eq!(truncate_chars("hello world", 8), "hello...");
        assert_eq!(truncate_chars("héllo🚀world", 8), "héllo...");
        assert_eq!(truncate_chars("abcdef", 3), "abc");
    }

    #[test]
    fn ha_status_resync_ignores_retained_and_non_online_messages() {
        let topic = "homeassistant/status";
        assert!(should_resync_on_ha_status(topic, topic, b"online", false));
        assert!(should_resync_on_ha_status(topic, topic, b"online\n", false));
        assert!(!should_resync_on_ha_status(topic, topic, b"online", true));
        assert!(!should_resync_on_ha_status(topic, topic, b"offline", false));
        assert!(!should_resync_on_ha_status(
            topic,
            "other/topic",
            b"online",
            false
        ));
    }
}
