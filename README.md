# argo-upgrade-exporter

Read-only Rust Prometheus exporter and CLI auditor for Argo CD Helm chart and `argocd-image-updater` container image drift.

## Usage

### One-Shot Audit (`--once`)

```bash
cargo run -- --once
cargo run -- --once --format json
```

### Daemon Mode

```bash
cargo run -- --listen-addr 0.0.0.0:9108 --interval 12h --argo-namespace argo-cd
```

Endpoints:
- `GET /metrics` — Prometheus OpenMetrics exposition
- `GET /healthz` — Liveness probe (`200 OK`)
- `GET /readyz` — Readiness probe (`503` until first scan completes, `200` thereafter)

### Home Assistant MQTT Discovery (Optional)

In daemon mode, setting `--mqtt-host` / `MQTT_HOST` enables Home Assistant MQTT Auto-Discovery:

- **Per-target `update` entities**: All tracked Helm charts and semver `ImageUpdater` images (read-only, no `command_topic`). Up-to-date targets report `installed_version == latest_version`; blocked `major` or `pinned_behind` upgrades report the pending `latest_version` and `release_summary`.
- **Per-app `binary_sensor` entities**: `ImageUpdater Ref Broken` (`device_class: problem`, `entity_category: diagnostic`) grouped under per-app devices linked via `via_device` to the `Argo Upgrade Exporter` hub device.
- **Hub diagnostic `sensor` entities**: Pending upgrades, broken refs, tracked targets, last scan timestamp, scan duration, and scan errors.
- **Resilience**: LWT availability on `<base_topic>/status` (`online`/`offline`), automatic republish on broker reconnect or Home Assistant birth (`homeassistant/status`), and empty-payload pruning when apps/targets are removed.

Environment variables: `MQTT_HOST`, `MQTT_PORT` (`1883`), `MQTT_TLS` (`false`), `MQTT_USERNAME`, `MQTT_PASSWORD`, `MQTT_CLIENT_ID` (`argo-upgrade-exporter`), `MQTT_DISCOVERY_PREFIX` (`homeassistant`), `MQTT_BASE_TOPIC` (`argo_upgrade_exporter`), `MQTT_HA_STATUS_TOPIC` (`homeassistant/status`).

## Container Image & CI/CD

Multi-arch container images (`linux/amd64`, `linux/arm64`) are built natively and published to GitHub Container Registry via [`.github/workflows/build.yaml`](.github/workflows/build.yaml) on every push to `main` and `v*` tag:

```bash
docker pull ghcr.io/craigcabrey/argo-upgrade-exporter:latest
```

To build locally with Buildx:

```bash
docker buildx build --platform linux/amd64,linux/arm64 -t ghcr.io/craigcabrey/argo-upgrade-exporter:latest .
```

## Kubernetes Deployment (`deploy/`)

Drop-in manifests for `craigcabrey/cluster-config`:
- `deploy/rbac.yaml` — Read-only `ServiceAccount`, `ClusterRole`, and `ClusterRoleBinding` in `monitoring`
- `deploy/values.yaml` — `bjw-s-labs/app-template` (`5.4.0`) values
- `deploy/servicemonitor.yaml` — `ServiceMonitor` scraping `/metrics` every `60s`
- `deploy/prometheusrule.yaml` — `PrometheusRule` alerts routed to `telegram-low`
- `deploy/alertmanager-route-snippet.yaml` — Alertmanager route snippet for `apps/prod/kube-prometheus-stack/values.yaml`
