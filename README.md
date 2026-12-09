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

## Multi-Arch Container Build

```bash
docker buildx build --platform linux/amd64,linux/arm64 -t argo-upgrade-exporter:latest .
```

## Kubernetes Deployment (`deploy/`)

Drop-in manifests for `craigcabrey/cluster-config`:
- `deploy/rbac.yaml` — Read-only `ServiceAccount`, `ClusterRole`, and `ClusterRoleBinding` in `monitoring`
- `deploy/values.yaml` — `bjw-s-labs/app-template` (`5.4.0`) values
- `deploy/servicemonitor.yaml` — `ServiceMonitor` scraping `/metrics` every `60s`
- `deploy/prometheusrule.yaml` — `PrometheusRule` alerts routed to `telegram-low`
- `deploy/alertmanager-route-snippet.yaml` — Alertmanager route snippet for `apps/prod/kube-prometheus-stack/values.yaml`
