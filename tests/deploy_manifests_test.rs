use serde_yaml::Value;
use std::fs;

#[test]
fn rbac_manifest_is_strictly_read_only_without_secrets() {
    let raw = fs::read_to_string("deploy/rbac.yaml").expect("read deploy/rbac.yaml");
    let docs: Vec<Value> = serde_yaml::Deserializer::from_str(&raw)
        .map(|d| serde::Deserialize::deserialize(d).expect("valid yaml doc"))
        .collect();
    assert_eq!(
        docs.len(),
        3,
        "ServiceAccount + ClusterRole + ClusterRoleBinding"
    );

    assert_eq!(docs[0]["kind"], "ServiceAccount");
    assert_eq!(docs[0]["metadata"]["name"], "argo-upgrade-exporter");
    assert_eq!(docs[0]["metadata"]["namespace"], "monitoring");

    let cluster_role = &docs[1];
    assert_eq!(cluster_role["kind"], "ClusterRole");
    let rules = cluster_role["rules"].as_sequence().expect("rules sequence");
    for rule in rules {
        let verbs = rule["verbs"].as_sequence().unwrap();
        for v in verbs {
            let vs = v.as_str().unwrap();
            assert!(vs == "get" || vs == "list", "unexpected verb: {vs}");
        }
        let resources = rule["resources"].as_sequence().unwrap();
        for r in resources {
            assert_ne!(
                r.as_str().unwrap(),
                "secrets",
                "secrets access is forbidden"
            );
        }
    }
}

#[test]
fn prometheusrule_and_alertmanager_match_spec_labels_and_intervals() {
    let rule_yaml: Value =
        serde_yaml::from_str(&fs::read_to_string("deploy/prometheusrule.yaml").unwrap()).unwrap();
    let rules = rule_yaml["spec"]["groups"][0]["rules"]
        .as_sequence()
        .expect("alert rules");
    assert_eq!(rules.len(), 4);
    for r in rules {
        assert_eq!(r["labels"]["notify_channel"], "telegram-low");
        assert_eq!(r["labels"]["severity"], "low");
        let expr = r["expr"].as_str().expect("rule expr string");
        assert!(
            expr.contains("max without (pod, instance)"),
            "rule {} expr must strip pod and instance: {expr}",
            r["alert"].as_str().unwrap_or("<unknown>")
        );
        assert_eq!(r["keep_firing_for"], "10m");
    }

    let route_yaml: Value = serde_yaml::from_str(
        &fs::read_to_string("deploy/alertmanager-route-snippet.yaml").unwrap(),
    )
    .unwrap();
    let route = &route_yaml.as_sequence().unwrap()[0];
    assert_eq!(route["receiver"], "telegram-low");
    assert_eq!(route["repeat_interval"], "168h");
    assert_eq!(route["continue"], false);
    assert_eq!(route["group_by"][0], "alertname");

    let values_yaml: Value =
        serde_yaml::from_str(&fs::read_to_string("deploy/values.yaml").unwrap()).unwrap();
    let container = &values_yaml["controllers"]["argo-upgrade-exporter"]["containers"]["app"];
    assert_eq!(
        container["image"]["repository"],
        "ghcr.io/craigcabrey/argo-upgrade-exporter"
    );
    assert_eq!(container["securityContext"]["runAsNonRoot"], true);
    assert_eq!(
        container["securityContext"]["allowPrivilegeEscalation"],
        false
    );
    assert_eq!(container["securityContext"]["readOnlyRootFilesystem"], true);
    assert_eq!(container["resources"]["requests"]["cpu"], "50m");
    assert_eq!(container["resources"]["requests"]["memory"], "64Mi");
    assert_eq!(container["resources"]["limits"]["cpu"], "200m");
    assert_eq!(container["resources"]["limits"]["memory"], "256Mi");
    assert_eq!(
        container["probes"]["liveness"]["spec"]["httpGet"]["path"],
        "/healthz"
    );
    assert_eq!(
        container["probes"]["readiness"]["spec"]["httpGet"]["path"],
        "/readyz"
    );
    assert_eq!(
        values_yaml["global"]["nameOverride"],
        "argo-upgrade-exporter"
    );
    assert_eq!(
        values_yaml["controllers"]["argo-upgrade-exporter"]["pod"]["automountServiceAccountToken"],
        true
    );
    assert_eq!(
        values_yaml["serviceAccount"]["argo-upgrade-exporter"]["enabled"],
        false
    );
    assert!(values_yaml["serviceAccount"]["argo-upgrade-exporter"]
        .get("name")
        .is_none());
    assert_eq!(
        values_yaml["controllers"]["argo-upgrade-exporter"]["serviceAccount"]["name"],
        "argo-upgrade-exporter"
    );
}

#[test]
fn dockerfile_and_servicemonitor_match_spec() {
    let dockerfile = fs::read_to_string("Dockerfile").expect("read Dockerfile");
    assert!(dockerfile.contains("FROM gcr.io/distroless/cc-debian12:nonroot"));
    assert!(dockerfile.contains("EXPOSE 9108"));

    let sm: Value =
        serde_yaml::from_str(&fs::read_to_string("deploy/servicemonitor.yaml").unwrap()).unwrap();
    assert_eq!(sm["kind"], "ServiceMonitor");
    assert_eq!(sm["spec"]["endpoints"][0]["port"], "metrics");
    assert_eq!(sm["spec"]["endpoints"][0]["path"], "/metrics");
}
