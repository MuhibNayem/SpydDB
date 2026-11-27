//! Deployment configuration and Kubernetes manifest validation tests.
//!
//! Every shipped server configuration, Kubernetes manifest, Helm values file,
//! and CRD is validated against the real `ServerFileConfig` and `operator::plan`
//! logic so broken deployment artifacts cannot ship silently.

use k8s_openapi::api::apps::v1::StatefulSet;
use kube::CustomResourceExt;
use spyd_server::ServerFileConfig;
use spyd_server::operator::{SpydDbCluster, plan};

const EXAMPLES_SERVER_JSON: &str = include_str!("../../../examples/server.json");
const DOCKER_SERVER_JSON: &str = include_str!("../../../docker/server.json.example");
const K8S_SERVER_JSON: &str = include_str!("../../../deploy/kubernetes/server.json.example");
const K8S_EXAMPLE_CLUSTER: &str = include_str!("../../../deploy/kubernetes/example-cluster.yaml");
const K8S_CRD: &str = include_str!("../../../deploy/kubernetes/crd.yaml");
const K8S_BASE_STATEFULSET: &str = include_str!("../../../deploy/kubernetes/base/statefulset.yaml");
const HELM_VALUES: &str = include_str!("../../../deploy/kubernetes/helm/spyddb/values.yaml");
const DOCKERFILE: &str = include_str!("../../../Dockerfile");

#[test]
fn shipped_server_json_examples_pass_static_validation() {
    for (name, raw) in [
        ("examples/server.json", EXAMPLES_SERVER_JSON),
        ("docker/server.json.example", DOCKER_SERVER_JSON),
        ("deploy/kubernetes/server.json.example", K8S_SERVER_JSON),
    ] {
        let config: ServerFileConfig = serde_json::from_str(raw)
            .unwrap_or_else(|error| panic!("{name} is not valid ServerFileConfig JSON: {error}"));
        config
            .validate_static()
            .unwrap_or_else(|error| panic!("{name} failed ServerFileConfig validation: {error}"));
    }
}

#[test]
fn shipped_k8s_example_cluster_plans_and_validates() {
    let cluster: SpydDbCluster = serde_yaml::from_str(K8S_EXAMPLE_CLUSTER)
        .expect("deploy/kubernetes/example-cluster.yaml must parse as SpydDbCluster");
    let planned = plan(&cluster)
        .expect("deploy/kubernetes/example-cluster.yaml must plan cleanly through operator::plan");

    let rendered_json = planned
        .secret
        .string_data
        .as_ref()
        .and_then(|data| data.get("server.json"))
        .expect("planned Secret must contain server.json");
    let config: ServerFileConfig = serde_json::from_str(rendered_json)
        .expect("rendered server.json must parse as ServerFileConfig");
    config
        .validate_static()
        .expect("rendered server.json must pass ServerFileConfig validation");

    let pod_spec = planned
        .stateful_set
        .spec
        .as_ref()
        .expect("StatefulSet spec")
        .template
        .spec
        .as_ref()
        .expect("Pod spec");
    let pod_security = pod_spec
        .security_context
        .as_ref()
        .expect("Pod securityContext");
    assert_eq!(pod_security.run_as_non_root, Some(true));
    assert_eq!(pod_security.run_as_user, Some(999));
    assert_eq!(pod_security.run_as_group, Some(999));
    assert_eq!(pod_security.fs_group, Some(999));

    let container = &pod_spec.containers[0];
    assert_eq!(
        container.command.as_deref(),
        Some(&["spyd-server".to_owned()][..])
    );
    assert_eq!(
        container.args.as_deref(),
        Some(&["--config".to_owned(), "/etc/spyddb/server.json".to_owned()][..])
    );
    let mounts = container.volume_mounts.as_ref().expect("volumeMounts");
    assert!(
        mounts
            .iter()
            .any(|mount| mount.name == "tls" && mount.mount_path == "/etc/spyd/tls")
    );
    // No volume mount may be nested inside a read-only parent volume mount
    // (runc fails with EROFS when trying to mkdir the child mountpoint).
    for parent in mounts.iter().filter(|mount| mount.read_only == Some(true)) {
        let prefix = format!("{}/", parent.mount_path.trim_end_matches('/'));
        for child in mounts {
            if child.mount_path != parent.mount_path {
                assert!(
                    !child.mount_path.starts_with(&prefix),
                    "volumeMount `{}` ({}) must not be nested inside read-only volumeMount `{}` ({})",
                    child.name,
                    child.mount_path,
                    parent.name,
                    parent.mount_path
                );
            }
        }
    }
}

#[test]
fn shipped_crd_matches_operator_type_and_uses_camel_case_print_column() {
    let generated = serde_yaml::to_string(&SpydDbCluster::crd()).expect("CRD serializes to YAML");
    assert_eq!(generated.trim(), K8S_CRD.trim());
    assert!(
        K8S_CRD.contains(".status.readyReplicas"),
        "CRD printcolumn must use camelCase .status.readyReplicas"
    );
    assert!(
        !K8S_CRD.contains(".status.ready_replicas"),
        "CRD must not contain snake_case .status.ready_replicas"
    );
}

#[test]
fn shipped_base_statefulset_and_helm_values_pin_numeric_uid_and_ipc_lock() {
    let stateful_set: StatefulSet = serde_yaml::from_str(K8S_BASE_STATEFULSET)
        .expect("deploy/kubernetes/base/statefulset.yaml must parse as StatefulSet");
    let pod_spec = stateful_set
        .spec
        .as_ref()
        .expect("StatefulSet spec")
        .template
        .spec
        .as_ref()
        .expect("Pod spec");
    let pod_security = pod_spec
        .security_context
        .as_ref()
        .expect("Pod securityContext");
    assert_eq!(pod_security.run_as_non_root, Some(true));
    assert_eq!(pod_security.run_as_user, Some(999));
    assert_eq!(pod_security.run_as_group, Some(999));
    assert_eq!(pod_security.fs_group, Some(999));

    let container_security = pod_spec.containers[0]
        .security_context
        .as_ref()
        .expect("Container securityContext");
    let added_caps = container_security
        .capabilities
        .as_ref()
        .and_then(|caps| caps.add.as_ref())
        .expect("capabilities.add");
    assert!(added_caps.iter().any(|cap| cap == "IPC_LOCK"));

    let values: serde_yaml::Value =
        serde_yaml::from_str(HELM_VALUES).expect("Helm values.yaml must parse as YAML");
    assert_eq!(values["podSecurityContext"]["runAsNonRoot"], true);
    assert_eq!(values["podSecurityContext"]["runAsUser"], 999);
    assert_eq!(values["podSecurityContext"]["runAsGroup"], 999);
    assert_eq!(values["podSecurityContext"]["fsGroup"], 999);
    let helm_caps = values["containerSecurityContext"]["capabilities"]["add"]
        .as_sequence()
        .expect("Helm capabilities.add sequence");
    assert!(
        helm_caps.iter().any(|cap| cap.as_str() == Some("IPC_LOCK")),
        "Helm values must include IPC_LOCK capability"
    );
}

#[test]
fn dockerfile_pins_numeric_user_and_splits_entrypoint_cmd() {
    assert!(
        DOCKERFILE.contains("USER 999:999"),
        "Dockerfile must use numeric USER 999:999 for Kubernetes runAsNonRoot"
    );
    assert!(
        DOCKERFILE.contains(r#"ENTRYPOINT ["spyd-server"]"#),
        "Dockerfile ENTRYPOINT must only specify the binary"
    );
    assert!(
        DOCKERFILE.contains(r#"CMD ["--config", "/etc/spyd/server.json"]"#),
        "Dockerfile CMD must supply default --config arguments"
    );
}

#[test]
fn static_validation_rejects_non_loopback_metrics_and_plaintext_non_loopback_binds() {
    let mut non_loopback_metrics: ServerFileConfig =
        serde_json::from_str(EXAMPLES_SERVER_JSON).expect("example config parses");
    non_loopback_metrics.metrics_bind = Some("0.0.0.0:9090".to_owned());
    let err = non_loopback_metrics
        .validate_static()
        .expect_err("non-loopback metrics_bind must be rejected");
    assert!(
        err.to_string().contains("loopback"),
        "unexpected error: {err}"
    );

    let mut plaintext_pgwire: ServerFileConfig =
        serde_json::from_str(EXAMPLES_SERVER_JSON).expect("example config parses");
    plaintext_pgwire.pgwire_bind = Some("0.0.0.0:5432".to_owned());
    let err = plaintext_pgwire
        .validate_static()
        .expect_err("non-loopback pgwire_bind without TLS must be rejected");
    assert!(
        err.to_string().contains("loopback"),
        "unexpected error: {err}"
    );
}

#[test]
fn static_validation_accepts_unmounted_identity_files_but_rejects_empty_paths() {
    let mut config: ServerFileConfig =
        serde_json::from_str(EXAMPLES_SERVER_JSON).expect("example config parses");
    config.identity.jwt = Some(
        serde_json::from_value(serde_json::json!({
            "issuer": "https://issuer.example.com",
            "audience": "spyddb",
            "algorithms": ["RS256"],
            "jwks_file": "/etc/spyd/jwt/jwks.json"
        }))
        .expect("jwt config deserializes"),
    );
    config
        .validate_static()
        .expect("static validation must not require container identity files on the host");

    config.identity.jwt = Some(
        serde_json::from_value(serde_json::json!({
            "issuer": "https://issuer.example.com",
            "audience": "spyddb",
            "algorithms": ["RS256"],
            "jwks_file": ""
        }))
        .expect("jwt config deserializes"),
    );
    let err = config
        .validate_static()
        .expect_err("empty identity file path must still be rejected");
    assert!(
        err.to_string().contains("cannot be empty"),
        "unexpected error: {err}"
    );
}
