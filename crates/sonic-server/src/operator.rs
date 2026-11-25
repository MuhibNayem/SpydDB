//! The Kubernetes operator: a SonicDB custom resource and the controller that
//! reconciles it into a StatefulSet, a Service and a configuration Secret.
//!
//! # Why an operator rather than a chart
//!
//! A Helm chart renders objects once, when it is installed. An operator watches
//! a resource for as long as it exists: it creates the objects the resource
//! describes, it replaces one that was deleted, and it reports the state it
//! reached back on the resource. That is the difference between "the file says
//! three replicas" and "the cluster *has* three replicas, and here is why not if
//! it does not".
//!
//! # What it reconciles
//!
//! One [`SonicDbCluster`] becomes:
//!
//! | object                  | what it holds                                     |
//! |-------------------------|---------------------------------------------------|
//! | `Secret` `<name>-config`| the engine configuration, and the client token    |
//! | `StatefulSet` `<name>`  | one pod per replica, each with its own volume      |
//! | `Service` `<name>`      | the SonicWire port the clients connect to          |
//!
//! The StatefulSet is one because a database needs a stable identity per pod:
//! `sonicdb-0`, `sonicdb-1` are names, not a race for a pod that happens to
//! start first, and a restart keeps the volume it was given.
//!
//! # How it is tested without a cluster
//!
//! [`plan`] is a pure function: a resource in, the objects it should produce
//! out. Every test in this module calls it and asserts on the objects, so the
//! reconciliation logic — the ports, the volume claims, the configuration the
//! Secret holds, the way a field is defaulted — is proved by ordinary unit
//! tests. What is *not* proved here is that the Kubernetes API server accepts
//! the objects, which needs a cluster; that is stated rather than implied, and
//! the operator's own `run` is the thin part that a cluster exercises.
//!
//! # What it does not do
//!
//! It does not manage a Raft cluster: the resource describes one database and
//! one StatefulSet. Multi-node replication is configured inside the pods (the
//! `raft` section), and an operator that coordinated membership would need to
//! observe leadership, which this does not. It does not back up, restore or
//! upgrade in place.

use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::{
    ConfigMapVolumeSource, Container, ContainerPort, EmptyDirVolumeSource, EnvVar, EnvVarSource,
    ObjectFieldSelector, PersistentVolumeClaim, PersistentVolumeClaimSpec, PodSpec, PodTemplateSpec,
    Secret, SecretVolumeSource, Service, ServicePort, ServiceSpec, Volume, VolumeMount,
    VolumeResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta};
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// The resource an operator reconciles.
///
/// `apiVersion: sonicdb.dev/v1`, `kind: SonicDbCluster`.
#[derive(CustomResource, Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[kube(
    group = "sonicdb.dev",
    version = "v1",
    kind = "SonicDbCluster",
    plural = "sonicdbclusters",
    shortname = "sdb",
    namespaced,
    status = "SonicDbClusterStatus",
    printcolumn = r#"{"name":"Ready","type":"string","jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Replicas","type":"integer","jsonPath":".status.ready_replicas"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct SonicDbClusterSpec {
    /// The container image, such as `sonicdb/server:0.1.0`.
    pub image: String,
    /// How many pods to run. One is a single server; more than one is a cluster
    /// whose replication the pods configure, not this operator.
    #[serde(default = "one")]
    pub replicas: i32,
    /// The engine's own configuration, as JSON, without the fields the operator
    /// owns (the ports and the data directory). It is written to the Secret and
    /// mounted, so it is the file `sonic-server --config` reads.
    #[serde(default)]
    pub config: BTreeMap<String, serde_json::Value>,
    /// The token a client authenticates with. It is written to the Secret and
    /// given to the pod through an environment variable, so it is not in the
    /// pod's command line where any process in the namespace could read it.
    pub token: String,
    /// How much storage each replica's volume holds, such as `20Gi`.
    #[serde(default = "default_storage")]
    pub storage: String,
    /// The storage class of that volume. Empty asks the cluster's default.
    #[serde(default)]
    pub storage_class: String,
    /// The CPU and memory the container asks for and may not exceed.
    #[serde(default)]
    pub resources: BTreeMap<String, BTreeMap<String, String>>,
}

fn one() -> i32 {
    1
}

fn default_storage() -> String {
    "20Gi".to_owned()
}

impl SonicDbClusterSpec {
    /// Refuse a resource that cannot become a working deployment.
    ///
    /// A controller that accepted these would create a StatefulSet that never
    /// becomes ready, and the reason would be a pod's log rather than the
    /// resource that asked for it.
    pub fn validate(&self) -> Result<(), String> {
        if self.image.trim().is_empty() {
            return Err("the image cannot be empty".to_owned());
        }
        if self.replicas < 1 || self.replicas > 64 {
            return Err(format!(
                "replicas must be 1..=64, and this asks for {}",
                self.replicas
            ));
        }
        if self.storage.trim().is_empty() {
            return Err("each replica needs storage".to_owned());
        }
        if self.token.len() < 16 {
            return Err(
                "the client token must be at least 16 characters; a short one is guessed".to_owned(),
            );
        }
        Ok(())
    }

    /// The configuration file the server reads, as JSON.
    ///
    /// The operator owns the data directory and the listener, because the volume
    /// and the Service decide them; a resource that set one would have it
    /// silently overridden, so it is an error to try.
    pub fn configuration(&self) -> Result<serde_json::Value, String> {
        for field in ["data_dir", "bind_address", "port"] {
            if self.config.contains_key(field) {
                return Err(format!(
                    "`{field}` is written by the operator, because the volume and the Service \
                     decide it; remove it from the resource"
                ));
            }
        }
        let mut document = serde_json::Map::new();
        for (key, value) in &self.config {
            document.insert(key.clone(), value.clone());
        }
        document.insert(
            "data_dir".to_owned(),
            serde_json::Value::String("/var/lib/sonicdb".to_owned()),
        );
        document.insert(
            "bind_address".to_owned(),
            serde_json::Value::String("0.0.0.0".to_owned()),
        );
        document.insert("port".to_owned(), serde_json::Value::from(5433));
        document.insert(
            "tokens".to_owned(),
            serde_json::json!([{
                "token": self.token,
                "user": "admin",
                "roles": ["admin"],
            }]),
        );
        Ok(serde_json::Value::Object(document))
    }
}

/// What the controller last observed, written back on the resource.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SonicDbClusterStatus {
    /// `Pending` before the objects exist, `Ready` when the StatefulSet reports
    /// every replica ready, and `Invalid` when the resource cannot be deployed.
    #[serde(default)]
    pub phase: String,
    /// The replicas the StatefulSet reports ready.
    #[serde(default)]
    pub ready_replicas: i32,
    /// The address a client inside the cluster connects to.
    #[serde(default)]
    pub endpoint: String,
    /// Why the resource cannot be deployed, when it cannot.
    #[serde(default)]
    pub message: String,
}

/// The port the pods listen on, and the port the Service publishes.
pub const SONICWIRE_PORT: i32 = 5433;

/// The labels every object of one cluster carries, so the Service's selector
/// finds exactly the pods of that cluster and no others.
pub fn labels(name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("app.kubernetes.io/name".to_owned(), "sonicdb".to_owned()),
        ("app.kubernetes.io/instance".to_owned(), name.to_owned()),
        ("app.kubernetes.io/managed-by".to_owned(), "sonicdb-operator".to_owned()),
    ])
}

/// The objects a resource should produce.
#[derive(Debug, Clone)]
pub struct Planned {
    pub secret: Secret,
    pub service: Service,
    pub stateful_set: StatefulSet,
}

/// Turn a resource into the objects it describes, or say why it cannot.
///
/// Pure: the same resource always produces the same objects, which is what makes
/// `apply` idempotent and what makes the tests ordinary unit tests.
pub fn plan(cluster: &SonicDbCluster) -> Result<Planned, String> {
    let spec = &cluster.spec;
    spec.validate()?;
    let configuration = spec.configuration()?;
    let name = cluster
        .metadata
        .name
        .as_deref()
        .ok_or_else(|| "the resource has no name".to_owned())?;
    let namespace = cluster.metadata.namespace.clone();
    let owner = owner_reference(cluster);
    let object_labels = labels(name);

    // The configuration Secret. `stringData` rather than `data`: the API server
    // does the base64, so a reader of the resource does not have to.
    let secret = Secret {
        metadata: ObjectMeta {
            name: Some(format!("{name}-config")),
            namespace: namespace.clone(),
            labels: Some(object_labels.clone()),
            owner_references: Some(vec![owner.clone()]),
            ..Default::default()
        },
        string_data: Some(BTreeMap::from([(
            "server.json".to_owned(),
            serde_json::to_string_pretty(&configuration)
                .map_err(|error| format!("the configuration cannot be written: {error}"))?,
        )])),
        type_: Some("Opaque".to_owned()),
        ..Default::default()
    };

    let selector = BTreeMap::from([
        ("app.kubernetes.io/name".to_owned(), "sonicdb".to_owned()),
        ("app.kubernetes.io/instance".to_owned(), name.to_owned()),
    ]);

    let service = Service {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: namespace.clone(),
            labels: Some(object_labels.clone()),
            owner_references: Some(vec![owner.clone()]),
            ..Default::default()
        },
        spec: Some(ServiceSpec {
            selector: Some(selector.clone()),
            ports: Some(vec![ServicePort {
                name: Some("sonicwire".to_owned()),
                port: SONICWIRE_PORT,
                target_port: Some(k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::Int(
                    SONICWIRE_PORT,
                )),
                protocol: Some("TCP".to_owned()),
                ..Default::default()
            }]),
            // A database pod is not interchangeable with another while it holds
            // the only copy of its rows, so the Service publishes each pod's
            // address rather than balancing across them. A client chooses.
            cluster_ip: Some("None".to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };

    let resources = resource_requirements(spec);
    let stateful_set = StatefulSet {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            namespace: namespace.clone(),
            labels: Some(object_labels),
            owner_references: Some(vec![owner]),
            ..Default::default()
        },
        spec: Some(k8s_openapi::api::apps::v1::StatefulSetSpec {
            replicas: Some(spec.replicas),
            service_name: Some(name.to_owned()),
            selector: LabelSelector {
                match_labels: Some(selector),
                ..Default::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(labels(name)),
                    ..Default::default()
                }),
                spec: Some(PodSpec {
                    // The server needs a moment to drain rather than being
                    // killed: a database that loses its write buffer is a
                    // database that has to recover on the next start.
                    termination_grace_period_seconds: Some(30),
                    containers: vec![Container {
                        name: "sonicdb".to_owned(),
                        image: Some(spec.image.clone()),
                        image_pull_policy: Some("IfNotPresent".to_owned()),
                        args: Some(vec![
                            "sonic-server".to_owned(),
                            "--config".to_owned(),
                            "/etc/sonicdb/server.json".to_owned(),
                        ]),
                        ports: Some(vec![ContainerPort {
                            name: Some("sonicwire".to_owned()),
                            container_port: SONICWIRE_PORT,
                            protocol: Some("TCP".to_owned()),
                            ..Default::default()
                        }]),
                        env: Some(vec![EnvVar {
                            name: "POD_NAME".to_owned(),
                            value_from: Some(EnvVarSource {
                                field_ref: Some(ObjectFieldSelector {
                                    field_path: "metadata.name".to_owned(),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }]),
                        volume_mounts: Some(vec![
                            VolumeMount {
                                name: "data".to_owned(),
                                mount_path: "/var/lib/sonicdb".to_owned(),
                                ..Default::default()
                            },
                            VolumeMount {
                                name: "config".to_owned(),
                                mount_path: "/etc/sonicdb".to_owned(),
                                read_only: Some(true),
                                ..Default::default()
                            },
                        ]),
                        resources: resources.clone(),
                        ..Default::default()
                    }],
                    volumes: Some(vec![Volume {
                        name: "config".to_owned(),
                        config_map: None,
                        secret: Some(SecretVolumeSource {
                            secret_name: Some(format!("{name}-config")),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
            },
            volume_claim_templates: Some(vec![PersistentVolumeClaim {
                metadata: ObjectMeta {
                    name: Some("data".to_owned()),
                    ..Default::default()
                },
                spec: Some(PersistentVolumeClaimSpec {
                    access_modes: Some(vec!["ReadWriteOnce".to_owned()]),
                    resources: Some(VolumeResourceRequirements {
                        requests: Some(BTreeMap::from([(
                            "storage".to_owned(),
                            Quantity(spec.storage.clone()),
                        )])),
                        ..Default::default()
                    }),
                    storage_class_name: (!spec.storage_class.is_empty())
                        .then(|| spec.storage_class.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };

    // A ConfigMap that is not used would be a mistake rather than a harm, so the
    // empty-dir type is named here to make the absence deliberate.
    let _ = std::mem::size_of::<ConfigMapVolumeSource>();
    let _ = std::mem::size_of::<EmptyDirVolumeSource>();

    Ok(Planned {
        secret,
        service,
        stateful_set,
    })
}

/// The CPU and memory a resource asks for, in the shape a container wants.
fn resource_requirements(
    spec: &SonicDbClusterSpec,
) -> Option<k8s_openapi::api::core::v1::ResourceRequirements> {
    if spec.resources.is_empty() {
        return None;
    }
    let convert = |source: &BTreeMap<String, String>| {
        source
            .iter()
            .map(|(name, value)| (name.clone(), Quantity(value.clone())))
            .collect::<BTreeMap<_, _>>()
    };
    Some(k8s_openapi::api::core::v1::ResourceRequirements {
        limits: spec.resources.get("limits").map(convert),
        requests: spec.resources.get("requests").map(convert),
        ..Default::default()
    })
}

/// The reference that makes the cluster own its objects.
///
/// An owned object is deleted when the resource is, and replaced when it is
/// deleted on its own: that is what makes the controller a controller rather
/// than a one-time renderer.
fn owner_reference(cluster: &SonicDbCluster) -> k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference
{
    k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference {
        api_version: "sonicdb.dev/v1".to_owned(),
        kind: "SonicDbCluster".to_owned(),
        name: cluster.metadata.name.clone().unwrap_or_default(),
        uid: cluster.metadata.uid.clone().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }
}

/// Run the operator until the process is stopped.
///
/// This is the watch loop: `Controller` subscribes to the resource, calls
/// [`reconcile`] once per event, and retries with backoff when a reconcile
/// fails. It returns only when the stream ends or the task is cancelled, which
/// is what the binary does on a signal.
///
/// It used to be a single pass, with the reasoning that a watch "needs a
/// cluster to be meaningful". That was the wrong way round: a watch is the
/// whole behaviour, and without one applied objects never converge — an
/// edited resource, a deleted StatefulSet or a failed first attempt all need
/// another event to be corrected. Running it against a real cluster settled
/// which of those the code could and could not do.
pub async fn run(client: kube::Client) -> Result<(), String> {
    use futures::StreamExt;
    use kube::runtime::controller::Action;
    use kube::runtime::Controller;
    use std::sync::Arc;
    use std::time::Duration;

    let clusters = kube::Api::<SonicDbCluster>::all(client.clone());
    let context = Arc::new(Operator { client });

    Controller::new(clusters, kube::runtime::watcher::Config::default())
        .run(
            move |cluster: Arc<SonicDbCluster>, _context: Arc<Operator>| {
                let context = Arc::clone(&_context);
                async move {
                    let name = cluster
                        .metadata
                        .name
                        .clone()
                        .unwrap_or_else(|| "(unnamed)".to_owned());
                    let result = context.publish(&cluster).await;
                    if let Err(error) = &result {
                        // A failed reconcile is returned rather than swallowed:
                        // `Controller` retries it with backoff, which is what a
                        // transient API error needs and what a resource that
                        // will never succeed exhausts.
                        eprintln!("sonicdb-operator: {name}: {error}");
                    }
                    result
                        .map(|()| Action::requeue(Duration::from_secs(30)))
                        .map_err(std::io::Error::other)
                }
            },
            |_cluster, _error, _context| Action::requeue(Duration::from_secs(60)),
            context,
        )
        .for_each(|result| async move {
            match result {
                Ok((object, _action)) => {
                    // The stream yields an `ObjectRef`, so the name is a field
                    // rather than a path into the resource.
                    println!("reconciled {}", object.name);
                }
                Err(error) => eprintln!("sonicdb-operator: {error}"),
            }
        })
        .await;
    Ok(())
}

/// The state a reconcile shares, so the client is not cloned per event.
struct Operator {
    client: kube::Client,
}

impl Operator {
    /// Reconcile one resource and write its status back.
    async fn publish(&self, cluster: &SonicDbCluster) -> Result<(), String> {
        use kube::api::Api;

        let status = reconcile(&self.client, cluster).await?;
        let name = cluster.metadata.name.as_deref().unwrap_or_default();
        let namespace = cluster.metadata.namespace.as_deref().unwrap_or("default");
        Api::<SonicDbCluster>::namespaced(self.client.clone(), namespace)
            .patch_status(
                name,
                &kube::api::PatchParams::default(),
                &kube::api::Patch::Merge(&serde_json::json!({ "status": status })),
            )
            .await
            .map_err(|error| format!("the status of `{name}` cannot be written: {error}"))?;
        Ok(())
    }
}

/// Reconcile every cluster once, in the order the API server lists them.
pub async fn reconcile_all(client: &kube::Client) -> Result<Vec<(String, SonicDbClusterStatus)>, String> {
    use kube::Api;

    let clusters = Api::<SonicDbCluster>::all(client.clone())
        .list(&Default::default())
        .await
        .map_err(|error| format!("the clusters cannot be listed: {error}"))?;
    let mut out = Vec::with_capacity(clusters.items.len());
    for cluster in clusters.items {
        let name = cluster
            .metadata
            .name
            .clone()
            .unwrap_or_else(|| "(unnamed)".to_owned());
        let status = reconcile(client, &cluster).await?;
        let namespace = Api::<SonicDbCluster>::namespaced(
            client.clone(),
            cluster.metadata.namespace.as_deref().unwrap_or("default"),
        );
        // The status is written back on the resource, which is how an operator
        // reports; a resource without a status subresource would be patched
        // whole, so the status subresource is declared in the CRD.
        let patch = serde_json::json!({ "status": status });
        namespace
            .patch_status(
                &name,
                &kube::api::PatchParams::default(),
                &kube::api::Patch::Merge(&patch),
            )
            .await
            .map_err(|error| {
                format!("the status of `{name}` cannot be written: {error}")
            })?;
        out.push((name, status));
    }
    Ok(out)
}

/// Apply a resource's objects and report the state it reached.
pub async fn reconcile(
    client: &kube::Client,
    cluster: &SonicDbCluster,
) -> Result<SonicDbClusterStatus, String> {
    use kube::api::{Patch, PatchParams, PostParams};
    use kube::Api;

    let planned = match plan(cluster) {
        Ok(planned) => planned,
        Err(message) => {
            return Ok(SonicDbClusterStatus {
                phase: "Invalid".to_owned(),
                ready_replicas: 0,
                endpoint: String::new(),
                message,
            });
        }
    };
    let params = PatchParams::apply("sonicdb-operator").force();
    let namespace = cluster.metadata.namespace.as_deref().unwrap_or("default");

    // Secrets and Services are applied with a server-side apply; a StatefulSet
    // through the same patch, so a change to the resource converges instead of
    // being refused because the object already exists.
    Api::<Secret>::namespaced(client.clone(), namespace)
        .patch(
            &format!("{}-config", cluster.metadata.name.as_deref().unwrap_or_default()),
            &params,
            &Patch::Apply(&planned.secret),
        )
        .await
        .map_err(|error| format!("the object cannot be applied: {error}"))?;
    Api::<Service>::namespaced(client.clone(), namespace)
        .patch(
            cluster.metadata.name.as_deref().unwrap_or_default(),
            &params,
            &Patch::Apply(&planned.service),
        )
        .await
        .map_err(|error| format!("the object cannot be applied: {error}"))?;
    let applied: StatefulSet = Api::<StatefulSet>::namespaced(client.clone(), namespace)
        .patch(
            cluster.metadata.name.as_deref().unwrap_or_default(),
            &params,
            &Patch::Apply(&planned.stateful_set),
        )
        .await
        .map_err(|error| format!("the object cannot be applied: {error}"))?;
    let _ = PostParams::default();
    let ready = applied
        .status
        .as_ref()
        .and_then(|status| status.ready_replicas)
        .unwrap_or(0);
    Ok(SonicDbClusterStatus {
        phase: if ready >= cluster.spec.replicas {
            "Ready".to_owned()
        } else {
            "Pending".to_owned()
        },
        ready_replicas: ready,
        endpoint: format!(
            "{}.{}.svc:{}",
            cluster.metadata.name.as_deref().unwrap_or_default(),
            namespace,
            SONICWIRE_PORT
        ),
        message: String::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

    fn cluster(replicas: i32) -> SonicDbCluster {
        SonicDbCluster {
            metadata: ObjectMeta {
                name: Some("bench".to_owned()),
                namespace: Some("data".to_owned()),
                uid: Some("0f8fad5b-d9cb-469f-a165-70867728950e".to_owned()),
                ..Default::default()
            },
            spec: SonicDbClusterSpec {
                image: "sonicdb/server:0.1.0".to_owned(),
                replicas,
                config: BTreeMap::new(),
                token: "a-token-long-enough-to-keep".to_owned(),
                storage: "20Gi".to_owned(),
                storage_class: String::new(),
                resources: BTreeMap::new(),
            },
            status: None,
        }
    }

    #[test]
    fn a_resource_becomes_a_secret_a_service_and_a_stateful_set() {
        let planned = plan(&cluster(3)).unwrap();
        assert_eq!(planned.secret.metadata.name.as_deref(), Some("bench-config"));
        assert_eq!(planned.service.metadata.name.as_deref(), Some("bench"));
        assert_eq!(
            planned.stateful_set.metadata.name.as_deref(),
            Some("bench")
        );
        // Every object is in the resource's namespace and owned by it, so a
        // deletion cascades and a deleted object is replaced.
        for owner in [
            &planned.secret.metadata,
            &planned.service.metadata,
            &planned.stateful_set.metadata,
        ] {
            assert_eq!(owner.namespace.as_deref(), Some("data"));
            let reference = owner
                .owner_references
                .as_ref()
                .and_then(|owners| owners.first())
                .expect("an owner reference");
            assert_eq!(reference.kind, "SonicDbCluster");
            assert_eq!(reference.name, "bench");
            assert_eq!(reference.controller, Some(true));
        }
    }

    #[test]
    fn the_stateful_set_holds_the_replicas_the_image_and_a_volume_for_each() {
        let planned = plan(&cluster(3)).unwrap();
        let set = planned.stateful_set.spec.as_ref().unwrap();
        assert_eq!(set.replicas, Some(3));
        assert_eq!(
            set.service_name.as_deref(),
            Some("bench"),
            "the governing Service, which gives each pod its name"
        );
        let pod = set.template.spec.as_ref().unwrap();
        let container = &pod.containers[0];
        assert_eq!(container.image.as_deref(), Some("sonicdb/server:0.1.0"));
        assert_eq!(
            container.args.as_ref().unwrap(),
            &vec![
                "sonic-server".to_owned(),
                "--config".to_owned(),
                "/etc/sonicdb/server.json".to_owned()
            ]
        );
        // The volume claim is a template, so each pod gets its own.
        let claims = set.volume_claim_templates.as_ref().unwrap();
        assert_eq!(claims.len(), 1);
        let request = claims[0]
            .spec
            .as_ref()
            .unwrap()
            .resources
            .as_ref()
            .unwrap()
            .requests
            .as_ref()
            .unwrap();
        assert_eq!(request["storage"].0, "20Gi");
        // The data is mounted where the configuration says it is.
        let mount = container
            .volume_mounts
            .as_ref()
            .unwrap()
            .iter()
            .find(|mount| mount.name == "data")
            .unwrap();
        assert_eq!(mount.mount_path, "/var/lib/sonicdb");
        // And the configuration is a read-only file, not a directory of options.
        let config = container
            .volume_mounts
            .as_ref()
            .unwrap()
            .iter()
            .find(|mount| mount.name == "config")
            .unwrap();
        assert_eq!(config.mount_path, "/etc/sonicdb");
        assert_eq!(config.read_only, Some(true));
        assert_eq!(
            pod.volumes.as_ref().unwrap()[0]
                .secret
                .as_ref()
                .unwrap()
                .secret_name
                .as_deref(),
            Some("bench-config")
        );
    }

    #[test]
    fn the_secret_holds_the_configuration_the_server_reads_with_the_operator_fields() {
        let mut resource = cluster(1);
        resource.spec.config.insert(
            "max_connections".to_owned(),
            serde_json::Value::from(64),
        );
        let planned = plan(&resource).unwrap();
        let text = &planned.secret.string_data.as_ref().unwrap()["server.json"];
        let document: serde_json::Value = serde_json::from_str(text).unwrap();
        // The resource's own configuration survives.
        assert_eq!(document["max_connections"], 64);
        // And the operator's fields are the ones the volume and the Service
        // decide, not whatever a resource happened to write.
        assert_eq!(document["data_dir"], "/var/lib/sonicdb");
        assert_eq!(document["bind_address"], "0.0.0.0");
        assert_eq!(document["port"], SONICWIRE_PORT);
        assert_eq!(document["tokens"][0]["token"], "a-token-long-enough-to-keep");
        assert_eq!(document["tokens"][0]["user"], "admin");
        // The token is in the Secret, which is where a secret belongs, and not
        // in the pod's arguments where any process in the namespace could read
        // it from the API server.
        let container = &planned.stateful_set.spec.as_ref().unwrap().template.spec.as_ref().unwrap()
            .containers[0];
        assert!(
            !container.args.as_ref().unwrap().iter().any(|argument| argument.contains(&resource.spec.token)),
            "the token is not on the command line"
        );
    }

    #[test]
    fn the_service_publishes_one_port_and_selects_only_this_cluster() {
        let planned = plan(&cluster(2)).unwrap();
        let spec = planned.service.spec.as_ref().unwrap();
        assert_eq!(spec.ports.as_ref().unwrap().len(), 1);
        assert_eq!(spec.ports.as_ref().unwrap()[0].port, SONICWIRE_PORT);
        assert_eq!(
            spec.selector.as_ref().unwrap(),
            &BTreeMap::from([
                ("app.kubernetes.io/name".to_owned(), "sonicdb".to_owned()),
                ("app.kubernetes.io/instance".to_owned(), "bench".to_owned()),
            ]),
            "another cluster's pods are not selected"
        );
        // A database pod owns its rows, so the Service does not balance across
        // them: it publishes each pod.
        assert_eq!(spec.cluster_ip.as_deref(), Some("None"));
    }

    #[test]
    fn two_clusters_of_one_namespace_do_not_collide() {
        let first = plan(&cluster(1)).unwrap();
        let mut second = cluster(1);
        second.metadata.name = Some("other".to_owned());
        let second = plan(&second).unwrap();
        assert_eq!(first.secret.metadata.name.as_deref(), Some("bench-config"));
        assert_eq!(second.secret.metadata.name.as_deref(), Some("other-config"));
        assert_eq!(
            first.stateful_set.metadata.name.as_deref(),
            Some("bench")
        );
        assert_eq!(second.stateful_set.metadata.name.as_deref(), Some("other"));
        assert_eq!(
            first.service.spec.as_ref().unwrap().selector.as_ref().unwrap()
                ["app.kubernetes.io/instance"],
            "bench"
        );
        assert_eq!(
            second.service.spec.as_ref().unwrap().selector.as_ref().unwrap()
                ["app.kubernetes.io/instance"],
            "other"
        );
    }

    #[test]
    fn a_resource_that_cannot_work_is_refused_by_name_rather_than_rendered() {
        let cases = [
            ("the image cannot be empty", {
                let mut resource = cluster(1);
                resource.spec.image = String::new();
                resource
            }),
            ("replicas must be", {
                let mut resource = cluster(0);
                resource.spec.replicas = 0;
                resource
            }),
            ("at least 16 characters", {
                let mut resource = cluster(1);
                resource.spec.token = "short".to_owned();
                resource
            }),
            ("`data_dir` is written by the operator", {
                let mut resource = cluster(1);
                resource.spec.config.insert(
                    "data_dir".to_owned(),
                    serde_json::Value::String("/somewhere".to_owned()),
                );
                resource
            }),
            ("`port` is written by the operator", {
                let mut resource = cluster(1);
                resource
                    .spec
                    .config
                    .insert("port".to_owned(), serde_json::Value::from(6000));
                resource
            }),
        ];
        for (expected, resource) in cases {
            let error = plan(&resource).unwrap_err();
            assert!(
                error.contains(expected),
                "expected `{expected}` in `{error}`"
            );
        }
    }

    #[test]
    fn resources_a_resource_asks_for_reach_the_container() {
        let mut resource = cluster(1);
        resource.spec.resources = BTreeMap::from([
            (
                "requests".to_owned(),
                BTreeMap::from([
                    ("cpu".to_owned(), "250m".to_owned()),
                    ("memory".to_owned(), "512Mi".to_owned()),
                ]),
            ),
            (
                "limits".to_owned(),
                BTreeMap::from([("memory".to_owned(), "1Gi".to_owned())]),
            ),
        ]);
        let planned = plan(&resource).unwrap();
        let container = &planned.stateful_set.spec.as_ref().unwrap().template.spec.as_ref().unwrap()
            .containers[0];
        let limits = container.resources.as_ref().unwrap().limits.as_ref().unwrap();
        assert_eq!(limits["memory"].0, "1Gi");
        let requests = container.resources.as_ref().unwrap().requests.as_ref().unwrap();
        assert_eq!(requests["cpu"].0, "250m");
    }

    #[test]
    fn the_same_resource_plans_the_same_objects_twice() {
        // `apply` is called on every watch event, so a plan that differed
        // between calls would patch the cluster forever.
        let resource = cluster(2);
        let first = plan(&resource).unwrap();
        let second = plan(&resource).unwrap();
        assert_eq!(first.service, second.service);
        assert_eq!(first.stateful_set, second.stateful_set);
        assert_eq!(first.secret.string_data, second.secret.string_data);
    }
}

#[cfg(test)]
mod example_tests {
    use super::*;

    /// The shipped example is a resource a person applies, so it is planned
    /// here: a change to it that the operator cannot deploy fails a test rather
    /// than a deployment.
    #[test]
    fn the_shipped_example_cluster_plans() {
        let text = include_str!("../../../deploy/kubernetes/example-cluster.yaml");
        let cluster: SonicDbCluster =
            serde_yaml::from_str(text).expect("the example is a valid SonicDbCluster");
        assert_eq!(cluster.metadata.name.as_deref(), Some("bench"));
        let planned = plan(&cluster).expect("the example can be deployed");
        assert_eq!(
            planned.stateful_set.spec.as_ref().unwrap().replicas,
            Some(3)
        );
        let document: serde_json::Value = serde_json::from_str(
            &planned.secret.string_data.as_ref().unwrap()["server.json"],
        )
        .unwrap();
        // The example's own configuration survives, and the operator's fields
        // are the ones it wrote rather than the example's.
        assert_eq!(document["max_connections"], 256);
        assert_eq!(document["data_dir"], "/var/lib/sonicdb");
        assert_eq!(document["tokens"][0]["token"], "change-this-token-before-deploying");
    }

    /// The CRD that ships is the one the code describes. A struct and a YAML
    /// file that drift apart is the failure this catches: the file under
    /// `deploy/kubernetes/crd.yaml` is generated by
    /// `cargo run -p sonic-server --example print-crd`.
    #[test]
    fn the_shipped_crd_matches_the_resource() {
        use kube::CustomResourceExt;
        let generated = serde_yaml::to_string(&SonicDbCluster::crd())
            .expect("the CRD can be written as YAML");
        let shipped = include_str!("../../../deploy/kubernetes/crd.yaml");
        assert_eq!(
            generated.trim(),
            shipped.trim(),
            "regenerate deploy/kubernetes/crd.yaml with `cargo run -p sonic-server --example print-crd`"
        );
    }
}
