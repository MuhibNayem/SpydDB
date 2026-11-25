# Kubernetes deployment

This base runs one SpydDB process with a persistent volume, TLS on every
listener, HTTP health probes, a non-root read-only container, and no automatic
service-account token. It is a packaging base, not an operator: resizing,
failover, and rolling upgrades remain operator work.

## Prerequisites

- A `spyddb/server` image in a registry the cluster can pull.
- A TLS certificate and key for the service DNS name.
- A server configuration containing a real bearer token or SCRAM verifier.

## Create the namespace and secrets

```sh
kubectl create namespace spyddb
kubectl -n spyddb create secret tls spyddb-tls \
  --cert=tls.crt --key=tls.key
cp deploy/kubernetes/server.json.example server.json
# Replace the token, then:
kubectl -n spyddb create secret generic spyddb-config \
  --from-file=server.json=server.json
```

The base expects the secrets to exist before applying; otherwise the pod waits
for its config or TLS volume.

## Apply

```sh
kubectl apply -k deploy/kubernetes/base
kubectl -n spyddb rollout status statefulset/spyddb
kubectl -n spyddb get pods
```

The StatefulSet has one replica because the storage engine is single-writer.
The service is headless at `spyddb.spyddb.svc.cluster.local`; clients can use
that name or the per-pod name `spyddb-0.spyddb`.

## Helm

The chart in `deploy/kubernetes/helm/spyddb` packages the same StatefulSet.
Create the namespace and secrets first, then install:

```sh
helm lint deploy/kubernetes/helm/spyddb
helm install spyddb deploy/kubernetes/helm/spyddb \
  --namespace spyddb --create-namespace
```

Override the image, storage size, secret names, resources, or probes in a
values file:

```yaml
image:
  repository: registry.example.com/spyddb/server
  tag: "0.1.0"
persistence:
  size: 100Gi
config:
  secretName: spyddb-config
tls:
  secretName: spyddb-tls
```

`helm template` renders the manifests for review. The chart does not create the
config or TLS Secrets, and it keeps one replica because the storage engine is
single-writer.

## Operate

The HTTP and pgwire listeners use TLS on ports 8080 and 5432. SpydWire uses
TLS on 5433. The metrics listener stays on loopback inside the pod, as required
by the server configuration, so scrape it through an exec probe or a sidecar:

```sh
kubectl -n spyddb exec statefulset/spyddb -- \
  curl -fsS http://127.0.0.1:9090/metrics
```

Readiness is `/v1/health` on the HTTPS HTTP listener. A failed storage engine
or a draining process returns 503; the pod is removed from the headless service
until it recovers or is replaced.

After creating the bootstrap role, remove `bootstrap_role` from the config
secret and restart the pod. Rotate TLS or bearer credentials by replacing the
Secret and restarting the pod; the server loads them at start.

## Limits

- One replica and one PVC; no automatic failover or Raft.
- No operator, cloud marketplace listing, or managed control plane.
- The base does not include an ingress controller, certificate manager, or
  Prometheus scrape proxy.

## The operator

A Helm chart renders objects once, when it is installed. An operator watches a
resource for as long as it exists: it creates the objects the resource describes,
replaces one that was deleted, and reports the state it reached back on the
resource. That is the difference between "the file says three replicas" and "the
cluster *has* three replicas, and here is why not if it does not".

| file | what it is |
|------|------------|
| `crd.yaml` | the `SpydDbCluster` CustomResourceDefinition, generated from the code |
| `example-cluster.yaml` | one cluster, as a person applies it |

The CRD is generated rather than hand-written, and a test fails if the file and
the struct drift apart:

    cargo run -p spyd-server --example print-crd > deploy/kubernetes/crd.yaml

### What one resource becomes

One `SpydDbCluster` reconciles into three objects:

| object | what it holds |
|--------|---------------|
| `Secret` `<name>-config` | the engine configuration and the client token |
| `StatefulSet` `<name>` | one pod per replica, each with its own volume |
| `Service` `<name>` | the SpydWire port, headless so each pod is addressable |

A StatefulSet rather than a Deployment because a database needs a stable identity
per pod: `bench-0` and `bench-1` are names, not a race for whichever pod starts
first, and a restart keeps the volume it was given. A headless Service because a
database pod owns its rows — a Service that balanced across replicas would send a
client to a pod that does not hold what it asked for.

The operator owns `data_dir`, `bind_address` and `port`, because the volume and
the Service decide them; a resource that sets one is refused with a message
naming the field rather than having it silently overridden. The token goes into
the Secret and is never on the pod's command line.

### Applying it

    kubectl apply -f deploy/kubernetes/crd.yaml
    kubectl apply -f deploy/kubernetes/example-cluster.yaml
    kubectl get sdb bench -o wide

### What is tested, and what is not

`plan` is a pure function — a resource in, the objects it should produce out —
and ten tests call it directly: the objects it produces, the volume claim each
pod gets, the configuration the Secret holds, the Service's selector, two
clusters of one namespace not colliding, the shape a resource's CPU and memory
take, the four refusals, and that the same resource plans the same objects twice
so a watch does not patch the cluster forever. The shipped example and the
shipped CRD are both checked against the code.

What is **not** tested here is that a Kubernetes API server accepts the objects:
that needs a cluster. `reconcile_all` is the thin part — list, plan, apply, write
the status back — and a watch loop around it is what a deployment runs.
