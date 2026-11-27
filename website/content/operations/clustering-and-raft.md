# Multi-Raft Consensus, Sharding, 2PC, CCS & CCR

Scale SpydDB horizontally with **Multi-Raft consensus groups**, **hash/range sharding**, online shard splitting & rebalancing, distributed **two-phase commit (`2PC`)**, **Cross-Cluster Search (CCS)**, **Cross-Cluster Replication (CCR)**, and cross-site Disaster Recovery workflows.

## 1. Configuring a Multi-Node Raft Cluster

Configure the `raft` block in `server.json` on each voter node using mutual-TLS peer transport and optional SHA-256 certificate pinning:

```json
{
  "raft": {
    "id": 1,
    "cluster_id": "prod-us-east-1",
    "voters": [1, 2, 3],
    "peer_bind": "10.0.1.11:7000",
    "certificate": "/etc/spyd/tls/node1.crt",
    "private_key": "/etc/spyd/tls/node1.key",
    "client_ca": "/etc/spyd/tls/ca.crt",
    "tick_millis": 100,
    "request_timeout_millis": 5000,
    "peers": [
      { "id": 1, "address": "10.0.1.11:7000", "server_name": "node1.spyd.internal", "certificate_pin": "sha256:..." },
      { "id": 2, "address": "10.0.1.12:7000", "server_name": "node2.spyd.internal", "certificate_pin": "sha256:..." },
      { "id": 3, "address": "10.0.1.13:7000", "server_name": "node3.spyd.internal", "certificate_pin": "sha256:..." }
    ]
  }
}
```

### Managing Dynamic Raft Groups (`GET`/`POST /v1/cluster/raft/groups`)

```sh
# List per-shard Multi-Raft groups, terms, leaders, and committed indices
curl -fsS --cacert tls/ca.crt https://localhost:8080/v1/cluster/raft/groups \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN"

# Transfer leadership cleanly before node maintenance
curl -fsS -X POST --cacert tls/ca.crt https://localhost:8080/v1/cluster/raft/groups \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action": "transfer_leadership", "group_id": 1, "node_id": 2}'
```

Supported Raft group actions: `"add_voter"`, `"remove_voter"`, `"transfer_leadership"`, `"campaign"`.

## 2. Cluster Nodes & Hash/Range Sharding

```sh
# 1. Register nodes in the cluster topology
curl -fsS -X POST --cacert tls/ca.crt https://localhost:8080/v1/cluster/nodes \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "node_id": "node-2",
    "http_url": "https://node2.spyd.internal:8080",
    "wire_addr": "node2.spyd.internal:5433",
    "role": "voter",
    "zone": "us-east-1b"
  }'

# 2. Configure hash or range sharding on a collection
curl -fsS -X POST --cacert tls/ca.crt https://localhost:8080/v1/cluster/shards \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "collection": "orders",
    "shard_key": "customer_id",
    "strategy": "hash",
    "shard_count": 8,
    "replication_factor": 3
  }'

# 3. Online zero-downtime shard split or rebalance
curl -fsS -X POST --cacert tls/ca.crt https://localhost:8080/v1/cluster/shards/rebalance \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"collection": "orders", "shard_id": 3, "to_node": "node-2"}'
```

Inspect cluster generation, coordinator leader, active migrations, nodes, shards, and remote links via `GET /v1/cluster/topology`.

## 3. Distributed Reads, Writes & Cross-Shard 2PC Transactions

- **Distributed Inserts (`POST /v1/cluster/insert`):** Routes each row automatically by `shard_key`, supports configurable `write_concern` (`"one"`, `"quorum"`, `"all"`), and executes cross-shard atomic batches using two-phase commit when `"atomic": true`.
- **Scatter/Gather Queries (`POST /v1/cluster/query`):** Prunes candidate shards via predicate analysis (`==`, `in`, `<`, `<=`, `>`, `>=`, `between`), executes partial aggregates (`count`, `sum`, `min`, `max`, weighted `avg`) in parallel across shards, and performs global `sort` / `skip` / `take`.
- **Distributed Two-Phase Commit (`POST /v1/cluster/tx` & `/v1/cluster/tx/{prepare,commit,abort,forget,recover}`):** Durable replicated coordinator log enabling atomic multi-shard transactions and deterministic standby recovery.

## 4. Cross-Cluster Search (CCS) & Cross-Cluster Replication (CCR)

Link remote clusters (with multiple HA seed URLs and TLS) for global search and asynchronous/continuous bidirectional replication:

```sh
# 1. Define a remote cluster link
curl -fsS -X POST --cacert tls/ca.crt https://localhost:8080/v1/cluster/links \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "eu-west",
    "seed_urls": ["https://eu-1.spyd.internal:8080", "https://eu-2.spyd.internal:8080"],
    "auth_token": "'"$EU_LINK_TOKEN"'"
  }'

# 2. Query remote cluster collections seamlessly (inline cluster prefix or `clusters` array)
curl -fsS -X POST --cacert tls/ca.crt https://localhost:8080/v1/cluster/query \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "orders | where status == \"paid\" | agg count() as n, sum(total) as rev",
    "clusters": ["local", "eu-west"]
  }'

# 3. Create Continuous Cross-Cluster Replication (CCR) subscription
curl -fsS -X POST --cacert tls/ca.crt https://localhost:8080/v1/cluster/ccr \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "replicate-orders-from-eu",
    "link_name": "eu-west",
    "remote_collection": "orders",
    "local_collection": "orders_eu_replica",
    "bootstrap_existing": true,
    "auto_create_schema": true,
    "conflict_policy": "lww"
  }'
```

Inspect conflict logs via `GET /v1/cluster/ccr/conflicts`, manually sync with `POST /v1/cluster/ccr/sync`, and execute non-disruptive Disaster Recovery validation drills via `POST /v1/cluster/dr/drill`, `failover`, and `failback`.
