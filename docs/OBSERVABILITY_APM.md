# SpydDB Observability, APM, Horizontal Sharding & Alerting Guide

SpydDB includes native OpenTelemetry (OTLP/gRPC and OTLP/HTTP) ingestion, full-stack Application Performance Monitoring (APM), distributed sharding with predicate pruning and scatter/gather aggregation, Cross-Cluster Search (CCS) / Replication (CCR), and a rule + SLO alerting engine.

---

## 1. Native OTLP Ingestion & Tail-Based Sampling

### OTLP Endpoints
- **OTLP/gRPC (HTTP/2 on `grpc_bind`)**:
  - `opentelemetry.proto.collector.trace.v1.TraceService/Export`
  - `opentelemetry.proto.collector.metrics.v1.MetricsService/Export`
  - `opentelemetry.proto.collector.logs.v1.LogsService/Export`
- **OTLP/HTTP (on `http_bind`)**:
  - `POST /v1/traces`
  - `POST /v1/metrics`
  - `POST /v1/logs`
  - Supports both `application/x-protobuf` and `application/json` (with `Content-Encoding: gzip` bounded decompression up to 64 MiB).
  - Enforces standard SpydDB bearer/JWT auth (`401` on unauthenticated calls) and fail-closed `415`/`413` checks.

### Canonical Telemetry Collections
All OTLP and APM pipelines write into structured, queryable collections with secondary & full-text indexes:
- `otel_traces` (spans + fulltext index on `operation, status_message`)
- `otel_metrics` (gauges, sums, histograms, summaries)
- `otel_logs` (severity, `trace_id`, `span_id`, `body`, attributes + fulltext index)
- `otel_service_edges` (automatic parent-to-child service & downstream DB/messaging/RPC call counts, errors, latency)
- `otel_error_groups` (normalized exception stack-trace SHA-256 fingerprints with occurrence counters & triage status `open`/`resolved`/`ignored`)
- `otel_profiles` (folded stack flamegraph profiles linked by `service` and optional `trace_id`)
- `otel_rum` (Real User Monitoring Web Vitals: `LCP`, `INP`, `CLS`, `FCP`, `TTFB`, plus frontend errors)
- `otel_synthetics_monitors` & `otel_synthetics_runs` (scheduled HTTP/HTTPS/TCP uptime probes)

### Tail-Based Sampling (`GET/PUT /v1/apm/sampling`)
Configured via `ServerConfig.tail_sampling` (`enabled`, `keep_errors`, `min_latency_ms`, `baseline_rate`, `max_buffered_traces`). Error traces and slow traces exceeding `min_latency_ms` are retained deterministically; remaining traces sample consistently per `trace_id`.

### APM Query APIs
- `GET /v1/apm/services` — RED metrics (`requests`, `errors`, `error_rate_pct`, `avg_ms`, `p50_ms`, `p95_ms`, `p99_ms`)
- `GET /v1/apm/traces` & `GET /v1/apm/traces/{trace_id}` — trace summaries, span waterfall timing (`offset_ms`, `depth`), correlated logs, and correlated profiles
- `GET /v1/apm/service-map` — nodes & directed dependency edges
- `GET /v1/apm/errors` & `POST /v1/apm/errors/{fingerprint}/status`
- `POST /v1/profiles` & `GET /v1/apm/profiles` — folded flamegraph aggregation
- `POST /v1/apm/rum` & `GET /v1/apm/rum` — p75 Web Vitals & frontend errors
- `GET/POST /v1/apm/synthetics`, `DELETE /v1/apm/synthetics/{id}`, `POST /v1/apm/synthetics/run`
- `POST /v1/apm/bootstrap` — idempotently initializes observability schema

---

## 2. Horizontal Sharding, Scatter/Gather, CCS & CCR

### Durable Shard Catalog (`SHARD_NAMESPACE = 0x04`)
Cluster node membership, hash/range shard descriptors, CCS remote cluster links, and CCR replication cursors are persisted in `StorageEngine` under namespace `0x04` inside a CRC32C-verified binary envelope (`SPYDSHD1`), failing closed on corruption or overlapping/gapped ranges.

### Cluster, HA, Multi-Raft, WAL Streaming, 2PC, CCS/CCR & DR Endpoints
- `GET /v1/cluster/topology` — cluster generation, coordinator leader, active migrations, Multi-Raft groups, cluster nodes (secrets redacted), sharded collections, CCS links with per-seed health (tokens redacted), and CCR subscriptions
- `GET /v1/cluster/catalog/sync`, `POST /v1/cluster/catalog/replicate`, `POST /v1/cluster/catalog/failover` — quorum-replicated generation-fenced `ShardCatalog` synchronization and coordinator leader failover
- `POST /v1/cluster/nodes`, `DELETE /v1/cluster/nodes/{id}`
- `POST /v1/cluster/shards` — hash or range sharding across participating nodes (`shard_key`, `shard_count`, `replication_factor`, `split_points`)
- `POST /v1/cluster/shards/split`, `POST /v1/cluster/shards/rebalance` — fenced 3-phase online migration (`DualWrite` change-stream capture -> exclusive write fence + final delta drain + catalog generation cutover -> `CleanupComplete`)
- `POST /v1/cluster/insert` — shard-key routing, write-fence retry on topology change, configurable per-shard `write_concern` (`one`, `quorum`, `all` -> `503 quorum_not_met`), and `atomic: true` multi-shard 2PC
- `GET/POST /v1/cluster/raft/groups` — independent per-shard Multi-Raft group lifecycle backed by `spyd_raft::multiraft::MultiRaftEngine`
- `POST /v1/cluster/tx`, `POST /v1/cluster/tx/{prepare,commit,abort,log,recover}` — durable replicated 2PC coordinator log under `[0x04, 0x06, tx_id_be_8]` with standby recovery
- `POST /v1/cluster/query` — AST predicate pruning (`==`, `in`, `<`, `<=`, `>`, `>=`, `between`), physical-node coalescing, parallel scatter/gather global `sort`/`skip`/`take`, distributed `group by` + `agg` partial-aggregate merging (`count`, `sum`, `min`, `max`, exact weighted `avg` via `sum/count`), and multi-seed CCS (`cluster:collection` prefix or `clusters: [...]`)
- `POST /v1/search` with `"distributed": true` or `"clusters": [...]` — multi-node / multi-seed cross-cluster BM25 scatter/gather merge
- `GET /v1/replication/wal/stream`, `GET /v1/replication/status`, `POST /v1/replication/{follow,fence,promote,lease/renew}` — HTTP WAL frame streaming without shared filesystems and lease/epoch split-brain fencing (`503 primary_fenced`, `409 split_brain_risk`)
- `GET /v1/cluster/schema/{collection}`, `POST /v1/cluster/links`, `DELETE /v1/cluster/links/{name}`, `GET/POST /v1/cluster/ccr`, `POST /v1/cluster/ccr/sync`, `GET /v1/cluster/ccr/conflicts` — multi-seed failover, automatic DDL create/alter replication, initial bootstrap + incremental change-stream CCR, bidirectional HLC LWW/`source_wins`/`target_wins` conflict resolution with `_spyd_ccr_conflicts` audit log and echo loop prevention
- `POST /v1/cluster/dr/{drill,failover,failback}` — cross-site DR verification drill, active-fenced promotion, and controlled failback

---

## 3. Alerting & SLO Engine

Configured with `_spyd_alert_channels`, `_spyd_slos`, `_spyd_alert_rules`, `_spyd_alert_events` and optional `alert_eval_interval_secs` background evaluator.

- **SLOs (`GET/POST /v1/slos`, `DELETE /v1/slos/{id}`):** Live availability & latency SLI evaluation over `otel_traces` (or custom `good_query`/`total_query`), error budget remaining percentage, and fast/slow multi-window burn rates.
- **Alert Rules (`GET/POST /v1/alerts/rules`, `DELETE /v1/alerts/rules/{id}`, `POST /v1/alerts/rules/{id}/silence`, `POST /v1/alerts/evaluate`):**
  - `spydql_threshold`: compares query metric against threshold (`gt`, `gte`, `lt`, `lte`, `eq`)
  - `ml_anomaly`: computes baseline median & `1.4826 * MAD` (with stddev/constant fallback) modified z-score
  - `slo_burn_rate`: fires when fast or slow burn rate breaches SLO thresholds
  - State machine `ok -> pending -> firing -> resolved` honoring `for_secs` and mute windows, logging every transition in `GET /v1/alerts/events`.
- **Delivery Channels (`GET/POST /v1/alerts/channels`, `DELETE /v1/alerts/channels/{id}`, `POST /v1/alerts/channels/{id}/test`):**
  - `webhook`: JSON payload + `X-SpydDB-Signature: sha256=<hex>` HMAC-SHA256 signature
  - `slack`: Slack Block Kit JSON blocks
  - `pagerduty`: PagerDuty Events API v2 (`trigger` on firing, `resolve` on recovery)
