# Change Streams, Lifecycles, Transforms & Pipelines

SpydDB includes an integrated durable logical change log (`logical_max_bytes`, `logical_max_age_secs`) powering five event-driven capabilities: **Change Streams**, **Data Streams & ILM**, **Scheduled Transforms**, **Kafka Ingestion Pipelines**, and **Logical Replication Slots**.

## 1. Change Streams (CDC Cursors)

Subscribe to durable committed `insert`, `update`, and `delete` events with persistent named cursors stored atomically in the catalog:

```spydql
-- 1. Register a persistent cursor tracking inserts & updates on `orders`
create change stream orders_cdc on orders kinds (insert, update)

-- 2. Read the next batch of committed events
read change stream orders_cdc limit 100

-- 3. Acknowledge processed sequence position atomically
ack change stream orders_cdc 4172

-- 4. Remove cursor when no longer needed
drop change stream if exists orders_cdc
```

### Change Event Record Shape

| Column | Type | Meaning |
|---|---|---|
| `sequence` | `u64` | Strictly monotonic global commit log position |
| `time` | `timestamp` | UTC commit timestamp |
| `kind` | `text` | `"insert"`, `"update"`, or `"delete"` |
| `collection` | `text` | Source collection name |
| `tenant` | `u64` | Physical tenant ID (or `null`) |
| `key` | `bytes` | Canonical encoded primary key bytes |
| `before` | `json` | Complete prior row mapped to current field names (`null` on insert) |
| `after` | `json` | Complete new row mapped to current field names (`null` on delete) |

If an upstream schema renames a column, `before` and `after` resolve seamlessly to the current field names.

## 2. Data Streams & Index Lifecycle Management (ILM)

Automate warm compression and age-out deletion based on each row's event-time timestamp field:

```spydql
create data stream app_logs
  on logs by ts
  stages { hot, warm after 7d, cold after 30d, delete after 90d }

drop data stream if exists app_logs
```

Validation guarantees:
- Policies must start at `hot`.
- Stage durations must strictly increase (`hot` -> `warm` -> `cold` -> `delete`).
- The target field must be a `timestamp` column.
- Lifecycle deletions execute through the normal engine write path, so downstream change streams emit real `delete` records.

Configure background tick cadence via `lifecycle_interval_secs` in `server.json`.

## 3. Scheduled Transforms

Maintain continuously updated rollup tables in `upsert` or full `replace` mode:

```spydql
create transform regional_sales
  from orders | group by region | agg sum(total) as revenue, count() as orders
  into sales_summary key region mode replace every 60s

-- Execute immediately on demand
run transform regional_sales

-- Clean up
drop transform if exists regional_sales
```

| Mode | Behavior |
|---|---|
| `upsert` | Updates or inserts rows currently produced by the source query without deleting prior rows |
| `replace` | Updates produced rows and removes stale rows in the target key space that the source no longer outputs |

Enrich transform pipelines with standard SpydQL joins (e.g., `| join regions on sales.region == regions.code`).

## 4. Ingestion Pipelines (`kafka`, `http`, `file`)

Stream records continuously from Apache Kafka topics, HTTP endpoints, or files into SpydDB collections with atomic checkpoint advancement (read -> optional SpydQL transform -> upsert into sink -> commit checkpoint):

```spydql
create pipeline if not exists ingest_orders
  from kafka "orders-topic" options (topic = "orders", group = "spyddb-ingest")
  | pick ord, body.id as id, body.label as label, cast(body.total as decimal(12, 2)) as total
  into orders_raw key id
  on error dead letter orders_dlq
  every 5s

-- Run one poll immediately on demand
run pipeline ingest_orders

drop pipeline if exists ingest_orders
```

Supported error policies (`on error`):
- `stop` — halt batch and leave checkpoint unmoved (replays safely)
- `retry` — retry batch on next tick
- `dead letter <collection>` — route malformed/failed records into a dead-letter collection without blocking good records

Configure Kafka bootstrap servers (`kafka_bootstrap`) and polling cadence (`pipeline_interval_secs`) in `server.json`.

## 5. Windowed Stream Jobs (Tumbling & Hopping Watermarks)

Run event-time **tumbling** or **hopping** (sliding) windowed aggregations continuously over any change stream, with configurable late-event tolerance (`allowed lateness`):

```spydql
-- Create source change stream
create change stream events_stream on events

-- Tumbling 1-minute event-time window with 2-minute late-arrival watermark
create stream job if not exists traffic_1m
  from stream events_stream
  window tumbling 1m by ts
  agg count() as total, avg(latency) as mean
  into metrics key window_start
  allowed lateness 2m
  every 10s

-- Sliding / hopping 5-minute window advancing every 1 minute
create stream job if not exists traffic_5m_sliding
  from stream events_stream
  window hopping 5m slide 1m by ts
  agg count() as total, max(latency) as p_max
  into metrics_sliding key window_start
  every 15s

-- Execute immediately or clean up
run stream job traffic_1m
drop stream job if exists traffic_1m
```

Set background schedule cadence via `stream_job_interval_secs` in `server.json`.

## 6. Object-Store Archives (`create archive`) & External Lake Tables

Offload historical subsets into queryable S3/MinIO object storage and read them in place without restoring:

```spydql
create archive if not exists cold_orders
  from orders
  to "s3://telemetry-archive/orders/2025"
  where placed_at < "2026-01-01T00:00:00Z"

drop archive if exists cold_orders
```

See [External Tables, Lakehouse & Connectors](/docs/external-tables-and-lakehouse) for Iceberg, Delta Lake, Hudi, Parquet, CSV, S3, and Kafka external table connectors.

## 7. Logical Replication Slots & Consistent Snapshots

For external data warehouses (Snowflake, BigQuery, ClickHouse, DuckDB, Iceberg), bootstrap from a transactionally consistent `snapshot.json` + `snapshot.ndjson` export carrying the exact global `sequence` watermark, then stream every subsequent committed row change forward without gaps or overlaps.

See [Replication & Backup](/docs/replication-and-backup) for slot lifecycle and PITR workflows.
