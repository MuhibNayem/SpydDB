# SpydDB operations runbook

This runbook covers the surfaces that exist today. It deliberately does not
pretend that automatic failover or WAL-archive recovery exist yet; those are
tracked in the architecture roadmap and must not be operated as if present.

## Health and readiness

The metrics listener is configured with `ServerConfig::metrics_bind` and must
bind to a loopback address. It serves three read-only routes:

| Route | Meaning |
|---|---|
| `GET /healthz` | The process is alive. Returns 200 until the listener stops. |
| `GET /readyz` | The server accepts new SpydWire connections. Returns 503 once draining begins. |
| `GET /metrics` | Prometheus text exposition. |

```sh
curl -fsS http://127.0.0.1:9090/healthz
curl -fsS http://127.0.0.1:9090/readyz
curl -fsS http://127.0.0.1:9090/metrics
```

Readiness is not liveness. A draining process is still alive and still
finishes in-flight work, but a load balancer must remove it from rotation.

When `http_bind` is configured, the HTTP query listener also serves
`GET /v1/health` without credentials. It returns 200 only while the server is
serving and the storage engine is serviceable, and 503 while draining or after
a storage failure. The body carries `status`, `draining`, and `storage` so an
external probe can distinguish the two conditions.

## Network allowlist

Both public query listeners and the PostgreSQL wire listener can restrict the
source addresses that may connect:

```json
{
  "network": {
    "allowed_cidrs": ["10.0.0.0/8", "2001:db8::/32", "192.0.2.7"]
  }
}
```

An empty list accepts every peer. IPv4 and IPv6 CIDRs are supported; a plain
address is treated as a single-host network. Invalid CIDRs refuse server
startup. The metrics listener remains loopback-only and is not a public
listener.

## Diagnostics reports

The engine exposes read-only operational reports through `system | stats`:

| Report | Contents |
|---|---|
| `buffer_pool` | Pool hits, misses, resident pages, and flushes. |
| `wal` | Last LSN and retained segment count. |
| `storage` | Allocated/free pages and memtable pressure. |
| `catalog` | Schema, collection, field, type, view, routine, trigger, sequence, and index counts. |
| `security` | Roles, policies, masked fields, encrypted fields, and field grants. |
| `indexes` | One row per index with its collection, kind, fields, uniqueness, and build state. |
| `partitions` | One row per collection with its placement format, partition field, bucket/range/list count, populated partitions, and row count. |
| `access` | One row per tracked page with reads, writes, last-access microseconds, and deterministic `hot`/`cold` class. The tracker is bounded to 4,096 pages and resets on restart. |
| `all` | The storage, access, catalog, and security metrics together. |
| `collection <name>` | Rows, bytes, fields, indexes, and schema version for one collection. |
| `system \| queries active` | Running statement identifiers, elapsed time, and text. |

`explain analyze <query>` also appends a `profile:` line for every planned
operator with the actual row count and inclusive elapsed time. Use it to find
the scan, join, sort, or aggregate that dominates a slow statement.

## Maintenance

The background collector applies retention and reclamation automatically. An
operator can run the same pass synchronously with `maintain`; the message
reports how many entries it collected or rewrote. Maintenance cannot run
inside a transaction, and a backup holds the exclusive side of the same lock
so a copy never catches a maintenance pass halfway through.

## Metrics

| Metric | Type | Use |
|---|---|---|
| `spyd_connections_total` | counter | Accepted connections. |
| `spyd_active_connections` | gauge | Open connections, including authenticated idle ones. |
| `spyd_authentication_failures_total` | counter | Rejected tokens. A sustained rise is a credential or attack signal. |
| `spyd_frames_rejected_total` | counter | Malformed, oversized, or checksum-failing frames. |
| `spyd_queries_total` | counter | Statements that reached execution. |
| `spyd_queries_failed_total` | counter | Statements that returned an error. |
| `spyd_queries_cancelled_total` | counter | Statements stopped by a cancellation token. |
| `spyd_bytes_in_total`, `spyd_bytes_out_total` | counter | Bytes read and written by both transports. |
| `spyd_http_requests_total` | counter | HTTP API requests served. |
| `spyd_http_requests_failed_total` | counter | HTTP API requests with a status of 400 or above. |
| `spyd_query_latency_seconds` | histogram | Execution latency, not network handshake time. |

Example alerts are packaged as Prometheus rules in
`dashboards/spyddb-alerts.yml`; `dashboards/README.md` shows the scrape and
rule-loading configuration. The examples below are the same alert conditions
without the annotations:

```yaml
- alert: SpydDBReadinessLost
  expr: up{job="spyddb"} == 0
  for: 1m

- alert: SpydDBAuthenticationFailures
  expr: increase(spyd_authentication_failures_total[5m]) > 20
  for: 5m

- alert: SpydDBQueryFailureRate
  expr: |
    sum(rate(spyd_queries_failed_total[5m]))
      /
    clamp_min(sum(rate(spyd_queries_total[5m])), 1)
      > 0.01
  for: 10m

- alert: SpydDBCancellationSpike
  expr: increase(spyd_queries_cancelled_total[10m]) > 50
  for: 10m
```

## Service objectives

These are initial operating objectives for a single-node deployment, not a
claim of distributed availability:

- **Availability:** 99.9% of successful readiness probes over a rolling 30 days.
- **Query correctness:** zero acknowledged writes lost after a process crash;
  the transaction and crash tests enforce the invariant before release.
- **Tracing:** JSON spans are emitted for each SpydWire, pgwire, and HTTP
  query on stdout when the server starts. Set `otlp_endpoint` to an OTLP/HTTP
  collector base such as `http://127.0.0.1:4318` to export metrics to
  `/v1/metrics` and query spans to `/v1/traces`. Export is best-effort and
  plain HTTP only; put a local collector beside the server when TLS is
  required. The Grafana dashboard template is in `dashboards/spyddb.json`;
  it reads the `/metrics` endpoint.
- **Latency:** 99% of local point-query statements under 10 ms and 99.9% under
  100 ms on the reference test host. Measure the `spyd_query_latency_seconds`
  histogram; the bucket bounds are 1, 5, 10, 50, 100, 500, and 1000 ms plus
  5 s.
- **Recovery:** a verified backup restores from an isolated host copy, and a
  PITR restore at or above the retention floor completes within the documented
  drill window. The isolated-host restore test measured 59.96 ms. RPO is bounded
  by the configured WAL archive interval; there is no cross-site RPO claim.

Any alert that fires without a matching runbook entry is an operational bug;
add the entry before closing the incident review.

Completed operator drills, measured commands, and the checklist are in
[OPERATOR_DRILLS.md](./OPERATOR_DRILLS.md). The crash, corruption, cancellation,
and bounded-soak matrix is in [FAULT_MATRIX.md](./FAULT_MATRIX.md).

## Graceful drain

1. Stop sending new traffic and wait for readiness to return 503.
2. Call `ServerHandle::drain()`. Both listeners stop accepting, idle
   connections close, and in-flight statements finish. An HTTP connection that
   is serving a request is allowed to complete it; an idle keep-alive one is
   closed immediately.
3. Wait for `active_requests()` to reach zero.
4. Call `ServerHandle::shutdown()` to cancel any statement that is still
   running, stop the metrics listener, and release the database.
5. Verify the process exited with the expected status and that no
   acknowledged write was lost.

Do not kill a process while a write transaction is committing; the storage
engine is atomic, but the operator loses the chance to observe the outcome.

## TLS rotation

The listeners load the certificate, private key, and optional client CA once
at start. To rotate TLS material, start a replacement listener with the new
files, shift traffic to it, then drain the old listener. `ServerHandle::reload`
rotates the credential table only; it does not replace live TLS material.
SpydWire and the HTTP API share one TLS configuration, so rotating the
certificate replaces both at the same restart.

## Logical dump and restore

`spyd-cli --embedded --dump FILE` writes a native JSON image of collection
definitions, indexes, partitions, foreign keys, exclusions, roles, views,
functions, procedures, policies, triggers, sequences, named composite types,
and typed rows. Restore it into an empty data directory with
`spyd-cli --embedded --data DIR --restore FILE`. The image is SpydDB-specific;
it is not a PostgreSQL dump. Sequence definitions and their current values are
preserved, so a restored `nextval` continues where the dump left off.

`spyd-cli --embedded --dump-sql FILE` writes a PostgreSQL-compatible textual
image: schemas, tables, columns, indexes, sequences, rows, foreign keys, and
views, with `-- spyddb:` annotations carrying SpydDB-specific details.
PostgreSQL can load the file with `psql`; `spyd-cli --restore-sql` reads it
back, including a documented subset of `pg_dump --inserts` plain SQL. Objects
or values that cannot be represented faithfully are refused before a file is
written. Full-fidelity backups should still use `--dump`.

## Bulk export

`--dump` and `--dump-sql` are images of a whole database. An **export** is the
other operation: the rows of one read-only query in a format an ordinary tool
reads. It is deliberately not a backup — it carries no catalog, so a restore
needs the collection definitions to exist first — and `--dump` remains the
full-fidelity image.

```sh
spyd-cli --embedded --data /var/lib/spyddb \
  --query 'orders | pick id, customer, total, placed_at' \
  --export /var/backups/orders.csv

spyd-cli --embedded --data /var/lib/spyddb \
  --query 'orders | pick id, customer, total, placed_at' \
  --export /var/backups/orders.ndjson.gz \
  --export-columns /var/backups/orders.columns.json
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--export FILE` | required | The file to write. |
| `--export-format csv\|json\|ndjson` | from the extension, then `csv` | The format. `jsonl` is accepted as another name for `ndjson`. |
| `--export-compress none\|gzip` | `gzip` when FILE ends in `.gz` | The compression. |
| `--export-columns FILE` | none | Write the names and declared types of the exported columns beside the export. |
| `--export-no-header` | header on | Omit the CSV header line. |
| `--export-overwrite` | refuse | Replace an existing target. |

The export runs against a data directory (`--embedded`), because it streams
rows from the executor and never holds the result set in memory; the row
ceiling that bounds a materialized statement (1,000,000 rows by default) does
not apply to it, while the query's memory budget does. A remote export is
refused: one SpydWire response carries a whole result in a single frame, so a
remote export could not stream. Use the pgwire `COPY` path below for a
server-side export, or run the CLI against the data directory.

### Formats

**CSV** is RFC 4180 quoting with the PostgreSQL `COPY ... CSV` conventions:

- One header line with the column names in query order, unless
  `--export-no-header`; then one line per row, in the same order.
- `NULL` is an unquoted empty field and an empty string is `""`, so the two are
  distinguishable. A field is quoted when it is empty or contains a comma, a
  double quote, a line feed, or a carriage return; a double quote inside a
  quoted field is doubled.
- Each value is the canonical text of the engine: `true`/`false`, exact decimal
  text (`12.30`, never a rounded float), lowercase hexadecimal for `bytes`,
  `YYYY-MM-DD` for `date`, ISO-8601 UTC for `timestamp`, the hyphenated form
  for `uuid`, the canonical text for `inet`, `cidr`, `macaddr`, `bit`, `xml`,
  and ranges, and the compact JSON text for a `json` or `hstore` value.
- A CSV file carries no type information. Write `--export-columns` beside it
  and the document records each column name and declared type in query order:
  `{"format": "spyddb-export-columns", "version": 1, "columns": [{"name":
  "id", "type": "u64"}, …]}`. That document is what a loader needs to read
  `12.30` as a decimal rather than a string.

**JSON** is one array holding one object per row; **NDJSON** is the same object
per row, one document per line, and can be consumed without holding the file.
The keys are the column names in query order. JSON has no type system beyond
its own, so values map as follows:

| Type | JSON form |
| --- | --- |
| `bool`, all integer types, `f32`, `f64`, `decimal` | A JSON number. A decimal is written from its exact mantissa and scale, never through a float. |
| `string`, `text`, `uuid`, `inet`, `cidr`, `macaddr`, `bit`, `xml`, `timestamp`, `date`, range types | A JSON string in the canonical text above. |
| `bytes` | A lowercase hexadecimal string. |
| `json`, `hstore`, a named composite | The document or object itself. |
| `vector` | An array of numbers. |
| an array type | A JSON array; a null element is `null`. |
| `geo_point` | `{"lat": …, "lng": …}`. |
| `enum` | The variant text, taken from the declared column type. |
| `NULL` | `null`. |

`gzip` compresses any format. The stream carries a zero modification time, so
the same rows produce the same bytes and an archive can be compared by hash.

### What is refused

A value the chosen format cannot represent faithfully stops the export with an
error that names the column, and no file is written: an array or a composite
value in CSV (their text form loses element and field boundaries; export as
`json`), a non-finite float (`NaN`, `Infinity`) in JSON or CSV, two columns
with the same name in JSON (one key would win silently; give one an alias), and
an enum value whose variant is not in the declared column type. A source that
is not a read-only query — a write, DDL, a procedure call, or `system | stats`
— is refused before a file is created, so an export flag cannot be used to run
a statement that changes data.

### Safe targets

The export writes a private temporary file in the target directory and renames
it into place only after the last row, so an interrupted export leaves the
previous file untouched and never a half-written one. An existing target is
refused unless `--export-overwrite` is given; a target that is a symbolic link
or a directory is refused even with that flag; the parent directory must exist
and be a directory. The file therefore always lands on the named path and never
on whatever a link points at.

### Copy, export, or dump

The three surfaces write different things and are not interchangeable:

| Surface | Formats | Streams | Target |
| --- | --- | --- | --- |
| `spyd-cli --export` | CSV, JSON array, NDJSON, optional gzip | Yes, one row at a time | Any writable path the operator names; no size cap. |
| pgwire `COPY t TO STDOUT` | CSV, JSON array | Yes, in 64 KiB chunks | The client connection. |
| pgwire `COPY t TO 'file'` | CSV, JSON array | No, built in memory | Inside the configured `copy_directory`; 64 MiB cap. |
| `spyd-cli --dump` | Native SpydDB JSON | No | Any writable path. |

The pgwire `COPY` path is the server-side option for an authenticated client
and stays the right choice when the client already speaks the PostgreSQL wire
protocol. Its CSV output writes both `NULL` and an empty string as an empty
field, and its JSON output derives numbers from `to_json`, which a decimal and
a non-finite float do not survive; the CLI export distinguishes the first and
refuses the second. Use `COPY` for interchange with tools that expect its
conventions and `--export` when the value must not be lost.

The export paths are covered by:

```sh
cargo test -p spyd-cli --test export
cargo test -p spyd-cli --lib export::
```

## Backup and point-in-time recovery

1. Take a live base backup with `Database::backup_to`. The backup writes
   `backup.json` and a `backup.sha256` checksum over every backup file; keep
   both with the image.
2. Keep the backup manifest: it records the commit sequence, time, version
   retention floor, and base LSN.
3. Archive WAL with `Database::archive_wal_to`; the archive has a manifest
   with its last LSN.
4. Restore to a commit sequence or timestamp with `Database::restore_to`.
5. Restore to an exact LSN with `Database::restore_to_lsn`; replay stops at
   the target, checkpoints, and removes the remaining WAL.
6. Restores below the floor are refused; do not raise the floor past the
   oldest recovery point the organisation promises to keep.
7. Open the restored directory and run the read, index, and constraint checks
   before promoting it.

The WAL path is tested for full and intermediate LSN boundaries. The drill
prints the measured restore duration and fails if the restore exceeds the
30-second bound:

```sh
cargo test -p spyd-query --test transactions \
  a_base_backup_and_wal_archive_restore_to_an_exact_lsn -- --nocapture
```

RPO is bounded by the configured `wal_archive_interval_secs` of the background
archiver, because the archive is refreshed on that interval. The base backup
itself is still operator-triggered; automatic failover, catalog rewind, and
cross-site disaster recovery are still open work and must not be represented
as available.

## Standalone server

Build the server binary with:

```sh
cargo build --release -p spyd-server --bin spyd-server
```

The JSON configuration is validated before the store opens. Keep it private;
it contains bearer tokens even when it is not in a secret manager. A missing
`bootstrap_role` is created with full database privileges on first start, so
remove that key after provisioning roles.

```sh
spyd-server --config /etc/spyd/server.json --check
spyd-server --config /etc/spyd/server.json
```

`SIGINT` and `SIGTERM` start a drain, wait up to 30 seconds for active
requests, and then stop the metrics listener. TLS material is loaded at start;
rotate it with a replacement process and a traffic shift.

For Kubernetes packaging, see [`deploy/kubernetes/README.md`](../deploy/kubernetes/README.md).
The base uses TLS Secrets, a persistent volume, HTTPS health probes, and a
non-root read-only container; it is not an operator.

### SCRAM credentials

Generate a verifier from standard input:

```sh
printf '%s\n' "$SPYD_PASSWORD" | \
  spyd-server --hash-password alice --iterations 600000
```

Place the printed object in the `scram` array of the configuration. The
server stores only the salt, iteration count, stored key, and server key; the
password is never sent to the server.

## gRPC API

Set `grpc_bind` in the server configuration to bind the authenticated gRPC
listener; leaving it unset binds no gRPC socket. The service is
`spyddb.v1.Spyddb` with `Execute`, `Query`, `Health`, `Cancel`, and `Catalog`
RPCs. `Catalog` returns the same privilege-filtered JSON document as
`GET /v1/catalog`. The proto is
`crates/spyd-server/proto/spyddb/v1/spyddb.proto`.

Authentication uses the existing token table in the `authorization` metadata
as `Bearer <token>`; the credential's roles, tenant, and attributes become the
engine session. gRPC shares the server TLS policy: plaintext is allowed only on
loopback. The listener uses the same query limits, cancellation registry, and
shutdown drain as the other transports. `grpc_max_request_bytes`,
`grpc_max_response_bytes`, `grpc_max_rows`, and `grpc_request_timeout_secs`
bound a call. The integration proof is
`cargo test -p spyd-server --test grpc`.

## Fleet monitoring and linked clusters

One Studio can watch and browse every cluster linked to its server.

**Linking.** `POST /v1/cluster/links` (cluster administrators) takes `name`,
`seed_urls`, and optionally:

| Field | Meaning |
|---|---|
| `auth_token` | Credential for CCR and for `link_token` browsing. Never returned. |
| `telemetry_token` | Least-privilege credential for the fleet stream (a `monitor` role on the linked cluster). Falls back to `auth_token`. |
| `auth_mode` | `caller_token` (default): the operator's own bearer token is forwarded, so the linked cluster applies that person's roles, policies, and audit identity. Needs a shared identity provider or token list. `link_token`: the link credential is used, and only cluster administrators may browse. |
| `environment` | `production` (default), `staging`, `development`, or `local`. A production link to another host must use `https://`. |
| `ca_cert_pem` | A private CA for the linked cluster's certificates (64 KiB at most). |
| `certificate_pin` | SHA-256 of the linked cluster's leaf certificate (64 hex characters), checked in addition to the chain. |
| `pin_only` | Trust the pinned certificate alone, for self-signed peers. Needs a pin. |
| `sync_security` | Share roles and policies with this cluster (see below). |
| `inbound_user` | For a cluster that dials in (below): the identity it signs in as. With it, `seed_urls` may be empty. |

Every connection to a link resolves the host and checks each address before
connecting: cloud metadata, link-local, unspecified, broadcast, and multicast
addresses are always refused. `cluster_allowed_cidrs` (server configuration)
further confines links to the listed networks.

**Watching.** Every server publishes a summary of itself, built from counters
it keeps in memory, on `GET /v1/cluster/telemetry/stream` (cluster
administrators and `monitor` roles). A hub follows that stream over one
connection per link; all links share one two-thread runtime, reconnect with
exponential backoff and full jitter, and stagger their first connects.
`GET /v1/cluster/fleet` returns the latest state of every cluster (`offset`,
`limit`), and `GET /v1/cluster/fleet/stream` pushes changes, coalesced twice a
second, to the Studio. Event streams are served by one thread off the HTTP
workers, so they never use a request slot; `max_fleet_subscribers` (default
256) caps how many may be open.

**Clusters that dial in.** A cluster the hub cannot reach (behind NAT or an
outbound-only firewall) publishes instead. On the hub, create a link with no
`seed_urls` and an `inbound_user`; on the cluster, set `fleet_publish` in its
server configuration:

```json
"fleet_publish": {
  "hub_url": "https://hub.example:8443",
  "token": "<a token on the hub whose user is the link's inbound_user>",
  "name": "edge-eu",
  "certificate_pin": "<optional SHA-256 of the hub's certificate>"
}
```

The cluster opens `GET /v1/cluster/fleet/publish` with `X-Spyd-Cluster-Name`
and then writes its summary every two seconds on that one connection,
reconnecting with jittered backoff. The hub accepts it only when the signed-in
user is that link's `inbound_user` (any other identity or unknown name gets
the same `403`), reads it on a small dedicated thread rather than an HTTP
worker, applies at most two updates a second, and drops a publisher that is
silent for 45 seconds. A newer connection for the same name replaces the
older one. Such a cluster is shown as watch only: the hub has no address for
it, so it cannot be browsed and cannot share roles and policies.

**Browsing.** A request with `X-Spyd-Cluster: <link>` is forwarded to that
link. Only Studio routes are forwarded (never sign-in, health, catalog
replication, security apply, or streams); a forwarded request carries
`X-Spyd-Proxy-Hop` and cannot be forwarded again; a remote `401` comes back as
`502 remote_cluster_unauthorized`; at most `max_cluster_proxy_requests`
(default 32) are in flight.

## Shared roles and policies

A distributed query runs on every node under that node's own roles and row
policies. Two mechanisms keep a node from ever answering under different
rules:

* **The guard (always on).** A coordinator sends the fingerprint of the rules
  that decide each forwarded statement. A node whose fingerprint differs
  answers `409 security_mismatch` instead of data.
* **Sharing (opt-in).** `PUT /v1/cluster/security/sync` with
  `{"node_id": "...", "enabled": true}` or `{"link": "...", "enabled": true}`
  opts a node or a linked cluster in. A role or policy change on an opted-in
  node reaches every other opted-in node before the statement is acknowledged;
  opted-in links are told at once in the background. A gossip round (one peer
  per node every few seconds) repairs anything a down node missed, and a
  coordinator that meets a stale opted-in node repairs it and retries once.
  Concurrent changes on two nodes keep the newer one (version, then time,
  then content hash). `GET /v1/cluster/security/sync` shows who shares and the
  last outcome for each peer.

Security statements: `create [or replace] role`, `drop role [if exists]`,
`create [or replace] policy name on collection { ... }` (row policy),
`create [or replace] policy name { when ... then ... }` (access rule), and
`drop policy [if exists]`. The last role that can manage security cannot be
dropped or replaced without that permission.

## Consistency qualification

`cargo test -p spyd-query --test consistency` runs a deterministic
Jepsen-style register and transaction history checker, rejects forged
serializable and linearizable histories, checks that a snapshot never exposes
half a committed transaction, kills a writer with `SIGKILL` and verifies zero
lost acknowledged rows and recovery inside the RTO bound, and restores a
backup/WAL archive on a separate host copy inside the restore bound. This is a
single-host qualification, not a claim about a distributed cluster.

## Command-line client

`spyd` (also installed as `spyd-cli`) runs statements over SpydWire, HTTP,
gRPC, or an embedded data directory; opens an interactive shell with history,
completion, multi-line input, `\d`-style meta-commands, a pager, and Ctrl-C
cancellation (HTTP and gRPC targets); and reaches every server API with one
subcommand per endpoint. `crates/spyd-cli/README.md` is the full guide.

```sh
spyd --url spydwires://db.internal:5433 --ca /etc/spyd/ca.pem \
     --user alice --auth scram sql "items | count"
spyd -P prod shell
spyd --http https://db.internal:8443 backup create nightly-2026-11-27
```

Authentication is a token or JWT (`SPYD_TOKEN`), SCRAM-SHA-256 or a password
over SpydWire, or a session token cached by `spyd login`; a client
certificate (`--cert`, `--key`) adds mutual TLS. TLS always verifies the
server. Named profiles in `~/.config/spyddb/config.toml` hold connection
settings but never secrets.

The embedded target (`embedded:<dir>`, or the original `--embedded --data
DIR` flags) uses the trusted system session. Do not expose it to untrusted
callers; use the authenticated server path for those. The original flag
interface (`--query`, `--dump`, `--export`, key rotation, `-i`) still works
unchanged.

## Audit log

The sink is a chain of immutable sealed segments plus one active segment in
the data directory. `audit.manifest` names them, records each segment's
first/last sequence, record count, bytes, time range and last hash, and holds
a checkpoint for the prefix that retention removed. The active segment is
`audit.log` for compatibility and `audit-<first-sequence>.log` after a
rotation. A single writer thread owns the active segment; statement threads
enqueue into a bounded queue of 16,384 records and never drop one. A full
queue applies backpressure until the writer catches up.

Records are chained with SHA-256. On open the manifest and every segment are
verified: sequence continuity, record count, byte length, time range, segment
hash, and the join from the checkpoint through every sealed segment to the
active. A missing, reordered, truncated, or edited segment is refused. A torn
final line in the active segment is truncated because it was never
acknowledged as durable; a torn final line in a sealed segment is corruption.
The manifest is written to a private temporary file, synchronized, renamed,
and the directory is synchronized. The sink is opened and verified when the
database opens, before the SpydWire and HTTP listeners begin serving.

For a write or DDL statement, the `started` record is synchronized before the
statement executes, and the outcome record is synchronized before the client
sees success. A sink that cannot be written or synchronized fails that
statement and every later statement until the server is restarted (fail
closed).

Read statements are written asynchronously: the record is queued and the
statement does not wait for a disk synchronization. The writer batches queued
records and synchronizes dirty read records at least once per second, so a
power loss can lose at most the last second of read records; the chain before
that point remains valid. Durable writers share one synchronization per batch
(group commit); they keep their full durability guarantee.

Retention deletes whole sealed segments, oldest first, only when the segment's
last record is older than `audit_retention_secs`; the active segment and the
newest `audit_min_sealed_segments` sealed segments are kept. Before deleting,
the writer appends a durable `audit_prune` `started` record; after updating
the manifest it deletes the files and appends the `ok` record. The checkpoint
becomes the sequence and hash of the last removed record, so the first
retained record still names that hash as its predecessor. Whole segments are
never partially truncated.

Configuration:

| Key | Default | Meaning |
| --- | ---: | --- |
| `audit_segment_bytes` | 64 MiB | Target size of one segment. |
| `audit_retention_secs` | 220752000 (7 years) | Age at which a sealed segment becomes eligible; `0` keeps forever. |
| `audit_min_sealed_segments` | 1 | Sealed segments always kept regardless of age. |

Retention is a compliance window, not a capacity bound. At 20,000 audited
statements/s a 64 MiB segment seals about every six seconds; seven years is
petabytes and tens of millions of manifest entries, and this build rewrites
the whole manifest at each rotation. For high volume, ship sealed segments to
WORM/object storage, lower the local retention, and monitor free space; there
is no archive integration in this build.

The manifest is local and tamper-evident, not tamper-proof: an administrator
who can rewrite the manifest and the segments can rewrite the checkpoint.
Ship sealed segments to WORM/object storage and anchor the checkpoint
externally when that threat matters. There is no built-in archive, and no
segment-count/bytes/oldest-age metric yet; monitor the directory and the
manifest. Startup verifies every segment, so a very large retained history
increases open time.

A filesystem snapshot taken for a database backup must include the manifest
and its segments together, or exclude the audit directory and archive it
separately after a drain. Copying the active segment while the writer is
appending can capture a torn tail; the next open repairs it, but the copy is
not a point-in-time audit set unless the audit directory is quiesced.

The recorded target is the first 256 characters of the statement text. Do not
put inline secrets in SpydQL; bind them as `$n` parameters (parameters are not
recorded). Set `LimitMEMLOCK` for the locked-memory requirement described
below.

## Prepared plans

The HTTP API keeps an in-memory prepared-statement cache: 2,048 statements
overall, 128 per user, an estimated 64 MiB overall and 8 MiB per user, a
30-minute time-to-live, and least-recently-used eviction. A read stores its
analyzed plan; a write stores the parsed syntax and re-analyzes at execution.

A plan embeds the row policies, masks, and ABAC values compiled for one
session, so it is never shared across security contexts. The server keys it by
the catalog generation and a digest of the user, user id, roles, tenant, and
ABAC attributes. Any committed schema, role, grant, or policy change bumps the
generation, and a token reload that changes roles changes the fingerprint.
Every execution re-authorizes against the current catalog and returns
`409 statement_expired` if either key moved. The client prepares the SpydQL
text again; the Java SDK does this automatically.

The cache is process-local and does not survive a restart. Monitor
`spyd_prepared_created_total`, `spyd_prepared_hits_total`,
`spyd_prepared_expired_total`, and `spyd_prepared_missed_total`. There is no
cost-based or generic-vs-custom plan switching yet; the analyzer's plan is
reused while the generation and security context are stable.

## Version history and large values

Each data key keeps a small inline head: at most 16 versions and 4 KiB. Older
versions are written out-of-line under a hash of the data key, linked newest to
oldest. Values larger than 4 KiB are split into content-addressed 4 KiB chunks
under a separate namespace; the version stores a hash, length, and chunk count.
A commit writes the new head and any spilled history entries in one atomic
storage batch; chunks are written first, so a crash before the head commit
leaves only unreferenced chunks for the collector.

This removes the old 8,136-byte row/segment value limit and the 1,024-version
ceiling. One version may hold up to 64 MiB. Keys, including primary and index
keys, still have the storage key limit; TOAST does not chunk keys. Columnar
segments may now grow to 4 MiB before the writer splits them. Values written by
older versions remain readable and are converted on their next write.

`Database::collect_versions` is an explicit maintenance operation. It trims the
inline head, deletes history entries below the retention floor except the newest
one a floor snapshot can still see, sweeps unreferenced chunks, and advances the
floor stored in the backup manifest. Any PITR target below that floor is then
refused.

The server starts a background collector by default: `version_gc_interval_secs`
(default 60) and `version_retention_secs` (default 604800, seven days). It
records one sequence/time checkpoint per pass and collects only through the
newest checkpoint at or before `now - retention`, so the floor never jumps into
the retention window. A fresh server writes its first checkpoint at startup and
collects nothing until the window has elapsed. Set the retention to `0` to
disable it, or run `collect_versions` manually for an embedded database. The
collector scans the data and history once per effective pass; tune the interval
for large stores and monitor its cost.

The chunk and history namespaces are included in backups and PITR. A restored
database materialises the visible values, writes large values as single-version
heads, and removes the copied history and unreferenced chunks.

Set `materialized_refresh_interval_secs` to start the materialized-view
refresher. It refreshes every materialized-view build in the catalog on that
interval, using the same atomic build replacement as a manual refresh. A failed
refresh is logged, leaves the previous build readable, and does not stop the
worker. The setting is unset by default; a value of zero is refused. This is a
full refresh, not an incremental view-maintenance path.

A continuous aggregate is a materialized view with its own due interval:

```spydql
create continuous agg hourly_sales from orders {
  | group by hour(at) | agg count() as n, sum(total) as total
  | refresh every 1m
}
```

The global refresher ticks, but it refreshes a continuous aggregate only after
its `refresh every` interval has elapsed since the last build. Creation, manual
`refresh materialized view hourly_sales`, and scheduled refreshes all update
that due state. `drop materialized view hourly_sales` removes it. The build is
still a full recomputation of its source; incremental view maintenance remains
a separate limit.

The older `MVCC` and `MVH2` value formats remain readable. `MVH3` is written for
new heads and history. A format marker (`0x7F 0x56`) is stamped at open and a
newer marker is refused, so a future format cannot be silently opened by this
binary. Older binaries do not read the marker, so a downgrade remains
unsupported: rollback requires a backup taken before the upgrade.

## Columnar acceleration

Columnar collections write a small statistics sidecar with each immutable
segment. A full scan checks those statistics for simple predicates before it
decodes a segment; encrypted fields and fields masked for the session have no
usable bounds, and a scan with a row policy bypasses both zone maps and chunk
prefiltering so timing cannot reveal hidden rows. Missing or damaged statistics
are ignored and the segment is read normally. Obsolete segments and their
statistics are removed by the version collector.

`columnar_zone_maps` and `columnar_vectorized` default to `true`. The first
switches segment pruning; the second switches chunk predicates, the column
`count`/aggregate fast path, and AVX2 integer comparison masks with a scalar
fallback. Set either to `false` to force the generic row path for diagnosis or
equivalence testing. Distinct aggregates, masked fields, row policies, and
unsupported expressions already fall back automatically.

The measurement harness is:

```sh
cargo run --release --example columnar_bench -p spyd-query
```

It builds two identical 100,000-row collections, one accelerated and one with
both switches off. On the development host the outside-range count fell from
77 ms to 77 µs, the narrow range from 77 ms to 0.99 ms, and a full global
aggregate from 77 ms to 63 ms. These are host-specific numbers, not a claim of
cross-engine parity. The full aggregate remains dominated by segment decode and
pointer-map construction.

## Incident response

- **Authentication storm:** confirm the token table, rotate exposed tokens,
  and keep the listener loopback-only unless TLS is enabled.
- **Frame rejection spike:** check the client protocol version and the
  configured `max_frame_bytes`; do not raise the bound without measuring
  memory.
- **Latency SLO burn:** inspect the latency histogram, the active connection
  gauge, and the query failure counter before changing limits.
- **Store lock:** one process owns a data directory. Stop the other process;
  do not delete `LOCK` while it is running.


## Backup verification

`Database::verify_backup(source, config)` copies the base backup to a private
temporary directory, opens it read-only, decodes every row, decodes every
columnar segment, and returns the catalog/row counts and backup sequence. The
operation never modifies the source backup. Run it before accepting a backup
into the retention set.

## Storage encryption

See [KEY_MANAGEMENT.md](./KEY_MANAGEMENT.md) for the key hierarchy, rotation,
retirement, backup retention, lost-key recovery, and external `env:` key
providers.

Set `storage.encryption_key_path` to a raw 32-byte key file with owner-only
permissions. The key is not stored in the data directory. A missing or wrong
key fails the open; it is never treated as an unencrypted store.

```toml
[storage]
encryption_key_path = "/etc/spyddb/storage.key"
```

Back up the key separately from the data. A backup without its key is
unreadable. The operator path is:

```sh
spyd-cli --embedded --data /var/lib/spyddb \
  --storage-key /etc/spyddb/storage-new.key \
  --old-storage-key /etc/spyddb/storage-old.key \
  --rotate-storage --retire-storage-keys
```

It rewrites pages, checkpoints, discards the redundant WAL, reopens the store,
and runs the active-only retirement scan. Old backups still need the old key.
Page format v2 is the only format this build reads.
See [STORAGE_ENCRYPTION.md](./STORAGE_ENCRYPTION.md).

## Locked memory

The row-store mapping and memtable arena chunks attempt `mlock` before they
hold data. Raise the process memlock limit (`ulimit -l` on Unix, or the
container equivalent) above the expected working set; a failure is logged and
data remains readable, but pages can then be paged to swap. Set `storage.lock_memory = true` to require `mlockall`; the
database then refuses to open if the host memlock limit is insufficient.
Core-dump suppression uses `RLIMIT_CORE` and is Unix-only; deployments on other
platforms must configure the equivalent process-level crash-dump policy.

## Encryption-key operations

From the CLI, with the database stopped:

```sh
spyd-cli --embedded --data /var/lib/spyddb \
  --keyring /etc/spyddb/keyring.json --rotate-keyring

spyd-cli --embedded --data /var/lib/spyddb \
  --keyring /etc/spyddb/keyring.json --retire-old-keys
```

Rotate first. Retirement is refused unless every stored row and segment can
still be decrypted with the reduced keyring. Retained external backups still
need the old key, so retire only after their retention window has closed. Core dumps are
disabled before the store opens and cannot be re-enabled by the database.

## Automatic hot/cold migration

Set `tiering_interval_secs`, optionally `hot_cold_threshold_secs` (default
86400) and `tiering_batch_rows` (default 128, maximum 256) in the standalone
server JSON to enable write-age row-to-column migration. It is disabled by
default. The worker skips busy locks, rotates namespaces, and logs moved and
oversized counts. Consult [TIERING.md](TIERING.md) for atomicity, tenant quota
behavior, manual promotion, retention, verification, and current limits.
