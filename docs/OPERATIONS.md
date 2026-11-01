# SonicDB operations runbook

This runbook covers the surfaces that exist today. It deliberately does not
pretend that automatic failover or WAL-archive recovery exist yet; those are
tracked in the architecture roadmap and must not be operated as if present.

## Health and readiness

The metrics listener is configured with `ServerConfig::metrics_bind` and must
bind to a loopback address. It serves three read-only routes:

| Route | Meaning |
|---|---|
| `GET /healthz` | The process is alive. Returns 200 until the listener stops. |
| `GET /readyz` | The server accepts new SonicWire connections. Returns 503 once draining begins. |
| `GET /metrics` | Prometheus text exposition. |

```sh
curl -fsS http://127.0.0.1:9090/healthz
curl -fsS http://127.0.0.1:9090/readyz
curl -fsS http://127.0.0.1:9090/metrics
```

Readiness is not liveness. A draining process is still alive and still
finishes in-flight work, but a load balancer must remove it from rotation.

## Metrics

| Metric | Type | Use |
|---|---|---|
| `sonic_connections_total` | counter | Accepted connections. |
| `sonic_active_connections` | gauge | Open connections, including authenticated idle ones. |
| `sonic_authentication_failures_total` | counter | Rejected tokens. A sustained rise is a credential or attack signal. |
| `sonic_frames_rejected_total` | counter | Malformed, oversized, or checksum-failing frames. |
| `sonic_queries_total` | counter | Statements that reached execution. |
| `sonic_queries_failed_total` | counter | Statements that returned an error. |
| `sonic_queries_cancelled_total` | counter | Statements stopped by a cancellation token. |
| `sonic_bytes_in_total`, `sonic_bytes_out_total` | counter | Frame bytes, including the 12-byte header. |
| `sonic_query_latency_seconds` | histogram | Execution latency, not network handshake time. |

Example alerts:

```yaml
- alert: SonicReadinessLost
  expr: up{job="sonicdb"} == 0
  for: 1m

- alert: SonicAuthenticationFailures
  expr: increase(sonic_authentication_failures_total[5m]) > 20
  for: 5m

- alert: SonicQueryFailureRate
  expr: |
    sum(rate(sonic_queries_failed_total[5m]))
      /
    clamp_min(sum(rate(sonic_queries_total[5m])), 1)
      > 0.01
  for: 10m

- alert: SonicCancellationSpike
  expr: increase(sonic_queries_cancelled_total[10m]) > 50
  for: 10m
```

## Service objectives

These are initial operating objectives for a single-node deployment, not a
claim of distributed availability:

- **Availability:** 99.9% of successful readiness probes over a rolling 30 days.
- **Query correctness:** zero acknowledged writes lost after a process crash;
  the transaction and crash tests enforce the invariant before release.
- **Tracing:** JSON spans are emitted for each SonicWire query on stdout when
  the server starts. The Grafana dashboard template is in
  `dashboards/sonicdb.json`; it reads the `/metrics` endpoint, not an OTLP
  collector. OTLP export remains open work.
- **Latency:** 99% of local point-query statements under 10 ms and 99.9% under
  100 ms on the reference test host. Measure the `sonic_query_latency_seconds`
  histogram; the bucket bounds are 1, 5, 10, 50, 100, 500, and 1000 ms plus
  5 s.
- **Recovery:** a verified backup restores on a separate directory, and a PITR
  restore at or above the retention floor completes within the documented
  drill window. There is no WAL-archive RPO claim yet.

Any alert that fires without a matching runbook entry is an operational bug;
add the entry before closing the incident review.

## Graceful drain

1. Stop sending new traffic and wait for readiness to return 503.
2. Call `ServerHandle::drain()`. The listener stops accepting, idle
   connections close, and in-flight statements finish.
3. Wait for `active_requests()` to reach zero.
4. Call `ServerHandle::shutdown()` to stop the metrics listener and release the
   database.
5. Verify the process exited with the expected status and that no
   acknowledged write was lost.

Do not kill a process while a write transaction is committing; the storage
engine is atomic, but the operator loses the chance to observe the outcome.

## TLS rotation

The listener loads the certificate, private key, and optional client CA once
at start. To rotate TLS material, start a replacement listener with the new
files, shift traffic to it, then drain the old listener. `ServerHandle::reload`
rotates the credential table only; it does not replace live TLS material.

## Backup and point-in-time recovery

1. Take a live base backup with `Database::backup_to`.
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
cargo test -p sonic-query --test transactions \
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
cargo build --release -p sonic-server --bin sonic-server
```

The JSON configuration is validated before the store opens. Keep it private;
it contains bearer tokens even when it is not in a secret manager. A missing
`bootstrap_role` is created with full database privileges on first start, so
remove that key after provisioning roles.

```sh
sonic-server --config /etc/sonic/server.json --check
sonic-server --config /etc/sonic/server.json
```

`SIGINT` and `SIGTERM` start a drain, wait up to 30 seconds for active
requests, and then stop the metrics listener. TLS material is loaded at start;
rotate it with a replacement process and a traffic shift.

### SCRAM credentials

Generate a verifier from standard input:

```sh
printf '%s\n' "$SONIC_PASSWORD" | \
  sonic-server --hash-password alice --iterations 600000
```

Place the printed object in the `scram` array of the configuration. The
server stores only the salt, iteration count, stored key, and server key; the
password is never sent to the server.

## Command-line client

`sonic-cli` sends one statement, prints the columns and rows, and exits. For a
local check, the embedded form opens the data directory directly:

```sh
cargo run -p sonic-cli --bin sonic-cli -- \
  --embedded --data ./sonic-data \
  --query 'system | stats collection demo'
```

The embedded form uses the trusted system session. Do not expose it to
untrusted callers; use the authenticated server path for those.

```sh
SONIC_TOKEN=secret cargo run -p sonic-cli --bin sonic-cli -- \
  --address 127.0.0.1:5433 \
  --query 'items | count'

cargo run -p sonic-cli --bin sonic-cli -- \
  --address 127.0.0.1:5433 \
  --ca /etc/sonic/ca.pem \
  --server-name db.internal \
  --query 'items | count'
```

Prefer `SONIC_TOKEN` over `--token`: command-line arguments are visible to
other processes on the host. The CLI refuses TLS unless both the CA and a
server name are supplied, so it cannot silently skip certificate
verification. It has no interactive REPL yet; pipe SQL on standard input when
the statement is too long for one argument.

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

Set `storage.encryption_key_path` to a raw 32-byte key file with owner-only
permissions. The key is not stored in the data directory. A missing or wrong
key fails the open; it is never treated as an unencrypted store.

```toml
[storage]
encryption_key_path = "/etc/sonicdb/storage.key"
```

Back up the key separately from the data. A backup without its key is
unreadable. The operator path is:

```sh
sonic-cli --embedded --data /var/lib/sonicdb \
  --storage-key /etc/sonicdb/storage-new.key \
  --old-storage-key /etc/sonicdb/storage-old.key \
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
sonic-cli --embedded --data /var/lib/sonicdb \
  --keyring /etc/sonicdb/keyring.json --rotate-keyring

sonic-cli --embedded --data /var/lib/sonicdb \
  --keyring /etc/sonicdb/keyring.json --retire-old-keys
```

Rotate first. Retirement is refused unless every stored row and segment can
still be decrypted with the reduced keyring. Retained external backups still
need the old key, so retire only after their retention window has closed. Core dumps are
disabled before the store opens and cannot be re-enabled by the database.
