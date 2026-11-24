# Hot/cold storage migration

SonicDB can move existing row-oriented data between inline hot rows and
compressed immutable column segments. Both layouts use the same engine,
indexes, tenant namespace, encryption keys, WAL, and version chains. Cold data
remains directly queryable; no external service is required.

## Automatic age policy

The standalone server accepts these optional JSON configuration fields:

```json
{
  "tiering_interval_secs": 10,
  "hot_cold_threshold_secs": 86400,
  "tiering_batch_rows": 128
}
```

Merge them into an otherwise valid server configuration. Omitting
`tiering_interval_secs` disables automatic migration. Its value must be
positive; the batch size must be 1 through 256 and defaults to 128. The age
threshold defaults to 24 hours; zero makes every committed row eligible.
`storage.hot_cold_threshold` provides the same threshold for embedded callers
that start the worker themselves.

One worker tick examines at most one primary-key batch in one collection and
one tenant. Namespaces rotate each tick; each namespace retains its own cursor,
so a busy namespace or newer rows at the start of a collection do not starve
later eligible data. Completed cursors restart on the next visit. Cursors are
process-local; restart begins fresh passes and skips rows already cold.
Metadata discovery visits the catalog and tenant registry; its cost scales
with namespace count, separately from the bounded primary-key batch.

Eligibility uses the latest committed row version's UTC write time, not an
application field. Legacy unversioned rows have unknown age and are treated as
old. Collections explicitly configured for columnar/PAX storage already write
segments and are excluded from automatic migration. Updates to row-oriented
collections write inline rows again and restart their age. Reads do not
promote data or reset write age. Access-count-driven migration is not part of
this policy; page-access statistics remain separately available.

The worker logs migration counts, oversized rows, and errors without logging
row values. Dropping its handle wakes and joins it. Busy backup, catalog, or
collection locks are skipped with the cursor unchanged. For multi-tenant
migration, all collection write locks are tried together to protect the shared
tenant accounting record from in-flight normal writers.

## Manual and embedded operation

`Database::migrate_storage` is a trusted embedded maintenance API, like backup
and version collection. It is not an unprivileged wire endpoint. Query access
still uses the normal RBAC, tenant, policy, mask, and audit paths.

```rust,ignore
use sonic_query::{MigrationCursor, MigrationPolicy, StorageTier};

let mut cursor = MigrationCursor::default();
loop {
    let batch = database.migrate_storage(
        None, // Some(tenant_id) is required for a multi-tenant store.
        "events",
        MigrationPolicy {
            target: StorageTier::Cold,
            older_than_micros: None, // No age restriction for this manual pass.
            batch_rows: 128,
        },
        &mut cursor,
    )?;
    if batch.busy {
        // Retry later with the same cursor; no work was committed.
        break;
    }
    if batch.finished { break; }
}
```

`StorageTier::Hot` promotes rows back to inline storage and is accepted only
for row-oriented collections. Explicit column/PAX declarations retain their
storage contract. Reset a cursor before changing its collection, tenant,
target, or before starting a new age-policy pass. A failed batch does not
advance it. Callers must handle errors and retry, rather than treating an error
as completion. An exhausted cursor returns `finished` without repeating work.

There is no SonicQL `migrate ... where ...` syntax yet. Manual cutoff selection
is through this API; the server scheduler implements the write-age policy.

## Atomicity and recovery

The candidate rows are read under the backup read guard, catalog lock, and
collection write locks. Existing snapshots remain readable. Transactions with
stale writes encounter the normal serialization conflict and retry. Migration
changes physical values without changing logical rows, indexes, row counts,
materialized-view contents, or firing DML triggers.

A batch commits its new column segments, segment statistics, row pointers,
durable allocation counter, and existing tenant usage record together through
`VersionedStore`. Segment payloads use the existing content-addressed chunks;
a failure before commit can leave reclaimable chunks but cannot publish a
pointer to an absent segment. Byte-quota increases are refused before commit
when they would exceed the limit. Migration does not increase row counts.

Hot promotion and updates leave old immutable segments available to historical
snapshots/PITR. Version collection later reclaims unreachable segments; partial
compaction preserves the source segment's column/PAX layout. Backups, reopen,
and restore read both tiers through the existing pointer-aware codec. Physical
space reclamation follows the configured retention horizon rather than
immediately deleting historical data.

## Bounds and current limits

Each call examines at most `batch_rows` raw primary entries, including deleted
entries. It retains approximately 4 MiB of candidate row/key/encoded-value
bytes before encoding, then resumes at the first unprocessed key. It also reserves a conservative WAL budget for existing version heads and
history spills. Encoding and versioning require additional temporary memory. The 4 MiB segment limit still
applies. Oversized rows remain readable in their previous tier and increment
`MigrationBatch::oversized`; they do not block subsequent rows.

These are compressed layout tiers within the same store. The base backup and WAL
archive provide the cold archive, and an archive or a lake table can live in an
object bucket: `s3://` reads and writes through a real SigV4 client, proved
against MinIO (`tests/archive_minio.rs`, 11 tests).

The three gaps this document used to name are closed:

- **Live S3 object reads.** An archive is readable in place from a bucket, and
  survives a reopen and the dropping of its source collection.
- **Separate disk volumes.** `wal.wal_dir` puts the log on its own volume, and
  `the_log_can_live_on_a_volume_of_its_own` requires the segments to be there and
  none to be left under the data directory.
- **Access-frequency policies.** `MigrationPolicy::keep_above_reads` leaves a
  collection the database is serving reads for at its tier, gated on
  `Database::collection_reads`. Age alone cannot tell a table written once and
  read every day from one nobody reads; both are equally old.

## Verification

- `cargo check --all-targets`
- `cargo clippy --all-targets -- -D warnings`
- `cargo test -p sonic-query --features failpoints --lib --test tiering`
- `cargo test -p sonic-query --test columnar`
- `cargo test -p sonic-server --lib config::tests`

The tiering tests verify bounded and resumable work, age eligibility,
round-robin background progress, prompt wake/join, busy-lock behavior, hot
promotion, updates/deletes/primary-key moves, old snapshots and stale-write
conflicts, indexes, defaults, compaction, partition routing, read-only refusal, reopen, backup/restore, encrypted
tenants, masks, quotas, and oversized legacy values. Four child-process cases
abort immediately before/after the atomic commit for both directions and
verify recovery and safe retries. They require the `failpoints` feature; run
with core dumps disabled if the host enables them.

The boundary checks also exposed and fixed two existing issues: chunk writes
now respect the WAL limit by encoded bytes (including keys/framing), and the
planner retains requested global sorts when scans cross partitions.
