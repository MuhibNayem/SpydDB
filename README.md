# SonicDB

SonicDB is a storage engine written in Rust for mixed operational workloads. It
combines a row store with a log-structured write path, and it is built so that
every committed write survives a crash without being acknowledged before it is
durable.

The project is organised in phases. This branch holds **Phase 1** and **Phase
2**: the storage foundation that every later phase builds on, and the SonicQL
compiler that sits on top of it. Phase 2 carries the lexer, the parser, the
analyzer, the planner and optimizer, the executor, the persisted catalog, the
write path, window functions, and uncorrelated subqueries. Correlated
subqueries and a cost-based physical planner remain future work.

## Check the database now

The one-shot CLI can open a local data directory directly, without a server:

```sh
cargo run -p sonic-cli --bin sonic-cli -- \
  --embedded --data ./sonic-data \
  --query 'create collection demo { id: u64 primary, name: string(40) }'

cargo run -p sonic-cli --bin sonic-cli -- \
  --embedded --data ./sonic-data \
  --query 'demo | insert [{ id: 1, name: "Ada" }, { id: 2, name: "Grace" }]'

cargo run -p sonic-cli --bin sonic-cli -- \
  --embedded --data ./sonic-data \
  --query 'demo | sort id | pick id, name'
```

Each invocation opens and closes the store; the data directory persists
between commands. The embedded mode uses the trusted system session, so use
`Database::execute_as` and the server path for untrusted callers.

## Run the standalone server

Build and start the binary from a JSON configuration:

```sh
cargo build --release -p sonic-server --bin sonic-server
./target/release/sonic-server --config examples/server.json --check
./target/release/sonic-server --config examples/server.json
```

The configuration includes `data_dir`, `environment`, `bind_address`, `port`,
`metrics_bind`, `max_connections`, `tls`, `tokens`, `scram`, `pgwire_bind`,
the audit segment/retention settings, the version GC interval/retention
settings, the columnar acceleration switches, and an optional `bootstrap_role`. A
non-loopback bind without TLS is refused. The binary
provisions a missing bootstrap role, then drains on `SIGINT` or `SIGTERM`.
Setting `environment` to `production` applies the engine's security gate: the
server then refuses to start without TLS, RBAC, row-level security, the audit
log, and synchronous log durability.

For password authentication, generate a stored SCRAM verifier and put the
resulting JSON object in the `scram` array:

```sh
printf '%s\n' "$SONIC_PASSWORD" | \
  ./target/release/sonic-server --hash-password alice --iterations 600000
```

The password never appears in the configuration. Prefer TLS or a loopback
bind; a token or SCRAM secret in a shared file is still a secret to protect.

### Query over HTTP

Setting `http_bind` opens an authenticated HTTP/1.1 query API beside
SonicWire. It reuses the server's TLS/mTLS material, credential table, tenant
quotas, cancellation registry, audit log, and metrics:

```sh
curl --cacert docker/tls/ca.crt https://localhost:8080/v1/health

curl --cacert docker/tls/ca.crt https://localhost:8080/v1/query \
  -H 'Authorization: Bearer <token-from-the-config>' \
  -H 'Content-Type: application/json' \
  -d '{"sql":"system | stats wal"}'
```

`GET /v1/health` is unauthenticated so a load balancer can use it. Every
other route needs `Authorization: Bearer <token>`, and a plaintext
non-loopback `http_bind` is refused. The contract, error codes, limits, CORS
behaviour, and cancellation route are in
[docs/HTTP_API.md](docs/HTTP_API.md).

The native Java 21 SDK in [`clients/java`](clients/java) wraps this API with
typed `SonicValue` parameters, streaming decode, client-chosen cancellation,
read-only transport retries, prepared statements, and a measured benchmark. It
is SonicQL-native: no JDBC, no SQL dialect, no `?` placeholders.

`POST /v1/prepare` parses and analyzes a statement once; `POST /v1/execute`
reuses the read plan under a catalog-generation and session-security key.
Writes reuse the parsed syntax but are re-analyzed. The cache is bounded,
owner-scoped, and expires on any DDL, role, policy, or session change; see
[docs/HTTP_API.md](docs/HTTP_API.md).

The Compose stack and a local certificate generator live in `docker/`. The
SonicWire contract is documented in [`docs/PROTOCOL.md`](docs/PROTOCOL.md); the
PostgreSQL compatibility listener is documented in
[`docs/PGWIRE.md`](docs/PGWIRE.md). The canonical feature inventory is
[`docs/OMNI_FEATURE_MATRIX.md`](docs/OMNI_FEATURE_MATRIX.md); the binding identity
rules are in [`docs/UNIQUENESS.md`](docs/UNIQUENESS.md); the cross-model
acceptance query is in [`docs/OMNI_QUERY.md`](docs/OMNI_QUERY.md); its measured
workload is in [`docs/OMNI_BENCHMARK.md`](docs/OMNI_BENCHMARK.md); the Phase 1
log-shipping spine is in [`docs/REPLICATION.md`](docs/REPLICATION.md), and logical
replication and snapshot export are in
[`docs/LOGICAL_REPLICATION.md`](docs/LOGICAL_REPLICATION.md). Parallel scans,
runtime-compiled expressions, and the search functions are in
[`docs/ENGINE_PERFORMANCE.md`](docs/ENGINE_PERFORMANCE.md); model inference and
graph traversal are in [`docs/ML_GRAPH_INFERENCE.md`](docs/ML_GRAPH_INFERENCE.md);
federated identity is in [`docs/IDENTITY.md`](docs/IDENTITY.md) and the compliance
evidence pack in [`docs/COMPLIANCE.md`](docs/COMPLIANCE.md). The stable SonicQL
client surface is that protocol and `sonic-cli`; `sonicdb.v1.Sonicdb` is the gRPC
service.

| Phase | Scope | Status |
| --- | --- | --- |
| 1 | Core types, write-ahead log, memtable, B+ tree row store, memory-mapped region, buffer pool, microbenchmarks | **Complete** |
| 2 | SonicQL lexer, parser, analyzer, planner, optimizer, executor, persisted catalog, window functions, uncorrelated subqueries | **Complete** |
| 3 | Columnar segments, compression, vectorised and spill-capable execution, full-text and geospatial indexes | In progress: immutable columnar segments with dictionary, run-length, and LZ4 compression, pointer-based MVCC, batched scans, conservative zone maps, chunk predicates, column count/aggregate, AVX2 integer masks with scalar fallback, schema evolution, segment compaction and GC, and external sort spill, columnar joins, full-text and geospatial indexes, highlighting and search application functions, JSON model inference and graph traversal, and runtime-compiled predicates; parallel scans are implemented but measured at roughly parity on resident rows because the scan is bound by the shared B-tree walk, so a wider speed-up awaits a statement-lifetime worker pool and a concurrently readable page table |
| 4 | RBAC, row-level security, column encryption, audit, authentication, tenant quotas, independent penetration testing | In progress: RBAC/RLS/audit, token and SCRAM auth, TLS/mTLS, server admission quotas, AES-256-GCM-SIV column encryption, keyed blind indexes, collection-wide masking, ABAC session attributes; physical tenant namespaces with per-tenant byte/row quotas and overrides, role-targeted masks, JWT/OIDC/SAML/LDAP/Kerberos identity federation, and a reproducible compliance evidence pack (SBOM, licence gate, audit-chain verifier, control mapping); an independent penetration test remains external |
| 5 | Transactions, isolation levels, MVCC, online backup/restore, point-in-time recovery | In progress: persistent MVCC snapshots, conflict validation, version collection, checkpoint barrier, live backup, automatic WAL archive refresh, exact-LSN replay, logical sequence/timestamp PITR with retention floor, transactional DDL with a private catalog overlay and catalog-generation conflict detection, versioned catalog images for PITR rewind, serialization-graph SSI for explicit and autocommit writes, and logical replication with replication slots and consistent snapshot export; RPO/RTO measurement and separate-host drills pending |
| 6 | SonicWire, gRPC, CLI, TLS, cancellation/timeouts, hot configuration reload, graceful drain | In progress: standalone server binary and JSON config, SonicWire TCP, token and SCRAM authentication, TLS 1.3/mTLS, cancellation, credential reload, drain, interactive CLI, client pool, per-tenant admission/rate limits, and gRPC |
| 7 | Hot/cold migration, retention, downsampling, continuous aggregates | In progress: retention and checkpoint GC, read-time downsampling/rollups, and scheduled continuous aggregates; hot/cold migration pending |
| 8 | OpenTelemetry, diagnostics, soak/chaos testing, SLOs/runbooks, upgrade/rollback, cross-platform release qualification | In progress: Prometheus metrics, health/readiness, JSON tracing spans, Grafana dashboard template, SLO/runbook and load-ceiling templates, heavy soak; OTLP export, published ceiling, upgrade automation, cross-platform qualification pending |
| 9 | Distribution, automatic failover, disaster recovery | Future |

A phase status is not a production certificate. Enterprise readiness also
requires the evidence gates in the architecture roadmap: security and an
independent penetration test, transaction verification, tested backup/PITR,
network operations and cancellation, capacity/soak results, SLOs and runbooks,
upgrade/rollback qualification, cross-platform CI, HA failover drills, and
disaster-recovery drills.

## Embedded security spine

The Phase 4 spine is implemented behind `Database::execute_as`:

```rust
let session = Session::new("alice", ["reader"]);
database.execute_as(&session, "docs | where tenant == 1 | count")?;
```

Roles and privileges are persisted in the catalog and are deny-by-default; a
matching `deny` wins over a grant. Row policies are compiled into a separate
security predicate that the scan evaluates before the user predicate; policies
can read `row.<field>` and `session.user`, `session.user_id`, `session.tenant`,
`session.role`, and `session.roles`. A secured scan does not use a
user-chosen access path. Session statements are written to a durable, SHA-256
hash-chained `audit.log`; a broken chain refuses to open.

The direct `execute` family uses the unrestricted system session and is meant
for trusted embedding code and tests. A service must use `execute_as` with an
authenticated principal. Token and SCRAM-SHA-256 authentication, TLS/mTLS,
per-tenant server admission limits, and the audit chain are implemented.
A durable AES-256-GCM-SIV keyring with crash-safe bulk rotation and
authenticated value envelopes is implemented, and `encrypted` fields are
stored with encrypted row tags and decrypted after reads. Encrypted fields can use keyed HMAC blind
indexes for equality and uniqueness; range, prefix, window, and sort access over
an encrypted field is refused. Policies
can mask fields before the user predicate and projection, and policies can read
typed ABAC session attributes, tenant-bound AAD, role-targeted masks, per-tenant
byte/row and query limits, and core-dump suppression with best-effort locked
pages. Remaining Phase 4 work is buffer-pool partitioning and the independent
penetration test. A developer-first attack-surface
suite and fuzz targets live in `crates/sonic-server/tests/security.rs` and
`fuzz/`; they are not a substitute for an independent penetration test.

## Enterprise test suite

`crates/sonic-query/tests/enterprise.rs` contains the real-world and fault
suites:

- A multi-tenant SaaS workflow with RBAC, RLS, joins, windows, scalar
  subqueries, tenant-isolated updates, audit records, and reopen recovery.
- Flash-sale hot-key contention with an exact oversell invariant.
- Duplicate-purchase retries with a unique buyer constraint.
- Festival traffic spikes with concurrent readers and tenant isolation.
- Concurrent bounded load and a multi-day-style heavy soak (explicit
  `--ignored`).
- Live backup beside writers, restore verification, and atomic-write
  consistency.
- Child-process kills during individual writes and during a flash sale,
  followed by WAL recovery and stock-invariant checks.
- Boundary values, nulls, overflow, invalid types, uniqueness, not-null,
  policy denial, backup, and empty-window/aggregate behavior.

`crates/sonic-query/tests/transactions.rs` separately covers commit,
rollback, read-your-writes, concurrent snapshots, write-write conflicts,
write-skew rejection, version collection, failed-statement rollback,
transactional create/alter/drop/truncate/index DDL, catalog-generation
conflicts, catalog rewind with PITR, serialization-graph range antidependencies, catalog-and-row crash atomicity, checkpoint barrier, atomic commit
across a process kill, sequence/timestamp PITR restores, restore-floor refusal,
a multi-row PITR load restore, and a 1,000-row transaction.

```sh
cargo test -p sonic-query --test enterprise -- --test-threads=1
cargo test -p sonic-query --test enterprise -- --ignored --test-threads=1
```

## Layout

```
crates/sonic-core      Value model, schema, configuration, error types
crates/sonic-query     SonicQL lexer, parser, analyzer, planner, executor, catalog
crates/sonic-storage   Write-ahead log, memtable, B+ tree, buffer pool, mmap, engine
benches                Acceptance harness and criterion microbenchmarks
docs                   Architecture, security model, and phase roadmap
```

## Design in one page

**The write path.** A write is staged in the write-ahead log and then published
to the memtable. Both steps happen under one lock, so the order of records in
the log is exactly the order in which they become visible. The engine waits for
the log to become durable *after* the lock is released, which keeps the group
commit of the log effective: concurrent writers share a single `fsync` instead
of each paying for their own. A writer that fills the memtable freezes it and
hands it to the flusher, and when `max_immutable_count` frozen memtables are
already waiting, the writer waits for the flusher. The memory of the engine,
and the length of the log that a recovery replays, are therefore bounded
however fast the writers are.

**The flush path.** A writer that fills the memtable freezes it while it holds
the write lock and hands it to the background flusher. Every record that reached the log before the freeze is inside
the memtable that is being frozen, which makes the flush boundary exact: the
highest sequence number of the frozen memtable is also the highest sequence
number that is safely applied to the row store. The frozen memtable is applied
to the tree in the order of its keys, which keeps the writes of nearby keys in
the same page and lets the buffer pool reuse that page. The order does not
change the outcome: a memtable holds one entry per key, and a page raises its
sequence number to the newest change that it receives, whatever order the
changes arrive in.

**Durability.** A write is only acknowledged after the log record that
describes it is durable, and the store file changes only through a committed
checkpoint. A split of the tree changes several pages at once, and a store
that received some of them but not the others would lose the keys that the
split moved. Between two checkpoints the store therefore holds exactly the
last one, and the pages that the buffer pool evicts go into a staging area
instead, from where they are read back. A checkpoint writes every changed page
and the metadata into the staging area, appends a commit footer that carries a
digest of every page, makes the staging area durable with one synchronisation,
and only then copies the pages into the store. The log segments that a
checkpoint covers are released after it completed. A failure of the log takes
the engine out of service, because it can no longer promise what it
acknowledged.

**Recovery.** A committed checkpoint that a crash interrupted is copied into
the store again, which also repairs a page that a power loss tore during the
copy, and pages that no checkpoint committed are discarded. The log is then
replayed from the checkpoint, and what it replays is always a contiguous
prefix: damage anywhere but at the end of the last segment refuses the open
instead of replaying around a hole. A blank metadata page in a store that
holds data is reported rather than taken for a new store.

**The row store.** The B+ tree uses 16 KiB slotted pages with CRC32C page
checksums. Writers take the leaf latch exclusively and publish a split upward
under an exclusive structure guard, which keeps the ancestor chain valid while
a separator travels to the root. A reader descends without holding a latch and
answers as soon as it reaches the leaf that owns the key; a reader that does
not find the key descends a second time while the structure guard is held in
shared mode, so that no split or merge can move the key while the answer is
decided. A scan holds the guard in shared mode for its whole length and
positions itself by key, so its keys ascend strictly and no entry is repeated
or skipped. A
split allocates every page that it needs before it moves the first entry, so a
split that cannot get a page leaves the tree exactly as it was. A key and its
value may take at most half of a page (8,152 bytes together), so that every
page that overflows can be split in two: a store that accepted an entry it
could not split would fail every flush and every recovery that followed. A leaf
that deletes leave less than a quarter full is merged with its sibling, and the
pages that merges release are wiped and kept on a free list in the metadata,
which every checkpoint commits together with the tree. New pages come from
that list before the file grows, so the space of deleted data is reused; the
file itself does not shrink.

**The buffer pool.** Pages are cached in frames that are managed by a CLOCK
sweep. A dirty page that is evicted is handed to a pending list in the same
step that removes it from the page table, so a reader always finds the newest
copy of a page, and a page that is read in is registered to its frame before
it is read, so it is loaded exactly once. The evicted pages are written to the
staging area in batches and without a synchronisation, because only the commit
of a checkpoint has to be durable.

## Reading a store

`storage.read_only = true` opens the store for reading. The reader holds the
store in a shared lock, so that several readers may share it and a writer is
kept out. It holds no write-ahead log, it never checkpoints, it never repairs
the store, and it refuses every write with a `StoreIsReadOnly` error. What it
answers is the store as of its last checkpoint.

A checkpoint that committed before a crash and that the store file has not
received yet is applied: the reader serves its pages from the staging area,
and the version of a page decides between the two copies, so a store that
holds a newer copy of a page still wins. The reader therefore never shows a
store that is older than the newest complete image of it.

## Limits

`storage.max_bytes` bounds the bytes of the pages that the store holds, and
`storage.reserve_bytes` keeps free space on the filesystem for the engine's own
write path. Zero means no limit and no reserve. A write that would break either
limit is refused before it reaches the log, so that a refused write never
leaves a record behind that the store will not apply. The refusal names the
limit that was broken.

The engine makes room before it gives up: it flushes the memtable into the
tree, so that the deletions it holds release their pages and the free list
holds them. A store that deleted a lot of data therefore accepts writes that
it would otherwise refuse. A deletion never grows the store, so it is never
refused by the limit, while a write that adds a row may need a page of its own.

`EngineStats` reports the footprint of the store: `store_bytes` for the pages
that the store holds, `store_file_bytes` for the file that holds them, which is
larger because the engine reserves room in it for growth, and `wal_bytes`,
`staging_bytes` and `free_bytes` beside them.

## Performance

The acceptance criterion of Phase 1 is a ninety-ninth percentile point-read
latency below 500 microseconds against a store that holds one million records.

Measured on an Apple Silicon host with 1,000,000 records of 100 byte values:

| Scenario | p50 | p99 | p99.9 | Buffer pool | Hit rate |
| --- | --- | --- | --- | --- | --- |
| Hot, pool of 8192 frames | 3.71 µs | 164.08 µs | 1.11 ms | 8192 frames | 85.7% |
| Warm, read through the memory mapped region | 15.88 µs | 119.92 µs | 481.00 µs | 3480 frames | 74.7% |

The table gives the worst value that was observed for every measurement across
every run of the harness, and it was taken while the host was busy with work
that had nothing to do with the engine, so it is an upper bound and not a
typical run. On an idle host the worst p99 of a run was between 10.62 µs and
63.50 µs, and the flush into the row store took between 3.78s and 5.85s. The
flush writes every page twice, once into the staging area and once into the
store, which is the price of the atomic checkpoint, and the pages that the
buffer pool evicts during the flush go into the staging area as well. Every run of the
criterion passed, and the margin against the budget never fell below three
times.

The hot scenario reads through a pool that holds most of the store, not all of
it, which is why its hit rate is 85.7% and not 100%.

Measured on an idle 22-core Linux host with the same harness, the worst value
of every measurement across three runs:

| Scenario | p50 | p99 | p99.9 | Buffer pool | Hit rate |
| --- | --- | --- | --- | --- | --- |
| Hot, pool of 8192 frames | 2.53 µs | 14.25 µs | 19.57 µs | 8192 frames | 85.7% |
| Warm, read through the memory mapped region | 7.57 µs | 15.20 µs | 21.75 µs | 3480 frames | 74.7% |

The write phase took between 1.32s and 1.42s and the flush between 2.59s and
2.82s. A flush commits every changed page to the staging area with one
synchronisation and then copies it into the store, which is the price of a
checkpoint that a crash can never leave half applied.

Run the acceptance harness with:

```bash
cargo build --release -p sonic-bench
./target/release/sonic-bench --records 1000000 --reads 200000
```

The harness exits with a non-zero status when the ninety-ninth percentile
leaves the budget. The same measurement is also a benchmark target, so
`cargo bench` reports the outcome of the exit criterion:

```bash
cargo bench -p sonic-bench --bench acceptance -- --records 1000000 --reads 200000
```

The component level benchmarks live in `cargo bench` as well:

```bash
cargo bench -p sonic-bench --bench micro
```

## Building and testing

```bash
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets
cargo audit
```

The test suite covers the happy path and the edges around it: torn log tails,
crashes between the log and the row store, pages torn by a power loss during
a flush, corrupt pages, oversized values, concurrent writers against
concurrent flushes, and permission failures on the store directory.

`crates/sonic-storage/tests/security.rs` is the hostile half of the suite. It
feeds the engine the bytes that it did not write itself — a flipped bit in
every byte of a page header, a file that was cut short, a metadata page that
describes a store the file cannot be, a staging area full of pages that name
slots beyond the store, a slot directory that is forged and sealed again so
that it passes every checksum — and it requires the same answer every time:
the engine reports an error, and it never crashes, hangs, or loses the data it
already held.

## Security

The engine refuses to start a production configuration that switches off
row-level security, the audit log, role-based access control, TLS, synchronous
log writes, or synchronous log durability, and it also refuses to start without
a TLS certificate and a private key. Mutual TLS is only checked when it is
switched on, so it is never required, and neither is a master key.

Phase 1 implements the storage controls among them: synchronous log writes and
durability, owner-only permissions, and the exclusive lock of the store.
Row-level security, the audit log, access control, TLS, column encryption, and
storage encryption are implemented. `column_encryption_enabled` requires a
keyring path and is refused when the keyring is missing rather than ignored.
Storage encryption is enabled with `storage.encryption_key_path`; for a store
created with the key it encrypts pages, WAL payloads, and the double-write
staging area, and a wrong or missing key fails the open. Existing unencrypted
pages and WAL segments are not retroactively encrypted. Page format v2 is the
only page format this build reads or writes; v1 stores must be exported with a
v1-capable build before upgrading. Logical rebuild, page rotation, WAL purge
after checkpoint, and verified old-key retirement are implemented through
`StorageEngine` and the CLI `--rotate-storage --retire-storage-keys` and
`--rebuild-to` paths. Old WAL segments remain readable through
`storage.encryption_old_key_paths` until the purge and retirement scan
succeed. Retained external backups still need the old key. The remaining
production gap is operator evidence and independent assessment. See
[docs/STORAGE_ENCRYPTION.md](./docs/STORAGE_ENCRYPTION.md).

The store creates its directories and files with owner-only permissions, and in
production it refuses to touch an existing file or directory that the group or
other users can reach. It takes an exclusive lock on the store before it opens
any file of it, so a second writer cannot open the same store. A store that is
opened for reading takes the same lock in shared mode, so that readers may
share it and a writer is kept out.

Every number that the store reads out of a file is treated as an attacker
supplied number. The metadata page is checked against the size of the file
that holds it, the identifier of a page is multiplied by the size of a page
with a checked multiplication, and the identifier counter is not allowed to
wrap.

A page is checked against itself as well, because a checksum is not a
signature: the slot directory of a page is verified when the page is read, so
every slot has to point inside the tuple region, the keys of the slots have to
be in ascending order, and the tuples must not overlap. A page that
contradicts itself is refused instead of being interpreted.

`crates/sonic-storage/tests/security.rs` holds the penetration suite. Every
hostile input in it has to end in a reported error, and none of them may crash
the engine, hang it, or lose the data that the store already held.

`docs/SONICDB_ARCHITECTURE.md` holds the full security model, including the
threat model, the planned column encryption scheme, and the row-level security
design.

## Licence

Apache-2.0. See [LICENSE](LICENSE).
