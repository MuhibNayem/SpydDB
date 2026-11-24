# Remaining implementation work

This tracks the requested completion of the partial feature rows. The
canonical status remains `OMNI_FEATURE_MATRIX.md`. Existing unrelated work was
already uncommitted when this effort started; do not stage whole files without
checking ownership.

## Completed and verified

- **P1-06:** mixed PAX segments, format 4, with an independent column stream
  for column fields and an offset-addressed row stream for row fields. Writers
  share the existing atomic MVCC boundary. Point reads, ordinary scans,
  compaction, encrypted values, schema evolution, and backup/restore support
  both streams. Legacy inline mixed-layout rows remain readable, including
  after dropping a row field. Mixed layouts use row operators; columnar
  vectorization is separately tracked by P3-04.
- Initial P1-06 validation: `cargo check --all-targets`; `cargo clippy --all-targets -- -D
  warnings`; `cargo test -p sonic-query --lib --test columnar` (195 unit and
  25 integration tests passed). Disk usage was 1.5 GiB before cleanup.
- Changes for this item are in `catalog.rs`, `columnar.rs`, `exec.rs`, and
  `tests/columnar.rs` under `crates/sonic-query`, plus columnar documentation
  and the matrix. These files also contain pre-existing user changes.

- **P1-16 local tiers:** bounded, resumable cold column migration and hot
  promotion, a round-robin age-policy worker wired into server configuration,
  atomic segments/pointers/counters/accounting, and preservation of snapshots,
  encryption, tenant quotas, indexes, backup/restore, and partition routing.
  **All three gaps this entry named are now closed**: live object reads are
  proved against a real MinIO (`tests/archive_minio.rs`, 11 tests), `wal.wal_dir`
  puts the log on its own volume with a test that requires it, and
  `MigrationPolicy::keep_above_reads` is the access-frequency policy, gated on
  `Database::collection_reads`.
  See `docs/TIERING.md`, `src/tiering.rs`, and `tests/tiering.rs`.
- P1-16 validation: workspace check and strict Clippy with all features;
  195 query unit tests, 25 columnar integration tests, 11 tiering integration
  tests with failpoints (10 without, including four subprocess abort/recovery
  cases), 7 existing partition
  tests, and 19 server configuration tests passed. These are focused gates;
  full workspace runtime/release qualification has not been run.
- Migration boundary tests also fixed chunk batches exceeding the WAL byte
  ceiling and invalid sort elision across partition prefixes. Cold segment
  compaction now preserves its physical column/PAX layout.

- **P3-06 parallel query execution (PARTIAL):** a full scan splits into
  ordered, disjoint key ranges read by up to eight scoped-thread workers, in
  chunk order, with policy, masks, audit rules, and the pushed-down filter
  applied on the emitting thread. Ten differential tests compare every shape
  against `max_parallelism = 1`. The measured speed-up is small (~1.00-1.05x on
  resident rows) because the scan is bound by the shared B-tree walk and
  buffer-pool page table; a statement-lifetime worker pool and a concurrently
  readable page table are the remaining work. See `docs/ENGINE_PERFORMANCE.md`.
- **P3-07 runtime compilation (PARTIAL):** `src/compile.rs` resolves an analyzed
  expression into a stack program evaluated per row, with the interpreter as
  the fallback; unit and differential tests require the two paths to agree. A
  native machine-code JIT is not implemented.
- **P3-24 search application features (DONE):** highlighting, snippets,
  suggestions, one-hop synonyms, percolation, pinning, and runtime values, with
  `highlight`/`snippet` as SonicQL functions. 17 unit and 13 integration tests.
- **P3-25 ML, graph, and inference (PARTIAL):** vector kernels, JSON
  linear/logistic/decision-list models scored with `ml_score`/`ml_class`, and
  bounded graph reachability/shortest-path/degree over an edge-list
  collection. Training, wider graph algorithms, and a graph index are not
  implemented. See `docs/ML_GRAPH_INFERENCE.md`.
- **P5-14 logical replication (DONE):** every insert/update/delete/merge row is
  captured after its write is durable; a segmented, SHA-256-checked change log
  with replication slots whose confirmation bounds retention; a consumer behind
  retention is refused rather than silently skipped; a consistent snapshot
  export records the change sequence to start from. Capture is opt-in. 12
  integration and 5 unit tests. See `docs/LOGICAL_REPLICATION.md`.

## Still required

The canonical status is `OMNI_FEATURE_MATRIX.md`; this table is what remains of
the fourteen rows this effort took on. Every one of them is now `DONE` except the
three listed at the bottom, whose remaining scope is not in this repository's
gift.

| Item | Status | Evidence |
|---|---|---|
| P1-06 | DONE | mixed PAX segments, format 4; row and column streams share the MVCC boundary |
| P1-16 | DONE | bounded row-to-column migration, an access-frequency policy that keeps a collection read often, a separate WAL volume, and live MinIO object reads (11 tests) |
| P1-17 | DONE | Raft with dynamic membership, snapshots and log compaction, and activation from a configuration file — a three-node cluster formed from configuration files commits and replicates |
| P2-02 | DONE | `schemaless` collections keep undeclared fields in a JSON `document`; typed columns stay typed |
| P3-02 | DONE | cost-based access-path choice over segment statistics; `explain` prints the numbers |
| P3-04 | DONE | filtered and projected columnar joins; an ordered join merges instead of hashing |
| P4-10 | DONE | AWS KMS `GenerateDataKey`/`Decrypt` and a `kms://` keyring, with retryable and permanent refusals distinguished |
| P5-05 | DONE | two-phase commit with the decision durable in the Raft log, driven across **separate server processes** over SonicWire; an intent with no decision is dropped |
| P6-03 | DONE | real psycopg 3.3.9 and SQLAlchemy 2.1.9: `RESULT 10 checks passed` |
| P6-05 | DONE | ten drivers; Go, Rust, C, C++, PHP, Ruby and .NET proved against a live server (.NET: 35 checks, 0 failed) |
| P6-09 | DONE | Parquet, ORC, Avro, Arrow and Protobuf read and written by their own crates; `COPY (query)` both ways |
| P6-13 | DONE | a bounded statement pool in every listener, and a TCP load balancer proved against two live servers |
| P6-14 | **PARTIAL** | operator (CRD, reconciler, 10 tests, generated manifest), Helm chart and Kustomize base exist; a **cloud-marketplace listing** needs a vendor account, a published scanned image and the marketplace's own certification |
| P8-12 | **PARTIAL** | harness with digests, host facts and a self-testing verifier; every report is marked non-official. **Official TPC/ClickBench/YCSB/Jepsen certification** needs the certifying bodies |
| P9-01, P9-03, P9-08 | DONE | closed by the same work as P1-17: snapshots, dynamic membership and server activation |

Thirteen rows are `DONE` and two are `PARTIAL`. Neither of the two is blocked on
code: one needs a vendor account and a marketplace's own certification, the other
needs a certifying body to audit a run. They are recorded that way in the matrix
rather than being described as complete.

## P1-17: what was implemented, and the one judgement it took

The durable Raft core now reaches database query execution through
`src/replica_state.rs`. Quorum barriers drain prior proposals, catalogs/clocks
and caches refresh after leadership or uncertain commits, and planning terms
fence physical writes. Transactions carry epochs; prepared plans also carry a
unique instance identity. Startup defers mutating recovery until a leader is
attached. Cluster GC/checkpoints/tiering are guarded. Pgwire invalidates session
state across epochs; HTTP catalog reads refuse followers. Typed replication
errors retain unknown commit outcomes through transaction actors and HTTP/gRPC/
pgwire responses. The legacy native wire error remains text-only.

Tests cover new leaders, an original leader regaining control, full database
restart, unresolved appends with healthy heartbeat quorum, logical sequence
safety, reservation/cache refresh, prepared expiry, transactional snapshots,
stream callbacks, RBAC/RLS/masks, and maintenance gating. SQL ORDER BY source
columns and output aliases were fixed after a failover test exposed projection
ordering. `docs/RAFT.md` contains the exact implementation contract and limits.

**P1-17 is complete.** The row named "server activation, snapshots and
membership" and each was implemented and proved:

1. **Server activation.** A `raft` section in the server's configuration file —
   `id`, `cluster_id`, `voters`, `peer_bind`, the peers with their certificate
   pins, this node's certificate and key, the verifying CA, an optional bootstrap
   digest, and the tick and timeout — is validated when the file is read and
   started **before the listener binds**, so every write from the first client is
   committed through the cluster rather than written locally and replicated
   afterwards. `RaftFiles::validate` refuses, by name and before anything is
   attached: a zero node identifier, a cluster identifier that is not sixteen
   bytes of hexadecimal, voters that do not name this node, a voter count that
   does not match the peer list, a peer that is not a voter or is listed twice, a
   certificate pin that is not a SHA-256, and a tick or timeout outside its range.
2. **Snapshots and log compaction.** `DurableLog::snapshot` answers the applied
   state at the applied index as a length-prefixed key/value image — not an empty
   snapshot, which would silently discard a follower's database — and a follower
   that receives it installs the image and compacts its log through it, so the
   entries after it apply consecutively. The image is taken and installed through
   the same `ReplicaApply` lock that applies committed entries, and excludes
   `LOCAL_NAMESPACE`, which belongs to the node.
3. **Dynamic membership.** `Node::change_voter(target, add)` proposes one voter
   change through the log, so it is committed by a quorum of the *current*
   configuration. The durable configuration is rewritten in the same atomic batch
   and read back on restart, which is what makes a change survive one. A change
   that cannot be safe is refused by name: node 0, adding a voter that already
   votes, removing one that does not, and removing the last voter.

**One judgement the work had to make.** The cluster identity that every peer
message carries no longer includes the voter list. It used to, which meant a
cluster that added or removed a voter changed its own identity and rejected every
peer that had not seen the change yet — a membership change could only ever be
applied to an empty cluster. Membership is a raft decision carried in the log, so
the identity names the cluster and its bootstrap image, not its current
membership. Three network tests pinned the old fingerprint and were updated with
that reasoning in a comment.

**A narrowing of the public surface**: `Node::start` and
`StorageEngine::attach_replication` took `&mut` they never used, which stopped a
server from attaching the engine it owns through a shared reference. Both take
`&`, and clippy found the six test call sites that had been passing `&mut` to
match.

Validation: `cargo test -p sonic-raft` (18: 4 durable-log unit, 8 consensus, 6
real-socket network), `cargo test -p sonic-server --lib` (97, including
`three_configured_nodes_form_one_cluster_and_commit_through_a_server_path` and the
ten operator tests), and `cargo clippy --workspace --all-targets -- -D warnings`.

What is *not* claimed: no production HA service is deployed, and the multi-node
run is three servers in one test process's threads, over real sockets, not three
machines. Everything such a deployment would exercise is implemented; the run
across separate hosts is not.

Two rows remain `PARTIAL`, and what blocks each is not something this repository
can produce: a cloud-marketplace listing needs a vendor account, a published and
scanned image and the marketplace's own certification; official
TPC/ClickBench/YCSB/Jepsen certification needs the certifying bodies to audit a
run against their specifications. Everything else in the table is implemented and
proved by a test.
