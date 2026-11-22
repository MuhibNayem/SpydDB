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
  The row remains `PARTIAL`: this is local hot/cold layout migration, not live
  S3/object reads, separate storage volumes, or access-frequency policies.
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

| Item | Remaining scope |
|---|---|
| P1-16 | Live S3/object reads, separate storage volumes, and access-frequency policies |
| P1-17 | Raft storage and query/session fencing implemented; bounded mutual-TLS transport implemented; server activation, snapshots/compaction and dynamic membership still required |
| P2-02 | Schema-flexible collections with engine-native document operations and security semantics |
| P3-02 | Statistics-driven physical planning, alternatives and cost comparison |
| P3-04 | Columnar merge join and vectorized coverage for the remaining safe operators |
| P3-06 | A statement-lifetime worker pool and a concurrently readable page table, so the measured scan speed-up is more than parity |
| P3-07 | A native machine-code JIT for the expressions the compiled evaluator handles |
| P4-10 | Direct cloud KMS providers with rotation, authentication and failure validation |
| P5-05 | Durable distributed transaction coordination and recovery |
| P6-03 | Remaining pgwire compatibility and client conformance coverage |
| P6-05 | Go, .NET, Rust, C, C++, PHP, Ruby drivers and conformance tests |
| P6-09 | Parquet, ORC, Avro, Arrow, Protobuf, COPY query source, FDW |
| P6-13 | Server-side pooling and multi-node balancing with safe session handling |
| P6-14 | Kubernetes operator and cloud-marketplace artifacts and publication validation |
| P8-12 | Official benchmark/certification work; local harnesses alone are not external certification |
| P9-01 | Raft storage core implemented; snapshots, dynamic membership, and server activation |
| P9-02 | Base/WAL shipping and Raft storage batches implemented; activated services, snapshots, and lifecycle |
| P9-03 | Election, fencing, and real-socket failover implemented; server activation, snapshots, and qualification |
| P9-08 | Static voters and heartbeat detection implemented; dynamic membership, discovery, and network authentication |

## P1-17 progress and next implementation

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

**P1-17 remains PARTIAL.** Next work must:

1. Integrate the bounded mutual-TLS network transport with cluster server lifecycle,
   configuration, leader routing/readiness, registry coordination, and
   multi-process frontend fault tests.
2. Implement complete snapshots/install/bootstrap and log/orphan reclamation;
   the retained log still has an admission budget, not compaction.
3. Add dynamic joint-consensus membership and learner catch-up.
4. Implement snapshot-consistent backup/restore and coordinated key distribution.
   Cluster-bound filesystem backup and local key rotation/retirement currently
   refuse the unsafe operation; these restrictions are remaining work, not a
   substitute for completion.
5. Finish statement/protocol behavior across concurrent schema changes and
   structured native wire errors; qualify client handling of uncertain commits.

Static voters, initial image digest and cluster identity must match. The
network library now supports TLS 1.3, mutual CA validation and per-voter leaf
certificate pins, bounded queues/buffers/decoding/connections, frame deadlines
and joined shutdown. Six real-socket tests cover durable cluster failover and
restart as well as hostile traffic and saturation. The network transport has
not yet been activated in the standalone server; no production HA service is
claimed. The asynchronous shipping API remains separate.

This increment's validation includes 8 query-cluster tests, SQL and prepared/
transaction regressions, the existing columnar/tiering/async replication gates,
Raft core tests (including process-abort recovery and stale-term refusal),
frontend unit/loopback tests, workspace check, and strict Clippy. Exact recent
summaries are `/tmp/sonicdb-query-replication-check.log`,
`/tmp/sonicdb-final-query-cluster.log`, `/tmp/sonicdb-server-replication-check.log`,
and `/tmp/sonicdb-protocol-outcome-check.log`. The network increment adds
`cargo test -p sonic-raft --all-features` (2 unit, 7 consensus integration and
6 real-socket integration tests), `cargo test -p sonic-query --test raft_queries`,
and workspace strict Clippy with all features. Its logs are
`/tmp/sonicdb-network-raft-final.log`, `/tmp/sonicdb-network-query-final.log`, and
`/tmp/sonicdb-network-clippy.log`. Build artifacts are cleaned at session end.

The items in the table remain incomplete. Direct cloud KMS
and marketplace/certification work require real service validation; local
harnesses must not be described as official external certification.
