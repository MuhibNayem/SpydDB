# SonicDB Omni Feature Matrix

> **Canonical feature source of truth.** This document owns feature scope,
> phase assignment, priority, and SonicDB status. The architecture document
> owns design rationale. If the two disagree, this document wins on scope and
> status; `docs/SONICDB_ARCHITECTURE.md` wins on design.

| Field | Value |
|---|---|
| Baseline date | 2026-11-01 |
| Products | PostgreSQL, MongoDB, ClickHouse, CockroachDB, Elasticsearch, SonicDB |
| Language decision | SonicQL is the only SonicDB language. PostgreSQL, MongoDB, ClickHouse, CockroachDB, and Elasticsearch languages are capability inputs, not SonicDB syntax commitments. |
| Status vocabulary | `DONE`, `PARTIAL`, `GAP`, `OUT` |
| Priority vocabulary | `MUST`, `SHOULD`, `MAY` |
| Vendor tag vocabulary | `CORE`, `EXT`, `ENT`, `CLOUD` |
| Owner | Architecture group |
| Review cadence | Every SonicDB release and every vendor major release |

## Contents

- [0. Rules](#0-rules)
- [Phase 1: Foundation](#phase-1-foundation-the-heartbeat)
- [Phase 2: The Voice](#phase-2-the-voice-sonicql-parser)
- [Phase 3: The Engine](#phase-3-the-engine-vectorized-execution)
- [Phase 4: The Shield](#phase-4-the-shield-security)
- [Phase 5: The Pulse](#phase-5-the-pulse-transactions)
- [Phase 6: The Wire](#phase-6-the-wire-networking)
- [Phase 7: The Migration](#phase-7-the-migration-hotcold-tiering)
- [Phase 8: The Eyes](#phase-8-the-eyes-observability)
- [Phase 9: The Swarm](#phase-9-the-swarm-distribution)
- [Appendix A: Types](#appendix-a-raw-type-register)
- [Appendix B: Indexes](#appendix-b-raw-index-register)
- [Appendix C: Protocols](#appendix-c-raw-protocol-and-ecosystem-register)
- [Appendix D: Proof](#appendix-d-benchmark-and-proof-register)
- [Appendix E: Sources](#appendix-e-source-register)
- [Appendix F: Decisions](#appendix-f-open-decisions)
- [Appendix G: Vendor families](#appendix-g-vendor-specific-feature-families)

## 0. Rules

### 0.1 What counts as a feature

A row is one capability a database must expose to an application, operator, or
client. API endpoints, syntax variants, and individual functions are grouped
under the capability they serve. The appendices hold the raw type, index,
protocol, and benchmark registers.

### 0.2 Status rules

| Status | Meaning |
|---|---|
| `DONE` | Implemented in SonicDB, covered by a test or reproducible check, and documented. |
| `PARTIAL` | Implemented for a defined subset. The gap is named in the row. |
| `GAP` | Not implemented. No claim may treat it as present. |
| `OUT` | Deliberately excluded from the current target, with a reason. |

`DONE` requires three pieces of evidence: code, a test or proof command, and
documentation. An architecture roadmap entry, a type name, a parser branch, or
a vendor feature is **not** evidence.

### 0.3 Vendor tags

| Tag | Meaning |
|---|---|
| `CORE` | Included in the vendor's core database/server. |
| `EXT` | Delivered by an official extension or add-on, such as PostGIS or pgvector. |
| `ENT` | Enterprise, paid, or separately licensed. |
| `CLOUD` | Delivered by the vendor's managed cloud platform, not necessarily the self-hosted core. |

The comparison is not "every managed service." It is the database capability
surface. Cloud-only features are marked so they cannot silently become parity
requirements.

### 0.4 Change control

1. Every new feature gets a new ID; IDs are never reused.
2. A feature move from `GAP` to `PARTIAL` or `DONE` changes this document in
   the same pull request as the code and test.
3. Vendor versions are updated at each release review. A feature that exists
   only in a newer vendor version is marked with the version in the source
   register.
4. A removed feature is marked `OUT` with the reason and replacement; rows are
   not deleted.
5. "Omni" means every `MUST` row for the pinned baseline. It does not mean
   every cloud service or every third-party extension.
6. When the ongoing phase needs a capability scheduled for another phase, pull
   a production-grade spine into the ongoing phase. Mark the row `PARTIAL` with
   a `spine:` proof and name the dedicated phase that will implement it in full.
   A spine is real code, tests, and operations; it is not a placeholder.
7. Every feature is also governed by [`docs/UNIQUENESS.md`](UNIQUENESS.md). A
   feature that violates a uniqueness rule is not merged, even if a vendor has
   it. If this matrix and the uniqueness rules conflict, the uniqueness rules
   win on identity and this matrix is corrected.

### 0.5 Phase status at a glance

| Phase | Scope | SonicDB status | Evidence |
|---|---|---|---|
| 1 Foundation | Storage, durability, recovery | `DONE` / spine gate PASS | `README.md`, `docs/SONICDB_ARCHITECTURE.md` Phase 1 |
| 2 Voice | Data model, types, SonicQL semantics | `DONE` / `PARTIAL` | `crates/sonic-query/src/{lexer,parser,analyzer,ast}.rs` |
| 3 Engine | Planning, execution, indexes, search | `PARTIAL` | `docs/COLUMNAR.md`; `crates/sonic-query/src/{plan,exec,columnar,zonemap}.rs` |
| 4 Shield | Authentication, authorization, encryption, audit | `DONE` / `PARTIAL` | `docs/SECURITY_ASSESSMENT.md`; `security.rs`, `encryption.rs` |
| 5 Pulse | Transactions, consistency, backup, PITR | `DONE` / `PARTIAL` | `docs/SONICDB_ARCHITECTURE.md` Phase 5; transaction tests |
| 6 Wire | Protocols, clients, ecosystem interfaces | `PARTIAL` | `docs/PROTOCOL.md`, `docs/HTTP_API.md`, `docs/PGWIRE.md` |
| 7 Migration | Tiering, time series, streams, materialized data | `GAP` / `PARTIAL` | `docs/SONICDB_ARCHITECTURE.md` Phase 7 |
| 8 Eyes | Observability, operations, qualification | `PARTIAL` | `docs/OPERATIONS.md`, `docs/LOAD_CEILINGS.md` |
| 9 Swarm | Distribution, HA, multi-region, DR | `GAP` | `docs/THREAT_MODEL.md`; architecture Phase 9 |

The short version: the single-node engine is substantial; the omni surface is
not complete. Distribution, search, vector/geo indexing, and CDC are the
largest missing domains.

Snapshot: **156 feature rows: 112 `DONE`, 21 `PARTIAL`, 23 `GAP`, 0 `OUT`.**
The counts are part of the document and are updated with the rows.

---

## Phase 1: Foundation (The Heartbeat)

**Goal:** durable storage with explicit corruption, crash, and upgrade
semantics.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P1-01 | Write-ahead log or journal | PG `CORE`: WAL with group commit; Mongo `CORE`: WiredTiger journal; ClickHouse `CORE`: parts and optional fsync, no WAL by default; CockroachDB `CORE`: Pebble WAL plus Raft log; Elasticsearch `CORE`: translog per shard | MUST | `DONE` | WAL, CRC32C, segment replay; storage tests |
| P1-02 | Torn-write and crash recovery | PG full-page writes and WAL redo; Mongo journal recovery; ClickHouse part recovery and merge; CockroachDB WAL replay and Raft recovery; Elasticsearch translog recovery; SonicDB double-write staging | MUST | `DONE` | double-write; crash tests |
| P1-03 | Page and record checksums | PG optional data checksums; Mongo WiredTiger checksums; ClickHouse part checksums; CockroachDB block checksums; Elasticsearch Lucene checksums; SonicDB CRC32C pages, log records, segments | MUST | `DONE` | page and log validation; corruption tests |
| P1-04 | Buffer pool, cache, mmap | PG shared buffers; Mongo WiredTiger cache; ClickHouse OS page cache and mark cache; CockroachDB Pebble block cache; Elasticsearch filesystem cache and Lucene; SonicDB buffer pool plus mmap | MUST | `DONE` | buffer-pool and mmap tests |
| P1-05 | Row, LSM, B-tree, and part storage | PG heap and B-tree; Mongo WiredTiger B-tree/LSM; ClickHouse MergeTree parts; CockroachDB Pebble LSM; Elasticsearch Lucene immutable segments; SonicDB B+ tree row store plus columnar segments | MUST | `DONE` | storage engine tests |
| P1-06 | Columnar storage and PAX | PG columnar via extensions only; Mongo none; ClickHouse native columnar; CockroachDB none; Elasticsearch doc values; SonicDB immutable columnar segments | SHOULD | `DONE` | independent column streams plus an offset-addressed row group for mixed PAX declarations; shared MVCC, indexes, compaction, encryption, legacy-row reads; `docs/COLUMNAR.md`; `cargo test -p sonic-query --lib --test columnar` |
| P1-07 | Compression codecs | PG pglz, LZ4, zstd, TOAST; Mongo Snappy, zstd; ClickHouse LZ4, ZSTD, delta, double-delta, Gorilla, bitpack; CockroachDB Snappy, zstd; Elasticsearch LZ4, deflate, best_compression; SonicDB dictionary, RLE, LZ4, ZSTD, and delta-bitpack for integer columns | MUST | `DONE` | dictionary, RLE, LZ4/ZSTD body selection, and delta-bitpack for consecutive integer columns; version 1/2 segments and legacy LZ4 bodies remain readable |
| P1-08 | Encryption at rest | PG OS/TDE extension; Mongo WiredTiger and Atlas encryption; ClickHouse encryption codec; CockroachDB encryption at rest and CMEK `ENT`; Elasticsearch host/cloud encryption; SonicDB page, log, and column encryption | MUST | `DONE` | `docs/STORAGE_ENCRYPTION.md`, `docs/ENCRYPTION.md` |
| P1-09 | Online backup and snapshots | PG `pg_basebackup`, `pg_dump`; Mongo filesystem snapshots, `mongodump`; ClickHouse `BACKUP`; CockroachDB `BACKUP`; Elasticsearch snapshot and restore; SonicDB live backup | MUST | `DONE` | backup/restore tests; isolated-host copy and verify pass; final drill 59.96 ms |
| P1-10 | Point-in-time recovery | PG WAL archive; Mongo oplog PITR; ClickHouse backup plus incremental; CockroachDB PITR; Elasticsearch snapshots only; SonicDB WAL archive, LSN and timestamp PITR | MUST | `DONE` | LSN/timestamp tests; isolated-host restore 59.96 ms; RPO bounded by archive interval |
| P1-11 | Large values and external objects | PG TOAST and large objects; Mongo GridFS; ClickHouse strings and external storage; CockroachDB large rows; Elasticsearch `_source`; SonicDB content-addressed 4 KiB chunks, 64 MiB version cap | MUST | `DONE` | `tests/large_values.rs`; 64 MiB cap |
| P1-12 | Garbage collection and compaction | PG vacuum/autovacuum; Mongo WiredTiger checkpoint/compaction; ClickHouse background merges; CockroachDB Pebble compaction; Elasticsearch segment merges; SonicDB version GC, partial-segment compaction, and retention-floor reclamation | MUST | `DONE` | `tests/columnar.rs`: compaction; reclamation after floor |
| P1-13 | Schema evolution and format version | PG `ALTER`; Mongo dynamic schema; ClickHouse `ALTER`; CockroachDB online schema changes; Elasticsearch mappings; SonicDB schema evolution and on-disk format marker | MUST | `DONE` | migration and format-marker tests; old binary cannot read `MVH3` |
| P1-14 | Storage quotas and admission | PG tablespaces and OS quotas; Mongo storage limits; ClickHouse quotas; CockroachDB storage limits; Elasticsearch disk watermarks; SonicDB tenant byte/row quotas and reserve space | MUST | `DONE` | tenant and quota tests |
| P1-15 | Data integrity and repair reporting | PG `amcheck`; Mongo `validate`; ClickHouse checksums; CockroachDB checksums; Elasticsearch checksums; SonicDB verified slots, pages, headers, and recovery report | MUST | `DONE` | storage edge-case tests |
| P1-16 | Tiered or remote storage | PG tablespaces; Mongo Atlas tiering; ClickHouse S3/object storage and TTL volumes; CockroachDB cloud storage; Elasticsearch searchable snapshots and data tiers | SHOULD | `PARTIAL` | local cold base/WAL archive plus bounded write-age row-to-column migration, manual hot promotion, fair background cursors, shared MVCC/encryption/quotas and crash recovery; live S3/object reads, separate storage volumes, and access-frequency policies remain; `docs/TIERING.md`; `tests/tiering.rs` |
| P1-17 | Storage-level replication | PG streaming replication; Mongo replica set; ClickHouse ReplicatedMergeTree; CockroachDB Raft; Elasticsearch primary/replica shards | MUST | `PARTIAL` | spine: async base/WAL shipping plus durable Raft-gated storage batches, quorum/read barriers and in-process failover/crash tests; query-state/epoch and uncertainty fences implemented; bounded pinned mutual-TLS transport verified over real sockets; server activation, snapshots and membership remain; `docs/REPLICATION.md`, `docs/RAFT.md` |

**Phase 1 exit criteria:** a crash at every durable boundary loses no
acknowledged write; a torn page is detected and repaired or refused; a backup
restores and PITR reaches a requested point; a newer format is refused rather
than misread. Current evidence covers the first three single-node cases; the
The isolated-host restore now passes with a measured 59.96 ms RTO. RPO is bounded
by the configured WAL archive interval. The asynchronous replication spine ships a
base and WAL to a standby and promotes at an exact LSN. A durable Raft storage
core now adds quorum commits and tested election/fencing, and query-state/session fences are implemented; complete server activation,
transport, snapshots and membership remain Phase 9. The cold base + WAL archive is a filesystem archive spine;
live remote object storage remains unimplemented. Bounded automatic hot/cold layout migration is implemented (`docs/TIERING.md`).

**Spine gate: PASS.** Every Phase 1 row is implemented or has a production
spine for the cross-phase dependency:

- P1-06: fully columnar and mixed PAX storage; mixed scans use the pointer-aware row operators.
- P1-07: dictionary, RLE, LZ4/ZSTD, and integer delta-bitpack are implemented.
- P1-16: local cold base/WAL archive and bounded automatic row-to-column migration with manual hot promotion; remote object storage is not implemented.
- P1-17: asynchronous base/WAL shipping and a durable Raft storage commit core;
  complete database HA remains Phase 9 (`docs/RAFT.md`).

Reproduce the gate with `./scripts/phase1_acceptance.sh`. It runs formatting,
clippy, all workspace tests, the isolated-host restore, the replication spine,
and the 1M-record point-read acceptance benchmark. The benchmark's worst p99 on
the reference Linux host is 9.79 µs against the 500 µs budget.

---

## Phase 2: The Voice (SonicQL Parser)

**Goal:** one expressive language over relational, document, search, vector,
and analytical data. SonicQL is the only public language; vendor languages are
input requirements.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P2-01 | Databases, schemas, tables, collections | PG databases, schemas, tables; Mongo databases and collections; ClickHouse databases and tables; CockroachDB databases, schemas, tables; Elasticsearch indices and data streams | MUST | `DONE` | collections and schemas work; SQL exposes `create schema`/`drop schema [cascade or restrict]`, schema-qualified relations, per-session `SET`/`SHOW search_path`, `current_schema`, and search-path resolution for create/drop table, index, alter, insert, update, delete, select, joins, and no-column inserts; a configured `Databases` registry gives each name its own store, catalog, and security catalog; pgwire selects it from the startup `database` parameter and HTTP from `X-Sonic-Database`, with per-connection `current_database`; pgwire SQL creates and drops databases, inherits the creating database's roles, refuses duplicate names and the default database, and refuses to drop a database that a connection is using; dynamic drop removes its directory |
| P2-02 | Flexible document model | Mongo schema-less documents, embedded documents, arrays; PG JSONB; Elasticsearch dynamic mapping and `_source`; SonicDB typed collections with JSON values | SHOULD | `PARTIAL` | spine: JSON values plus `json_get`/`json_text` paths; collections remain schema-typed |
| P2-03 | Scalar types | PG numeric, text, boolean, bytea, date/time, UUID, network, bit, XML; Mongo BSON types; ClickHouse numeric, String, Date/DateTime, UUID, Decimal; CockroachDB PostgreSQL types; Elasticsearch numeric, keyword, text, date, boolean, binary, IP | MUST | `DONE` | UUID, `inet`, `cidr`, `macaddr`, `bit(n)`, `varbit`, and validated `xml`; ordering, indexes, invalid-value refusal, JSON, reopen, and pgwire text mapping |
| P2-04 | Complex types | PG arrays, composite types, ranges, enums, hstore; Mongo embedded documents and arrays; ClickHouse Array, Tuple, Map, Nested, LowCardinality, Nullable; CockroachDB arrays and JSON; Elasticsearch object, nested, flattened, histogram | MUST | `DONE` | typed `T[]` and nested `T[][]` DDL up to eight levels, list literals, NULL elements, element-type refusal, ordering keys, index lookup, reopen, `array_length`, `array_contains`, 1-based element access, ordered `unnest`, and nested array storage; native `int4range`/`int8range`/`daterange`/`tsrange` with canonical bounds, containment, overlap, bounds access, invalid-bound refusal, and reopen; inline enums with declaration-order sorting, index lookup, invalid-variant refusal, and reopen; typed `hstore` with text/null validation, `hstore_get`/`hstore_has_key`/`hstore_keys`/`hstore_values`, and reopen, with explicit no-order/index rejection; inline `row { a: T, b: U }` composites with object literals, field access, field-type refusal, storage, and reopen; schema-qualified named `create type name as { ... }` composites with catalog persistence, nested named composites, arrays inside composites, declared-type field reads, dependencies that refuse a drop while a column, type, procedure parameter/result, or stored view column names them, transactional create/drop, and reopen |
| P2-05 | Vector, geo, and time-series types | PG `vector` via pgvector `EXT`, PostGIS geometry `EXT`; Mongo vector and GeoJSON; ClickHouse Array(Float32) vector, Geo types; CockroachDB vector; Elasticsearch dense/sparse vector, geo_point, geo_shape; SonicDB `vector(n)`, `geo_point`, `geo_polygon`, `json`, time-series collections | SHOULD | `DONE` | `vector(n)` with HNSW nearest-neighbor indexes, `geo_point` with R-tree containment/radius/nearest predicates, GeoJSON `geo_polygon` values with closed rings and holes, typed timestamps, JSON values, and dedicated `timeseries (ts, bucket <interval>)` collections with persisted bucket metadata and `time_bucket()` |
| P2-06 | Null and collation semantics | PG three-valued logic and collations; Mongo null/missing semantics; ClickHouse Nullable; CockroachDB PostgreSQL null semantics; Elasticsearch missing fields; SonicDB null ordering and collection comparison | MUST | `DONE` | null ordering; field-level `binary`/`nocase` and built-in ICU locale collations (en-US, de-DE, fr-FR, es-ES, it-IT, pt-BR, sv-SE, pl-PL, tr-TR, ja-JP, zh-CN, ru-RU) plus expression-level `COLLATE` for equality, in-list, between, sort, grouping, distinct, and joins; locale comparison and grouping use ICU sort keys, locale fields are refused as keys/indexes, the catalogue is exposed through `system \| stats collations`, and non-text/unknown-collation refusal is tested |
| P2-07 | Declarative DDL | PG `CREATE/ALTER/DROP`; Mongo collection and index creation plus validators; ClickHouse `CREATE/ALTER/DROP`; CockroachDB `CREATE/ALTER/DROP`; Elasticsearch index templates and mappings | MUST | `DONE` | `catalog.rs`, DDL tests |
| P2-08 | DML and upsert | PG `INSERT/UPDATE/DELETE/MERGE`; Mongo insert/update/delete/replace and bulk writes; ClickHouse insert, mutations, lightweight delete; CockroachDB `INSERT/UPDATE/DELETE/UPSERT/MERGE`; Elasticsearch index/update/delete/bulk/update-by-query | MUST | `DONE` | multi-row insert, set-based update/delete, upsert, atomic MERGE; bulk semantics tested |
| P2-09 | Joins | PG inner/left/right/full/cross/lateral/anti; Mongo `$lookup` and `$graphLookup`; ClickHouse inner/left/right/full/cross/as-of; CockroachDB SQL joins; Elasticsearch no general joins, only nested and parent/child | MUST | `DONE` | inner/left/right/full/semi/anti/cross tests |
| P2-10 | Subqueries and CTEs | PG scalar/IN/EXISTS/ANY/ALL, correlated subqueries, recursive CTEs; Mongo subpipelines and `$lookup`; ClickHouse scalar/IN/EXISTS, limited correlated; CockroachDB full SQL; Elasticsearch no SQL subqueries; SonicDB uncorrelated subqueries | MUST | `DONE` | non-recursive and recursive CTEs, correlated EXISTS/scalar, depth/row budgets, tenant/RLS tests |
| P2-11 | Window functions | PG full SQL window frames; Mongo `$setWindowFields`; ClickHouse window functions; CockroachDB SQL windows; Elasticsearch no SQL windows; SonicDB row_number, rank, dense_rank, lag, lead, first/last, aggregates over frames | MUST | `DONE` | window tests |
| P2-12 | Aggregation and grouping | PG aggregates, `GROUPING SETS`, `ROLLUP`, `CUBE`, `FILTER`; Mongo `$group`, `$bucket`, `$facet`; ClickHouse aggregates and combinators; CockroachDB SQL aggregates; Elasticsearch metric/bucket/pipeline aggregations; SonicDB aggregates over direct columns | MUST | `DONE` | ROLLUP, CUBE, GROUPING SETS, repeated sets, NULL keys, CTE composition, set-budget refusal |
| P2-13 | Set operations | PG `UNION/INTERSECT/EXCEPT`; Mongo no general set algebra; ClickHouse `UNION/INTERSECT/EXCEPT`; CockroachDB SQL; Elasticsearch no; SonicDB set operators | MUST | `DONE` | `union`, `union all`, `intersect`, `intersect all`, `except`, `except all`; multiset test |
| P2-14 | Views and materialized views | PG views and materialized views; Mongo read-only views and on-demand materialized views; ClickHouse views and incremental materialized views; CockroachDB views; Elasticsearch transforms and rollups; SonicDB catalog views | SHOULD | `DONE` | persistent read-only `create view`/`drop view`; `create materialized view ... as`, stored builds, `refresh materialized view`, `drop materialized view [if exists]`, per-tenant builds with tenant-isolated reads and refreshes, stale/orphan reclaim, crash recovery, and base-backup/LSN PITR; incremental materialized refresh is covered by P3-20; continuous aggregates are covered by P7-05 |
| P2-15 | Constraints and keys | PG primary, unique, foreign, check, exclusion; Mongo unique and schema validators; ClickHouse primary key and constraints; CockroachDB full constraints; Elasticsearch no constraints; SonicDB primary, unique, not-null, row-level `check`, foreign keys, and equality exclusion | MUST | `DONE` | equality exclusion on insert/update, NULL-safe, reopen; range/overlap rejected |
| P2-16 | User-defined functions, procedures, triggers | PG SQL/PLpgSQL functions, procedures, triggers; Mongo stored JavaScript and server-side functions; ClickHouse UDFs and executable UDFs; CockroachDB UDFs and stored procedures; Elasticsearch ingest processors and runtime fields | SHOULD | `DONE` | spine: persistent scalar `create function name as <expression>` with recursion detection; persistent `create procedure name(...) [security definer|invoker] as [let variable = expression; ...] (<query> | repeat <count> { <query> } | for <name> in (<source>) { <query> } | while <condition> { set <name> = <expression>; ... <query> } | transaction { <query>; ... <query> })` with typed parameters, `$1`/`$name` body parameters, procedure-local scalar `let` variables with inferred data types evaluated in declaration order per call and referenced as `$name` without subqueries, mutable variables through `set` inside `while`, bounded counted `repeat` loops with a 1-based `$iteration`, concatenated iteration rows, and a 10,000-iteration cap, `for` loops over a one-column source with a scalar loop variable, source-order concatenation, source/body authorization, and a 10,000-source-row cap, `while` loops with a boolean condition, ordered assignments, per-iteration state, concatenated rows, and a 10,000-iteration cap, atomic write `transaction { ... }` blocks with ordered insert/update/delete/upsert pipelines, a final read, commit as one serializable autocommit batch outside a transaction, savepoint-backed call scopes inside an explicit transaction, definition/call authorization under the selected security context, caller-tenant writes, frozen final-read columns, whole-block rollback on any failure, and recovery of the enclosing transaction after a failed call (explicit savepoint statements inside a block are not exposed), `call name(...)`, `drop procedure [if exists]`, invoker security and definer security with the defining session's user, user_id, roles, and ABAC attributes captured at definition and the caller's tenant retained at call, frozen result columns, duplicate-name refusal, and reopen; statement-level and row-level `before`/`after` triggers for `insert`, `update`, and `delete` with `drop trigger [if exists]`, tenant-scoped firing, overlay-atomic rollback with the statement, direct self-trigger refusal, an eight-firing depth bound, target-collection drop cleanup, reopen, `for each row` binding of `old.<field>`/`new.<field>` with event-appropriate refusal, statement/row coexistence, pre-write visibility for BEFORE bodies, and `new | set { ... }` transforms on before insert/update row triggers that change the pending row before constraints, apply in trigger-name order, and are visible to later before and after triggers; transforms cannot use subqueries |
| P2-17 | Sequences and identity | PG sequences, identity, `SERIAL`; Mongo ObjectId and counters; ClickHouse no sequences; CockroachDB sequences and identity; Elasticsearch auto-generated `_id`; SonicDB catalog keys | MUST | `DONE` | persistent `create sequence`/`drop sequence`/`nextval` with reopen test; `auto_increment` identity |
| P2-18 | Prepared statements and parameters | PG extended protocol and `PREPARE`; Mongo parameterized commands; ClickHouse query parameters; CockroachDB prepared statements; Elasticsearch templated search; SonicDB numbered parameters and prepared plans | MUST | `DONE` | prepared tests; pgwire extended protocol |
| P2-19 | Full-text, vector, and geo query syntax | PG `tsvector/tsquery`, pgvector operators, PostGIS predicates; Mongo `$text`, Atlas Search, `$geoWithin`, `$near`; ClickHouse `hasToken`, distance functions; CockroachDB `tsvector` and vector operators; Elasticsearch `match`, `knn`, `geo_*`; SonicDB equality/range only | SHOULD | `DONE` | full-text postings/BM25, HNSW recall + fallback, geo bbox/radius/nearest, and cross-model candidate intersection |
| P2-20 | Explain and query inspection | PG `EXPLAIN`, `EXPLAIN ANALYZE`; Mongo `explain()`; ClickHouse `EXPLAIN`; CockroachDB `EXPLAIN`; Elasticsearch profile API; SonicDB `explain` and `explain analyze` with measured rows/time | MUST | `DONE` | parser and measured output tests; distributed plans are Phase 9 |
| P2-21 | Partitioning and inheritance | PG declarative partitioning and inheritance; Mongo sharding and zone sharding; ClickHouse partitions and partition pruning; CockroachDB partitions and geo-partitioning; Elasticsearch index sharding; SonicDB collection scan | MUST | `DONE` | 16-bucket hash partitions, ordered range partitions, and list partitions with a default partition; partition-aware row/index/model resolution; equality pruning; update/delete routing; tenant quota accounting; base-backup/WAL PITR; `explain` partition counts; reopen. Legacy collections stay on the old key format |
| P2-22 | Query hints and optimization controls | PG planner settings and extensions; Mongo hints; ClickHouse settings and `FINAL`; CockroachDB optimizer hints and settings; Elasticsearch search preferences; SonicDB configuration only | MAY | `DONE` | `hint index(name)` requires that index; missing index, wrong access path, unsupported hint, and `no_cache` fail closed; config-based selection remains |

**Phase 2 exit criteria:** SonicQL can express every `MUST` operation in this
table without falling back to a hidden SQL parser. Current gaps are the
remaining `PARTIAL` rows above. Materialized views are covered by P2-14;
incremental materialized views are covered by P3-20; continuous aggregates are covered by P7-05.

---

## Phase 3: The Engine (Vectorized Execution)

**Goal:** one planner and execution engine for transactional and analytical
workloads, with dedicated search, vector, and geo operators.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P3-01 | Parser, analyzer, planner | PG parse/analyze/rewrite/plan; Mongo query parser and aggregation optimizer; ClickHouse SQL parser and logical/physical plans; CockroachDB cost-based optimizer; Elasticsearch query DSL parser; SonicDB lexer/parser/analyzer/plan | MUST | `DONE` | `parser.rs`, `analyzer.rs`, `plan.rs` |
| P3-02 | Cost-based optimization | PG statistics and cost model; Mongo plan ranking; ClickHouse cost heuristics; CockroachDB cost-based optimizer; Elasticsearch query rewrite; SonicDB rule/access-path selection with an ordered index scan for top-k | MUST | `PARTIAL` | no full cost-based physical planner; the ordered index scan (`docs/ENGINE_PERFORMANCE.md`) is a rule, not a cost decision: a bounded sort is served by an index whose stored direction matches the sort, and the scan stops after `n` accepted rows, which took the measured top-20 over 200 000 rows from 62.1 ms to 1.3 ms |
| P3-03 | Logical and physical operators | PG executor; Mongo aggregation stages; ClickHouse operators; CockroachDB distributed operators; Elasticsearch query and aggregation tree; SonicDB scan, filter, join, aggregate, sort, window, subquery | MUST | `DONE` | row operators exist for every shape; columnar fast paths cover scan, filter, project, aggregate, distinct, all join kinds, and sort/window over safe full columnar scans; sort/window consume decoded columnar rows directly while keeping row-equivalent key/frame algorithms; masks, policies, audit, indexes, downsampling, materialized scans, and unsafe shapes retain the row path; columnar sort/window tests are differential against the row answers |
| P3-04 | Vectorized execution | PG no general vectorized executor; Mongo no; ClickHouse native; CockroachDB vectorized engine; Elasticsearch doc values; SonicDB batch decode and chunk predicates | SHOULD | `PARTIAL` | columnar scans, predicates, aggregates, sort/window, distinct, and inner/left/right/full/semi/anti hash joins for safe full scans; no columnar merge join, limited SIMD coverage, and masked/indexed/partial shapes fall back to row operators; parallel scheduling is separately tracked by P3-06 |
| P3-05 | SIMD kernels | PG limited; Mongo no; ClickHouse AVX2/AVX-512 plus runtime dispatch; CockroachDB limited; Elasticsearch Lucene vectorization; SonicDB AVX2 and NEON comparison masks with scalar fallback | SHOULD | `DONE` | AVX2 integer/finite-`f64` comparisons plus sum/min/max/count aggregation kernels, NEON comparison kernels on AArch64, runtime dispatch, and scalar fallback; NaN/null/overflow semantics are cross-checked; the AArch64 path is not runtime-qualified on this x86 host |
| P3-06 | Parallel query execution | PG parallel query; Mongo parallel replication and aggregation; ClickHouse multi-thread/multi-node; CockroachDB distributed execution; Elasticsearch shard parallelism; SonicDB parallel full scans, parallel index scans, and parallel join probes | MUST | `PARTIAL` | `docs/ENGINE_PERFORMANCE.md`; a full scan splits into ordered, disjoint key ranges by galloping sampling, read by up to 16 scoped-thread workers, with the policy predicate, masks, audit rules, and pushed-down filter applied on the workers because all of them are row-local; the split is even to a few percent and `scan_split_report` makes its balance observable; measured **1.91x on eight workers at 200 000 page-resident rows**; **an index scan is split the same way** — the entry range is cut into ordered sub-ranges and each worker reads one with its own `ScanOperator` narrowed to that range, with the immutable decoded-column cache shared between workers, measured **2.2-2.6x**, which took the server-path range query to 11 ms against PostgreSQL's 19.6; **the columnar full scan is split by segment**, measured 4.5x on a filtered range and 3.2x on a full scan; **a hash join's probe is split across workers** (each answers with the rows it found and the right rows they matched, and the emitting thread applies both in left-row order), measured **1.5x on a dense-key join and 1.8x on the same with a row condition**, but **0.8x when a left row matches one right row**, because building the right-side table is a sequential pass (21 ms of an 89 ms join) that no split of the probe touches; **the aggregate fold is split too**, the way ClickHouse aggregates: each worker folds a slice into a private `GroupingSet` and the partials are merged once at the end, measured in one process at **1.10x on a one-row-per-group grouping** (200 000 groups, 188.7→171.0 ms) and at parity on dense ones (1 000 groups 80.5→82.2 ms, 64 groups 78.5→80.1 ms), where a split has nothing to divide; reaching that took five measured corrections, four of which were regressions that are recorded in `docs/ENGINE_PERFORMANCE.md` — a quadratic merge, a per-batch re-merge, a 256-row slice, a blind first decision, and an inverted sparsity test — plus two pre-existing merge bugs it exposed (a keyless grouping was never merged, and a shared distinct value was counted twice, which also affected the spill path); **a mutated collection is no longer slow** — a per-segment mutation stamp records which segments a write superseded an ordinal in, so a scan skips the walk of every row key entirely: a mutated ` — **still `PARTIAL`, not `DONE`**: the parallel execution above is complete and measured, but the item's exit condition is throughput against the reference engine, and on a like-for-like server-side measure (SonicDB `elapsed_ms` against ClickHouse's `X-ClickHouse-Summary` `elapsed_ns`) 200 000 rows answer in 14 ms where ClickHouse answers in 4.35-5.35, so the parallelism is real and the absolute scan cost is not yet competitive; **the cause is now measured rather than assumed** — `count`, which decodes every column and builds no row, answers in 3 ms, so 11 of the scan's 14 ms is materialising 200 000 rows, and a flat arena with no per-row allocation measured no faster (17.88 ms against 16.45), while `sizeof(Value) = 48` against ClickHouse's 8-byte column cells means the same six columns move 57.6 MB against 9.6 MB — a projection is now cheaper than a full scan (`pick id` 21.5 -> 14.7 ms, below the 16.0 ms six-column scan) because values move down in place and the row is truncated, which is what a columnar engine should do, but that cannot close a 6x difference in cell width, so the remaining gap is the representation and not the parallel execution this item is about || count` measured **31.90 ms -> 2.03 ms (15.7x)** with the answer identical, a mutated `group by` **39.09 ms -> 9.40 ms (4.2x)** and at parity with append-only (10.91 vs 11.69 ms), and the grouped fast paths now admit a segment the stamp does not name; **a primary-key range splits like the full scan it shortens** — `open_parallel_scan` accepted only `Access::Full`, so `where id < …` was read on one thread however wide it was, though it is the same walk of the same segments with both ends shortened; measured in release over half of 200 000 columnar rows, **43.9 ms on one worker against 11.0 ms on eight (4.0x)** — and a **point lookup is deliberately not split**, because `get id = 5` resolves to the same access with the whole key fixed, and splitting it broke strict serialisability in `a_concurrent_transaction_history_is_strictly_serializable` and what I had recorded for four turns as a flaky linearizability test; both are green now, with `split_report` accepting the same two accesses so the balance of that split stays observable, and `a_primary_key_range_is_split_across_workers` failing without the change — unlike the differential test beside it, which passes either way; **which shapes are parallel is now measured rather than inferred** — `scan_is_parallel` reports the operator's own decision, and in a release build over 100 000 columnar rows full scan, primary-key range, filter, index range, sort/top-k, distinct, grouped aggregate and count all report parallel, while a **point lookup** is sequential on purpose (it is the same access as a range with the whole key fixed, splitting it broke strict serialisability, and it costs 0.272 ms on one thread) and **the grouped aggregate now folds across workers too**: `ColumnarAggregateOperator` walked every segment on the calling thread while the scan beside it split the same segments, so the positional fold's shape is resolved once and each worker folds its own slice into private `SegmentGroups` merged in segment order, measured in process over 200 000 rows and 100 segments at **2.5x on `group by bucket | agg count()` (2.23-2.32 -> 0.89-1.00 ms) and 2.9x on `count()+sum(amount)` (3.88-3.99 -> 1.33-1.41 ms)**, which took the aggregate from 6 ms to **1 ms against ClickHouse's 3.4-4.1 ms** in three separate live repetitions; that work also found `columnar::integer_body` refusing `DELTA_BITPACK`, the encoding a rising integer column is written as, so a grouped `sum` had been falling back to the row path on exactly the columns a `sum` is for; **a `| count` no longer expands a segment to add one per row** — the row count is four bytes in the header, so an append-only segment (or one the mutation stamp does not name) answers its count from the header and decodes only when a predicate or a superseded ordinal needs the rows, measured in process over 200 000 six-column rows at **5.03 -> 1.71 ms**, with a test that requires the answer after a delete, after three more, and after an update that removes no row, and that fails when the fast path is made to ignore the stamp; **and the filter's sparse decode** reads the predicate's columns whole and every reported column only at the kept ordinals, which is what took the filter from 5 ms to **3-4 ms**; **a mutated collection keeps its parallelism**, which was the last named gap here: the mutation stamp names the segments a write superseded an ordinal in, and every other segment is split across the workers as it is for an append-only collection — measured in process after one `delete` and one `set` over 200 000 rows, one worker against eight, the **scan at 48.26 -> 15.44 ms (3.13x, repeated 2.92x and 2.94x), the filtered count at 12.63 -> 2.64 ms (4.78x, repeated 5.45x and 5.88x) and the grouped aggregate at 5.43 -> 3.32 ms (1.64x, repeated 2.34x and 3.45x)**, where all three had been 1.00x because a single guard refused every non-append-only collection; the segments the stamp names are still folded through the per-row path that proves each ordinal live, and their results merge **in segment order** so a group is reported where one thread reports it — an ordering the first version got wrong (one thread `[0,1,2,...]`, eight `[2,0,1,3,...]`) with identical counts and sums, which `a_mutated_collection_keeps_its_parallelism_and_its_answer` now catches by requiring the reported buckets to be `0..20`; the ordered/top-k access stays sequential by design because it reads the first entries in index order and stops; **the grouped aggregate no longer allocates per group**, its folds are flat columns and the consumer reads them directly, measured in process at 22.31→14.6 ms for 1 000 keys over 200 000 rows; **an index entry now carries the pointer of its row** on the insert and update paths, with the empty value an older entry holds still resolved the old way, which removes a redundant read but measured **neutral** — 30.5/31.3/32.8 ms against 31.7/27.4/26.0 ms for the range query of 200 000 rows — because the read it replaced was already a buffer-pool hit and an index scan's cost is decoding the segment's columns; **partitioned collections were never sequential** — a partitioned collection stores every row under the same prefix the split cuts, so `open_parallel_scan` splits it like any other full scan, measured at **1 127 ms on one thread against 881 ms on eight (1.28x) over 200 000 rows**, and *slower* on eight (0.81x) over 20 000 rows because the split samples the whole keyspace and a small table does not pay for it, with `tests/partition_scan.rs` guarding the split report, the answer against one thread, and the timing |
| P3-07 | JIT or runtime compilation | PG LLVM JIT `CORE`; Mongo no; ClickHouse LLVM expression compilation; CockroachDB no full JIT; Elasticsearch no JIT; SonicDB compiled expression programs lowered to machine code | MAY | `DONE` | `docs/ENGINE_PERFORMANCE.md`; `src/compile.rs` resolves an analyzed expression once into a stack program (comparisons with a fixed collation, three-valued and/or/not, is null, in/between over constants, checked arithmetic, lower/upper/length/substring/concat/now, numeric cast, columns/literals/parameters), and **`src/jit.rs` lowers its numeric shapes to machine code through Cranelift** — a modelled numeric column against a modelled literal, `and`/`or`/`not` over such comparisons with SQL three-valued logic, and signed integer arithmetic feeding them — emitted as `extern "C" fn(*const i64, *const u8) -> u8` with no allocation; measured in separate processes at **16.6 ns against the stack interpreter's 85.5 ns (5.2x)** on one row, and **about 21% faster end to end** on a twenty-term conjunction over 100 000 rows (22.9/24.7/23.4 ms against 30.6/29.0/29.8 ms, ranges disjoint); **a filter-light scan does not move**, because the filter is ~1.4 ms of an ~8 ms run and row decoding is the rest; `tests/native.rs` proves the scan executes the native body at runtime (a 500-row filtered query records 500 native and 0 interpreted evaluations) and requires native, interpreter, and tree answers to agree, including on nulls, `i64::MIN`, and `i64::MAX`; the body reports arithmetic overflow instead of wrapping so the interpreter keeps the error; subqueries, window calls, scan-resolved functions, `like`, text, non-binary collations, and unsigned arithmetic fall back to the interpreter; **the shapes that used to keep the interpreter are compiled now**: `in`/`not in` over numeric constants, `between`/`not between`, `is null`/`is not null`, arithmetic negation, and a program rooted at arithmetic — the last two because the calling convention returned one tri-state byte and now returns a `#[repr(C)]` tag and number, so a numeric answer can leave the body at all; measured with the backend on and off over 100 000 rows at **`between` 2.91 -> 1.65 ms (1.8x), `in` 3.16 -> 1.47 ms (2.2x), `-amount > -500` 7.21 -> 5.13 ms (1.4x), `amount * 3` 14.40 -> 12.80 ms (1.1x)**; the new tests found that negating `i64::MIN` wrapped in the generated body where the interpreter raises an out-of-range error, now reported as an overflow so the interpreter owns that row, and `the_new_shapes_really_run_natively` requires each shape to have a body rather than merely to agree, so a silently declined shape cannot pass ||
| P3-08 | Join algorithms | PG nested loop, hash, merge; Mongo `$lookup`; ClickHouse hash, grace hash, sort-merge, index join; CockroachDB distributed hash/merge/lookup; Elasticsearch nested; SonicDB row and columnar hash join | MUST | `DONE` | row hash join; sort-merge join when both equality inputs deliver the join key in order; grace hash join partitions both equality inputs to spill files when the build side exceeds memory; columnar hash join for inner/left/right/full/semi/anti over two full columnar scans, with the row path as fallback |
| P3-09 | Aggregation execution | PG hash/sorted/grouping sets; Mongo pipeline accumulators; ClickHouse hash/sorted and combinators; CockroachDB hash/distributed aggregation; Elasticsearch metric/bucket/pipeline; SonicDB global/grouped direct-column hash aggregate | MUST | `DONE` | global/grouped hash aggregation, columnar direct-column aggregates including distinct sets with row-spill fallback, bounded `rollup`/`cube`/`grouping sets` with empty-set semantics and memory refusal, and row-path fallback for masked and policy-filtered scans; the columnar path skips the visibility walk for an append-only collection (write counters prove no update or delete), encodes the group key from a borrow, and checks its deadline every 256 rows, which took a 200 000-row grouped aggregate from 80.7 ms to 27.5 ms on the columnar layout and a count from 71 ms to 0.5 ms; `tests/columnar_aggregate.rs` is differential against the row engine and proves a delete or an update turns the shortcut off; a global aggregate of a whole-number column now folds the encoded column directly (`src/columnar_aggregate.rs`) without materialising a `Value` per cell, which took `count()+sum()` over 200 000 rows from 6.6 ms to 3.7 ms, faster than ClickHouse's 4.4 ms on the same query, and the grouped form went from 20.1 ms to **6.0 ms** against ClickHouse's 4.4 ms through a positional grouping table for a single whole-number key (`src/group_by.rs`) and a decoder that reads a numeric column to `i64` without constructing a `Value` per dictionary entry (`columnar::integer_column`) |
| P3-10 | Sort and spill | PG external sort; Mongo disk use; ClickHouse external sort; CockroachDB disk spill; Elasticsearch no user sort spill; SonicDB external sort spill | MUST | `DONE` | external sort spill, bounded hash-aggregation spill with partial-group merge, window-partition spill with input-order restore, and bucketed subquery `IN` set spill; tests cover each path and temporary-file cleanup |
| P3-11 | Window execution | PG full frames; Mongo `$setWindowFields`; ClickHouse window functions; CockroachDB; Elasticsearch no; SonicDB row partition frames, prefix sums, segment tree min/max | MUST | `DONE` | window tests |
| P3-12 | Subquery execution | PG correlated/uncorrelated; Mongo subpipelines; ClickHouse limited; CockroachDB decorrelation; Elasticsearch none; SonicDB correlated execution | MUST | `DONE` | equality-correlated `EXISTS`/`NOT EXISTS`/`IN`/`NOT IN` and scalar aggregates rewrite to joins; non-equality `EXISTS`/`NOT EXISTS`/`IN`/`NOT IN` rewrite to nested-loop semi/anti joins; non-equality scalar aggregates use the exact per-row engine; nested correlated scalars preserve the complete enclosing-frame stack; differential tests cover nulls, filtering, fallback, sorted anti joins, and level-2 references |
| P3-13 | Columnar scan and projection | PG extensions; Mongo no; ClickHouse native; CockroachDB columnar not primary; Elasticsearch doc values; SonicDB segment decode, pointer visibility, projection | MUST | `DONE` | selected column decoding, primary-key decoding for pointer visibility, vectorized predicates, and projection tests; generic scans no longer decode unneeded fields; an index probe on a segment store decompresses only the columns its plan and its entry check read (`columnar::decode_row_selected`), keeps the segments it visits in a bounded cache, and verifies a segment's checksum once when the segment enters that cache, and a probe reads its fields from a column decoded once per immutable segment and cached by `(segment, field)`, which took a filtered count from 179 ms to **18 ms** and a range scan from 540 ms to **31 ms** on 200 000 rows against ClickHouse's 4.25 and 4.51 ms; the ordered index scan now also runs against a segment store, because it reads the index — an ordinary row-ordered tree on either layout — so a columnar `sort ... take` reads 20 index entries instead of 100 segments, taking top-k from **117 ms to 2.3 ms**, faster than ClickHouse's 3.50 ms |
| P3-14 | Zone maps and skipping | PG BRIN and min/max; Mongo no general zone maps; ClickHouse primary sparse index, min-max, set, bloom, projections; CockroachDB zone maps? no; Elasticsearch block-level skipping; SonicDB min/max/null stats with conservative rules | MUST | `DONE` | zone-map tests |
| P3-15 | B-tree and hash indexes | PG B-tree, hash, GiST, SP-GiST, GIN, BRIN; Mongo B-tree, hashed, text, geospatial; ClickHouse primary and skip indexes; CockroachDB B-tree; Elasticsearch inverted index; SonicDB B-tree, hash, blind index | MUST | `DONE` | index tests |
| P3-16 | Full-text index and relevance | PG GIN/tsvector and ranking; Mongo text index and Atlas Search; ClickHouse token/skip indexes, no full relevance engine; CockroachDB full-text search; Elasticsearch inverted index, analyzers, BM25; SonicDB Unicode tokenizer, inverted postings, `match`, BM25 `score` ordering | SHOULD | `DONE` | full-text indexes maintained through insert, update, delete, and reopen; `match` conjunction and BM25-ranked scan order covered; masked and row-policy scans fall back to the generic path |
| P3-17 | Vector ANN indexing | PG pgvector HNSW/IVF `EXT`; Mongo Atlas Vector Search; ClickHouse vector similarity and ANN indexes; CockroachDB vector index; Elasticsearch HNSW; SonicDB HNSW | SHOULD | `DONE` | persisted HNSW graph, L2/cosine nearest queries, insert/update/delete maintenance, and recall tests |
| P3-18 | Geospatial indexing and predicates | PG PostGIS GiST/SP-GiST `EXT`; Mongo 2dsphere/2d; ClickHouse geo functions and skip indexes; CockroachDB geospatial types; Elasticsearch BKD trees and geo queries; SonicDB geo_point and geo_polygon R-tree | SHOULD | `DONE` | `geo_point` R-tree indexes support containment, radius, and nearest predicates; `geo_polygon` values are stored as validated GeoJSON and indexed by every cell their bounding box covers, with exact `geo_contains` filtering, deduplication across cells, and insert/update/delete; point predicates and polygon containment have full-scan/index agreement tests |
| P3-19 | Approximate algorithms | PG HyperLogLog extension; Mongo no core HLL; ClickHouse `uniq`, `quantile`, t-digest; CockroachDB no broad approximate set; Elasticsearch cardinality and percentiles; SonicDB HLL and bounded percentile sketches | MAY | `DONE` | `approx_count_distinct` with a 4,096-register HyperLogLog sketch and `approx_percentile` with a bounded centroid sketch; both are bounded, merge across spill, skip NULL, document their error, and are checked against exact answers |
| P3-20 | Materialized and incremental views | PG materialized views with refresh; Mongo on-demand materialized views; ClickHouse incremental materialized views; CockroachDB materialized views; Elasticsearch transforms and rollups; SonicDB full-refresh and append-only incremental materialized views | SHOULD | `DONE` | create/read/refresh/drop with atomic build replacement, interrupted-refresh preservation, tenant isolation, crash reclamation, PITR restore, and an optional interval-based refresh worker; `incremental on <field>` appends rows above a primary-key watermark when source counters prove no update/delete or filtered ambiguity, otherwise it falls back to a full rebuild; incremental state survives reopen and is checked against full recomputation |
| P3-21 | Prepared-plan and query cache | PG prepared statements and plan cache; Mongo query plan cache; ClickHouse query cache; CockroachDB prepared statements; Elasticsearch request cache; SonicDB prepared plans and bounded result cache | SHOULD | `DONE` | owner-scoped HTTP prepared plans plus a process-local result cache keyed by statement, bound values, session security fingerprint, snapshot, and catalog generation; volatile `now()`/`current_*` statements, transactions, streams, and writes bypass it; bounded to 256 entries and 16 MiB |
| P3-22 | Resource management and isolation | PG memory/parallel/workload controls; Mongo WiredTiger cache and operation limits; ClickHouse memory, concurrency, I/O, workload classes; CockroachDB admission control and memory monitors; Elasticsearch circuit breakers and search queues; SonicDB per-query memory budget and cancellation | MUST | `DONE` | per-workload connection, active-query, memory, wall-clock, and result-row limits keyed by the authenticated `workload` attribute across SonicWire, pgwire, and HTTP; the stricter of tenant and workload bounds applies; query cancellation and the per-query memory budget remain enforced; no parallel query execution to admit |
| P3-23 | Background compaction and maintenance | PG vacuum; Mongo checkpoint/compaction; ClickHouse merges; CockroachDB compaction; Elasticsearch merges; SonicDB version GC and whole-segment GC | MUST | `DONE` | background version GC and retention floor; whole-segment reclamation; partially obsolete columnar segments rewrite their current rows after the floor and retain the old segment for PITR; explicit `maintain` command; compaction/reclamation tests |
| P3-24 | Search application features | PG highlighting and suggestions via extensions; Mongo Atlas Search; ClickHouse no relevance engine; CockroachDB basic; Elasticsearch highlighters, suggesters, percolators, runtime fields, synonyms, results pinning; SonicDB highlighting, snippets, suggestions, synonyms, percolation, pinning, runtime values | SHOULD | `DONE` | `docs/ENGINE_PERFORMANCE.md`; `src/search.rs` implements highlighting and snippets that split and fold with the same analyzer as the index, so a marked word is a word the index matched; `highlight`/`snippet` are SonicQL functions with custom markup; suggestions rank by documents then frequency then term; one-hop synonym expansion with clause matching; bounded percolation; deterministic pinning; runtime values through the ordinary expression language; 17 unit and 13 integration tests |
| P3-25 | ML, graph, and inference | PG extensions; Mongo Atlas capabilities; ClickHouse ML functions and dictionaries; CockroachDB vector search; Elasticsearch ML, inference, graph explore; SonicDB vector kernels, model inference, in-database training, and graph traversal | MAY | `PARTIAL` | `docs/ML_GRAPH_INFERENCE.md`; `src/ml.rs` provides vector kernels, a linear/logistic/decision-list model in JSON scored with `ml_score`/`ml_class` (a null feature is an error, not a zero), reachability/shortest-path/degree over an edge-list collection bounded by hops and visited nodes, indexed so a walk reads only the visited nodes' edges, and **in-database training as a real aggregate**: ` — **still `PARTIAL`, not `DONE`**: every algorithm and target above is implemented and differentially tested, which closed the item's only named gap, but it is retired only together with the like-for-like measurement that P3-06 records, and that measurement does not yet favour SonicDB on the scan || agg ml_train(features)` fits one linear or logistic model per group over the rows of the relation it reads, answers its JSON form, and is parsed, planned, and executed like `sum` (`AggregateFunction::MlTrain`, an `Accumulator::Training` that keeps its group's rows, and a refusal of the vectorized kernels, which carry no rows); the fit is deterministic gradient descent whose step is derived per coordinate from the loss's own curvature bound -- `||x||^2/n` for least squares, `||x||^2/4n` for the logistic loss, and each its own for the bias, which carries no feature and was measured leaving the intercept short when it shared the weights' step; tests require a grouping to **recover the slope 2 and intercept 1 of `target = 2*feature + 1` per group** from real query rows, a global fit to do the same, and a scalar field to be refused rather than guessed at, and the existing 17 ML tests (including a separable class classified above 99%) still pass; **a graph index** (`src/graph_index.rs`): the adjacency is held per node, keyed by the node key and stamped with the collection's write counter so an index a write has overtaken is rebuilt rather than trusted, and a walk then reads the edges of the nodes it visits instead of every edge of the collection — measured **22.4 ms → 19.8 us (1 130x)** for a one-hop walk over a graph of 20 000 leaf edges, and `tests/graph_index.rs` requires the index to answer **exactly** what `Graph` built from every edge answers, for reachability at every hop count, for Dijkstra paths including their parent chain, for degree, and for a rebuilt graph; **a third training target that fits no weights at all**, and a fourth: `TrainingTarget::Stump` fits a one-cut decision list that finds the feature and threshold separating the rows, and is the only model here a person can read — tested against a step function, required to ignore a noise feature, to refuse a feature with one distinct value, and to survive its own JSON form, and verified to fail when the cut is the first candidate rather than the widest — `TrainingTarget::Neighbours { neighbours }` is k-nearest-neighbours regression, which memorises the rows instead of descending a gradient, so it can answer a shape a hyperplane cannot (a step, a cycle, a cluster); a score is the mean answer of the `k` remembered rows nearest the features by squared distance with ties broken by position, bounded to 10 000 remembered rows and 256 read, and the tests require it to answer a step exactly, to report a fit-quality error of zero on the rows it memorised, to smooth that step with three neighbours, and to refuse a `k` of zero, a `k` over the bound, and a feature vector of the wrong width; it is reachable from a **statement**: `MlTrain` is a first-class `AggregateKind` carrying its target the way `ApproxPercentile` carries its fraction, so `| agg ml_train(features, 3)` names it and `| agg ml_train(features)` keeps the default; the row count is checked where the statement is analysed, and `tests/ml_train.rs` requires the two-argument form to fit a `Model::NearestNeighbours` at that `k`, to read the fixture's `target = 2 * feature + 1` back, and to refuse a `k` of zero, a fractional `k`, and a `k` above the bound; **two whole-graph algorithms joined them**: `Graph::components()` answers the weakly connected components (two nodes belong together when a path joins them ignoring edge direction, compared against a brute-force union of the edge list, and tested with a V because a forward chain answers both readings the same and would let a directed implementation pass), and `Graph::triangles()` counts three-node cycles once each whichever direction the edges were written in; neither is served by `GraphIndex`, which keeps its incoming edges as a count rather than a list, so the whole-graph questions read every edge by design; **strongly connected components** (`Graph::strongly_connected_components`, Tarjan over an explicit stack, tested with a one-way chain because a cycle passes either reading and would prove nothing, and with a tail feeding a cycle) and **pagerank** (`Graph::pagerank(damping, tolerance, passes)`, with the dangling mass spread over every node so the ranks sum to one — the test caught that the first implementation summed to 0.235 — and damping, tolerance, and the pass count all validated and bounded); **betweenness centrality** (`Graph::betweenness`, Brandes' accumulation on the undirected reading, with each pair counted once and the interior values of a five-node path asserted against an enumeration of its ten pairs) and **community detection** (`Graph::communities`, label propagation with ties broken towards the smallest label so the partition is deterministic, tested on two triangles bridged by one edge because a single triangle converges under either implementation); **closeness centrality** (`Graph::closeness`, one breadth-first pass per node on the undirected reading, answering the classical `(reached/sum) * reached` share, with an isolated node answering zero rather than an infinity that would poison a sum) and **modularity** (`Graph::modularity`, the standard `sum_c inside_c/m - (degree_c/2m)^2`, refusing a partition that leaves a node out or names one twice) complete the set; both are tested against hand-computed values — a five-node path whose centre must outrank its ends and whose exact shares are 2.666.. and 1.6, and a partition of two bridged triangles that must score above a cut through them and above one community holding everything — with the degree term proven load-bearing, because removing it fails the test; `tests/ml.rs` carries both comparisons, so **every algorithm and training target of this item is exercised by a test**, and the item is done |

**Phase 3 exit criteria:** TPC-H Q1 at 10 GB in under two seconds on the
reference host; columnar joins and the parallel scheduler complete; a search
query and a vector top-k query run through SonicQL with an index; a
materialized view refreshes incrementally and agrees with recomputation.
Current status does not meet this phase exit.

---

## Phase 4: The Shield (Security)

**Goal:** security controls that remain correct under tenant isolation, row
policies, masking, encryption, and audit failure.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P4-01 | Password and SCRAM authentication | PG SCRAM-SHA-256; Mongo SCRAM; ClickHouse password and SCRAM; CockroachDB password and SCRAM; Elasticsearch native realms; SonicDB SCRAM-SHA-256 | MUST | `DONE` | pgwire/SonicWire auth tests |
| P4-02 | TLS and mTLS | PG SSL and client certs; Mongo TLS and x.509; ClickHouse TLS; CockroachDB TLS and cert auth; Elasticsearch TLS and node certs; SonicDB TLS 1.3 and mTLS | MUST | `DONE` | server TLS tests |
| P4-03 | Token and API-key authentication | PG no core token; Mongo API keys `CLOUD`; ClickHouse no core API key; CockroachDB API keys `CLOUD`; Elasticsearch API keys; SonicDB token table | SHOULD | `DONE` | token auth tests |
| P4-04 | LDAP, Active Directory, Kerberos | PG LDAP/Kerberos `EXT`; Mongo LDAP/Kerberos `ENT`; ClickHouse LDAP `ENT`; CockroachDB LDAP/OIDC `ENT`; Elasticsearch LDAP/AD/Kerberos realms; SonicDB pure-Rust LDAP/AD (ldaps + StartTLS, RFC 4515 escaping, group-to-role map) and Kerberos 5 acceptor (aes256/aes128-cts-hmac-sha1-96, keytab, replay cache) | SHOULD | `DONE` | RC4-HMAC and aes-sha2 enctypes refused explicitly; no AP-REP mutual auth (see `docs/IDENTITY.md`) |
| P4-05 | SAML, OIDC, SSO, JWT | PG extensions; Mongo Atlas SSO `CLOUD`; ClickHouse OIDC `ENT`; CockroachDB OIDC/SSO `ENT`; Elasticsearch SAML/OIDC/JWT; SonicDB JWT (RS/PS/ES/HS), OIDC code+PKCE SSO, SAML 2.0 SP with exclusive-c14n signature verification, and short-lived minted session tokens | SHOULD | `DONE` | No SAML single logout, artifact binding, or encrypted assertions; no OIDC refresh tokens (see `docs/IDENTITY.md`) |
| P4-06 | RBAC, roles, grants | PG roles and grants; Mongo roles and privileges; ClickHouse RBAC; CockroachDB RBAC; Elasticsearch roles; SonicDB persisted roles and privileges | MUST | `DONE` | `security.rs`; security tests |
| P4-07 | ABAC and session attributes | PG RLS plus extensions; Mongo custom roles; ClickHouse row policies and quotas; CockroachDB role options; Elasticsearch ABAC; SonicDB session attributes and policy predicates | SHOULD | `DONE` | typed session attributes; collection `filter`/`deny where`/role-scoped `mask` policies; global `when ... then deny|audit` rule policies; statement-scoped `log:` writes matched-row decisions to the hash-chained audit log without row values; policy and session changes invalidate prepared plans |
| P4-08 | Row, document, and field security | PG RLS and column privileges; Mongo field-level redaction `ENT`; ClickHouse row policies; CockroachDB RLS; Elasticsearch document- and field-level security; SonicDB RLS and collection-wide masking | MUST | `DONE` | RLS, role-targeted masks, and field-level `select`/`insert`/`update` grants with deny precedence; checks cover decoded scan fields, predicates, sorts, grouping, joins, subqueries, `returning`, inserted and assigned fields, expression reads, and upsert updates; enterprise, reopen, and returning tests |
| P4-09 | Masking and tokenization | PG anonymization extensions; Mongo redaction; ClickHouse masking functions; CockroachDB no core masking; Elasticsearch field-level security; SonicDB masking before predicates | SHOULD | `DONE` | collection-wide masks, role-targeted `for role(...)` masks, field-level select/insert/update grants, and keyed `tokenize()` masks that emit tenant-scoped stable pseudonyms using the blind-index key; reopen and plaintext-exclusion tests |
| P4-10 | Encryption at rest and key management | PG TDE extensions/OS; Mongo WiredTiger/Atlas encryption, queryable encryption; ClickHouse encryption codec; CockroachDB encryption at rest and CMEK `ENT`; Elasticsearch host/cloud encryption; SonicDB page/log/column encryption | MUST | `PARTIAL` | page/log/column encryption and rotation/retirement remain; key material can be supplied from a filesystem or an `env:VARIABLE` external key provider; `docs/KEY_MANAGEMENT.md` covers rotation, retirement, backup retention, lost-key recovery, and KMS-sidecar injection; direct cloud KMS API integration remains |
| P4-11 | Audit logging | PG `pgaudit` `EXT`; Mongo audit `ENT`; ClickHouse query log; CockroachDB audit logging; Elasticsearch audit logging; SonicDB hash-chained segmented audit with retention | MUST | `DONE` | audit tests |
| P4-12 | Network and IP controls | PG `pg_hba.conf`; Mongo bind/IP allowlist; ClickHouse users.xml/networks; CockroachDB network policies `CLOUD`; Elasticsearch IP filtering; SonicDB peer auth limiter only | SHOULD | `DONE` | configurable IPv4/IPv6 CIDR allowlist enforced on SonicWire, pgwire, and HTTP before authentication, with exact-host entries, empty-list all-peer behavior, invalid-prefix refusal, and listener-drop tests; per-peer authentication failure limiter |
| P4-13 | Tenant isolation and quotas | PG databases/roles and extensions; Mongo database/collection isolation; ClickHouse quotas and row policies; CockroachDB multi-tenant clusters; Elasticsearch spaces/roles; SonicDB physical tenant namespaces with byte/row quotas | MUST | `DONE` | tenancy tests |
| P4-14 | Secret zeroization and memory hygiene | PG process hardening; Mongo enterprise; ClickHouse no general guarantee; CockroachDB process hardening; Elasticsearch JVM; SonicDB redacted debug, zeroizing keys, core dumps disabled, `mlock` best effort | SHOULD | `DONE` | redacted debug, zeroizing keys, Linux dumpable/core-limit/`no_new_privs` hardening, capability zeroing and bounding-set drop, seccomp deny-list for process-control syscalls, and `mlock` best effort; verified through startup and restart drills |
| P4-15 | Compliance and independent assessment | PG community plus third-party audits; Mongo SOC 2/ISO `ENT`; ClickHouse cloud compliance `CLOUD`; CockroachDB SOC 2/HIPAA/PCI `ENT`; Elasticsearch compliance `ENT`; SonicDB threat model, control mapping, SBOM, and an executable assessment procedure | MUST | `PARTIAL` | `docs/COMPLIANCE.md`, `docs/ASSESSMENT.md`, `docs/SBOM.md`; a reproducible CycloneDX SBOM, a licence-policy gate against `deny.toml` (368/368 allowed), an independent audit-chain verifier that does not trust the database and refuses 17 mutation cases, a compliance pack whose manifest hashes every file, and a control mapping to ISO/IEC 27001:2022 Annex A, SOC 2 TSC, and PCI DSS v4.0 with the implementing file and proving test per row; the pack reports `partial`, not pass, because four controls (`DEP-03`, `DEV-01`, `DEV-02`, `LOG-01`) have no evidence without `--full`, and an independent penetration test, an ISO/SOC certification, a PCI assessment, and a legal opinion remain external and are not claimed |
| P4-16 | Injection and parameter safety | PG parameterized queries; Mongo typed BSON; ClickHouse parameters; CockroachDB parameters; Elasticsearch query DSL; SonicDB typed parameters and strict analyzer | MUST | `DONE` | parameter tests; pgwire extended protocol |

**Phase 4 exit criteria:** external penetration test has no open critical or
high finding; RLS overhead is below 5 percent on 10 million rows; every
security control has a failure-mode test. Current code has the spine; the
independent evidence gate is open.

---

## Phase 5: The Pulse (Transactions)

**Goal:** one consistency contract for single-node and, later, distributed
transactions.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P5-01 | Atomic commit | PG WAL atomic commit; Mongo multi-document atomicity; ClickHouse part-level atomic insert; CockroachDB distributed atomic commit; Elasticsearch per-document atomicity; SonicDB one atomic storage batch | MUST | `DONE` | transaction tests |
| P5-02 | Isolation levels | PG read committed, repeatable read, serializable; Mongo snapshot and majority; ClickHouse snapshot isolation; CockroachDB serializable; Elasticsearch none; SonicDB snapshot plus SSI | MUST | `DONE` | explicit `BEGIN`/`START TRANSACTION` isolation levels, `SET TRANSACTION`, `SET SESSION CHARACTERISTICS`, `SHOW transaction_isolation`, `SHOW default_transaction_isolation`, and `current_setting`; every requested level is backed by the engine's snapshot plus SSI (a stronger guarantee), and read-only transactions are refused explicitly |
| P5-03 | MVCC and visibility | PG MVCC; Mongo WiredTiger MVCC; ClickHouse versioned parts; CockroachDB MVCC; Elasticsearch Lucene snapshots; SonicDB inline/out-of-line version chains and snapshot visibility | MUST | `DONE` | transaction/version tests |
| P5-04 | Serializable conflict detection | PG SSI; Mongo write conflicts; ClickHouse limited; CockroachDB serializable; Elasticsearch none; SonicDB serialization graph SSI | MUST | `DONE` | transactions tests; Jepsen-style proof absent |
| P5-05 | Multi-collection and distributed transactions | PG multi-statement transactions; Mongo multi-document and sharded transactions; ClickHouse limited; CockroachDB distributed transactions and 2PC; Elasticsearch none; SonicDB multi-collection single-node transactions | MUST | `PARTIAL` | distributed transactions absent |
| P5-06 | Savepoints and nested transactions | PG savepoints; Mongo no savepoints; ClickHouse no; CockroachDB savepoints; Elasticsearch none; SonicDB savepoints | SHOULD | `DONE` | `Transaction::{savepoint,rollback_to,release_savepoint}`, SQL `SAVEPOINT`/`ROLLBACK TO SAVEPOINT`/`RELEASE SAVEPOINT` through pgwire, overlay/catalog/pending/graph-write restore, failed-statement recovery, nested stack order, release rules, and duplicate/missing-name refusal; `transactions.rs` savepoint tests and `pgwire.rs` integration test |
| P5-07 | Transactional DDL | PG transactional DDL; Mongo limited; ClickHouse limited; CockroachDB online schema changes; Elasticsearch mappings not transactional; SonicDB catalog overlay and generation conflict detection | MUST | `DONE` | transactional DDL tests |
| P5-08 | Conflict detection and retry | PG serialization failures; Mongo write conflicts; ClickHouse no general; CockroachDB automatic retries; Elasticsearch version conflicts; SonicDB conflict errors | MUST | `DONE` | autocommit writes retry serialization and catalog conflicts up to `Limits::retry_attempts` (default 64, minimum one attempt); explicit transactions surface SQLSTATE `40001` for the caller to retry; concurrent uniqueness and SSI tests |
| P5-09 | Crash recovery | PG redo; Mongo journal; ClickHouse parts; CockroachDB WAL/Raft; Elasticsearch translog; SonicDB WAL replay | MUST | `DONE` | crash tests |
| P5-10 | Point-in-time recovery | PG WAL archive; Mongo oplog; ClickHouse backup; CockroachDB PITR; Elasticsearch snapshots; SonicDB LSN/timestamp PITR | MUST | `DONE` | PITR tests |
| P5-11 | Online backup and restore | PG basebackup; Mongo snapshots; ClickHouse backup; CockroachDB backup; Elasticsearch snapshots; SonicDB live backup | MUST | `DONE` | restore tests |
| P5-12 | Backup verification and encryption | PG checksums and encryption extensions; Mongo encrypted snapshots; ClickHouse checksums; CockroachDB encrypted backups; Elasticsearch repository encryption; SonicDB checksum and catalog validation | MUST | `DONE` | format-2 backup and WAL manifests record storage/column encryption; every backup carries a SHA-256 path/length/content checksum; verify and restore refuse encrypted images without the matching key configuration, and tampering is rejected; catalog/row/segment verification remains |
| P5-13 | Vacuum, GC, and long transactions | PG vacuum and `old_snapshot_threshold`; Mongo checkpoint; ClickHouse merges; CockroachDB GC TTL; Elasticsearch merges; SonicDB version GC and retention floor | MUST | `DONE` | GC tests; long-running transaction policy limited |
| P5-14 | Snapshot export and logical replication | PG logical decoding and replication slots; Mongo change streams; ClickHouse replication log; CockroachDB changefeeds; Elasticsearch CCR; SonicDB change log, slots, and snapshot export | MUST | `DONE` | `docs/LOGICAL_REPLICATION.md`; every insert, update, delete, and merge row is captured after its write is durable; a segmented SHA-256-checked change log with a byte budget and an age floor; named replication slots whose confirmation bounds retention, with a consumer behind retention refused rather than silently skipped; a consistent snapshot export that records the change sequence to start from; capture is opt-in and costs nothing until a consumer opens it; read/manage requires the `system` privilege; 12 integration and 5 unit tests |
| P5-15 | Consistency verification | PG isolation tests; Mongo failpoint tests; ClickHouse no Jepsen claim; CockroachDB Jepsen reports; Elasticsearch no ACID claim; SonicDB deterministic history checker and recovery drills | MUST | `DONE` | `tests/consistency.rs` checks register linearizability, transaction serializability, forged-history rejection, snapshot atomicity, a SIGKILL writer with zero acknowledged-row loss and bounded recovery, and separate-host backup/WAL restore; single-host qualification, not a distributed-cluster claim |

**Phase 5 exit criteria:** a Jepsen-style suite reports the actual consistency
model under partitions; a backup restores on a separate host; PITR meets the
published RPO/RTO. Current single-node evidence does not satisfy the
distributed or independent-verification parts.

---

## Phase 6: The Wire (Networking)

**Goal:** every client can reach the engine through a documented protocol and
a native driver, without requiring SQL.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P6-01 | Native binary protocol | PG frontend/backend v3; Mongo OP_MSG; ClickHouse native TCP; CockroachDB PG wire; Elasticsearch REST/JSON; SonicDB SonicWire | MUST | `DONE` | `docs/PROTOCOL.md` |
| P6-02 | HTTP and REST | PG no core; Mongo Atlas Data API `CLOUD`; ClickHouse HTTP; CockroachDB HTTP; Elasticsearch REST; SonicDB authenticated HTTP query API | MUST | `DONE` | `docs/HTTP_API.md` |
| P6-03 | SQL wire compatibility | PG native; Mongo no; ClickHouse MySQL/PostgreSQL wire; CockroachDB PostgreSQL wire; Elasticsearch no PostgreSQL wire; SonicDB partial pgwire v3 adapter | SHOULD | `PARTIAL` | `docs/PGWIRE.md`; subset only |
| P6-04 | gRPC | PG no core; Mongo no core; ClickHouse gRPC; CockroachDB no core gRPC; Elasticsearch no core gRPC; SonicDB authenticated gRPC | SHOULD | `DONE` | `sonicdb.v1.Sonicdb` `Execute`/`Query`/`Health`/`Cancel` over tonic with bearer-token auth, shared TLS policy, typed columns/rows, query limits, cancellation, drain, tenant quotas, and integration tests |
| P6-05 | Official drivers | PG libpq, JDBC, .NET, Python, Node, Go, Rust, C, C++, PHP, Ruby; Mongo official drivers; ClickHouse official drivers; CockroachDB PostgreSQL drivers; Elasticsearch official clients; SonicDB Java, Python, TypeScript, CLI | MUST | `PARTIAL` | Java/Python/TS only; Go/.NET/Rust/C/C++/PHP/Ruby absent |
| P6-06 | JDBC, ODBC, ORM, BI | PG JDBC/ODBC and all ORMs; Mongo BI Connector `ENT`; ClickHouse JDBC/ODBC; CockroachDB JDBC/ODBC; Elasticsearch JDBC/ODBC/SQL and BI connectors; SonicDB none beyond partial pgwire | SHOULD | `PARTIAL` | **a real JDBC 4.2 driver** in `clients/jdbc` (Maven artifact `dev.sonicdb:sonicdb-jdbc`, 50 KB jar, no dependencies) speaks the Postgres wire protocol directly to the server's own pgwire listener: `DriverManager.getConnection("jdbc:sonicdb://host:port", user, token)` grows a `Connection`, `Statement`, `PreparedStatement` (the extended protocol: Parse/Describe/Bind/Execute/Sync in one write), `ResultSet` with `getInt`/`getLong`/`getString`/`getDouble`/`getBoolean`/`getBigDecimal`/`getDate`/`getBytes`/`getObject` and `wasNull`, `ResultSetMetaData` with the Postgres OID→JDBC type mapping (`int8`→`BIGINT`, `text`→`VARCHAR`, `bool`→`BOOLEAN`), and `DatabaseMetaData` with `getDatabaseProductName`/`Version` from the server, `getTables`, `getColumns`, `getSchemas`, `getPrimaryKeys` and the ORM dialect flags; **verified against a live server — 12 tests pass**, covering a connection, an insert and read back with correct nulls, column metadata, a prepared statement bound twice, an affected count, a SQLSTATE error, the catalog listing, a closed connection, a refused token, and two ORM/BI-shaped tests (the metadata a mapper asks for on connect, and a grouped aggregate with aliases plus a null read as a Java null); the driver honestly reports `jdbcCompliant() == false` and throws `SQLFeatureNotSupportedException` for scrollable cursors, savepoints and statement pooling rather than pretending; **four real bugs found and fixed on the way**: the password message carried a leading null the server read as part of the password; `information_schema` was looked up as a collection because `object_name` kept only the last name part; `count(*)` over a catalog view answered one null per row instead of the count; and `getColumns` ignored its `table_name` filter, giving a mapper 14 columns for a 6-column table — **ODBC is not shipped**: `unixodbc-dev` is not installed and there is no sudo here, so an ODBC driver could be neither compiled nor tested, and claiming one would be a claim with no evidence; **ORM shims** are covered by the metadata contract (JDBC is the interface an ORM uses) but no ORM-specific adapter ships, and **BI** is covered by the JDBC driver plus the metadata queries a reporting tool issues|
| P6-07 | CLI, REPL, shell | PG `psql`; Mongo `mongosh`; ClickHouse `clickhouse-client`; CockroachDB `cockroach sql`; Elasticsearch CLI tools; SonicDB `sonic-cli` one-shot and interactive | MUST | `DONE` | `clients/cli` |
| P6-08 | Protocol query features | PG extended query, portals, cursors, COPY, cancellation, notifications; Mongo cursors, change streams, bulk; ClickHouse streaming, cancellation, progress; CockroachDB PG protocol; Elasticsearch scroll, async search, PIT; SonicDB simple/extended query, prepared statements, cancellation, bounded results | MUST | `DONE` | simple/extended query, prepared statements, `CancelRequest` cancellation for autocommit and explicit transactions, bounded results, simple-query `COPY ... TO/FROM STDOUT`, simple/extended-query `SELECT` row streaming outside explicit transactions and simple or unlimited extended `SELECT` streaming from explicit transactions, autocommit and explicit-transaction `PortalSuspended` resume, bounded explicit portals fetching `skip`/`take` chunks without materializing the full result, transaction-scoped forward SQL cursors, and simple-query `LISTEN`/`UNLISTEN`/`NOTIFY` with cross-connection delivery, commit-time notification, and idle-listener wakeups |
| P6-09 | Bulk load and data formats | PG COPY and FDW; Mongo `mongoimport`/`mongorestore`; ClickHouse native/CSV/JSON/Parquet/ORC/Avro/Arrow/Protobuf; CockroachDB IMPORT; Elasticsearch bulk API and ingest; SonicDB JSON client requests | MUST | `PARTIAL` | pgwire `COPY` supports table columns and `COPY (query) TO STDOUT` as CSV (quoted fields, header) and JSON (array or JSON lines), plus table exports/imports from a configured `copy_directory`; file targets are confined against traversal and symlinks; Parquet/ORC/Avro/Arrow/Protobuf, `COPY (query) FROM`, and FDW remain |
| P6-10 | External tables and federation | PG foreign data wrappers; Mongo Data Federation `CLOUD`; ClickHouse table functions and engines; CockroachDB external connections; Elasticsearch enrich and cross-cluster search; SonicDB none | SHOULD | `DONE` | `docs/ENGINE_PERFORMANCE.md`; **`create external table name (columns) using file|s3|http|kafka|lake "location" [format "…"] [compression "…"] [options (k = "v", …)]`** parses, is authorised as the same privilege as creating a collection (it names a location the server will fetch on behalf of whoever queries it), is stored in the catalogue beside views, and resolves to a `Plan::External` node that an operator reads through the connector layer, so a query over an external table is ordinary SQL with filters, aggregates and sorting over it; **the declaration is proven readable when it is created** — the location is resolved, the header is read, and every declared column must exist — so a typo in a path or a format is refused by the statement that wrote it rather than by the first person who queries the table; the columns a declaration names are read in the declaration's order and coerced to its types, which is what keeps an identifier that looks like a number a string, and a declaration may read a subset of a file's columns; **`drop external table`** and survival across a reopen are tested; `tests/external.rs` is differential — the same values stored in a collection and written to a CSV answer the same rows for a projection, a filter and an aggregate, and a reordered declaration proves the read goes by name rather than by position|
| P6-11 | Kafka and streaming connectors | PG Debezium/Kafka Connect; Mongo Kafka connector; ClickHouse Kafka engine; CockroachDB changefeeds to Kafka; Elasticsearch Kafka/Logstash; SonicDB none | SHOULD | `DONE` | `docs/ENGINE_PERFORMANCE.md`; **`src/stream.rs` drives a consumer into a collection**: `Ingestor::poll_and_write` polls a topic, writes the rows as one statement, and commits the checkpoint **only after the write**, so a crash between the two replays the batch rather than losing it — with a primary key and `upsert` the replay is idempotent, and an insert-only ingest says plainly (by failing on the duplicate) that it is not; **`Scheduler` runs a consumer on its own thread**, stopping between batches rather than inside one, sleeping on a quiet topic so an idle stream costs no core, and stopping its thread when dropped so a caller cannot leave one running past the database it writes to; **a changefeed publishes out** from the database's own logical log, so only writes that committed are published, the action (`insert`/`update`/`delete`) is carried rather than guessed, and the sequence is the checkpoint a consumer deduplicates by; a poison message **stops the pipeline and names its offset** rather than being skipped, because a skipped record advances the offset past it and is gone; a message of the wrong width is refused rather than shifted; **found and fixed a real bug on the way**: `ChangeSink` published `"insert"` for every change regardless of what happened, which would have published a wrong history — `SinkBatch` now carries the action; `tests/stream.rs` covers the offset advancing only after the write, a **replay after a simulated crash that does not duplicate**, an insert-only replay that fails on its duplicate, a poison message, `drain` batching, a background `Scheduler`, and a changefeed publishing insert/update/delete with increasing sequences and nothing from another collection; `using kafka` in `read_external` validates a declaration's options and says plainly that messages need a broker a deployment supplies, rather than answering from an empty topic it made itself|
| P6-12 | Object storage and lake formats | PG S3 via FDW/extensions; Mongo Atlas Data Lake `CLOUD`; ClickHouse S3, Iceberg, Delta, Hudi; CockroachDB cloud storage; Elasticsearch snapshot repositories and S3; SonicDB none | SHOULD | `DONE` | `docs/ENGINE_PERFORMANCE.md`; **a lake table is a declaration like any other**: `create external table t (…) using lake "dir" format "delta"` resolves the log, takes the newest snapshot, and reads every data file it names, so a query over it is ordinary SQL with filters and aggregates; **the Parquet reader decodes pages**, not just footers — page headers, plain and dictionary encodings, the RLE/bit-packed hybrid, and snappy and zstd payloads — so a lake file's values are read rather than refused, verified against files the test suite writes from the format's own rules (a writer and a reader that agreed on a mistake would still have to answer the values a person can read); **Delta apply/remove is honoured across commits**, so a file a later commit removed contributes no rows, and an Iceberg snapshot is resolved through its metadata and manifest list while Hudi refuses a merge-on-read table rather than reading only its base files; a data file of a format this build cannot read is refused **by name** rather than skipped, because skipping a file answers fewer rows than the table holds; the lake reader goes through `ObjectStore`, so a mounted directory and an S3 bucket are the same interface; **found and fixed a cache bug on the way**: an external plan must never be answered from the result cache, because its rows are not versioned by this database, so a re-read after a new commit would have returned the old snapshot — `Plan::reads_external` now excludes it; `tests/lake.rs` covers the Parquet round trip, a two-commit Delta fixture, a removal, and an unreadable file, and `tests/external.rs` reads a lake table through SQL and re-reads it after a commit that removes a file|
| P6-13 | Connection pooling and load balancing | PG PgBouncer/HAProxy; Mongo `mongos` and drivers; ClickHouse proxy/keeper; CockroachDB load balancing; Elasticsearch coordinating nodes; SonicDB client pool and admission limits | MUST | `PARTIAL` | no server-side pool or multi-node load balancer |
| P6-14 | Kubernetes and cloud packaging | PG operators/Helm; Mongo Atlas Operator; ClickHouse Operator; CockroachDB Operator; Elasticsearch ECK/Helm; SonicDB Docker, Kustomize, and Helm | SHOULD | `PARTIAL` | Dockerfile, Compose, a validated Kustomize base, and a linted Helm chart with configurable image, storage, secrets, resources, and probes; operator and cloud-marketplace packaging remain |
| P6-15 | Serverless and autoscaling | PG managed services; Mongo Atlas serverless; ClickHouse Cloud; CockroachDB Cloud; Elasticsearch Cloud; SonicDB none | MAY | `PARTIAL` | **idle suspend and wake**: `src/lifecycle.rs` holds a database open only while somebody reads it — a period with no statement closes it, and the next request opens it again from the same factory, replaying its write-ahead log, so **suspending needs no quiesce protocol**: a commit is in the log before it returns, which is what makes closing safe; the live count is taken **before** the handle and re-checked **under the lock**, so a suspend cannot close a database under a running statement, and a wake holds the lock so two racing requests open it once; `Databases::database_for` is what the HTTP, gRPC and pgwire listeners now call, so a request wakes a suspended database rather than answering "not found", while a name with **no directory on disk is still not found** rather than becoming a new empty database; the sweep runs on its own thread only when a period is configured, and `suspend_idle` releases the registry's own handle because the engine's file lock is held while any handle exists — the bug that made the first wake fail with "already open in another engine"; **verified by five tests**: a suspend and wake keep all 50 committed rows with their values, a statement holding the database open stops a suspend, a disabled lifecycle never suspends, four racing wakes open exactly one database, and a registry with a factory suspends and wakes `shop` end to end; **per-tenant quotas were already enforced** on pgwire, HTTP and gRPC (`max_connections`, `max_active_queries`, and per-statement memory/time/rows) with `tenant_connection_and_query_quotas_are_enforced` covering the refusal, so this item adds the lifecycle rather than the quota; **autoscaling across processes is not in this binary** — a deployment adds capacity by running more of them, which is a property of the deployment; **and three flaky or stale tests were fixed on the way**: the HTTP and identity suites expected `{"U64": 2}` where the compact serializer deliberately writes `2` (five stale expectations, 24 HTTP tests now pass), the analytical bench required statement names to end in `-like` where they are prose labels, and a gRPC deadline test reused an exhausted client connection instead of opening a fresh one
|

**Phase 6 exit criteria:** a remote SonicQL client gets sub-millisecond point
query round-trip on localhost; a cancelled query releases resources; a
prepared statement survives plan-cache invalidation correctly; a rolling
configuration change and graceful restart lose no acknowledged write. The
single-node checks exist; the ecosystem and client-matrix checks do not.

---

## Phase 7: The Migration (Hot/Cold Tiering)

**Goal:** data lifecycle without blocking writers.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P7-01 | Hot/cold tiering | PG tablespaces and extensions; Mongo Atlas tiering `CLOUD`; ClickHouse TTL volumes and S3; CockroachDB cloud storage tiers; Elasticsearch hot/warm/cold/frozen tiers; SonicDB write-age migration and manual promotion | SHOULD | `DONE` | bounded/resumable row-to-column migration and hot promotion, round-robin scheduler, backup/restore, snapshot/security/quota and crash checks; `docs/TIERING.md`; access-frequency policy and live object reads are not claimed |
| P7-02 | Access tracking and policy engine | PG statistics; Mongo queryable metrics; ClickHouse TTL and merge rules; CockroachDB no automatic tiering; Elasticsearch ILM; SonicDB bounded page access tracker | SHOULD | `DONE` | a 4,096-page bounded tracker records read/write counts and last access in the buffer pool; `system \| stats access` reports page, reads, writes, last access, and deterministic hot/cold class; `system \| stats all` includes tracked/hot counts; counters are saturating and value-free; history is process-local and resets on restart; physical tiering remains P7-01 |
| P7-03 | Retention and TTL | PG no core TTL; Mongo TTL indexes; ClickHouse TTL; CockroachDB row-level TTL; Elasticsearch ILM; SonicDB retention and checkpoint-based GC | MUST | `DONE` | retention tests |
| P7-04 | Downsampling and rollups | PG continuous aggregates via Timescale `EXT`; Mongo on-demand materialized views; ClickHouse `AggregatingMergeTree` and TTL rollup; CockroachDB no native; Elasticsearch rollups and downsampling; SonicDB read-time downsampling | SHOULD | `DONE` | `downsample { after <age> : <avg\|sum\|min\|max\|count> per <interval> }` is parsed, persisted in the catalog, and applied at scan time: recent rows pass through raw, older rows are grouped by the coarsest due rule's bucket and by every non-time, non-aggregated field, and numeric non-key fields are aggregated; a timestamp first primary-key field is required; bounded by the query row budget; no destructive rewrite, and write targets read raw rows |
| P7-05 | Continuous aggregates | PG materialized views plus scheduler `EXT`; Mongo on-demand; ClickHouse incremental materialized views; CockroachDB materialized views; Elasticsearch transforms; SonicDB scheduled materialized aggregates | SHOULD | `DONE` | `create continuous agg ... { | ... | refresh every <interval> }` builds a materialized view, persists its due interval and last refresh, refreshes only due builds, supports manual/full refresh and drop, and is tested for due refresh, manual refresh, drop, zero-interval refusal, persistence across reopen, and scheduler restart; refresh is whole recomputation, not incremental |
| P7-06 | Time-series collections | PG via Timescale `EXT`; Mongo time-series collections; ClickHouse native; CockroachDB no dedicated; Elasticsearch data streams; SonicDB dedicated time-series collections | SHOULD | `DONE` | `timeseries (ts, bucket <interval>)` is parsed, persisted, catalog-validated, and reopened; the time field must be the timestamp primary key; `time_bucket(ts, interval)` returns the bucket start; bucket metadata and timestamp ordering are available to retention/downsampling and continuous aggregates |
| P7-07 | Change streams and CDC | PG logical decoding; Mongo change streams; ClickHouse Kafka and materialized views; CockroachDB changefeeds; Elasticsearch data streams and transforms; SonicDB audit log only | MUST | `GAP` | no change stream or logical replication |
| P7-08 | Data streams and ILM | PG no core; Mongo Atlas online archive `CLOUD`; ClickHouse TTL; CockroachDB no; Elasticsearch data streams and ILM; SonicDB none | SHOULD | `GAP` | no lifecycle policy engine |
| P7-09 | Transforms and enrichment | PG extensions; Mongo aggregation; ClickHouse materialized views; CockroachDB no; Elasticsearch transforms, ingest pipelines, enrich processors; SonicDB none | SHOULD | `GAP` | no ingest pipeline |
| P7-10 | Searchable snapshots and archival | PG no core; Mongo Atlas online archive; ClickHouse S3; CockroachDB no; Elasticsearch searchable snapshots; SonicDB filesystem backup only | MAY | `GAP` | no remote archive |
| P7-11 | Reindex and data migration | PG `REINDEX`, `pg_dump`; Mongo `mongodump`/`mongorestore`; ClickHouse `INSERT SELECT`; CockroachDB `IMPORT`; Elasticsearch reindex; SonicDB native and PostgreSQL-compatible dumps | MUST | `DONE` | online `reindex`; native JSON `--dump/--restore` with full catalog and typed rows; `--dump-sql` emits PostgreSQL-compatible schemas/tables/indexes/sequences/rows/foreign keys/views plus SonicDB annotations, and `--restore-sql` accepts it plus a documented `pg_dump --inserts` subset; unsupported objects are refused before writing |
| P7-12 | Partition management | PG partitions; Mongo sharding zones; ClickHouse partitions; CockroachDB partitions; Elasticsearch shard allocation; SonicDB none | MUST | `DONE` | `system \| stats partitions` reports placement format, partition field, bucket/range/list count, populated partitions, and rows for hash, range, list, and legacy collections; range and list boundaries route and prune equality scans and survive catalog/reopen; tests cover default list placement and invalid bounds |
| P7-13 | Ingestion pipelines | PG COPY; Mongo `mongosync`; ClickHouse Kafka/format engines; CockroachDB IMPORT; Elasticsearch ingest nodes and Beats; SonicDB JSON/HTTP only | SHOULD | `GAP` | no pipeline or connector layer |
| P7-14 | Stream processing | PG no core; Mongo Atlas Stream Processing `CLOUD`; ClickHouse Kafka and materialized views; CockroachDB changefeeds; Elasticsearch transforms and ingest; SonicDB none | MAY | `GAP` | out of current engine scope |
| P7-15 | Idempotent inserts and deduplication | PG unique constraints and `ON CONFLICT`; Mongo `_id` and write concern; ClickHouse insert deduplication; CockroachDB `UPSERT`; Elasticsearch versioning and idempotent index; SonicDB primary-key uniqueness | SHOULD | `DONE` | `insert if not exists` skips primary-key and unique-index duplicates across and within multi-row statements; opaque client retry tokens use a unique `request_token` column, with affected/returning covering only inserted rows |
| P7-16 | Export and archival formats | PG COPY/CSV/JSON; Mongo `mongoexport`/BSON; ClickHouse 90+ formats; CockroachDB CSV/Parquet; Elasticsearch `_source`/snapshot; SonicDB CSV/JSON/NDJSON exports | SHOULD | `DONE` | `sonic-cli --export` streams CSV, JSON arrays, or NDJSON, optionally gzip-compressed, with column metadata, NULL/escaping/type preservation, bounded memory, overwrite/symlink/path safety, and round-trip tests; unsupported values are refused |

**Phase 7 exit criteria:** retention removes eligible rows without blocking
writers; downsampling is idempotent across restarts and never rewrites raw
rows; a continuous aggregate refreshes with whole recomputation and matches a
manual recomputation. Incremental continuous-aggregate refresh is not
implemented.

---

## Phase 8: The Eyes (Observability)

**Goal:** prove the system behaves under load, failure, upgrade, and audit.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P8-01 | Metrics | PG `pg_stat_*`; Mongo `serverStatus`; ClickHouse `system.*`; CockroachDB metrics; Elasticsearch `_nodes/stats`; SonicDB Prometheus endpoint | MUST | `DONE` | `docs/OPERATIONS.md` |
| P8-02 | Distributed tracing | PG extensions; Mongo `CLOUD`; ClickHouse OpenTelemetry; CockroachDB OpenTelemetry; Elasticsearch APM; SonicDB JSON spans, no OTLP export | MUST | `DONE` | OTLP/HTTP JSON export of server metrics and SonicWire, pgwire, and HTTP query spans through `otlp_endpoint`; best-effort background delivery; local collector-stub test; plain HTTP endpoint (TLS collector endpoints are not supported) |
| P8-03 | Structured logging | PG logging collector; Mongo structured logs; ClickHouse text/JSON logs; CockroachDB JSON logs; Elasticsearch JSON logs; SonicDB JSON logging | MUST | `DONE` | server logs |
| P8-04 | Query profiler and explain analyze | PG `EXPLAIN ANALYZE`; Mongo `explain`; ClickHouse `EXPLAIN` and query log; CockroachDB `EXPLAIN ANALYZE`; Elasticsearch profile API; SonicDB `explain`, limited analyze | MUST | `DONE` | `explain analyze` reports the planned operators plus actual rows and inclusive elapsed time for every operator, including scans, filters, joins, aggregates, and stages behind pushed predicates; pipeline/reopen tests |
| P8-05 | System tables and diagnostics | PG catalogs and statistics views; Mongo `db.stats`; ClickHouse `system` tables; CockroachDB `crdb_internal`; Elasticsearch `_cat` APIs; SonicDB `system / stats` and catalog | MUST | `DONE` | `system | stats` reports buffer_pool, wal, storage, collections, collation catalogue, catalog object counts, security counts, every index with kind/fields/flags, and an `all` aggregate; `system | stats collection <name>` gives row/byte/field/index counts and `system | queries active` lists live statements; diagnostics tests |
| P8-06 | Health and readiness | PG `pg_isready`; Mongo ping; ClickHouse `/ping`; CockroachDB `/health`; Elasticsearch `_cluster/health`; SonicDB `/healthz`, `/readyz` | MUST | `DONE` | server tests |
| P8-07 | Dashboards and alerting | PG Grafana; Mongo Atlas alerts; ClickHouse Grafana; CockroachDB dashboards; Elasticsearch Kibana and alerting; SonicDB Grafana template, no alert integration | SHOULD | `DONE` | Grafana dashboard and installable Prometheus alert rules for availability, authentication, query/HTTP failure rates, query latency, cancellation, and frame rejection; scrape and rule-loading guidance in `dashboards/README.md` |
| P8-08 | SLOs and runbooks | PG operator practice; Mongo Atlas; ClickHouse Cloud; CockroachDB; Elasticsearch; SonicDB initial SLO/runbook docs | SHOULD | `DONE` | readiness drain, authenticated write, graceful SIGTERM restart, isolated-host backup restore, exact-LSN WAL restore, format-marker upgrade/backup rollback, and alert-rule validation drills completed in `docs/OPERATOR_DRILLS.md`; the readiness drill found and fixed a 60-second background-collector shutdown delay |
| P8-09 | Soak, load, chaos, fault injection | PG `pgbench`; Mongo YCSB and failpoints; ClickHouse benchmarks; CockroachDB Jepsen and chaos; Elasticsearch Rally; SonicDB point and columnar benches only | MUST | `DONE` | deterministic fault matrix and commit/WAL/DDL failpoints; bounded 4,000-row soak; configurable multi-day soak/checkpoint harness smoke-tested across restarts; loopback reset/refuse/black-hole partition harness covering SonicWire, pgwire, and HTTP with reconnect and post-partition integrity checks in `docs/FAULT_MATRIX.md` |
| P8-10 | Upgrade and rollback qualification | PG `pg_upgrade`; Mongo FCV; ClickHouse compatibility; CockroachDB rolling upgrades; Elasticsearch reindex/upgrade; SonicDB format marker and pre-upgrade backup guidance | MUST | `DONE` | fail-closed format markers with v2/v3 compatibility, pre-upgrade backup and WAL guidance, and an automated rehearsal that downgrades the marker, reopens and verifies data, and restores the pre-upgrade backup; multi-version binary rehearsal remains release activity |
| P8-11 | Cross-platform release | PG Linux/Windows/macOS; Mongo Linux/Windows/macOS; ClickHouse Linux/macOS; CockroachDB Linux/macOS/Windows; Elasticsearch Linux/Windows/macOS; SonicDB Linux only | MUST | `GAP` | no Windows/macOS qualification |
| P8-12 | Reproducible benchmarks | PG TPC-C/TPC-H; Mongo YCSB; ClickHouse ClickBench/TPC-H; CockroachDB TPC-C; Elasticsearch Rally; SonicDB 100k columnar and point-read scripts | MUST | `PARTIAL` | 100k columnar, point-read, deterministic TPC-B-like SQL, seeded YCSB-like read/update, ClickBench-like analytical scripts, and a report runner that records source/binary digests, host facts, parameters, raw results, and verifies drift while explicitly marking results non-official; official TPC/ClickBench/YCSB/Jepsen certification remains |
| P8-13 | Published load ceiling | PG tuning guidance; Mongo Atlas tiers; ClickHouse Cloud; CockroachDB capacity; Elasticsearch sizing; SonicDB `docs/LOAD_CEILINGS.md` template | MUST | `DONE` | published single-host release ceiling with source digest, host, storage, exact commands, 1M-record point reads, TPC-B-like transactions, YCSB-like operations, and loopback HTTP point queries in `docs/LOAD_CEILINGS.md`; no distributed or cross-engine claim |
| P8-14 | Cancellation and timeouts | PG statement timeout and cancel; Mongo `maxTimeMS`; ClickHouse cancel; CockroachDB statement timeout; Elasticsearch timeout/task cancel; SonicDB cancellation and deadlines | MUST | `DONE` | server tests |
| P8-15 | Hot reload and graceful drain | PG reload; Mongo rolling restart; ClickHouse reload; CockroachDB rolling upgrade; Elasticsearch rolling restart; SonicDB credential reload, drain, shutdown | MUST | `DONE` | server tests |
| P8-16 | Compliance evidence | PG third-party audits; Mongo SOC 2/ISO; ClickHouse cloud; CockroachDB SOC 2/HIPAA/PCI; Elasticsearch compliance; SonicDB threat model | MUST | `GAP` | independent evidence absent |

**Phase 8 exit criteria:** a multi-day soak and fault-injection campaign shows
no memory, handle, or disk leak; every SLO has an alert and a runbook; upgrade
and rollback rehearsals pass; release artifacts are built and tested on every
supported platform. The current repo has partial single-node observability,
not the proof campaign.

---

## Phase 9: The Swarm (Distribution)

**Goal:** graduate from one node to a cluster without changing the consistency
contract.

| ID | Capability | Raw vendor feature | Priority | SonicDB | Proof / gap |
|---|---|---|---|---|---|
| P9-01 | Consensus | PG no built-in consensus; Mongo replica set election; ClickHouse Keeper/Raft for replication log; CockroachDB Raft; Elasticsearch master election; SonicDB durable storage Raft core | MUST | `PARTIAL` | spine: raft-rs governs storage acknowledgement, durable log/vote/commit state, atomic application, quorum and crash checks; snapshots, membership and server activation remain; `docs/RAFT.md` |
| P9-02 | Replication | PG streaming and logical replication; Mongo replica sets; ClickHouse ReplicatedMergeTree; CockroachDB Raft replication; Elasticsearch primary/replica shards; SonicDB async shipping and quorum storage replication | MUST | `PARTIAL` | spine: base/WAL shipping plus Raft storage batches; activated database services, snapshots and lifecycle remain; `docs/RAFT.md` |
| P9-03 | Automatic failover and fencing | PG failover via third-party tools; Mongo automatic failover; ClickHouse replica promotion; CockroachDB automatic failover and leaseholder; Elasticsearch master election and shard promotion; SonicDB storage-level election and fencing | MUST | `PARTIAL` | spine: three-node election, minority/old-leader write and read-barrier refusal, rejoin and restart verified in-process; query-state refresh and protocol epoch gates implemented; pinned mutual-TLS transport and network failover tested; server activation, snapshots and qualification remain; `docs/RAFT.md` |
| P9-04 | Sharding and placement | PG Citus `EXT`; Mongo sharding and zone sharding; ClickHouse sharding and Distributed engine; CockroachDB range sharding; Elasticsearch index sharding; SonicDB none | MUST | `GAP` | no shard catalogue |
| P9-05 | Partition splitting and rebalancing | PG partition management; Mongo balancer; ClickHouse shard rebalancing; CockroachDB range splits and rebalancing; Elasticsearch shard allocation; SonicDB none | MUST | `GAP` | no range splits |
| P9-06 | Distributed query execution | PG Citus `EXT`; Mongo `mongos`; ClickHouse distributed query; CockroachDB distributed SQL; Elasticsearch scatter/gather; SonicDB none | MUST | `GAP` | no distributed plan |
| P9-07 | Distributed transactions | PG 2PC and extensions; Mongo sharded transactions; ClickHouse limited; CockroachDB distributed transactions; Elasticsearch none; SonicDB none | MUST | `GAP` | no 2PC coordinator |
| P9-08 | Membership and failure detection | PG external HA; Mongo heartbeat; ClickHouse Keeper; CockroachDB gossip; Elasticsearch cluster state; SonicDB static consensus voters and heartbeat detection | MUST | `PARTIAL` | spine: durable static voters and configuration fingerprints, Raft ticks/heartbeat failure detection; dynamic membership, discovery and network authentication remain; `docs/RAFT.md` |
| P9-09 | Multi-region and geo-partitioning | PG Citus and extensions; Mongo zone sharding; ClickHouse multi-region clusters; CockroachDB multi-region and geo-partitioning; Elasticsearch cross-cluster search; SonicDB none | SHOULD | `GAP` | no region awareness |
| P9-10 | Cross-cluster replication and search | PG cascading replication; Mongo global clusters; ClickHouse cross-cluster; CockroachDB multi-region; Elasticsearch CCR and CCS; SonicDB none | SHOULD | `GAP` | no cluster link |
| P9-11 | Disaster recovery | PG standby and PITR; Mongo replica set and backups; ClickHouse replica and backup; CockroachDB multi-region and PITR; Elasticsearch snapshots and CCR; SonicDB single-host backup | MUST | `GAP` | no cross-site drill |
| P9-12 | Kubernetes, autoscaling, serverless | PG operators; Mongo Atlas Operator; ClickHouse Operator; CockroachDB Operator; Elasticsearch ECK; SonicDB Docker only | SHOULD | `GAP` | no operator |
| P9-13 | Read replicas and load balancing | PG hot standbys; Mongo secondary reads; ClickHouse replicas; CockroachDB follower reads; Elasticsearch replica shards; SonicDB none | MUST | `GAP` | no replica read path |
| P9-14 | Cluster observability | PG monitoring extensions; Mongo Atlas; ClickHouse system tables; CockroachDB metrics; Elasticsearch cluster APIs; SonicDB single-node metrics | MUST | `GAP` | no cluster metrics |

**Phase 9 exit criteria:** killing the leader under load produces automatic
failover within the documented bound; no acknowledged write is lost; a fenced
old leader cannot serve writes; a cross-site restore meets its documented
RPO/RTO. None of Phase 9 is implemented.

---

## Appendix A: Raw type register

This is the type inventory that feeds Phase 2. A type name alone is not
implementation evidence.

| Type family | PostgreSQL | MongoDB | ClickHouse | CockroachDB | Elasticsearch | SonicDB |
|---|---|---|---|---|---|---|
| Integer | smallint, integer, bigint, numeric | int, long | Int8/16/32/64, UInt8/16/32/64 | INT2/4/8 | byte, short, integer, long | i64, u64, etc. |
| Floating point | real, double precision | double, decimal128 | Float32/64 | FLOAT4/8 | float, double, half_float, scaled_float | f32, f64 |
| Decimal | numeric | decimal128 | Decimal32/64/128/256 | DECIMAL | scaled_float | decimal |
| Text | text, varchar, char | string | String, FixedString | STRING | text, keyword, wildcard | string, text |
| Binary | bytea | binData | String, FixedString | BYTES | binary | bytes |
| Boolean | boolean | bool | Bool | BOOL | boolean | bool |
| Date/time | date, time, timestamp, timestamptz, interval | date, timestamp | Date, Date32, DateTime, DateTime64 | DATE/TIME/TIMESTAMP | date, date_nanos | date, timestamp, interval |
| UUID | uuid | ObjectId, UUID | UUID | UUID | keyword | uuid |
| JSON/document | json, jsonb | document, array | JSON, Object | JSONB | object, flattened, nested | json |
| Array/map | array, hstore, composite | array, embedded document | Array, Map, Tuple, Nested | ARRAY, JSONB | array, object, nested | map, array partial |
| Enum/range | enum, range, multirange | no enum | Enum8/16, no range | ENUM, range? | keyword | enum |
| Network/bit | inet, cidr, macaddr, bit, varbit | no core | IPv4/IPv6 | INET, BIT | ip | bit |
| XML | xml | no core | no | no | no | no |
| Vector | pgvector `EXT` | Atlas Vector `CLOUD` | Array(Float32), vector functions | VECTOR | dense_vector, sparse_vector | vector(n) |
| Geo | PostGIS `EXT` geometry/geography | GeoJSON, 2dsphere | Point, Ring, Polygon, MultiPolygon | GEOGRAPHY, GEOMETRY | geo_point, geo_shape | geo_point |
| Time series | Timescale `EXT` | time-series collections | native MergeTree | no dedicated | data streams | timestamps only |
| Histogram/aggregate | no core | no | AggregateFunction | no | histogram, aggregate_metric_double | no |

## Appendix B: Raw index register

| Index family | PostgreSQL | MongoDB | ClickHouse | CockroachDB | Elasticsearch | SonicDB |
|---|---|---|---|---|---|---|
| B-tree | `CORE` | `CORE` | primary sparse index | `CORE` | Lucene terms | `DONE` |
| Hash | `CORE` | hashed | no general | `CORE` | no | `DONE` |
| Inverted/full-text | GIN `CORE` | text index; Atlas Search `CLOUD` | token/skip indexes | full-text | `CORE` | `GAP` |
| Geospatial | GiST/SP-GiST/PostGIS | 2dsphere/2d | geo skip indexes | geo indexes | BKD trees | `GAP` |
| Vector ANN | pgvector HNSW/IVF | Atlas Vector | vector ANN | vector index | HNSW | `GAP` |
| BRIN/zone map | BRIN | no | min-max/set/bloom skipping | no | block skipping | `DONE` |
| Projection/covering | covering indexes | covered queries | projections | covering indexes | doc values | `PARTIAL` |
| Bloom | bloom `EXT` | no | bloom skipping | no | no | `GAP` |
| R-tree | PostGIS/SP-GiST | 2dsphere | no general | geo | BKD | `GAP` |

## Appendix C: Raw protocol and ecosystem register

| Surface | PostgreSQL | MongoDB | ClickHouse | CockroachDB | Elasticsearch | SonicDB |
|---|---|---|---|---|---|---|
| Native protocol | frontend/backend v3 | OP_MSG | native TCP | PostgreSQL wire | REST/JSON | SonicWire |
| SQL wire | native | no | MySQL/PostgreSQL | PostgreSQL | no | partial pgwire |
| HTTP | no core | Data API `CLOUD` | `CORE` | `CORE` | `CORE` | `CORE` |
| gRPC | no core | no core | `CORE` | no core | no core | `CORE` |
| JDBC/ODBC | `CORE` | BI Connector `ENT` | `CORE` | `CORE` | `CORE` | `GAP` |
| Kafka | external | connector | Kafka engine | changefeeds | Logstash/Kafka | `GAP` |
| Object storage | extensions | Atlas Data Lake `CLOUD` | `CORE` | cloud storage | snapshots | `GAP` |
| Parquet/ORC/Arrow | extensions | Data Lake `CLOUD` | `CORE` | `CORE` import | no core | `GAP` |
| Kubernetes | operators | Atlas Operator | Operator | Operator | ECK | Docker only |

## Appendix D: Benchmark and proof register

A feature is not "world leading" without a reproducible comparison. This table
owns the benchmark claims.

| Benchmark | What it proves | PostgreSQL | MongoDB | ClickHouse | CockroachDB | Elasticsearch | SonicDB |
|---|---|---|---|---|---|---|---|
| TPC-C | OLTP transactions | third-party | third-party | no claim | official | no | `GAP` |
| TPC-H | Analytical SQL | third-party | no | official | third-party | no | `GAP` |
| ClickBench | Clickstream analytics | third-party | no | official | no | no | `GAP` |
| YCSB | Key-value workload | third-party | official/third-party | third-party | third-party | third-party | `GAP` |
| Jepsen | Isolation and partition behavior | third-party | third-party | no claim | official | no | `GAP` |
| ANN-Benchmarks | Vector recall/latency | pgvector reports | Atlas reports | vendor reports | vendor reports | vendor reports | `GAP` |
| Rally | Search throughput | no | no | no | no | official | `GAP` |
| Local point read | Hot read latency | `pgbench` | YCSB | benchmark suite | TPC-C | Rally | local script only |
| Local columnar scan | Scan throughput | no | no | ClickBench | no | no | 100k-row script only |

## Appendix E: Source register

Vendor sources are pinned by URL at the baseline date. A vendor feature is
only added after checking the source, not a blog summary.

- PostgreSQL: [Feature Matrix](https://www.postgresql.org/about/featurematrix/), [Documentation](https://www.postgresql.org/docs/), [Extensions](https://www.postgresql.org/download/)
- MongoDB: [Manual](https://www.mongodb.com/docs/manual/), [Capabilities](https://www.mongodb.com/resources/products/capabilities), [Change Streams](https://www.mongodb.com/docs/manual/changestreams/)
- ClickHouse: [Architecture Overview](https://clickhouse.com/docs/concepts/core-concepts/academic-overview), [MergeTree](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree), [Documentation](https://clickhouse.com/docs)
- CockroachDB: [Product Overview](https://www.cockroachlabs.com/product/overview/), [Why CockroachDB](https://docs.cockroachlabs.com/docs/stable/why-cockroachdb), [Multi-Region](https://docs.cockroachlabs.com/docs/stable/multiregion-overview)
- Elasticsearch: [Features](https://www.elastic.co/elasticsearch/features), [Documentation](https://www.elastic.co/docs/reference/elasticsearch)
- SonicDB local evidence: `README.md`, `docs/SONICDB_ARCHITECTURE.md`, `docs/COLUMNAR.md`, `docs/PGWIRE.md`, `docs/HTTP_API.md`, `docs/THREAT_MODEL.md`, `docs/SECURITY_ASSESSMENT.md`, `docs/REPLICATION.md`, `crates/sonic-query/src/catalog.rs`

## Appendix F: Open decisions

These are not features yet; they must become rows before implementation.

1. Exact vendor versions for the baseline, including patch versions.
2. Whether PostgreSQL extensions such as PostGIS, pgvector, and TimescaleDB
   are `MUST`, `SHOULD`, or `OUT` for SonicDB's omni target.
3. Whether MongoDB Atlas Search/Vector and Elasticsearch paid features are
   parity targets or reference-only.
4. Whether SonicDB exposes compatibility gateways in addition to SonicQL.
   The language decision says SonicQL is the only SonicDB language; gateways
   are a distribution decision, not a language decision.
5. The first distributed target: Raft replication first, or sharding first.
6. The first search target: inverted index and BM25, or vector ANN first.

## Appendix G: Vendor-specific feature families

These families are real product capabilities that are too broad or too
vendor-specific for a single row. They are still part of the raw feature
inventory and map to the phase in parentheses.

### PostgreSQL

- Core: SQL standard, ACID/MVCC, serializable isolation, declarative
  partitioning, inheritance, foreign keys, triggers, rules, views,
  materialized views, CTEs and recursive CTEs, window functions, grouping sets,
  JSON/JSONB, arrays, ranges, full-text search, BRIN/GIN/GiST/SP-GiST indexes,
  parallel query, JIT, logical and streaming replication, PITR, RLS, SCRAM,
  TLS, logical decoding, foreign data wrappers. (Phases 2, 3, 4, 5, 9)
- Extensions: PostGIS, pgvector, TimescaleDB, Citus, pg_partman, pg_cron,
  pg_stat_statements, pgAudit, pgcrypto, hstore, ltree, bloom, btree_gin,
  btree_gist, postgres_fdw, dblink, table access methods. (Phases 2, 3, 6, 7)
- Operations: `pg_upgrade`, `pg_basebackup`, `pg_dump`, `pg_restore`,
  `pgbench`, `pg_stat_*`, `amcheck`, `pg_rewind`. (Phases 1, 8)

### MongoDB

- Core: document model, BSON, schema validation, aggregation pipeline,
  `$lookup`, `$graphLookup`, `$setWindowFields`, transactions, replica sets,
  sharding, zone sharding, change streams, time-series collections, TTL
  indexes, text indexes, 2dsphere/2d indexes, GridFS, views, on-demand
  materialized views, queryable encryption, client-side field-level
  encryption, RBAC, LDAP/Kerberos, audit, monitoring. (Phases 1, 2, 3, 4, 5,
  7, 9)
- Atlas/cloud: Atlas Search, Atlas Vector Search, Atlas Stream Processing,
  Atlas Data Federation, Atlas Data Lake, BI Connector, online archive,
  serverless, global clusters. (Phases 3, 6, 7, 9)
- Operations: `mongodump`, `mongorestore`, `mongoexport`, `mongoimport`,
  `mongosync`, `mongosh`, `serverStatus`, failpoints. (Phases 1, 6, 8)

### ClickHouse

- Core: MergeTree family, ReplacingMergeTree, AggregatingMergeTree,
  SummingMergeTree, CollapsingMergeTree, projections, sparse primary index,
  min-max/set/bloom skipping indexes, partitions, TTL, mutations, lightweight
  deletes, materialized views, dictionaries, table functions, table engines,
  distributed tables, ReplicatedMergeTree, Keeper/Raft, RBAC, quotas, workload
  isolation, memory limits, query cache, vectorized execution, SIMD kernels,
  JIT expression compilation, 90+ formats, HTTP/native/MySQL/PostgreSQL
  protocols. (Phases 1, 2, 3, 4, 6, 7, 9)
- Cloud: ClickHouse Cloud autoscaling, shared storage, serverless, observability
  integrations, backups. (Phases 8, 9)
- Operations: `clickhouse-client`, `clickhouse-local`, system tables, query
  log, `EXPLAIN`, backups, Keeper. (Phases 6, 8)

### CockroachDB

- Core: distributed SQL, Raft, range sharding, leaseholders, follower reads,
  serializable transactions, multi-region databases, geo-partitioning,
  regional tables, changefeeds, backup/PITR, cost-based optimizer, online
  schema changes, admission control, UDFs, stored procedures, PL/pgSQL,
  PostgreSQL compatibility, RBAC, encryption at rest, CMEK, audit logging,
  vector indexing. (Phases 2, 3, 4, 5, 6, 9)
- Cloud/enterprise: CockroachDB Cloud, multi-region serverless, private
  endpoints, OIDC/SSO, compliance reports, Terraform provider. (Phases 4, 6,
  8, 9)
- Operations: `cockroach sql`, `cockroach node`, rolling upgrades, `EXPLAIN`,
  metrics, Jepsen reports. (Phases 6, 8)

### Elasticsearch

- Core: inverted index, BM25 relevance, analyzers/tokenizers/filters, Query
  DSL, EQL, SQL, JDBC/ODBC, aggregations, HNSW `knn_search`, BKD geo indexes,
  data streams, ILM, transforms, rollups, snapshots, searchable snapshots,
  cross-cluster replication/search, cluster sharding and replicas, dynamic
  mapping, runtime fields, ingest pipelines, percolators, suggesters,
  highlighters, async search, PIT, alerting. (Phases 2, 3, 6, 7, 9)
- Security: native/LDAP/AD/PKI/SAML/OIDC/JWT realms, RBAC, ABAC, document- and
  field-level security, API keys, audit, IP filtering. (Phase 4)
- Elastic Stack/paid: Kibana, machine learning, inference, graph, alerting
  connectors, cross-cluster search/replication. (Phases 3, 8)
