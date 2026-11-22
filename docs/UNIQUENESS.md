# SonicDB Uniqueness Rules

> **Binding product law.** Every implementation, review, benchmark, and release
> must satisfy these rules. A feature that violates a rule is not merged and is
> not marked `DONE`, even when a competitor has it.

| Field | Value |
|---|---|
| Version | 1.0 |
| Status | Canonical |
| Applies to | Engine, language, protocols, clients, docs, benchmarks, operations |
| Precedence | This document blocks feature work. `docs/OMNI_FEATURE_MATRIX.md` owns the capability list; this document owns the identity test. |

## 1. Identity statement

SonicDB is **one Rust-native engine with one language, SonicQL, across row,
columnar, document/JSON, vector, geospatial, and search-shaped data**, with
enterprise security and recovery built into the same engine. It runs embedded
and as a server from the same core.

SonicDB is **not** a collection of database products behind one logo, and it is
**not** a PostgreSQL clone with extra drivers. Compatibility features are
allowed only when they strengthen the identity above.

## 2. Non-negotiable rules

### U1 — SonicQL is the only public language

- SonicQL **MUST** be the only language that defines SonicDB semantics.
- SQL, MQL, DSLs, and vendor query languages are capability inputs, never the
  product language.
- A PostgreSQL/MySQL wire adapter **MAY** exist as an optional compatibility
  gateway. It **MUST** be documented as an adapter, not as SonicDB's language.
- No feature may be implemented only in an adapter. The engine must expose the
  capability through SonicQL first.

### U2 — One engine, no required sidecar

- Row, columnar, document/JSON, vector, geo, and search data **MUST** share one
  storage engine, one transaction boundary, one snapshot model, and one
  security model.
- Core operation **MUST NOT** require an external PostgreSQL, Mongo,
  ClickHouse, CockroachDB, Elasticsearch, Kafka, or object-store service.
- An integration may be optional. It may not be the only place a core feature
  works.

### U3 — One planner and execution model

- Every query path **MUST** produce a SonicQL plan and run through the SonicQL
  planner/executor.
- A transport, adapter, or client **MUST NOT** implement its own semantics,
  filtering, security, or aggregation.
- If a new model needs a new operator or index, that operator belongs in the
  engine and is testable without any adapter.

### U4 — Capability parity is versioned, language parity is not the goal

- "All PostgreSQL capabilities" is not a valid unversioned claim.
- Capability targets **MUST** be pinned in `docs/OMNI_FEATURE_MATRIX.md` by
  vendor/version or by a named core surface.
- A feature is added because it is a `MUST` row, strengthens a uniqueness
  pillar, or removes a correctness gap — never merely because a competitor has
  it.
- Extensions, managed-cloud services, and paid tiers **MUST** be labelled
  `EXT`, `ENT`, or `CLOUD`; they do not silently become parity requirements.

### U5 — No false completion

- `DONE` requires code, test/proof, and documentation.
- A cross-phase dependency **MUST** be pulled into the current phase as a
  production spine and marked `PARTIAL` with a `spine:` proof. A placeholder,
  type name, parser branch, or design note is not a spine.
- A feature that is not verified **MUST NOT** be marked `DONE`, and a failing
  test is never hidden by deleting coverage.
- "Roadmap", "planned", "future", and "competitor has it" are not evidence.

### U6 — Security and tenancy are structural

- Every new read path, write path, index, cache, scan, and background task
  **MUST** preserve RBAC, RLS, masks, encryption, audit, and tenant boundaries.
- Security **MUST** fail closed. A missing policy, damaged statistics, unknown
  collation, or unsupported operator must refuse or fall back to correctness —
  never silently bypass a control.
- A feature that cannot be made safe for a field type, index, or tenant
  **MUST** be rejected at DDL/plan time with a clear error.

### U7 — Correctness before compatibility

- Unsupported syntax or semantics **MUST** be rejected explicitly. Silent
  approximation is a bug.
- Constraints, transactions, durability, and recovery take precedence over
  matching a vendor's syntax.
- A compatibility feature that weakens atomicity, isolation, constraints, or
  recovery is rejected.

### U8 — Embedded and server are the same engine

- A core query **MUST** produce the same rows, errors, transaction semantics,
  and security decisions embedded and over the server.
- Server-only shortcuts, client-side semantics, and transport-specific plans
  are forbidden.
- Distribution may add coordination; it may not change the single-node
  contract.

### U9 — One deployable core, optional ecosystem

- The core **MUST** start as one binary/library plus its data directory.
- External systems **MAY** be added for integrations, but their absence must
  not disable core storage, query, security, backup, or recovery.
- SQL drivers, BI connectors, JDBC/ODBC, and vendor SDKs are optional
  distribution surfaces, not identity.

### U10 — Performance is bounded, not asserted

- Every operator **MUST** have memory/time budgets, cancellation checks, and
  spill or refusal behavior where applicable.
- A feature **MUST NOT** introduce unbounded intermediate state or unbounded
  scans without a documented bound.
- Performance claims require a reproducible benchmark, the exact workload, and
  the reference host. "World leader" is forbidden without cross-engine proof.

### U11 — Formats and recovery are versioned

- On-disk formats, catalog entries, WAL, segments, and manifests **MUST** carry
  version/compatibility rules.
- A newer format **MUST** be refused by an older binary, not misread.
- Backup, PITR, restore, upgrade, and rollback behavior **MUST** be documented
  and tested for every persistent feature.

### U12 — Adapters never become the product

- A SQL/Postgres adapter may translate only what the engine can correctly
  execute.
- Adapter-only features, adapter-specific catalogs, and adapter-specific
  semantics are forbidden.
- The adapter's supported subset **MUST** be published, and its limits must be
  visible in the client path.
- If SonicQL and an adapter disagree, SonicQL is authoritative.

### U13 — "Omni" means one cross-model query

- "Omni" is not a feature count. It **MUST** mean one SonicQL statement can
  read/join/aggregate at least three SonicDB data models under one snapshot and
  one security context.
- A multi-model claim **MUST** have an executable acceptance query and a test.
  The current proof is [`docs/OMNI_QUERY.md`](OMNI_QUERY.md).
- Running four separate products and calling the bundle "omni" is forbidden.

### U14 — Every feature names its pillar

Every non-trivial change **MUST** name at least one pillar:

- **P1 — One language:** SonicQL expresses the capability without an adapter.
- **P2 — One engine:** row/columnar/document/vector/geo/search share storage,
  snapshot, security, and recovery.
- **P3 — Enterprise spine:** security, tenancy, durability, recovery, and
  operations are in the same engine.
- **P4 — Embedded-to-server:** the capability behaves the same in both modes.
- **P5 — Bounded performance:** budgets, spill/refusal, and reproducible proof.

A change that names no pillar is compatibility-only. It may be accepted only
if it is a `MUST` row or removes a correctness/security defect.

### U15 — Silent fallback is forbidden

- Unknown collations, unsupported index kinds, unsupported constraint shapes,
  unsupported type combinations, and unsupported lexical forms **MUST** fail
  with a clear error.
- A slow correct path is allowed. A fast wrong path is not.
- A recovered component must report the repair; a repaired store must not look
  untouched.

### U16 — Rules are amended explicitly

- These rules are versioned. A change to a rule requires an explicit version
  bump, rationale, and product-owner approval in the same change.
- No implementation may reinterpret a rule silently.
- If a proposed feature conflicts with `docs/OMNI_FEATURE_MATRIX.md`, this
  document wins on identity; the matrix must be corrected in the same change.

## 3. Feature admission gate

Every feature PR/change **MUST** answer all of these. A `NO` blocks the change
unless U16 is followed.

| # | Question | Required answer |
|---|---|---|
| 1 | Which U14 pillar(s)? | At least one, or `MUST` row/correctness exception |
| 2 | Is the capability available in SonicQL? | Yes |
| 3 | Does it require an adapter to work? | No |
| 4 | Does it add a second public language? | No |
| 5 | Does it require an external database/service for core operation? | No |
| 6 | Does it preserve RBAC/RLS/encryption/audit/tenancy? | Yes, fail closed |
| 7 | Does it preserve transactions/snapshots/recovery? | Yes |
| 8 | Are unsupported shapes rejected explicitly? | Yes |
| 9 | Are memory/time/cancellation bounds defined? | Yes |
| 10 | Are persistence/backup/PITR formats versioned? | Yes |
| 11 | Is there an executable test or reproducible proof? | Yes |
| 12 | Does it avoid a competitor-checklist justification? | Yes |
| 13 | Does it leave the matrix status honest? | Yes |

## 4. Current binding rulings

1. **SonicQL is the only language.** The pgwire/SQL path is an optional adapter,
   not the product language. It must not acquire SQL-only semantics.
2. **PostgreSQL is a capability target, not a language target.** Mongo,
   ClickHouse, CockroachDB, and Elasticsearch are capability targets with the
   same rule.
3. **Spines are allowed only for cross-phase dependencies.** Spine work must be
   production code with tests and a named full phase. It cannot be a placeholder.
4. **"All features" is forbidden as a claim.** The versioned matrix is the
   contract.
5. **"World leader" is forbidden without cross-engine evidence.** Local
   microbenchmarks are not that evidence.
6. **Two-language operation is forbidden.** An adapter may exist; a second
   product identity may not.
7. **Every persistent feature must survive reopen, backup, and PITR.**
8. **Every security path must fail closed.**

## 5. What uniqueness is not

- It is not a new syntax with no ecosystem.
- It is not a longer feature checklist.
- It is not "Postgres, Mongo, ClickHouse, CockroachDB, and Elasticsearch in one
  binary" unless one SonicQL query owns the combined semantics.
- It is not a benchmark claim without the workload and host.
- It is not speed obtained by skipping security, recovery, or constraints.

## 6. Review enforcement

- A reviewer **MUST** block a change that fails any U1–U16 rule.
- The feature matrix row **MUST** be updated in the same change as code.
- A failing test blocks merge. Coverage is never deleted to make a gate green.
- A feature that cannot meet the admission gate is either rejected or recorded as
  `PARTIAL` with the exact gap and the phase that will close it.
