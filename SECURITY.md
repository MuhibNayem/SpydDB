# Security policy

SonicDB is pre-production software. Do not expose it to untrusted networks
without TLS and a reviewed credential configuration.

## Reporting a vulnerability

Report suspected vulnerabilities privately to the maintainers through the
repository's private security-advisory channel. Do not open a public issue
before a fix or mitigation has been agreed. Include:

- the affected version or commit;
- a minimal reproduction;
- the impact and the assets at risk;
- whether the issue is reachable with token, SCRAM, mTLS, or system access.

The maintainers will acknowledge the report, reproduce it, and coordinate a
disclosure date. There is no bug-bounty or response-time guarantee yet.

## Security controls in this tree

Every item below is implemented in this repository and has a named test or
script. See [docs/COMPLIANCE.md](docs/COMPLIANCE.md) for the control mapping, the
implementing file, and the proof for each row.

**Authentication and transport**

- Deny-by-default RBAC: a statement is refused unless a role grants the
  privilege on the object.
- Row policies (`filter:`, `deny where`), global rule policies, field-level
  `select`/`insert`/`update` grants with `deny` precedence, role-scoped masks,
  and typed ABAC `session.<attribute>` values supplied by the authenticated
  identity.
- Token authentication with constant-time comparison, and SCRAM-SHA-256 with a
  4096-iteration and 16-byte-salt floor.
- TLS on SonicWire, pgwire, gRPC, and HTTP, with optional mTLS. Plaintext off
  loopback is refused, and a production configuration without TLS refuses to
  start.
- A configurable IPv4/IPv6 CIDR allowlist enforced before authentication, and a
  per-peer authentication-failure limiter.
- An idle timeout, a connection bound applied before authentication, and
  per-tenant and per-workload connection and active-query limits.

**Data protection**

- Column encryption: AES-256-GCM-SIV envelopes for encrypted fields, with the
  collection, field, and physical tenant bound as authenticated data. The WAL,
  memtable, checkpoint, backup, and PITR stream carry ciphertext only.
- Storage encryption at rest: pages, WAL payloads, and double-write staging
  pages, with page-header and LSN binding. A wrong or missing key refuses the
  open; a tampered page, WAL record, or staged page is rejected.
- Keyed HMAC blind indexes for equality on encrypted fields, and
  `tokenize(value)` masks that derive a tenant-scoped pseudonym instead of
  exposing plaintext.
- Key rotation and retirement: storage keys rotate online through the
  double-write area, the column keyring rotates in resumable batches, and an
  old key is retired only after a full decryptability scan.
- Physical tenant partitioning, with durable per-tenant byte and row quotas
  enforced atomically with each write.
- Owner-only directories and files (`0700`/`0600`), and refusal of a key file
  that is group- or world-readable.

**Audit and assurance**

- An immutable SHA-256 hash-chained audit log in segmented JSONL, with a
  verified manifest, a retention checkpoint, a durable `started` record before
  a write and an outcome record before success, and a sink that fails closed.
- `scripts/audit-evidence.sh` recomputes the whole chain in Python, without the
  database, and produces a self-contained, checksummed evidence bundle.
- Process hardening on Linux: no core dumps, `no_new_privs`, capability and
  bounding-set drop, a seccomp deny-list, and best-effort `mlock`.
- A CycloneDX SBOM (`scripts/sbom.sh`), a licence-policy audit against
  `deny.toml`, and a checksummed compliance pack
  (`scripts/compliance-pack.sh`).

## Known limits

These are real and must not be presented as solved.

- **No independent assessment.** There is no third-party penetration test, no
  ISO/IEC 27001 certificate, and no SOC 2 report. `docs/SECURITY_ASSESSMENT.md`
  is an internal attack-surface review, and `docs/ASSESSMENT.md` is the
  procedure an external assessor runs; neither is an independent result. See the
  external-controls list in [docs/COMPLIANCE.md](docs/COMPLIANCE.md).
- **Revocation is coarse.** There is no `REVOKE` and no `DROP ROLE`. Removing
  one privilege means rebuilding the role definition; the credential table can
  be reloaded, but existing authenticated connections keep their session.
- **No multi-factor authentication.** mTLS is the only second factor, and only
  when a deployment enables it.
- **TLS 1.2 is enabled alongside TLS 1.3.** The build enables rustls' `tls12`
  feature, so the listeners negotiate either version by default.
- **The audit record has no client address and no outcome code**, and the
  manifest is local. The chain is tamper-evident, not tamper-proof: an
  administrator who can rewrite the manifest and every segment can rewrite the
  checkpoint. Ship sealed segments to WORM storage and anchor the checkpoint
  externally when that matters.
- **No cryptographic erasure.** Dropping a collection reclaims its keys, but
  freed blocks are not guaranteed to be overwritten on the medium.
- **No FIPS 140-3 validated module**, and no direct cloud-KMS API: CMEK means a
  KMS agent injecting an `env:` value at process start.
- **No HA or cross-site disaster recovery.** There is a Raft storage core and an
  asynchronous log-shipping spine, but no activated failover; see
  `docs/RAFT.md` and `docs/REPLICATION.md`.
- **No reproducible build or signed artefact**, so a binary cannot yet be tied
  to its source with cryptographic certainty.
- **The licence audit is a policy check, not a legal opinion.** Every crate in
  the locked graph is currently allowed by `deny.toml`, including
  `Apache-2.0 WITH LLVM-exception`, `BSL-1.0`, and `CDLA-Permissive-2.0`, which
  are named explicitly rather than inferred. Whether those licences are
  acceptable for a given distribution is a decision for counsel; the pack only
  reports that the declaration matches the configured policy.
- **`cargo audit` is optional.** When it is not installed the compliance pack
  records the advisory check as `no evidence`, never as a pass.
- `security.field_masking_enabled` and `security.abac_enabled` are accepted by
  the configuration but **not read** by the engine. Masking and ABAC take effect
  through a policy; those two keys are reserved and do not switch anything.

## Deployment expectations

A deployment that handles regulated data is responsible for the controls this
repository cannot provide: host and network hardening, key custody and dual
control, off-site backup, log shipping to write-once storage, SIEM ingestion and
review, patch cadence, and its own regulatory assessment. `docs/OPERATIONS.md`
covers the operating surface, `docs/THREAT_MODEL.md` states the trust
boundaries and residual risk, and `docs/KEY_MANAGEMENT.md` covers key custody.

## Supported versions

There are no released versions yet. Security fixes are applied to the tip of
the main branch. Pin a commit and track it; do not assume a maintenance branch.
