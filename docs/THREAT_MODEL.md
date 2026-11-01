# Threat model

## Assets

- Data rows, indexes, catalog, sequence counters, transaction versions, and the
  audit chain.
- Tokens, SCRAM verifiers, TLS private keys, and bootstrap-role material.
- The availability of the single writer and its disk space.

## Trust boundaries

| Boundary | Current control | Residual risk |
|---|---|---|
| Network client to listener | TLS 1.3, optional mTLS, token or SCRAM authentication | A stolen token remains usable until reload; there is no short-lived token issuance |
| Authenticated session to rows | Deny-by-default RBAC and row policies | There is no column encryption, masking, ABAC, or storage quota |
| Process to filesystem | Private directories, store locks, atomic checkpoints, audit chain | Root/administrator can read the files; encryption at rest is absent |
| Backup/restore operator | Explicit commands, manifests, retention floor, WAL replay limit | The operator can archive the wrong WAL prefix; no automated archive daemon |
| Tenant to tenant | Session tenant attributes, policies, server admission limits | Data keys are not tenant-partitioned; a missing policy is a correctness bug |
| Build to deployment | Locked dependencies, audit, Docker image | No reproducible-build or signed-artefact pipeline yet |

## Out of scope today

- Host compromise and malicious root.
- Side-channel attacks against the CPU or memory allocator.
- Multi-node split brain, failover, and cross-site disaster recovery; there is
  no replication and therefore no leader election to defend.
- A compromised client that holds valid credentials.
- Independent penetration-test evidence.

## Fail-closed decisions

- Plaintext on a non-loopback address is refused.
- A production configuration without TLS is refused by
  `SonicConfig::validate`.
- Authentication failures are bounded per peer.
- Tenant admission is checked before the query runs.
- A restore below the version retention floor is refused.
- A restore past the archived WAL LSN is refused.
- Cancellation is cooperative and checked at execution loops, not by killing a
  thread that may hold a lock.
