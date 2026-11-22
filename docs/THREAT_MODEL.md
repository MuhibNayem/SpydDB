# Threat model

## Assets

- Data rows, indexes, catalog, sequence counters, transaction versions, and the
  audit chain.
- Tokens, SCRAM verifiers, TLS private keys, and bootstrap-role material.
- The availability of the single writer and its disk space.

## Trust boundaries

| Boundary | Current control | Residual risk |
|---|---|---|
| Network client to listener | TLS 1.3, optional mTLS, token, SCRAM, JWT, OIDC/SAML-issued short-lived session, LDAP, or Kerberos authentication, and a configurable IPv4/IPv6 CIDR allowlist | A stolen static token remains usable until reload; a minted session expires but has no revocation list; a compromised IdP can authenticate any principal its configured role map allows |
| Authenticated session to rows | Deny-by-default RBAC, row policies, role-targeted masks, and field-level select/insert/update grants | Tokenization and general-purpose column REFERENCES privileges are pending |
| Process to filesystem | Private directories, store locks, atomic checkpoints, hash-chained segmented audit with a verified manifest and retention checkpoint | Root/administrator can read the files; encryption at rest is absent; up to one second of read-audit records can be lost on power failure; the manifest/checkpoint are local, with no external WORM anchor |
| Backup/restore operator | Explicit commands, manifests, retention floor, WAL replay limit | The operator can archive the wrong WAL prefix; no automated archive daemon |
| Tenant to tenant | Session tenant attributes, policies, server admission limits | Data keys are not tenant-partitioned; a missing policy is a correctness bug |
| External IdP to session | Signature, issuer, audience, and expiry checks over a bounded token; roles only from an explicit configured group map; SAML assertions require a non-wrapped signature | A compromised IdP can name any principal and any tenant the claim map permits; there is no SAML certificate hot-reload |
| Cached plan reuse | Prepared plans are owner-scoped, keyed by catalog generation and the full session security fingerprint, and re-authorized on every execution | The server process memory is trusted; a compromised process can read prepared SQL and plans |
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
