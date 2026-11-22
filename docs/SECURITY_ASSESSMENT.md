# Developer-first security assessment

This is an internal attack-surface review and regression suite. It is not an
independent penetration test and must not be presented as one.

## Covered attack surface

| Surface | Test or control |
|---|---|
| Frame smuggling and invalid magic | `sonic-server/tests/security.rs`, protocol unit tests |
| Oversized frame before body allocation | Bound check in `protocol::read_frame` |
| CRC32C corruption | Protocol unit test and frame fuzz target |
| Token brute force | Per-peer authentication failure limiter |
| Token disclosure in errors | Authentication error response test |
| SCRAM proof replay | Replayed proof on a fresh connection is refused |
| SCRAM weak parameters | Minimum salt and 4096-iteration checks |
| Tenant admission bypass | Per-tenant connection/query quota test |
| Plaintext exposure | Non-loopback plaintext refusal; TLS/mTLS tests |
| SQL injection through values | Parameter binding is typed; parser fuzz target |
| RLS/tenant escape | Enterprise suite cross-tenant reads/writes and policy tests |
| Audit tampering | Hash-chain verification tests |
| Store lock and file permissions | Storage security tests |
| Storage encryption at rest | Page, WAL, and staging ciphertext tests; wrong-key and tamper rejection |
| Dependency CVEs | `cargo audit`, `deny.toml`, SBOM script |
| Parser panic/DoS | Parser fuzz target and bounded-input tests |

## Campaign coverage

The developer suite now contains fifteen real-socket server attacks and seven
engine/SQL attacks:

- framing: bad magic, truncated header, zero length, oversized length before
  body allocation, corrupted checksum (protocol unit test/fuzz target);
- authentication: empty, duplicate, unknown token, token non-disclosure,
  per-peer failure limiting, SCRAM malformed first message, nonce/channel
  checks, proof replay on a fresh connection, server-signature return;
- transport: plaintext to TLS, untrusted certificate, hostname mismatch,
  mTLS without a client certificate, TLS-only listener policy;
- tenant boundary: per-tenant connection quota and cross-tenant writes;
- metrics: mutating method, path traversal, oversized request header;
- SQL/RLS: tautologies, index access, subqueries, cross-tenant insert/update/
  delete, hostile text, privilege escalation, null constraints;
- audit integrity: tampered and missing segments, a torn active tail, legacy
  migration, rotation, full-prefix checkpoint pruning, and concurrent durable
  writers;
- prepared plans: cross-owner rejection, catalog-generation expiry,
  session-fingerprint expiry, and re-authorization on every execution.

## Findings

- **Resolved: truncate privilege mismatch.** `truncate collection` was
  authorised with the `delete` privilege. A tenant holding delete could
  truncate the whole collection. It now requires `truncate`; the regression is
  in `crates/sonic-query/tests/penetration.rs`.
- **Resolved: SCRAM malformed-first user enumeration.** A known user with a
  malformed client-first message received a different error from an unknown
  user. Both now return the same generic failure and consume the rate limit.
- **Resolved: embedded column encryption**: encrypted fields are stored as
  AES-256-GCM-SIV envelopes in every storage layer. Plaintext is not written
  to the WAL, memtable, checkpoint, backup, or PITR stream. A keyring is
  mandatory when encryption is enabled.
- **Resolved: storage encryption at rest**: with
  `storage.encryption_key_path`, pages, WAL payloads, and double-write
  staging pages are encrypted with AES-256-GCM-SIV. Page headers and WAL
  frame headers remain metadata. A missing or wrong key fails the open, and
  a tampered page, WAL record, or staged page is rejected. The build reads
  and writes only page format v2; v1 stores require an export with a
  v1-capable build. `rebuild_into` rebuilds every logical key into a fresh
  store. `rotate_storage_key` re-encrypts all pages through the double-write
  area. `retire_old_storage_keys` removes old keys only after scanning every
  page and WAL record with an active-only cipher. Retained external backups
  and filesystem snapshots remain an operator key-retention boundary.
- **Resolved: blind indexes and masking**: encrypted equality fields can use a
  keyed HMAC blind index, and collection policies can mask a field before the
  user predicate and projection. A mask can use `tokenize(value)` to derive a
  stable keyed pseudonym scoped to the tenant instead of exposing plaintext;
  tokenization requires the column-encryption keyring. Range, order, prefix,
  and window-ordering predicates over encrypted fields are refused before
  execution. Mask targets are stored as role lists and applied only when the
  session holds a named role.
- **Resolved: field-level privileges**: a role can be granted
  `select(email, ...)`, `insert(email, ...)`, and `update(email, ...)` on a
  collection. A field grant permits only the named fields; a collection-wide
  grant still covers every field, and a matching field `deny` wins. The check
  covers decoded scan fields, predicates, sorts, grouping, joins, subqueries,
  write `returning` expressions, inserted fields, assigned fields, expression
  reads, and the update half of an upsert.
- **Resolved: ABAC session attributes**: policies can read typed
  `session.<attribute>` values supplied by the authenticated identity.
- **Resolved: physical tenant isolation and storage quotas**: tenant row,
  index, and columnar keys are physically partitioned; a tenant registry
  drives index builds and reclamation; durable byte/row ledgers are enforced
  atomically with each write and refreshed after maintenance, with per-tenant
  overrides. Independent testing remains open.
- **Resolved: row-level authorization**: RBAC grants and denies are checked
  before a plan runs, collection policies add `filter:` predicates, `deny
  where` predicates, and role-scoped masks, and global rule policies hide rows
  whose `when ... then deny` condition holds. A rule may also `audit` a row
  without hiding it, and a policy-level `log:` expression decides once per
  statement whether its matched-row decisions are written to the hash-chained
  audit log; row values are never written. Policy and session changes bump the
  catalog generation so a prepared plan cannot outlive them.
- **Resolved: production memory hygiene**: before the store opens, the server
  disables core dumps, sets the core-file limit to zero, and enables
  `no_new_privs` on Linux. It drops effective, permitted, and inheritable
  capabilities plus the capability bounding set, and installs a seccomp
  deny-list that blocks `ptrace`, cross-process memory access, BPF, kernel
  module loading, mount namespace changes, `chroot`, `unshare`, and `setns`.
  Row-store mappings and arena chunks attempt `mlock`, and keys remain
  zeroized. Host memlock limits remain an operator setting.
- **Resolved: bulk encryption-key rotation**: `Database::rotate_keyring`
  persists a new active key before rewriting data, keeps old keys readable,
  re-encrypts rows and columnar segments in atomic batches, resumes after a
  crash, and retires old keys only after a full decryptability scan. Blind
  indexes remain valid. SCRAM and TLS material still require a reload or
  replacement process.
- **No independent assessment**: this document is not a substitute for an
  external firm's report.
- **No HA/DR**: there is no replication, fencing, or cross-site recovery to
  attack; the absence is itself a production blocker.

## Reproduce

```sh
./scripts/security-scan.sh
cd fuzz && cargo fuzz run parser
cd fuzz && cargo fuzz run frame
```

The normal test suite is bounded. The parser and frame fuzz targets are
developer-run and may require `cargo install cargo-fuzz`.
