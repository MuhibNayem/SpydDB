# Compliance control mapping

> ## Read this first
>
> **This document is a self-assessment and an evidence pack. It is not an
> audit, a certification, or a legal opinion.**
>
> SonicDB does not hold an ISO/IEC 27001 certificate, a SOC 2 report, or a PCI
> DSS attestation, and no independent firm has tested this software. Nothing
> below may be presented to a customer, an auditor, or a regulator as
> third-party assurance.
>
> What does exist, and can be checked today:
>
> - a control mapping to ISO/IEC 27001:2022 Annex A, the SOC 2 Trust Services
>   Criteria, and PCI DSS v4.0, with the implementing file or flag and the test
>   that proves it for every row;
> - a reproducible SBOM, a licence-policy audit, and a compliance pack
>   (`scripts/sbom.sh`, `scripts/compliance-pack.sh`);
> - an independent audit-chain verifier that does not trust the database
>   (`scripts/audit-evidence.sh`);
> - an executable assessment procedure an external assessor can run
>   ([ASSESSMENT.md](./ASSESSMENT.md)).
>
> The following controls are **external** and are not claimed anywhere in this
> repository:
>
> | External control | Why it cannot be produced here |
> |---|---|
> | Independent penetration test | Requires a firm with no stake in the code to attack a running deployment and sign the report |
> | ISO/IEC 27001 certification | Requires a certification body, an audited management system, and a surveillance cycle |
> | SOC 2 Type I or Type II report | Requires a licensed CPA firm and an observation period |
> | PCI DSS assessment (SAQ or ROC) | Requires a QSA and a cardholder-data environment; SonicDB is a database, not a payment system |
> | Legal opinion on licensing or data protection | Requires counsel; `licenses/licenses.json` is a policy check, not legal advice |
> | Operating-system, hypervisor, and cloud-provider controls | Owned by the deployment, not by this code |

## How to read a status

| Status | Meaning |
|---|---|
| `implemented` | The control exists in this tree and a named test or script exercises it. |
| `partially implemented` | The mechanism exists but a named part is missing. The gap is stated in the row, not hidden. |
| `operational control` | The control is a process a human runs. The software can support it; the software cannot perform it. |
| `not applicable` | The control does not apply to a database engine. |

A status describes the **software**. It says nothing about whether a given
deployment has configured or operated it.

## Regenerate the evidence

```sh
scripts/compliance-pack.sh --out compliance-pack --force
```

`compliance-pack/SUMMARY.md` reports each automated control as `pass`, `FAIL`,
`no evidence`, or `external`, and `MANIFEST.json` lists every file with its
SHA-256 and size. See [SBOM.md](./SBOM.md) for the inventory and
[ASSESSMENT.md](./ASSESSMENT.md) for the full procedure.

---

## ISO/IEC 27001:2022 Annex A

### A.5 Organisational controls

| Annex A | Control | SonicDB mechanism | Implementation | Proof | Status |
|---|---|---|---|---|---|
| A.5.15 | Access control | Deny-by-default RBAC; a statement is refused unless a role grants the privilege on the object. Row policies add `filter:` and `deny where` predicates; field grants narrow `select`/`insert`/`update` to named fields, and a matching `deny` wins. | `crates/sonic-query/src/security.rs` (`authorize`, `allowed`, `field_allowed`); `create role ... { grant ... deny ... }` | `cargo test -p sonic-query --test penetration` (`privilege_escalation_attempts_are_denied`); `--test database` (`rbac_and_row_policies_apply_to_reads_and_writes`); `--test enterprise` (`field_select_grants_narrow_reads_and_respect_denies`) | `implemented` |
| A.5.16 | Identity management | One identity per credential: a token or SCRAM verifier maps to `{user, roles, tenant, attributes}`. `ClientIdentity` is the only source of session attributes; the client cannot assert them. | `crates/sonic-server/src/lib.rs` (`ClientIdentity`, `constant_time_equal`, `reload_credentials`); `crates/sonic-server/src/config.rs` (`tokens`, `scram`, `bootstrap_role`) | `cargo test -p sonic-server --test server` (`a_wrong_token_is_rejected_and_a_reload_replaces_credentials`); `--test security` (`empty_and_duplicate_authentication_are_refused`) | `partially implemented` — the credential table can be reloaded, but there is no `DROP ROLE`, `ALTER ROLE`, or `REVOKE` statement, so revoking one privilege from one role means recreating the role definition and reloading credentials. There is no SCIM or directory integration (operational). |
| A.5.17 | Authentication information | SCRAM-SHA-256 verifiers need at least 4096 iterations and a 16-byte salt; a verifier can be derived offline with `--hash-password`. Token comparison is constant-time. Tokens are accepted from a config file or `SONIC_TOKEN`, never from an inline secret in SQL. | `crates/sonic-server/src/scram.rs` (`from_password`, `verify`); `crates/sonic-server/src/lib.rs` (`constant_time_equal`); `crates/sonic-server/src/bin/sonic-server.rs` (`--hash-password`) | `cargo test -p sonic-server --test security` (`a_scram_proof_cannot_be_replayed_on_a_new_connection`, `scram_unknown_users_and_malformed_first_messages_do_not_enumerate`); `--test server` (`scram_authenticates_without_sending_a_password`) | `partially implemented` — there is no password-expiry, no history, no minimum-length policy, and no short-lived token issuance. A static token stays valid until the credential table is reloaded. |
| A.5.18 | Access rights | Roles carry explicit grants and denies; a reload replaces the whole credential table atomically, and the change bumps the catalog generation so a prepared plan cannot outlive it. | `crates/sonic-server/src/lib.rs` (`reload_credentials`); `crates/sonic-query/src/security.rs` (`security_fingerprint`) | `cargo test -p sonic-server --test server` (`a_wrong_token_is_rejected_and_a_reload_replaces_credentials`); `cargo test -p sonic-query --test prepared` | `partially implemented` — no `REVOKE`, no `DROP ROLE`, no per-grant audit trail, and no periodic access-review report generator. Access review is an operational control. |

### A.8 Technological controls

| Annex A | Control | SonicDB mechanism | Implementation | Proof | Status |
|---|---|---|---|---|---|
| A.8.2 | Privileged access rights | Privilege is required, not implied: `manage` on `database:security` gates role, policy, and rule creation; `create role` does not grant the creator anything. The bootstrap role is created once from `bootstrap_role` and is not a superuser bypass — it is an ordinary role with broad grants. | `crates/sonic-query/src/security.rs` (`Bound::CreateRole` requires `manage`); `crates/sonic-server/src/bin/sonic-server.rs` (`bootstrap`); `crates/sonic-server/src/hardening.rs` (capability drop, seccomp) | `cargo test -p sonic-query --test penetration` (`privilege_escalation_attempts_are_denied`); `cargo test -p sonic-query --test database` (`roles_and_policies_survive_a_reopen`) | `partially implemented` — there is no separation between a security administrator and a data administrator, and no break-glass account with a forced audit trail. |
| A.8.5 | Secure authentication | Token, SCRAM-SHA-256, TLS, and optional mTLS on SonicWire, pgwire, gRPC, and HTTP. Plaintext off loopback is refused and a production configuration without TLS refuses to start. Failed authentications are limited per peer, and a partial frame from a slow client is closed. | `crates/sonic-core/src/config.rs` (`SonicConfig::validate`); `crates/sonic-server/src/lib.rs` (`load_tls_with_alpn`, `AuthFailureLimiter`); `crates/sonic-server/src/pgwire.rs` (`scram_authenticate`) | `cargo test -p sonic-server --test security` (`plaintext_to_a_tls_listener_never_authenticates`, `tls_rejects_untrusted_certificates_and_hostname_mismatches`, `mutual_tls_without_a_client_certificate_is_refused`, `repeated_authentication_failures_are_rate_limited_per_peer`, `a_partial_frame_from_a_slow_client_is_closed`); `--test server` (`plaintext_on_a_non_loopback_address_is_refused`, `a_server_without_credentials_refuses_to_start`); `--test http` (`the_http_api_runs_over_tls`); `--test grpc` (`the_grpc_listener_shares_the_server_tls_policy`) | `partially implemented` — no multi-factor authentication. rustls is built with the `tls12` feature, so the listeners negotiate TLS 1.2 or TLS 1.3 by default rather than TLS 1.3 only; pinning a version is a code change, not a documented flag. |
| A.8.7 | Protection against malware | **Not applicable.** SonicDB executes SQL and a fixed wire protocol. It loads no plug-in, evaluates no user-supplied native code, and runs no procedure outside its own interpreter. `deny.toml` and the SBOM cover the build-supply-chain case, which is A.8.8. | — | `scripts/compliance-pack.sh` (supply chain only) | `not applicable` — host anti-malware and image scanning remain deployment controls. |
| A.8.8 | Management of technical vulnerabilities | Locked dependency graph (`--locked` in CI), allow-listed licences and denied wildcards in `deny.toml`, a CycloneDX SBOM, and `cargo audit` in CI. Parser and frame fuzz targets cover untrusted input. | `deny.toml`; `Cargo.lock`; `scripts/sbom.sh`; `scripts/compliance-pack.sh`; `fuzz/fuzz_targets/{parser,frame}.rs`; `.github/workflows/ci.yml` | `scripts/compliance-pack.sh` (`DEP-01` SBOM, `DEP-02` licence policy, `DEP-03` advisories); `cd fuzz && cargo fuzz run parser` | `partially implemented` — the licence audit is a policy check, not legal advice: a licence outside the allow-list makes `DEP-02` fail, and clearing it requires a reviewed decision to change `deny.toml` or the dependency, not a script edit. `deny.toml` allows `Apache-2.0 WITH LLVM-exception`, `BSL-1.0`, and `CDLA-Permissive-2.0` explicitly, with a comment for each; a `WITH` clause is treated as part of the licence identity, so a bare `Apache-2.0` entry does not silently permit it. `cargo audit` is not installed on every host, and the pack then records `no evidence` rather than a pass. There is no CVE triage SLA, no advisory-watch subscription, and no signed advisory feed. |
| A.8.9 | Configuration management | A production configuration is refused unless RLS, RBAC, the audit log, TLS with a certificate and key, synchronous WAL writes, and synchronous durability are all on. A key file readable by group or world is refused. Directory and file permissions are owner-only. A plaintext bind off loopback is refused on SonicWire, HTTP, and gRPC; the metrics listener outside loopback is refused. | `crates/sonic-core/src/config.rs` (`SonicConfig::validate`); `crates/sonic-storage/src/security.rs` (`PRIVATE_FILE_MODE`, `create_private_directory`); `crates/sonic-server/src/config.rs` | `cargo test -p sonic-server` (config tests: `a_production_configuration_without_tls_is_refused`, `an_http_bind_off_loopback_needs_tls`, `a_grpc_bind_off_loopback_needs_tls`, `an_audit_segment_below_the_floor_is_refused`); `cargo test -p sonic-storage --test security` (`a_flipped_bit_in_the_metadata_page_never_crashes_the_engine`) | `implemented` for the software gate; `partially implemented` for the estate — there is no configuration-drift detector, no signed configuration baseline, and no `/v1/config` endpoint exposing the effective security posture. |
| A.8.10 | Information deletion | `drop collection` reclaims the rows, indexes, columnar segments, and materialized views of every tenant partition; `truncate` does the same without dropping the schema; version GC removes history below the retention floor; audit retention removes whole sealed segments oldest-first and advances the checkpoint. Backup and PITR refuse a target below the retention floor. | `crates/sonic-query/src/database.rs` (`reclaim_collection`, `reclaim_prefix`, `start_version_gc`); `crates/sonic-query/src/audit.rs` (`prune`, `select_for_cutoff`); `crates/sonic-query/src/catalog.rs` (`DropCollection`) | `cargo test -p sonic-query --test database` (`a_dropped_collection_frees_the_room_its_rows_took`, `a_truncated_collection_frees_the_room_its_rows_took`); `--test tenants` (`truncate_and_drop_remove_every_tenant_partition`); `--test transactions` (`version_collection_removes_old_versions_and_keeps_the_latest`, `a_restore_below_the_collection_floor_is_refused`); audit unit tests (`pruning_advances_the_checkpoint_and_keeps_the_chain`, `pruning_every_sealed_segment_uses_the_checkpoint`) | `partially implemented` — deletion reclaims logical keys and frees pages, but there is no cryptographic erasure and no guarantee that freed blocks are overwritten on the medium. Data keys are not tenant-partitioned (see `docs/THREAT_MODEL.md`), so a per-tenant "crypto-shred" is not available. Media sanitisation is an operational control. |
| A.8.11 | Data masking | A collection policy can `mask` a field with a constant expression or `tokenize(value)`, applied before the user predicate and projection, scoped to named roles. Encrypted equality fields use a keyed HMAC blind index instead of plaintext. A masked field cannot be dropped from the projection to read it around the mask. | `crates/sonic-query/src/catalog.rs` (`MaskSchema`, `check_field_not_masked`); `crates/sonic-query/src/exec.rs` (mask application); `crates/sonic-query/src/encryption.rs` (keyed blind index) | `cargo test -p sonic-query --test enterprise` (`a_mask_replaces_a_field_before_the_user_predicate_and_projection`, `a_mask_targets_only_the_named_roles`, `a_columnar_segment_keeps_policies_and_masks_exact`, `a_returning_write_does_not_see_through_a_mask`); `--test encryption` (`a_tokenize_mask_is_stable_and_hides_plaintext`, `a_blind_index_answers_equality_without_exposing_the_value`); `--test penetration` (`a_field_that_a_policy_masks_cannot_be_dropped`) | `implemented` for policy-driven masking. Note: `security.field_masking_enabled` and `security.abac_enabled` are accepted by the configuration but not read by the engine, so masking and ABAC session attributes are always active when a policy uses them and the flags have no effect. Treat those two keys as reserved, not as switches. |
| A.8.12 | Data leakage prevention | Masking, field-level grants, tenant partitioning, per-tenant byte/row quotas, and statement-level audit with a redacted target (the first 256 characters, parameters excluded) together bound what a session can read and leave behind. | `crates/sonic-query/src/security.rs` (`field_allowed`); `crates/sonic-query/src/write.rs` (tenant quota enforcement); `crates/sonic-query/src/database.rs` (`audit`, target truncation) | `cargo test -p sonic-query --test tenants` (`tenant_row_and_byte_quotas_are_enforced_per_tenant`, `partition_rows_count_toward_each_tenant_quota`); `--test enterprise` (`field_select_grants_narrow_reads_and_respect_denies`, `a_returning_write_does_not_see_through_a_mask`) | `partially implemented` — this is data-access control, not content inspection. There is no pattern-based detection of exfiltration, no result-size anomaly alert, and no egress policy. Those are gateway and SIEM controls. |
| A.8.15 | Logging | Every statement is audited as a `started` and an outcome record in a SHA-256 hash chain of segmented JSONL, with `{seq, time, user, user_id, roles, tenant, action, target, outcome}`. A durable statement's `started` record is synchronized before it runs and its outcome before the client sees success; the sink fails closed. On open, every segment and every join is verified, and a torn final line is repaired only in the active segment. | `crates/sonic-query/src/audit.rs` (`chain_hash`, `verify_file`, `open_segmented`, `write_requests`); `crates/sonic-core/src/config.rs` (`audit_enabled`, `audit_retention`, `audit_segment_bytes`, `audit_min_sealed_segments`) | Audit unit tests: `a_tampered_record_is_refused`, `a_missing_sealed_segment_is_refused`, `a_tampered_sealed_segment_is_refused`, `a_torn_active_tail_is_repaired`, `a_legacy_log_is_migrated`, `concurrent_writers_keep_one_valid_chain`, `concurrent_durable_writers_share_one_valid_chain`; `cargo test -p sonic-query --test penetration` (`a_tampered_audit_log_refuses_to_open`); `scripts/audit-evidence.sh` recomputes the chain without the database | `partially implemented` — the audit payload has no client source address, no TLS channel binding, and no outcome code, and there is no built-in WORM/object-storage archive or external checkpoint anchor. A local manifest is tamper-evident, not tamper-proof: an administrator who rewrites the manifest and every segment can rewrite the checkpoint. |
| A.8.16 | Monitoring activities | Prometheus-format metrics on a loopback-only listener (`/metrics`) with health and readiness probes, an OTLP/HTTP JSON exporter for metrics and query spans, and an authentication-failure counter. Ready-made alert and dashboard definitions ship in `dashboards/`. | `crates/sonic-server/src/metrics.rs`; `crates/sonic-server/src/otlp.rs`; `dashboards/sonicdb-alerts.yml`; `dashboards/sonicdb.json` | `cargo test -p sonic-server --test server` (`health_readiness_and_metrics_report_the_server_state`, `otlp_exports_metrics_and_query_spans`, `a_metrics_listener_outside_loopback_is_refused`); `--test http` (`the_server_counts_http_requests_in_its_metrics`); `--test security` (`the_metrics_endpoint_refuses_mutating_and_traversal_requests`) | `partially implemented` — there is no audit-chain metric (segment count, bytes, oldest age), no per-tenant metric, and no built-in alert on a verification failure at startup, because a failure refuses the open instead of reporting one. Routing to a SIEM and reviewing the alerts are operational controls. |
| A.8.24 | Use of cryptography | AES-256-GCM-SIV for storage pages, WAL payloads, double-write staging pages, and column envelopes. Page and column nonces are 96 random bits per value; a WAL nonce is derived from the record's LSN and record type, which are unique per record, so it never repeats under a key. Authenticated associated data binds the tenant, collection, field, page header, or LSN and record type. SHA-256 for the audit chain and SCRAM. rustls with the `ring` provider for TLS. Keys are zeroized, loaded from a `0600` file or an `env:` reference, and never written into the data tree. Storage and column keyrings rotate online. | `crates/sonic-query/src/encryption.rs` (`Keyring`); `crates/sonic-storage/src/encryption.rs`; `crates/sonic-query/src/audit.rs` (`chain_hash`); `crates/sonic-server/src/scram.rs`; `docs/KEY_MANAGEMENT.md`; `docs/STORAGE_ENCRYPTION.md` | `cargo test -p sonic-storage --test encryption` (`encrypted_store_round_trips_and_contains_no_plaintext`, `a_wrong_or_missing_key_refuses_the_store`, `a_key_file_with_group_access_is_refused`, `the_staging_area_holds_ciphertext_and_reads_back_with_the_key`, `a_rotation_pass_rewrites_pages_and_retains_old_ciphertext_readability`, `retirement_succeeds_only_after_pages_and_log_no_longer_need_the_old_key`, `a_logical_rebuild_copies_every_key_into_a_new_keyed_store`); `cargo test -p sonic-query --test encryption` (`an_encrypted_field_round_trips_and_reopens_without_plaintext_on_disk`, `bulk_rotation_reencrypts_rows_and_segments_and_reopens`, `an_old_key_is_needed_to_read_after_rotation`) | `partially implemented` — the cryptography is not FIPS 140-3 validated and there is no direct cloud-KMS API: CMEK means a KMS agent injecting an `env:` value at process start. TLS and SCRAM material still need a restart or a full credential replacement; only the storage key and the column keyring rotate online. |
| A.8.25 | Secure development life cycle | Locked dependencies in CI, `cargo fmt --check`, `cargo clippy -- -D warnings`, the full test suite, and a security preflight on every change. The threat model and the attack-surface review are versioned next to the code. | `.github/workflows/ci.yml`; `deny.toml`; `scripts/security-scan.sh`; `docs/THREAT_MODEL.md`; `docs/SECURITY_ASSESSMENT.md` | `scripts/security-scan.sh`; `scripts/compliance-pack.sh --full` (`DEV-01`, `DEV-02`) | `operational control` — the tooling exists and runs, but code review, branch protection, and release approval are process controls this repository cannot enforce. |
| A.8.26 | Application security requirements | Requirements are tracked per feature in the matrix; the threat model lists assets, seven trust boundaries with residual risk, an out-of-scope list, and fail-closed decisions; the assessment review records resolved findings with their regression test. | `docs/OMNI_FEATURE_MATRIX.md`; `docs/THREAT_MODEL.md`; `docs/SECURITY_ASSESSMENT.md` | `scripts/security-scan.sh`; `cargo test -p sonic-server --test security`; `cargo test -p sonic-query --test penetration` | `partially implemented` — requirements exist and are tested, but the independent test that would close the requirement is external (see [ASSESSMENT.md](./ASSESSMENT.md)). |
| A.8.27 | Secure system architecture | Separation of parser, analyzer, planner, executor, and storage; typed parameter binding so a value cannot become SQL; fail-closed validation before any listener binds; process hardening (no core dumps, `no_new_privs`, capability drop, seccomp deny-list, `mlock` best effort); owner-only data files. | `crates/sonic-query/src/{parser,analyzer,plan,exec}.rs`; `crates/sonic-core/src/config.rs`; `crates/sonic-server/src/hardening.rs`; `crates/sonic-storage/src/security.rs` | `cargo test -p sonic-query --test penetration` (`hostile_text_is_data_not_sql`); `--test parser`; `cd fuzz && cargo fuzz run parser`; `cargo test -p sonic-server --test server` (`a_source_outside_the_cidr_allowlist_is_dropped`, `an_invalid_cidr_refuses_server_startup`) | `implemented` for the engine; `partially implemented` for the estate — the build is not reproducible and release artefacts are not signed (`docs/THREAT_MODEL.md` names this). |
| A.8.28 | Secure coding | `-D warnings` on every Clippy run, an explicit `unsafe` discipline with a safety comment at each block, `zeroize` for key material, and regression tests for every resolved finding. `unsafe` is not forbidden crate-wide, so each block is reviewed individually rather than by compiler enforcement. | `.github/workflows/ci.yml` (`RUSTFLAGS: -D warnings`); `crates/*/src/*.rs` (`unsafe` blocks with `// SAFETY:`); `docs/SECURITY_ASSESSMENT.md` (findings with regression tests) | `scripts/compliance-pack.sh --full` (`DEV-02`); `cargo test --workspace` | `partially implemented` — there is no `#![forbid(unsafe_code)]` in the leaf crates, no mutation testing, and no mandatory second reviewer enforced by the toolchain. |

---

## SOC 2 Trust Services Criteria

| TSC | Criterion | SonicDB mechanism | Proof | Status |
|---|---|---|---|---|
| CC6.1 | Logical access is restricted to authorised users and protected against unauthorised access | Deny-by-default RBAC, row policies, field grants, role-scoped masks, tenant partitioning, and an owner-only data directory | `cargo test -p sonic-query --test penetration`; `--test enterprise` (`field_select_grants_narrow_reads_and_respect_denies`); `--test tenants` | `implemented` in the engine |
| CC6.2 | User registration, authorisation, and removal | Identities and roles are declared in the credential table and the catalog; a reload replaces the credential table atomically | `cargo test -p sonic-server --test server` (`a_wrong_token_is_rejected_and_a_reload_replaces_credentials`) | `partially implemented` — **no de-provisioning primitive.** There is no `DROP ROLE` or `REVOKE`, so removing one privilege requires rebuilding the role definition, and any historical grants in the catalog remain until then. |
| CC6.3 | Role-based access, least privilege, segregation of duties | Named roles with explicit `grant`/`deny` per object kind and per field; `create role` itself needs `manage` on `database:security` | `cargo test -p sonic-query --test database` (`rbac_and_row_policies_apply_to_reads_and_writes`); `--test penetration` (`privilege_escalation_attempts_are_denied`) | `partially implemented` — no separation between a security administrator and a data administrator, and no approval workflow in the engine. |
| CC6.6 | Logical access from outside the boundary is restricted | TLS and optional mTLS on every listener, per-peer authentication failure limiting, a configurable IPv4/IPv6 CIDR allowlist evaluated before authentication, and an idle timeout | `cargo test -p sonic-server --test security` (`tls_rejects_untrusted_certificates_and_hostname_mismatches`, `mutual_tls_without_a_client_certificate_is_refused`, `repeated_authentication_failures_are_rate_limited_per_peer`); `--test server` (`a_source_outside_the_cidr_allowlist_is_dropped`) | `partially implemented` — no MFA, no WebAuthn, no device posture, and no rate limit on an authenticated session's query volume. |
| CC6.7 | Data is protected in transmission, movement, and disposal | TLS on SonicWire, pgwire, gRPC, and HTTP; encrypted storage pages and WAL; a logical dump that carries ciphertext for encrypted fields; retention that deletes whole segments | `cargo test -p sonic-server --test http` (`the_http_api_runs_over_tls`); `cargo test -p sonic-storage --test encryption`; `cargo test -p sonic-query --test encryption` (`an_encrypted_backup_requires_its_keyring_and_a_matching_checksum`) | `partially implemented` — transmission and at-rest protection are implemented; disposal has no cryptographic erasure and no medium-overwrite guarantee (same gap as A.8.10). |
| CC6.8 | Malicious software is prevented or detected | Not applicable to the engine; dependency and supply-chain checks apply | `scripts/compliance-pack.sh` | `not applicable` |
| CC7.1 | Configuration and vulnerability detection | Production configuration gate, `deny.toml`, SBOM, `cargo audit` in CI, fuzz targets | `scripts/compliance-pack.sh` (`DEP-01`–`DEP-03`); `scripts/security-scan.sh` | `partially implemented` — same `DEP-02` and advisory gaps as A.8.8. |
| CC7.2 | Monitoring for anomalies | Metrics, OTLP export, authentication-failure counter, health and readiness probes | `cargo test -p sonic-server --test server` (`health_readiness_and_metrics_report_the_server_state`, `otlp_exports_metrics_and_query_spans`) | `partially implemented` — no anomaly detection, no audit-chain health metric, and no baseline. |
| CC7.3 | Security incidents are evaluated and responded to | The audit chain is the primary evidence; `scripts/audit-evidence.sh` produces a verifiable bundle for an incident | `scripts/audit-evidence.sh`; `cargo test -p sonic-query --test penetration` (`a_tampered_audit_log_refuses_to_open`) | `operational control` — the evidence tooling exists; triage, escalation, and notification are processes. |
| CC7.4 | Incidents are contained and resolved | A sink that cannot be written fails the statement and every later statement until restart (fail closed); a tampered chain refuses the open; shutdown drains | `crates/sonic-query/src/audit.rs` (`set_failure`); `cargo test -p sonic-server --test server` (`shutdown_stops_accepting_and_waits_for_active_work`) | `operational control` |
| CC7.5 | Recovery from identified incidents | Verified backups with a checksummed manifest, PITR to a sequence, timestamp, or exact LSN, and a restore that refuses a target below the retention floor or past the archived WAL | `cargo test -p sonic-query --test transactions` (`a_backup_restores_on_an_isolated_host_copy_with_its_rows`, `a_base_backup_and_wal_archive_restore_to_an_exact_lsn`, `a_pitr_restore_rewinds_data_to_the_requested_sequence`); `--test consistency` (`a_backup_and_wal_archive_restore_on_a_separate_host_within_the_rto_bound`) | `implemented` for single-node backup and restore; `partially implemented` for disaster recovery — there is no automatic failover and no cross-site replication (`docs/REPLICATION.md`). |
| CC8.1 | Changes are authorised, designed, tested, and approved | Locked builds, format and lint gates, the full test suite, and a security preflight in CI; each resolved finding carries a regression test | `.github/workflows/ci.yml`; `scripts/security-scan.sh`; `scripts/compliance-pack.sh --full` | `operational control` — CI runs the gates; authorisation, review, and release approval are process. |
| A1.1 | Capacity is monitored and managed | Per-tenant byte and row quotas enforced atomically with each write, per-tenant connection and active-query limits, per-workload limits, a connection bound before authentication, and a spill-to-disk path for large sorts | `cargo test -p sonic-query --test tenants` (`tenant_row_and_byte_quotas_are_enforced_per_tenant`, `tenant_query_limits_are_isolated_from_other_tenants`); `cargo test -p sonic-server --test server` (`tenant_connection_and_query_quotas_are_enforced`, `workload_connection_and_query_quotas_are_enforced`); `--test security` (`the_connection_bound_is_enforced_before_authentication`); `cargo test -p sonic-query --test spill` | `partially implemented` — quotas are enforced, but there is no free-space guard, no disk-full alarm, and no capacity forecast. |
| A1.2 | Environmental protections, backup, and recovery infrastructure | Owner-only data directory, atomic checkpoints, a double-write area, synchronous WAL, and a backup manifest with a checksum over every file | `cargo test -p sonic-storage --test engine` (`a_page_that_a_power_loss_tore_is_restored_from_the_staging_area`); `cargo test -p sonic-query --test encryption` (`a_backup_verifies_catalog_rows_and_segments_without_modifying_it`) | `partially implemented` — the software provides the primitives; redundancy, off-site copies, and key escrow are operational. |
| A1.3 | Recovery is tested | A documented restore drill and passing restore tests, including an isolated-host copy within the RTO bound | `cargo test -p sonic-query --test consistency` (`a_backup_and_wal_archive_restore_on_a_separate_host_within_the_rto_bound`); `scripts/operator_drills.sh`; `docs/OPERATOR_DRILLS.md` | `operational control` — a drill result from this repository is not a drill result for a customer's deployment. |

---

## PCI DSS v4.0

SonicDB is a general-purpose database, not a payment application. A deployment
that stores cardholder data inherits these mechanisms and still needs its own
SAQ or ROC. Nothing here makes a deployment PCI DSS compliant.

| Requirement | SonicDB mechanism | Implementation | Proof | Status |
|---|---|---|---|---|
| 3.1–3.3 Protect stored account data | Storage encryption at rest (AES-256-GCM-SIV over pages, WAL payloads, and staging pages) and column encryption with keyed blind indexes; ciphertext only in the WAL, memtable, checkpoint, backup, and PITR stream | `crates/sonic-storage/src/encryption.rs`; `crates/sonic-query/src/encryption.rs`; `storage.encryption_key_path`; `security.column_encryption_enabled` + `security.master_key_path` | `cargo test -p sonic-storage --test encryption` (`encrypted_store_round_trips_and_contains_no_plaintext`, `a_wrong_or_missing_key_refuses_the_store`); `cargo test -p sonic-query --test encryption` (`an_encrypted_field_round_trips_and_reopens_without_plaintext_on_disk`, `encrypted_fields_cannot_be_primary_or_ordinary_index_keys`) | `partially implemented` — there is no PAN masking or truncation helper, no key-custodian split-knowledge procedure, no FIPS 140-3 validated module, and no documented data-retention limit tied to a cardholder-data policy. |
| 3.5–3.7 Key management | Keys are 32 raw bytes or 64 hex characters, loaded from a `0600` file or an `env:` reference, never stored in the data tree, zeroized on drop. Storage keys and the column keyring rotate online; retirement scans every page, WAL record, and segment before removing an old key | `crates/sonic-storage/src/engine.rs` (`rotate_storage_key`, `retire_old_storage_keys`, `rebuild_into`); `crates/sonic-query/src/database.rs` (`rotate_keyring`); `docs/KEY_MANAGEMENT.md` | `cargo test -p sonic-storage --test encryption` (`a_rotation_pass_rewrites_pages_and_retains_old_ciphertext_readability`, `retirement_succeeds_only_after_pages_and_log_no_longer_need_the_old_key`, `retirement_refuses_while_a_log_segment_still_needs_the_old_key`); `cargo test -p sonic-query --test encryption` (`bulk_rotation_reencrypts_rows_and_segments_and_reopens`) | `partially implemented` — **no direct cloud-KMS API.** CMEK is a KMS agent injecting an `env:` value at start. TLS and SCRAM keys still need a restart to replace. Key-custodian dual control is operational. |
| 7.1–7.3 Least privilege | Deny-by-default RBAC; a privilege is required for the object kind and object; field-level grants narrow reads and writes; the security-administration privilege is itself a grant | `crates/sonic-query/src/security.rs` (`authorize`, `allowed`, `field_allowed`) | `cargo test -p sonic-query --test penetration` (`privilege_escalation_attempts_are_denied`); `--test enterprise` (`field_select_grants_narrow_reads_and_respect_denies`) | `partially implemented` — no `REVOKE`, no `DROP ROLE`, and no access-review report. |
| 8.1–8.4 Identify users and authenticate | One identity per credential; token or SCRAM-SHA-256; TLS or mTLS on every listener; per-peer authentication failure limiting; generic authentication errors that do not reveal whether a token or user exists | `crates/sonic-server/src/lib.rs` (`constant_time_equal`, `AuthFailureLimiter`); `crates/sonic-server/src/scram.rs`; `crates/sonic-server/src/pgwire.rs` | `cargo test -p sonic-server --test security` (`a_wrong_token_is_never_echoed_in_the_error`, `scram_unknown_users_and_malformed_first_messages_do_not_enumerate`, `a_scram_proof_cannot_be_replayed_on_a_new_connection`, `repeated_authentication_failures_are_rate_limited_per_peer`); `--test server` (`scram_authenticates_without_sending_a_password`) | `partially implemented` — **no MFA**, no password rotation, no lockout counter persisted across restart (the limiter is in memory), and no session timeout shorter than the configured idle timeout. |
| 8.5–8.6 MFA and secure authentication | Not implemented as MFA. mTLS is the only second factor available, and only when the deployment enables it | `network.mtls_enabled`, `network.mtls_ca_path` | `cargo test -p sonic-server --test security` (`mutual_tls_without_a_client_certificate_is_refused`); `--test server` (`mutual_tls_requires_a_client_certificate_signed_by_the_ca`) | `partially implemented` — **MFA is a gap.** A client certificate plus a token is a deployment choice, not an enforced policy. |
| 10.1–10.4 Log and monitor access | Every statement produces a hash-chained audit record with identity, roles, tenant, action, target, and outcome; durable statements are synchronized before success; the chain is verified on open; retention defaults to seven years and deletes whole segments only; the evidence bundle verifies independently | `crates/sonic-query/src/audit.rs`; `security.audit_enabled`, `audit_retention`, `audit_segment_bytes`, `audit_min_sealed_segments`; `scripts/audit-evidence.sh` | Audit unit tests (`a_tampered_record_is_refused`, `a_missing_sealed_segment_is_refused`, `a_tampered_sealed_segment_is_refused`, `a_torn_active_tail_is_repaired`, `concurrent_durable_writers_share_one_valid_chain`); `cargo test -p sonic-query --test penetration` (`a_tampered_audit_log_refuses_to_open`) | `partially implemented` — **no client source address in the record**, no outcome code, no built-in WORM archive, and no external checkpoint anchor. Daily log review, retention enforcement outside the database, and time synchronisation are operational controls. |
| 10.5–10.7 Retain, secure, and review logs | Whole-segment retention with a checkpoint; owner-only file permissions; the evidence bundle copies and re-verifies the chain | `crates/sonic-query/src/audit.rs` (`prune`); `crates/sonic-storage/src/security.rs`; `scripts/audit-evidence.sh`; `docs/OPERATIONS.md` (audit log) | Audit unit tests (`pruning_advances_the_checkpoint_and_keeps_the_chain`, `pruning_every_sealed_segment_uses_the_checkpoint`); `scripts/audit-evidence.sh` | `partially implemented` — retention is local. There is no archive integration, so seven-year retention is a disk-capacity commitment, and the manifest is tamper-evident rather than tamper-proof. |

---

## Evidence retention and chain of custody

The audit chain is the record of who did what. Its evidentiary value depends on
two things this repository can support but cannot guarantee: that the bundle is
collected at a known point in the chain, and that its digests are recorded
somewhere the database administrator cannot rewrite.

### Retention

| Item | Default | Where it is set |
|---|---|---|
| Audit records | 220 752 000 s (7 years) | `security.audit_retention_secs`; `0` keeps forever |
| Minimum sealed segments kept regardless of age | 1 | `security.audit_min_sealed_segments` |
| Segment size before sealing | 64 MiB | `security.audit_segment_bytes` |
| Version history (PITR floor) | 604 800 s (7 days) | `transaction.version_retention_secs` |
| Backup retention | Deployment policy | Not enforced by the database |

Retention deletes whole sealed segments oldest-first and never truncates the
active segment. Before deleting, the writer appends a durable `audit_prune`
`started` record; after the manifest is updated it appends `ok`. The checkpoint
becomes the sequence and hash of the last removed record, so the retained chain
still verifies without the deleted prefix.

Retention is a compliance window, not a capacity bound. At high volume, ship
sealed segments to WORM storage and lower the local window.

### Chain of custody

Run this at every collection point and keep the output with the bundle.

1. **Quiesce or accept a moving target.** Copying the active segment while the
   writer appends can capture a torn tail. A bundle taken from a live server is
   still verifiable (the verifier tolerates one torn final line in the active
   segment), but it is not a point-in-time set. For a point-in-time set, drain
   the server or copy the audit directory after the writer has stopped.
2. **Collect.**
   ```sh
   scripts/audit-evidence.sh --audit-dir /var/lib/sonic/data --out /evidence/2026-11-20
   ```
   The script copies `audit.manifest` and every referenced segment into
   `audit/`, verifies the chain by recomputing every hash, and writes
   `evidence.json`, `EVIDENCE.md`, and `evidence.sha256`. It exits non-zero and
   writes no bundle on any tamper, gap, or malformed record.
3. **Record the anchors** in the ticket, the release record, or a write-once
   system — anything outside the audit directory:
   - `chain.id`
   - `chain.first_sequence` and `chain.last_sequence`
   - `chain.checkpoint.hash`
   - `manifest.sha256`
   - `merkle.root` and `merkle.bundle_root`
   - `sha256(evidence.json)`
4. **Store the bundle read-only**, with the digest list beside it, on media the
   database administrator does not control.
5. **Re-verify on receipt and before use.**
   ```sh
   cd /evidence/2026-11-20
   sha256sum -c evidence.sha256
   python3 -m json.tool evidence.json >/dev/null
   ```
6. **Re-derive, do not trust the copy.** To prove the bundle was not edited
   after collection, re-run the verifier against the copied `audit/` directory
   and compare `evidence.json` byte-for-byte with the stored one.

### Limits of this evidence

- A local manifest is **tamper-evident, not tamper-proof.** An administrator
  who can rewrite the manifest and every segment can rewrite the checkpoint.
  Only an external anchor (a WORM copy, a signed timestamp, a ticket record)
  closes that gap.
- The chain proves the records are internally consistent and that no record was
  edited, removed, reordered, or inserted without breaking a hash. It does not
  prove that every action was recorded, because a process that never reaches
  the sink writes nothing.
- The chain does not prove the host clock was correct. Time synchronisation is
  an operational control.
- The record target is the first 256 characters of the statement text, and
  bound parameters are never recorded, so a secret inlined in SQL is in the log
  and a secret in a parameter is not.

---

## What remains external

| Item | Owner | Not claimed here |
|---|---|---|
| Independent penetration test against a running deployment | External firm | Yes |
| ISO/IEC 27001:2022 certification | Certification body | Yes |
| SOC 2 Type I / Type II report | Licensed CPA firm | Yes |
| PCI DSS SAQ or ROC | QSA | Yes |
| Legal review of licences, DPAs, and data residency | Counsel | Yes |
| Host hardening, patch cadence, physical and cloud controls | Deployment operator | Yes |
| SIEM ingestion, alert triage, and incident response | Deployment operator | Yes |
| Key custody, dual control, and off-site backup | Deployment operator | Yes |

The executable procedure that an assessor follows to test the technical rows is
in [ASSESSMENT.md](./ASSESSMENT.md). The inventory and its determinism
guarantees are in [SBOM.md](./SBOM.md). The current attack surface and its
residual risk are in [SECURITY_ASSESSMENT.md](./SECURITY_ASSESSMENT.md) and
[THREAT_MODEL.md](./THREAT_MODEL.md).
