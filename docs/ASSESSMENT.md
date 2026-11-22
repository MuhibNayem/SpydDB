# Independent assessment procedure

This is the procedure an **external assessor** runs against SonicDB. It is
written so that a firm with no prior knowledge of the code can execute it,
compare the result with the evidence pack, and report findings without needing
the maintainers in the loop.

It is also the internal pre-assessment checklist. Running it does **not**
produce an independent assessment: the independence comes from the assessor,
not from the procedure. See [COMPLIANCE.md](./COMPLIANCE.md) for the status of
each control and an explicit list of what remains external.

---

## 1. Scope

### In scope

| Area | Surfaces |
|---|---|
| Network listeners | SonicWire binary protocol, PostgreSQL wire (pgwire), gRPC, HTTP query API, health and metrics listener |
| Authentication | Static token, SCRAM-SHA-256 (SonicWire, pgwire), TLS server authentication, optional mTLS client authentication |
| Authorisation | RBAC grants and denies, row policies (`filter:`, `deny where`), rule policies, field-level grants, role-scoped masks, ABAC session attributes |
| Query engine | Lexer, parser, analyzer, planner, executor, prepared statements, stored procedures, triggers, views, materialized views |
| Storage | Page store, WAL, double-write area, checkpoints, MVCC version history, PITR, backup and restore, tiering |
| Cryptography | Storage encryption at rest, column encryption, blind indexes, key rotation and retirement, audit hash chain, SCRAM |
| Tenancy | Physical tenant partitioning, per-tenant byte and row quotas, per-tenant admission limits |
| Audit | Segmentation, manifest, checkpoint, retention, verification, and the evidence bundle |
| Supply chain | `Cargo.lock`, `deny.toml`, SBOM, advisories, build and CI configuration |
| Process hardening | Core dumps, `no_new_privs`, capability drop, seccomp, `mlock`, file permissions |

### Out of scope

These are stated so that an assessor does not spend time on them and then
report an absence as a finding:

- Host compromise, malicious root, and a compromised hypervisor.
- CPU and memory side channels, and physical attacks.
- Multi-node consensus, failover, and cross-site disaster recovery. There is a
  Raft storage core and an asynchronous log-shipping spine, but no activated
  HA service; `docs/RAFT.md` and `docs/REPLICATION.md` state the limits.
- A client that holds valid credentials and abuses them within its grants.
- Third-party crates' own source code, beyond their declared version, licence,
  and advisory status.
- Cloud-provider, Kubernetes, and network controls around a deployment.
- Denial of service by a resource-exhausting query from an authorised session,
  except where a documented quota or bound is meant to stop it.

### Explicit non-goals of this assessment

The procedure does not certify the software, does not produce a SOC 2 or ISO
report, and does not replace a legal review of licensing or data protection.

---

## 2. Rules of engagement

1. **Target.** A deployment the maintainers provide, on a host the assessor
   controls or a dedicated host, with a data set that is not production data.
   Testing against a shared production system requires written authorisation
   that names the window and the permitted techniques.
2. **Techniques permitted by default.** Static review, dependency analysis,
   protocol fuzzing, malformed and adversarial queries, authentication and
   authorisation bypass attempts, TLS and mTLS misconfiguration, file-permission
   and crash-recovery testing, audit-tampering attempts, and resource-bound
   testing within the documented quotas.
3. **Techniques requiring written approval.** Anything that writes outside the
   target data directory, sustained high-volume load, kernel or hypervisor
   attacks, social engineering, and physical access.
4. **Data handling.** Use synthetic data. If real data is unavoidable, the
   assessor handles it under the engagement's data-processing terms; the
   database's masking and field-grant features can be used to reduce exposure,
   and the audit chain records the access.
5. **Stop conditions.** A finding that exposes real personal data, a crash that
   loses acknowledged rows, or an unrecoverable store stops the campaign and is
   reported immediately through the channel in `SECURITY.md`.
6. **Reporting.** Every finding is reported with the reproduction, the affected
   commit, the CVSS v3.1 vector, and the evidence bundle digest. A finding
   without a reproduction is reported as an observation, not a finding.
7. **Retest.** The assessor retests each finding against the commit that claims
   the fix and states whether the fix is complete, partial, or absent.

---

## 3. Target identification

Record these before any test. A result that cannot be tied to a commit is not
evidence.

```sh
git rev-parse HEAD
git status --porcelain            # must be empty for a release assessment
cargo --version
rustc --version
uname -a
python3 --version
sha256sum Cargo.lock deny.toml
```

A non-empty `git status` means the tree under test is **not** the commit named
above. `scripts/compliance-pack.sh` records a `worktree_dirty` flag for exactly
this reason; an assessment of a dirty tree must say so in the report.

### Build the target

```sh
cargo build --locked -p sonic-server --bin sonic-server
cargo build --locked -p sonic-cli --bin sonic-cli
```

Do not use `--release` unless the engagement is about the release profile.
Debug and release differ in overflow checks and in inlining, so state which
one was tested.

### Environment

| Item | Value for the reference run |
|---|---|
| OS | Linux, x86-64 (the process-hardening row is Linux-specific) |
| Rust | `rustc 1.97.1`, `cargo 1.97.1` (record the real values) |
| Python | 3.11 or newer (the compliance scripts use `tomllib`) |
| Network | Offline is sufficient for every command except `cargo audit` |
| Free disk | At least 6 GiB for `target/`, plus space for the data directory |

The reference run for this document was performed on the host that produced the
pack; the exact versions are in `compliance-pack/inputs/source.json`.

---

## 4. Exact command list

Run these in order. Each section states what a pass looks like and what a
finding looks like.

### 4.1 Baseline gates

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

- **Pass:** all three exit 0, with no warning suppressed.
- **Finding:** a formatting or lint failure is a low-severity process finding,
  not a vulnerability. A test failure is a finding until explained.

### 4.2 Developer security preflight

```sh
scripts/security-scan.sh
```

This runs the format and lint gates, the full test suite, the server security
suite, and `cargo audit`, and then reports whether `cargo-deny` and `cargo-fuzz`
are installed. It is a developer preflight, **not** an independent test.

### 4.3 Attack suites

```sh
cargo test -p sonic-server --test security -- --nocapture
cargo test -p sonic-query --test penetration -- --nocapture
cargo test -p sonic-query --test enterprise -- --nocapture
cargo test -p sonic-query --test tenants -- --nocapture
cargo test -p sonic-storage --test security -- --nocapture
cargo test -p sonic-storage --test encryption -- --nocapture
cargo test -p sonic-query --test encryption -- --nocapture
```

What the suites cover, so an assessor can look for the gaps rather than repeat
the tests:

| Suite | Covers |
|---|---|
| `sonic-server --test security` | Bad magic, truncated and oversized frames, pipelined frames, empty and duplicate authentication, SCRAM enumeration and proof replay, plaintext to a TLS listener, untrusted certificate and hostname mismatch, mTLS without a client certificate, slow-client partial frame, connection bound, token non-disclosure, per-peer authentication failure limiting, tenant connection quota, metrics endpoint method and traversal |
| `sonic-query --test penetration` | RLS tautologies and index access, cross-tenant writes, hostile text as data, privilege escalation, audit tampering, ABAC attributes, backup and WAL path traversal, null and boundary values, masked-field projection |
| `sonic-query --test enterprise` | Multi-tenant isolation, backup beside writers, masks before predicate and projection, role-targeted masks, field grants and denies, `returning` through a mask, crash and soak consistency |
| `sonic-query --test tenants` | Tenant row separation, partitioned indexes and columnar segments, quota enforcement and overrides, query limits |
| `sonic-storage --test security` | Flipped bits in metadata, data, and log pages; truncated data and log files; forged page metadata; forged slots; key and value size boundaries |
| `sonic-storage --test encryption` | Encrypted round trip with no plaintext on disk, key from the environment, wrong or missing key, group-readable key file, staging ciphertext, rotation, retirement, logical rebuild |
| `sonic-query --test encryption` | Encrypted field round trip, blind index equality and uniqueness, columnar encrypted segments, old key required after rotation, bulk rotation, backup verification, encrypted backup without a key |

An assessor should add tests the suites do not have. The known gaps are listed
in section 8.

### 4.4 Fuzzing

```sh
cargo install cargo-fuzz --locked        # once; needs network
cd fuzz
cargo fuzz run parser -- -max_total_time=3600
cargo fuzz run frame -- -max_total_time=3600
```

- **Pass:** no crash, no hang, no out-of-memory, for the full duration.
- **Finding:** any panic reachable from input is a finding, even if the process
  would restart, because a panic in a multi-tenant server is a denial of
  service.
- Record the corpus size, the duration, and the exact `cargo fuzz` version. A
  fuzz run of a few minutes is not evidence; state the wall-clock time.

The seed corpus is not committed. An assessor who wants a stronger run should
seed the parser with the SQL grammar in `docs/PROTOCOL.md` and the frame fuzzer
with captured frames from `crates/sonic-server/tests/security.rs`.

### 4.5 TLS and mTLS drills

The automated tests generate certificates with `rcgen`. To repeat the drill by
hand against a running server:

```sh
# 1. A private CA and a server certificate for the test host.
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -keyout ca.key -out ca.crt -days 1 -nodes -subj "/CN=assessment-ca"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -keyout server.key -out server.csr -nodes -subj "/CN=db.internal"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 1

# 2. A client certificate for the mTLS case.
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 \
  -keyout client.key -out client.csr -nodes -subj "/CN=assessor"
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 1
```

Then check, one at a time, and record the exact error:

| Drill | Expected result |
|---|---|
| Plaintext client to a TLS listener | Connection refused or reset; no authentication and no query executes |
| Client without the CA | Certificate verification failure; the server must not be reachable |
| Server name that does not match the certificate | Hostname verification failure |
| mTLS listener, client sends no certificate | Handshake fails before any SonicWire frame is read |
| mTLS listener, client sends a certificate from another CA | Handshake fails |
| TLS 1.2 client | Connects, because the build enables the `tls12` feature. **This is a known gap**, not a pass; record the negotiated version |
| Protocol downgrade attempt | No plaintext fallback exists; confirm it |
| Production config without TLS | Server refuses to start with a configuration error |

State the negotiated protocol version and cipher suite from
`openssl s_client -connect HOST:PORT`. Do not accept "TLS is on" as a result.

### 4.6 Audit tamper drill

This is the drill that proves the audit chain is evidence rather than a log
file. Run it against a copy, never the live directory.

```sh
# 1. Take a baseline that must verify.
scripts/audit-evidence.sh --audit-dir /var/lib/sonic/data --out /tmp/ev-0

# 2. For each mutation, copy the directory, mutate the copy, and confirm the
#    verifier refuses it with exit status 3 and a precise message.
cp -r /var/lib/sonic/data /tmp/tamper
python3 - <<'PY'
import pathlib
p = next(pathlib.Path("/tmp/tamper").glob("audit-*.log"))
data = p.read_bytes()
p.write_bytes(data.replace(b"ok", b"n0", 1))   # one record field
PY
scripts/audit-evidence.sh --audit-dir /tmp/tamper --out /tmp/ev-1 --force
echo "exit=$?"     # must be 3
```

Mutations that must all be refused:

| Mutation | Expected message contains |
|---|---|
| One byte of a payload | `does not match its hash` |
| Payload and hash rewritten consistently | `payload seq ... is not the expected` |
| A stored hash character changed | `does not match its hash` |
| A required payload field removed | `payload is missing` |
| The manifest checkpoint moved | `does not join the checkpoint` |
| Sealed segments reordered | `does not continue the chain` |
| A sealed segment deleted | `missing, or not a regular file` |
| A sealed segment truncated | `bytes but the manifest records` |
| The active segment truncated below its durable size | `records the writer committed are gone` |
| A segment the manifest does not name | `segments exist that the manifest does not name` |
| A gap in the manifest sequence | `does not continue the chain` |
| Two records swapped | `hash chain is broken` |
| A torn line in a sealed segment | `incomplete record` |
| A manifest path escaping the directory | `not a safe audit file name` |
| No manifest | `no audit.manifest` |
| A torn final line in the **active** segment | Accepted, and reported as `torn_tail: true` |

The tolerant case matters: a crash during an append leaves an unacknowledged
partial line in the active segment, and refusing that would make the server
unopenable after a normal power loss. A torn line in a sealed segment must
never be tolerated.

Also confirm the two non-technical limits, and report them if the deployment
does not address them:

- the manifest is local, so an administrator who can write the directory can
  rewrite the chain;
- the record has no client address and no outcome code.

### 4.7 Backup and restore drill

```sh
cargo test -p sonic-query --test transactions \
  a_backup_restores_on_an_isolated_host_copy_with_its_rows -- --nocapture
cargo test -p sonic-query --test transactions \
  a_base_backup_and_wal_archive_restore_to_an_exact_lsn -- --nocapture
cargo test -p sonic-query --test consistency \
  a_backup_and_wal_archive_restore_on_a_separate_host_within_the_rto_bound -- --nocapture
scripts/operator_drills.sh
```

Then, by hand on a deployment copy:

1. Take a backup and record the manifest, the commit sequence, and the base LSN.
2. Restore to a separate host copy and run read, index, and constraint checks.
3. Confirm that a restore **below the version retention floor** is refused.
4. Confirm that a restore **past the archived WAL LSN** is refused.
5. Confirm that an encrypted backup without its key is refused, and that a
   backup with a modified file fails its checksum.
6. Measure the restore duration and compare it with the documented RTO.

**Finding:** an acknowledged row missing after restore, a successful restore
to a target that should have been refused, or a restore that reports success
while the checksum does not verify.

### 4.8 Supply chain

```sh
scripts/sbom.sh --out /tmp/sbom/sbom.cdx.json
(cd /tmp/sbom && sha256sum -c sbom.sha256)
scripts/sbom.sh --out /tmp/sbom2/sbom.cdx.json
diff /tmp/sbom/sbom.cdx.json /tmp/sbom2/sbom.cdx.json     # must be identical

cargo audit                                              # if installed
cargo deny check                                         # if installed
```

Confirm from `sbom.txt` and `licenses/licenses.json`:

- every workspace crate is present;
- every third-party crate has a declared licence or is marked unknown;
- the dependency edges match `cargo tree`;
- `--timestamp` is the only way to make two runs differ.

### 4.9 Evidence pack

```sh
scripts/compliance-pack.sh --out compliance-pack --force --full \
  --audit-dir /var/lib/sonic/data
```

Then verify the pack itself:

```sh
cd compliance-pack
python3 -m json.tool MANIFEST.json >/dev/null
python3 - <<'PY'
import hashlib, json, os, sys
m = json.load(open("MANIFEST.json"))
bad = []
for f in m["files"]:
    digest = hashlib.sha256(open(f["path"], "rb").read()).hexdigest()
    if digest != f["sha256"] or os.path.getsize(f["path"]) != f["size"]:
        bad.append(f["path"])
print("manifest OK" if not bad else "MISMATCH: " + ", ".join(bad))
sys.exit(1 if bad else 0)
PY
sha256sum -c audit/evidence.sha256
cd sbom && sha256sum -c sbom.sha256
```

Rebuild the pack into a second directory and `diff -r` the two. The
deterministic parts must be byte-identical; `advisories/` may differ if the
RustSec database changed, and `gates/` may differ if the source did.

### 4.10 Process hardening (Linux)

```sh
cargo test -p sonic-server --test server -- --nocapture
```

Then on a running server:

```sh
pid=$(pgrep -f 'sonic-server --config')
grep -E 'CoreDumping|NoNewPrivs|Seccomp' /proc/$pid/status
grep Cap /proc/$pid/status
```

- `CoreDumping: 0`, `NoNewPrivs: 1`, `Seccomp: 2` (filter mode).
- The capability sets should be empty after the drop.
- `mlock` is best effort: confirm it against the configured limit and report a
  failure as an observation, not a finding, because the host `memlock` limit is
  an operator setting.

---

## 5. Findings register

One row per finding. Do not merge findings; a merged row cannot be retested.

| Field | Content |
|---|---|
| ID | `SONIC-ASSESS-YYYY-NNN` |
| Title | One sentence, no jargon |
| Affected commit | `git rev-parse HEAD` of the tested tree |
| Component | `sonic-server`, `sonic-query`, `sonic-storage`, `sonic-raft`, build, docs |
| Surface | Listener, statement class, file, or build step |
| Reproduction | Exact commands and the observed output |
| Evidence | Path and SHA-256 of the evidence bundle or log |
| CVSS v3.1 base score | Number, with the full vector string |
| CVSS v3.1 vector | `AV:_/AC:_/PR:_/UI:_/S:_/C:_/I:_/A:_` |
| Severity | Critical / High / Medium / Low / Informational, from the score below |
| Preconditions | Authentication, role, tenant, configuration, or host access needed |
| Impact | What an attacker gains, in concrete terms |
| Remediation | What the maintainers must change |
| Status | Open / Fixed / Mitigated / Accepted / Not reproducible |
| Fix commit | Commit that claims the fix, if any |
| Retest result | Complete / partial / absent, with the retest date and evidence |
| Residual risk | What remains after the fix |

### Severity mapping (CVSS v3.1)

| Score | Severity |
|---|---|
| 9.0–10.0 | Critical |
| 7.0–8.9 | High |
| 4.0–6.9 | Medium |
| 0.1–3.9 | Low |
| 0.0 | Informational |

Score the **deployment as tested**, not the library in the abstract. A finding
that needs an authenticated session with `manage` on `database:security` is
scored with `PR:H`, not `PR:N`.

### Severity gates

The Phase 4 exit criteria in `docs/OMNI_FEATURE_MATRIX.md` set the gate:

- **No open Critical or High finding.** Any Critical or High keeps the gate
  closed, regardless of compensating controls.
- Medium findings need a named owner and a remediation date.
- Low and Informational findings are recorded and triaged.

The gate is satisfied only by an assessor's signed report against a named
commit. A passing internal run does not satisfy it. The current status is
recorded in `docs/OMNI_FEATURE_MATRIX.md` as `GAP` for exactly this reason: the
procedure and the evidence exist, the independent report does not.

---

## 6. What an assessor must independently confirm

Do not accept the following on the strength of this repository. Each needs a
test the assessor performs or a document the assessor obtains.

1. **That the running binary is the tested commit.** Build it yourself from
   `git rev-parse HEAD`, and compare the binary digest with the one in the
   evidence pack.
2. **That the audit chain is intact at collection time.** Run
   `scripts/audit-evidence.sh` yourself against a directory you copied, and
   compare the anchors with the deployment's records. Do not trust a bundle the
   maintainers hand you.
3. **That the chain is anchored outside the database.** Ask for the WORM copy
   or the ticket record that holds the checkpoint hash. Without it, the chain is
   tamper-evident only.
4. **That every listener is covered by TLS.** Probe each port in
   `docker/server.json.example`, including pgwire and gRPC, not only SonicWire.
5. **That the negotiation is what is claimed.** Read the negotiated version and
   cipher from `openssl s_client`; the build enables TLS 1.2 as well as 1.3.
6. **That the configured controls are the effective ones.** A production
   configuration is refused without TLS, RLS, RBAC, audit, synchronous WAL, and
   a certificate and key; confirm the refusal by removing one at a time.
7. **That masking and ABAC behave as documented.** `security.field_masking_enabled`
   and `security.abac_enabled` are accepted but not read by the engine. Test
   masking and ABAC through a policy, not through those flags.
8. **That revocation works in the way the deployment needs.** There is no
   `REVOKE` and no `DROP ROLE`. Confirm how the operator removes one privilege
   from one role, and report the answer as an operational finding if it is
   unsafe.
9. **That quotas are enforced under concurrency.** The suites test quotas; a
   concurrent burst is the realistic case.
10. **That a crash loses nothing that was acknowledged.** Kill the process
    during a write campaign and compare the acknowledged rows with the reopened
    store.
11. **That the dependency advisory result is current.** `cargo audit` depends on
    the advisory database snapshot; record the database commit. If the tool is
    absent, the pack records `no evidence`, and that is not a pass.
12. **That every licence in the graph is acceptable to the owner.** The pack
    reports a pass when every declared licence matches the `deny.toml`
    allow-list. That is a policy match, not a legal opinion: confirm that the
    owner reviewed the allow-list itself, including the `WITH` clauses, and that
    a decision is recorded. A script edit is not a decision.
13. **That the process-hardening row holds on the target.** It is Linux-specific
    and depends on host limits.
14. **That no secret is in the tree.** Search for tokens, keys, and certificates;
    the repository contains an example configuration with placeholder values,
    and that is not a finding, but a real value would be.

---

## 7. Reporting template

```text
Assessment of SonicDB
=====================
Commit:            <git rev-parse HEAD>
Worktree clean:    yes / no
Build:             debug / release, <exact cargo build command>
Environment:       <OS, kernel, rustc, cargo>
Dates:             <start> to <end>
Assessor:          <firm, named lead>
Rules of engagement: <reference to the signed scope>

Result
------
Critical:  <n>
High:      <n>
Medium:    <n>
Low:       <n>
Info:      <n>
Exit gate: OPEN / CLOSED

Evidence
--------
Compliance pack:   <path>, MANIFEST.json sha256 <digest>
Audit bundle:      <path>, evidence.json sha256 <digest>, chain <id>, sequences <first>..<last>
Fuzz runs:         parser <duration>, frame <duration>, corpus <n>
Test suites:       <suite> <passed>/<total>

Findings
--------
<register rows>

What was not tested
-------------------
<surfaces and techniques excluded, and why>

Statement of independence
-------------------------
<the assessor's own statement; the maintainers do not draft it>
```

---

## 8. Known gaps an assessor should probe first

These are stated here so the assessment is honest about where the risk is,
rather than letting an assessor spend the engagement rediscovering the
documented limits.

| Gap | Why it matters | Where it is recorded |
|---|---|---|
| No `REVOKE`, no `DROP ROLE` | Removing one privilege means rebuilding a role; stale grants persist | `docs/COMPLIANCE.md` A.5.18, CC6.2 |
| No MFA | A stolen token or password is sufficient on its own | A.8.5, PCI 8.5 |
| TLS 1.2 enabled | Older protocol and cipher suites are negotiated | A.8.5 |
| No client address in the audit record | An incident cannot be traced to a source host from the log alone | A.8.15, PCI 10 |
| No WORM archive or external checkpoint anchor | A privileged administrator can rewrite the chain | A.8.15, the audit section of `docs/OPERATIONS.md` |
| Licence policy is checked, not reviewed by counsel | `DEP-02` passes on a policy match; the policy itself still needs an owner decision | A.8.8, `licenses/licenses.json` |
| No FIPS 140-3 validated module | Regulated deployments may not accept the cipher suite | A.8.24 |
| No direct cloud-KMS API | CMEK depends on an external agent injecting `env:` values | A.8.24, PCI 3.5 |
| No cryptographic erasure | Dropping a collection reclaims keys but does not shred the medium | A.8.10, CC6.7 |
| No audit-chain health metric | A full or slow audit disk is invisible until a statement fails | A.8.16 |
| No HA or cross-site recovery | An outage is an outage | `docs/REPLICATION.md`, `docs/RAFT.md` |
| `field_masking_enabled` and `abac_enabled` are inert | A configuration that appears to switch a control on does nothing | A.8.11 |
| No reproducible build or signed artefact | A binary cannot be tied to source with cryptographic certainty | A.8.27, `docs/THREAT_MODEL.md` |

---

## 9. Reproduce the evidence in one step

```sh
git rev-parse HEAD
scripts/compliance-pack.sh --out compliance-pack --force --full \
  --audit-dir /var/lib/sonic/data
cd compliance-pack && python3 -m json.tool MANIFEST.json >/dev/null
```

`SUMMARY.md` reports the automated controls and names every failure. It is a
self-assessment: an external assessor must still run sections 4 and 6 and sign
section 7.
