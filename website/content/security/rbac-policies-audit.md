# Role-Based Access Control, Policies, Masking & Audit Logs

SpydDB enforces **deny-by-default Zero-Trust authorization** inside the query planner and storage executor across SpydWire, PostgreSQL wire, HTTP/1.1, gRPC, and Embedded Web Studio.

## 1. Declarative RBAC Roles (`create role`)

No session may read, insert, update, delete, or run DDL on a collection unless a bound role grants that privilege explicitly (and no explicit `deny` rule overrides it):

```spydql
create or replace role support_agent {
  grant select, update(status, notes) on collection (tickets, orders)
  grant select on collection (customers)
  deny delete on collection (orders)
}
```

### Supported Object Privileges

- Collection & table privileges: `select`, `insert`, `update`, `delete`, `create`, `alter`, `drop`, `index`, `manage`, `all`
- Field-scoped grants: `grant select(id, customer, status), update(status) on collection (orders)`
- Database & object kinds: `collection`, `view`, `materialized_view`, `stream`, `database`
- Precedence rule: **explicit `deny` always wins over `grant`**.

Bind roles directly to authentication credentials in `tokens`, `scram`, or external OIDC/LDAP/JWT `claim_groups_to_roles` mappings.

## 2. Row-Level Security, Field Masking & ABAC (`create policy`)

Protect sensitive rows and columns declaratively per collection — evaluated before user predicates and projections so unauthorized users cannot probe masked or filtered values:

```spydql
create or replace policy tenant_and_pii_guard on customers {
  -- Row-level security filter using ABAC session claims
  filter: region == session.region

  -- Explicit deny rule evaluated strictly alongside filters
  deny where suspended == true and session.role != "auditor"

  -- Role-scoped field masking
  mask email: "***@redacted" for role("support_agent")
  mask phone: tokenize(phone) for role("analyst")
}
```

### Key Properties of Policy Guards

- **Write-path safety:** Masks apply purely on read projections; write planning strips read masks so redacted strings like `"***@redacted"` are never written back to storage.
- **Tokenization:** `tokenize(value)` produces a consistent, tenant-scoped pseudonym per session without exposing plaintext.
- **ABAC Attributes:** Authenticate sessions carry immutable `session.<attribute>` attributes (e.g., `session.region`, `session.clearance`, `session.user`) evaluated directly inside `filter:` and `deny where` predicates.

### Rule Policies (`when ... then ...`)

Define cross-cutting governance guards on actions or workloads:

```spydql
create or replace policy bulk_export_guard {
  when action == "export" and session.clearance != "high" then deny
  log: true
}
```

## 3. Declarative Collection Auditing & SHA-256 Hash-Chained Audit Log

Configure explicit collection audit tracking in SpydQL:

```spydql
audit on customers {
  track: (select, insert, update, delete)
  retention: 7 years
  tamper_proof: true
}
```

Every audited operation appends durable JSONL entries into a **cryptographically hash-chained audit ledger** (`audit.log` + sealed segments + verified manifest).

### Verifying & Querying Audit Logs (`HTTP` & Embedded Studio)

Verify the complete chain integrity across the manifest, every sealed segment join, and the active segment via REST API or the **Studio → Security** tab:

```sh
# 1. Verify tamper-evident SHA-256 chain
curl -fsS --cacert tls/ca.crt https://localhost:8080/v1/admin/audit/verify \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN"
```

```json
{
  "verified": true,
  "chain": {
    "segments": 3,
    "events": 14820,
    "head_hash": "e3b0c44298fc1c14..."
  }
}
```

```sh
# 2. Fetch recent audit events
curl -fsS --cacert tls/ca.crt "https://localhost:8080/v1/admin/audit/events?limit=50" \
  -H "Authorization: Bearer $SPYD_ADMIN_TOKEN"
```

Configure segment rotation size (`audit_segment_bytes`), retention window (`audit_retention_secs`), and minimum retained sealed files (`audit_min_sealed_segments`) in `server.json`, and replicate sealed segments off-host to immutable WORM object storage for regulatory compliance.
