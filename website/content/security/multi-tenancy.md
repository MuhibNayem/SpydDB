# Multi-Tenancy, Quotas & Workload Isolation

SpydDB enforces physical namespace partitioning alongside per-tenant storage and query resource budgets so multi-tenant SaaS workloads cannot inspect or starve neighboring tenants.

## 1. Enabling Physical Tenant Isolation

Configure `security.multi_tenant_enabled = true` at initial store creation in `server.json`:

```json
{
  "security": {
    "multi_tenant_enabled": true
  },
  "tenant_quotas": [
    {
      "tenant": 1001,
      "max_bytes": 10737418240,
      "max_rows": 5000000
    }
  ],
  "workload_quotas": [
    {
      "workload": "analytics",
      "max_connections": 32,
      "max_active_queries": 16,
      "max_query_memory_bytes": 268435456,
      "max_query_wall_ms": 15000,
      "max_result_rows": 50000
    }
  ]
}
```

### Physical Isolation Guarantees

- Every row key, secondary index key, encryption AAD, change-stream record, and columnar segment family carries an immutable 8-byte `tenant_id` prefix.
- The `tenant_id` binds directly from the authenticated token, SCRAM credential, or JWT `claim_tenant` claim; no SQL predicate or HTTP request header can switch tenants.
- Sessions lacking a tenant ID are rejected fail-closed on data reads and writes when multi-tenancy is active.

## 2. Storage & Row Quotas

Set per-tenant byte (`max_bytes`) and row (`max_rows`) limits (`0` disables a limit):

- Every `insert`, `update`, `delete`, and `upsert` updates the durable tenant ledger inside the exact same WAL atomic batch as the data write.
- Writes exceeding `max_bytes` or `max_rows` fail atomically before committing, leaving both row storage and usage accounting untouched.
- Index rebuilds, `drop collection`, `truncate`, and tiering maintenance automatically recompute the tenant ledger accurately.

## 3. Per-Statement Workload Admission Control

Assign credentials a `workload` attribute (such as `"oltp"` vs `"analytics"`) and configure bounded per-workload resource ceilings:

- `max_connections` — max concurrent open client sockets for that workload class
- `max_active_queries` — max simultaneous executing queries
- `max_query_memory_bytes` — per-statement working memory cap (hash tables, sorts, vectors)
- `max_query_wall_ms` — per-statement execution timeout
- `max_result_rows` — max returned rows before truncation/error
