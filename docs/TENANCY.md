# Tenant isolation and quotas

## Physical layout

With `security.multi_tenant_enabled = true`, row and index keys are prefixed by
an eight-byte tenant identifier, and columnar segments have a separate
tenant-scoped key family. A session without a tenant is refused for reads and
row writes; catalog DDL remains an administrative, global operation.

The tenant registry records every namespace that has written data in the same
atomic batch as its first write. Index creation after data, reclaim after a
drop or truncate, segment garbage collection, orphan recovery, and encryption
key rotation all enumerate the registry rather than assuming one tenant.

A tenant cannot reach another tenant by changing a predicate, using an index,
reopening the database, or choosing a different primary key. The physical key
prefix enforces the boundary before policy evaluation.

## Quotas

`tenant_max_bytes` and `tenant_max_rows` limit each tenant independently; zero
means unlimited. A durable usage record stores stored bytes and rows. Every
insert, update, delete, and upsert checks the projected usage and writes the
new record in the same atomic batch as the data. A refused write changes
neither the data nor the usage record.

If a tenant predates quota accounting, its first post-configuration write
measures the existing namespace once. Index builds, truncate/drop reclamation,
orphan recovery, and segment garbage collection recompute the ledger after
their maintenance work.

Rows are counted from primary-key pointers; index entries contribute to bytes
but not to rows. Usage, registry, and segment-counter metadata are not counted
against the tenant byte quota.

`set_tenant_query_limits` additionally caps one statement's query memory,
wall-clock duration, and result rows for a tenant. These are per-statement
limits, not a shared pool; buffer-pool partitioning is still open.

## Limits

- The tenant layout is opt-in at database creation; an existing single-tenant
  store is not automatically migrated.
- Quotas have database-wide per-tenant defaults and a `Database::set_tenant_quota`
  override; the server maps `max_bytes` and `max_rows` from each `TenantQuota`.
- Creating an index inside a transaction is refused in multi-tenant mode;
  create it outside the transaction so every tenant partition is built.
- New encryption envelopes bind the physical tenant in their associated data;
  data written before tenant AAD support remains readable through a legacy
  decryption path and is migrated by bulk key rotation.
- System reports and catalog DDL are global administrative operations.
