# Columnar storage

## When it is used

A collection is stored as columnar segments only when every live field is
declared for the column store:

```sql
create collection events {
    id: u64 primary,
    tenant: u64 not_null,
    amount: i64,
    note: text,
    store column for (id, tenant, amount, note)
}
```

A partial `store column` declaration keeps the row representation. It is a
layout hint, not a second storage engine per row; splitting one row across two
formats would make every update and every snapshot ambiguous.

## Segment format

Each insert batch, update, or replacement row writes one or more immutable
segments. A segment holds all fields, in field-identifier order:

- a four-byte magic, format version, row count, and stored field count;
- for each field, its identifier, encryption flag, null bitmap length, body
  length, null bitmap, and an independently addressable byte stream;
- plain columns with an offset table, or dictionary columns with a dictionary
  and per-row identifiers when at least half the non-null values repeat;
- a CRC32C over the complete segment.

A field added after a segment was written is filled from the catalog default
when the old segment is read. A dropped field is skipped. Encrypted fields are
encrypted per value inside the segment and are never dictionary encoded.

Segments are capped at the storage entry limit. A larger insert is split into
several segments in the same atomic storage batch; a single row that cannot fit
fails closed rather than being truncated.

## Indirection and MVCC

The primary-key row entry is a small pointer to `(segment, ordinal)`. The
pointer and the segment are ordinary versioned data values, so a snapshot sees
the pair that belongs to it. A segment scan checks each candidate row against
the pointer visible at the scan's snapshot:

- a deleted row has no pointer and is skipped;
- an updated row points at a newer segment and the old row is skipped;
- an old snapshot still points at the old segment and sees the old row.

This is why an update never rewrites an immutable segment. Segment versions
are collected by the same version horizon as rows; `Database::collect_versions`
also removes segments whose every pointer is gone. A segment that still holds
one live row is kept whole.

## Reads and indexes

A full scan of a columnar collection walks segment keys and decodes each
segment once, then checks pointer visibility. A primary-key point read, an
index lookup, or a row update decodes only the addressed row from its segment
using the offset table or dictionary identifier.

Indexes, including unique and blind indexes, are built from the logical rows
before the segment is written. An index created after data exists is filled by
the same pointer-aware row reader. Backups copy the segments, the pointers, and
the durable segment counter as ordinary store data; logical PITR restores all
three at the requested sequence.

## Limits

This is the first columnar execution slice, not the completed Phase 3 engine:

- no zone maps or segment pruning yet;
- no SIMD/vectorised filter or aggregate kernels;
- no columnar hash join, merge join, or parallel scheduler;
- a segment with a mix of live and obsolete rows is not compacted, only
  dropped whole when every row is obsolete;
- a partial `store column` declaration still uses row storage.
