# Columnar storage

## When it is used

A collection uses immutable segments when any live field is declared for the
column store. Declaring every field column-oriented gives independent column
streams:

```sql
create collection events {
    id: u64 primary,
    tenant: u64 not_null,
    amount: i64,
    note: text,
    store column for (id, tenant, amount, note)
}
```

A partial declaration uses a mixed PAX layout. For example:

```sql
create collection measurements {
    id: u64 primary,
    amount: i64,
    note: text,
    store column for (amount),
    store row for (id, note)
}
```

`amount` has its own column stream; `id` and `note` share a row stream with an
offset table inside the same segment. Undeclared fields default to row layout.
Both streams, their statistics, and the primary-key pointers commit atomically.
The row stream records field identifiers and individual encryption flags, then
row offsets and length-delimited values. Null has an explicit marker, distinct
from a missing field. Point reads decode only the addressed row. Added fields
use catalog defaults, dropped fields are skipped, and encrypted values retain
tenant/collection/field-bound authenticated encryption.

Mixed collections use pointer-aware row scans and the normal row operators.
This also reads inline rows written by older binaries, including after a
row-oriented field is dropped. Segment-only vectorized scans remain available
for collections whose fields have always been column-oriented.

## Segment format

Each insert batch, update, or replacement row writes one or more immutable
segments. A segment holds all fields, in field-identifier order:

- a four-byte magic, format version, row count, and stored field count;
- for each field, its identifier, flags, null bitmap length, body length, null
  bitmap, and an independently addressable byte stream;
- plain columns with an offset table, dictionary columns with a dictionary and
  per-row identifiers when at least half the non-null values repeat, run-length
  columns when repeated runs dominate and there are no nulls, or delta-bitpacked
  columns when consecutive integer values have small differences;
- a compressed body when the body is at least 256 bytes and compression makes
  it smaller, using whichever of LZ4 or ZSTD produces fewer bytes; encrypted
  bodies are never compressed;
- a CRC32C over the complete segment.

The segment format is version 4. Versions 1 (plain bodies), 2 (LZ4 bodies),
and 3 (codec-tagged compression and delta bitpacking) remain readable. Version
4 reserves stream identifier zero for the mixed-layout row group; ordinary
field identifiers remain positive. Compaction writes the current format.
Older binaries refuse version 4 rather than misreading it. Back up before an
upgrade; returning to an older binary requires restoring a compatible backup.
The compression flag carries a codec tag.

A field added after a segment was written is filled from the catalog default
when the old segment is read. A dropped field is skipped. Encrypted fields are
encrypted per value inside the segment and are never dictionary encoded.

Segments may take up to 4 MiB and are stored through the version layer's
out-of-line chunks when they exceed the inline value budget. A larger insert is
split into several segments in the same atomic logical write; a single row whose
encoded value exceeds 64 MiB fails closed rather than being truncated.

## Zone maps

Each segment has a small statistics value written in the same atomic batch as
the segment, under a dedicated data-namespace sidecar key keyed by tenant,
collection, and segment. It holds the physical row count and, per field, the
null count and minimum/maximum when the encoded bound is at most 256 bytes. The
value carries a magic, version, field type tags, and a CRC32C. A missing or
damaged statistics value is ignored; the scan decodes the segment normally.
Statistics are removed with an obsolete segment and copied by backups and
logical PITR.

Pruning is conservative and applies only to a segment scan:

- `=`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `between`, `is null`, and `is not null`
  are understood, including null and three-valued logic;
- `and` can skip when one conjunct is impossible; `or` only when every branch
  is impossible;
- constants and bound parameters are evaluated once;
- encrypted fields have no statistics;
- a field masked for the session is never pruned on;
- a scan with a row-level security predicate uses neither zone maps nor a chunk
  prefilter, so timing cannot reveal rows the session may not see;
- statistics describe physical rows, which are a superset of visible rows. They
  are used only for pruning, never for an aggregate shortcut, so a partially
  obsolete segment is safe.

## Vectorized execution

A full segment scan enumerates keys without copying payloads, checks the
zone-map sidecar, and reads only segments that survive. A simple
aggregate/count decodes only the columns it needs; a generic row scan decodes
the requested row columns once instead of materializing a row vector. A
compiled chunk predicate evaluates the pushed user predicate over the columns
with exact three-valued masks. Integer and finite `f64` equality and range masks
use runtime-dispatched AVX2 kernels when available; NaN and every other type or
CPU use the same scalar loop. A generic columnar scan decodes only the columns
the plan needs, plus the primary-key columns required to validate the segment
pointer; unneeded columns are never expanded. The filter, projection, and
aggregate operators pull batches, and a simple global or grouped aggregate
consumes the decoded columns directly, including a pointer bitmap for full
scans rather than one random lookup per row. `count` has the same column fast path. Distinct aggregates use
per-group distinct sets in the columnar path; when a set exceeds the memory
budget the operator hands the grouping to the row aggregate, whose grouped
path can spill. Masked fields, row policies, and unsupported expressions use
the generic row operators.

A `distinct` over a full columnar scan compares the decoded columns instead of
the rows of the scan:

- every column of the scan takes part in the key of a row, and the key is built
  with the same encoding that the row distinct uses, so every value type and
  every column collation agrees with it, including nulls, decimals, timestamps,
  and `nocase` text;
- the `(segment, ordinal)` positions that a live row pointer still names come
  from one pass over the pointer entries rather than one row lookup per
  physical row;
- the rows of a segment are delivered in the order in which the segment scan
  reads them, so a distinct hands its first occurrence of a key on at once and
  never materialises a later one;
- every key is charged `key.len() + 48` to the statement budget, exactly what
  the row distinct charges, and neither path can spill a distinct: a key set
  that does not fit is refused at the same row with the same error.

The operator keeps the row distinct when the scan that feeds it needs any
per-row decision: a filter, an index or primary-key access path, an index hint,
a row policy, a field mask, an audit rule, a materialized view, or a plan that
decodes only some of the columns. `distinct a, b` and
`distinct name collate nocase` project their columns first, and a projection
decodes only the columns that it names, so they take the row distinct with the
same key encoding.

`columnar_zone_maps` and `columnar_vectorized` (both default true) allow an
operator to disable either optimization. The accelerated and disabled paths
are checked against identical data by the tests.

## Measurement

`cargo run --release --example columnar_bench -p sonic-query` builds two
identical 100,000-row columnar collections and compares the default path with
both switches disabled. On the development host:

| Query | Accelerated | Disabled | Speed-up |
|---|---|---|---|
| range outside all segments | 77 µs | 77 ms | ~1000x |
| narrow range | 0.99 ms | 77 ms | 78x |
| 5% range | 6.9 ms | 77 ms | 11x |
| full global aggregate | 63 ms | 77 ms | 1.2x |
| grouped aggregate | 68 ms | 90 ms | 1.3x |

These are single-host measurements, not a cross-engine benchmark. The outside
and narrow ranges are dominated by zone-map pruning; the full aggregate is
dominated by segment decode and pointer-map construction.

## Limits

This is still not the completed Phase 3 engine:

- no columnar merge join, no parallel scheduler;
- SIMD covers AVX2 comparisons and sum/min/max/count aggregation kernels, plus
  NEON comparison kernels on AArch64; the AArch64 path is compile-gated but not
  runtime-qualified on this x86 host;
- grouped/global aggregates support direct-column arguments, including distinct
  sets that fit the query budget; masked and policy-filtered queries use the
  row aggregate;
- a hash join over two full columnar scans decodes each segment once for inner,
  left, right, full, semi, and anti joins; masks, filters, and scans that need
  only some columns use the row join;
- a sort or window over a safe full columnar scan consumes decoded columnar
  rows directly; masks, policies, audit rules, indexes, downsampling,
  materialized scans, and other unsafe shapes use the row operators;
- a `distinct` over a full columnar scan compares the decoded columns; a
  distinct that projects columns first, or a scan with a filter, a policy, a
  mask, an audit rule, an index, a materialized view, or a partial decode, uses
  the row distinct;
- `rollup`, `cube`, and `grouping sets` use the row aggregate, which fills the
  keys a set omits with null and honors the same memory budget;
- a partially obsolete segment is compacted only after the retention floor
  allows the rewrite; the old segment is retained until then for PITR;
- mixed PAX collections use the pointer-aware row operators; they do not yet
  use the columnar vectorized scan.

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

A full segment scan enumerates segment keys without copying their payloads,
checks the zone-map sidecar, and only then reads the segments that survive
pruning. Surviving segments are decoded requested column by column and checked
for pointer visibility. A primary-key point read, an index lookup, or a row
update decodes only the addressed row from its segment using the offset table or
dictionary identifier.

Indexes, including unique and blind indexes, are built from the logical rows
before the segment is written. An index created after data exists is filled by
the same pointer-aware row reader. Backups copy the segments, the pointers,
the statistics, and the durable segment counter as ordinary store data; logical
PITR restores all of them at the requested sequence.

## Limits

This is the first columnar execution slice, not the completed Phase 3 engine:

- zone maps and segment pruning are implemented, but only for the predicates
  listed above;
- SIMD covers AVX2 comparisons and sum/min/max/count aggregation kernels, plus
  NEON comparison kernels on AArch64; the AArch64 path is compile-gated but not
  runtime-qualified on this x86 host;
- no columnar merge join or parallel scheduler;
- a partially obsolete segment is compacted only after the retention floor
  allows the rewrite; the old segment is retained until then for PITR;
- mixed PAX collections use the pointer-aware row operators; they do not yet
  use the columnar vectorized scan.

## Mixed-layout verification

`cargo test -p sonic-query --lib --test columnar` covers mixed encoding,
selected decode, defaults and dropped fields, corruption refusal, tenant-bound
encryption, inserts, indexes, primary-key moves, deletes, historical snapshots,
compaction, and reopen. The existing fully columnar tests cover backup/restore,
security, vectorized operators, and retention. Mixed-layout backup/restore is
covered by `mixed_pax_backup_restores_both_streams` in the same test target.
