# Logical replication and snapshot export

This document specifies how SonicDB exports a consistent snapshot and streams
every committed row change to a consumer. It covers **P4-15**'s companion
capability **P5-14** (snapshot export and logical replication).

The design is deliberately *logical*, not physical. The physical stream in
`docs/REPLICATION.md` ships WAL bytes to a standby that must run the same
binary. This stream ships **values**, so a consumer can be a different system,
a different schema version, a warehouse, or a file.

## The contract

| Property | Value |
|---|---|
| Ordering | One total order per database, dense and monotonic from 1 |
| Atomicity | A change appears only after its statement's write is durable |
| Completeness | Every insert, update, delete, and merge row is recorded |
| Retention | A byte budget and an age floor, bounded by the oldest slot |
| Exactly-once | A slot that confirms advances; retention never removes what it needs |
| Fail-closed | A consumer behind retention is refused, never silently skipped |

## Three pieces

### 1. Change capture

Every statement that writes rows records what it changed, **after** the write
is durable:

| Statement | Recorded |
|---|---|
| `insert` | one `insert` change per row, with the complete after row |
| `update` | one `update` change per row, with before and after |
| `delete` | one `delete` change per row, with the complete before row |
| `merge` | an `insert` for each unmatched source row, an `update` for each matched row |

Capture is **opt-in**. A database that no consumer reads records nothing and
pays nothing: `Database::start_logical_replication()` opens the log, and until
it is called the write path checks a `OnceLock` and does no work. This is why
the feature can be present in every build without a cost to a deployment that
does not use it.

A capture failure is fatal for the statement. A stream with a hole in it is
worse than a refused write, so a write that cannot record its change reports
the error rather than committing silently.

### 2. The change log

```
<data_dir>/logical/
  logical.manifest         the queue: segments, sequence range, slots
  logical-00000000000000000001.log   a segment of records
  ...
```

A segment is a sequence of records:

```
magic "LCHG" | length u32 BE | payload | crc32c u32 BE
```

The payload is a version byte followed by a JSON body:

```json
{
  "sequence": 42,
  "time": 1795168901000000,
  "collection_id": 7,
  "collection": "orders",
  "tenant": null,
  "kind": "update",
  "transaction": null,
  "key": "AQID",
  "before": [1, null],
  "after": [2, "shipped"]
}
```

`key` is the primary key as key-encoded bytes in base64, so a consumer can
route a delete without decoding the row. `before` and `after` are complete rows
in the field order of the collection **at the time of the change**; a consumer
that knows the schema can rebuild either row.

The manifest records, for every segment, its sequence range, record count,
byte length, first and last time, and the **SHA-256 of its bytes**. A reader
verifies the digest before it parses a record, so a segment that was truncated,
overwritten, or replaced is refused rather than half-read. The open segment is
published into the manifest after every append, so a reader always sees exactly
the records a writer has synced.

### 3. Replication slots

A slot is a named cursor with a confirmation:

```text
slot = { name, confirmed, confirmed_at, created_at, database }
```

- `create_replication_slot(session, name, start)` registers it.
- `read_logical_changes(session, after, limit)` reads forward.
- `confirm_replication_slot(session, name, sequence)` advances it.
- `drop_replication_slot(session, name)` removes it.

Retention computes `oldest = min(confirmed)` across every slot:

- **No slot exists** → retention may advance to the byte budget or the age
  floor.
- **A slot at 0** → nothing may be removed, because the slot has confirmed
  nothing. This is *not* the same as "no slot", and treating it as such was a
  real defect the tests caught (`a_slot_holds_retention_behind_it`).
- **A slot at n** → segments whose last sequence is `≤ n` may be removed.

A consumer that asks for a sequence retention has already removed is refused
with a message that names the floor and tells it to resynchronise from a
snapshot. It is never given a gap.

Slot names are restricted to `[A-Za-z0-9_-]{1,128}` so that a name can never be
a path.

## Snapshot export

The log alone cannot bootstrap a consumer: it starts at the first change the
server recorded. A snapshot is the consistent image that the log builds on.

```rust
let header = database.export_snapshot(&session, &destination)?;
```

`export_snapshot` writes:

```
snapshot.json     the header
snapshot.ndjson   one JSON object per row
```

The header records the **change sequence the snapshot corresponds to**:

```json
{
  "format": 1,
  "sequence": 91,
  "time": 1795168901000000,
  "database": "sonic-data",
  "collections": [
    { "id": 7, "name": "orders", "tenant": null,
      "fields": ["id", "status"], "rows": 1200 }
  ]
}
```

A consumer restores the snapshot, creates a slot at `sequence`, and sees every
change after that point with no gap and no overlap.

The export reads through the statement's `VersionedStore` snapshot, so it is
consistent even while other statements write, and it disables the read-time
downsampling of a view: a consumer needs the row as it is stored, not its
rollup.

### Privilege

Every read and management operation requires a session with the `system`
privilege. A tenant session cannot read another tenant's stream, cannot export
a snapshot, and cannot create a slot. The change rows are the plaintext of the
database, so the privilege is the same one that governs a backup.

## Failure modes

| Failure | Behaviour |
|---|---|
| A statement's write commits, capture fails | The statement reports the error; the write is recorded in the store, and the log does not claim it. An operator reconciles with a fresh snapshot. |
| A segment's digest does not match | The read is refused with the segment path; the stream does not silently skip it. |
| A consumer is behind retention | The read is refused with `resynchronise from a snapshot`. |
| A slot confirms past the tail | Refused. |
| A slot confirms backwards | Refused. |
| A crash between the record and the manifest | The record is durable and the manifest is rewritten on the next append; the reader sees the manifest's extent, never a torn record. |
| A crash after the manifest and before the next append | The consumer sees the change once. A slot that confirmed is unaffected. |

## Limits

- The stream is per database directory. Two databases do not share a log.
- A change larger than `MAX_CHANGE_BYTES = 1 MiB` is refused; export a snapshot
  instead.
- One writer appends at a time, under the manifest lock. This is not a
  bottleneck for one database, whose writes are already serialized by the
  collection lock.
- Retention is *not* automatic in the absence of a slot; a log with no slot
  grows to `max_bytes`, which defaults to 256 MiB, then drops the oldest
  segment.

## Configuration

```json
{
  "logical_max_bytes": 268435456,
  "logical_max_age_secs": 86400
}
```

- `logical_max_bytes`: the retained bytes; `0` keeps every segment until the
  age floor.
- `logical_max_age_secs`: the age after which a segment may be removed once no
  slot needs it.

## Relationship to the physical stream

`docs/REPLICATION.md` describes the WAL-shipping standby. The two are
complementary:

| | Physical (`crate::replication`) | Logical (`crate::logical`) |
|---|---|---|
| Unit | WAL bytes | committed row changes |
| Consumer | same binary, same format | any system |
| Failover | manual promotion at an LSN | a consumer resumes from its slot |
| Bootstrap | base backup | snapshot export |

## Proof

`crates/sonic-query/tests/logical.rs`:

| Test | Proves |
|---|---|
| `an_insert_is_captured_with_its_complete_after_row` | insert data and completeness |
| `an_update_names_the_row_before_and_after` | update before/after |
| `a_delete_names_the_row_before_it_vanished` | delete before row |
| `a_merge_captures_both_the_rows_it_added_and_the_rows_it_changed` | merge coverage |
| `a_statement_that_writes_nothing_records_nothing` | no phantom changes |
| `a_slot_confirms_and_reports_progress` | slot lifecycle |
| `a_slot_cannot_confirm_past_the_tail_or_backwards` | confirmation rules |
| `the_stream_survives_a_reopen_and_continues_its_sequence` | durability |
| `a_snapshot_records_the_sequence_a_consumer_starts_from` | snapshot header |
| `a_consumer_that_falls_behind_retention_is_told_to_resynchronise` | fail-closed |
| `a_session_without_the_system_privilege_cannot_read_the_stream` | privilege |
| `an_unread_stream_captures_nothing` | opt-in capture |

Unit tests in `crates/sonic-query/src/logical.rs` cover the record encoding,
the chain-of-segments digest, and the two retention bugs that were found:

- `a_slot_holds_retention_behind_it` — a slot confirmed at 0 must pin the log;
- `a_consumer_behind_retention_is_told_to_resynchronise` — the refusal message.
