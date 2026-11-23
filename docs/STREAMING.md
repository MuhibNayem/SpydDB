# Change streams, lifecycle, transforms, pipelines and stream jobs

Five features that all rest on one thing: the logical change log. This document
says what each is, what it promises, and — where the promise has a boundary —
where that boundary is.

## The change log

`src/logical.rs` is a durable, checksummed, segmented log of every committed
row change, with a byte and age floor. It is written by the engine at commit
time, so a change in it corresponds exactly to a committed write and nothing
else.

Five features read it or write through it:

| feature    | what it is                              | where it lives        |
|------------|-----------------------------------------|-----------------------|
| change stream | a named cursor over the log          | `src/changestream.rs` |
| data stream   | a collection plus a lifecycle policy | `src/ilm.rs`          |
| transform     | a scheduled pipeline that writes     | `src/transform.rs`    |
| pipeline      | a source, a transform and a sink     | `src/pipeline.rs`     |
| stream job    | a windowed aggregation over a stream | `src/streamjob.rs`    |

## P7-07 — Change streams

A change stream is a **cursor**, not a copy: two consumers read one log, and a
consumer that stops resumes from the position in the catalog rather than
replaying the collection.

```text
create change stream orders on orders kinds (insert, update)
read change stream orders limit 100      -- answers the cursor in its message
ack change stream orders 4172
drop change stream orders
```

The rows have a fixed shape, because a consumer reads them by name:

| column       | type        | meaning                          |
|--------------|-------------|----------------------------------|
| `sequence`   | `u64`       | its position in the log          |
| `time`       | `timestamp` | when it committed                |
| `kind`       | `text`      | `insert`, `update` or `delete`   |
| `collection` | `text`      | the collection that changed      |
| `tenant`     | `u64`       | the tenant namespace, if any     |
| `key`        | `bytes`     | the encoded primary key          |
| `before`     | `json`      | the row before, when there was one |
| `after`      | `json`      | the row after, when there is one |

`before` and `after` are keyed by the field names the collection has **now**, so
a consumer survives a column rename. A change to a collection that has since
been dropped answers with positional names (`field_0`) rather than losing the
change.

### Why the cursor is in the catalog

An acknowledgment is a catalog change, written by the same atomic write that
records any other. A crash therefore keeps either the old cursor — and the
consumer replays what it had not acknowledged — or the new one. A cursor in a
file beside the log would need a second recovery protocol of its own.

### A stream tails; a snapshot is history

A new stream starts at the log's current position. A consumer that wants the
collection's history takes a snapshot; mixing the two is how a consumer applies
changes its target has already seen.

## P7-08 — Data streams and ILM

```text
create data stream events
  on events by ts
  stages { hot, warm after 7d, delete after 30d }
```

The collection is the storage and the stream is the lifecycle. Each stage is
checked when it is declared, because each mistake is otherwise a policy that
silently does nothing:

- the policy must begin at `hot` — a row is written somewhere before it ages;
- each age must be later than the one before;
- the field must be a timestamp of the collection;
- a stage name must be one of `hot`, `warm`, `cold`, `delete`.

A tick migrates through the tiering engine and deletes **through the engine**,
so a lifecycle deletion is a real change: a change stream on the collection sees
it like any other write.

### Bounded batches resume

A migration moves at most one batch per tick, so a collection larger than that
needs several. The **cursor lives in the data-stream schema**: a cursor created
fresh each tick would rescan the rows the previous tick had already made cold,
find nothing to move, and the rest of the collection would never migrate. A
300-row test proves the work completes across three ticks (128 + 128 + 44) and
then stops.

### The event-time fix in the tiering engine

The tiering engine's cutoff was the **commit** time. That is the right question
for an age policy and the wrong one for a lifecycle stage: a backfilled row
carrying last year's event time committed a second ago and would have stayed hot
for a year. `MigrationPolicy` now carries an `EventTimeCutoff`, applied to each
candidate row after it is decoded, and the boundary is tested: a 30-day-old
backfilled row migrates, a one-day-old one does not.

### Multi-tenant stores

A tenant's rows are only ever aged by a statement run **as that tenant**: the
policy is per collection and the data is per namespace, so a tick runs every
policy once per tenant that holds data. The session is the whole of the
isolation, which is why the enumeration is in the scheduler rather than in the
policy engine — a policy that could pick a namespace would be a policy that
could reach one it was not invoked for.

An empty multi-tenant store has nothing to age, which is not a failure: the rows
arrive when a tenant writes and the next tick ages them.

### What it does not do

The `warm` stage rewrites to compressed segments; there is no separate remote
tier beyond that. Archival to an object store is P7-10, and it is a separate
declaration rather than a stage.

## P7-09 — Transforms

```text
create transform totals
  from sales | group by region | agg sum(amount) as total
  into totals key region mode replace every 60s
run transform totals
```

A transform writes into a **collection the caller names, with a declared key**,
and the key must be part of the target's primary key. That check happens at
declaration time because it is what makes a rerun an update rather than a
duplicate — the property the whole feature rests on.

| mode      | what it does                                                    |
|-----------|-----------------------------------------------------------------|
| `upsert`  | writes the rows the source produces, leaving the others         |
| `replace` | also removes the rows the source no longer produces             |

Enrichment is the engine's **own join**: the source is a pipeline, so
`| join regions on sales.region == regions.region` is the join the planner
already implements. There is no second lookup API, because a second one would be
a second join to keep correct.

## P7-10 — Searchable snapshots and archival

```text
create archive orders_2025 from orders to "s3://bucket/orders-2025"
```

A query over `orders_2025` reads the bucket **in place**. Nothing is restored,
and the archive outlives the collection it came from.

The archive is registered as an external table over itself (`using archive`), so
the planner, filters, aggregations and security checks are the ones every table
gets rather than a second read path.

### Integrity and types

The rows are written before the manifest, and the manifest carries a SHA-256 of
the row file: a truncated upload is refused before a single row is answered.
Types survive exactly — unsigned integers and timestamps are tagged, because a
`u64` that round-tripped as `i64` would compare differently.

## P7-13 — Ingestion pipelines

```text
create pipeline orders
  from kafka "orders" options (topic = "orders", group = "ingest")
  | pick ord, body.id as id, body.label as label
  into orders_raw key id
  on error stop
  every 5s
```

Read, transform, write, and **only then advance the checkpoint**. A crash
between the write and the checkpoint replays the batch, which the sink's upsert
makes idempotent.

The transform must keep `ord`: it is how a row is matched back to the record it
came from, and it is dropped before the sink is written.

Records are written as **parameters**, never spliced into a statement, so a body
holding a brace or a quote cannot change it.

| policy                   | what happens on a bad record                        |
|--------------------------|-----------------------------------------------------|
| policy                   | cursor    | what happens                                              |
|--------------------------|-----------|-----------------------------------------------------------|
| `on error stop` (default)| unchanged | the failure is reported and the batch is left for a person |
| `on error retry`         | unchanged | the failure is reported and the batch is read again        |
| `on error dead letter C` | advanced  | the batch's records go to `C` and the pipeline moves on    |

`stop` and `retry` move the cursor the same way and differ in what they mean:
`stop` is a pipeline a person must fix, `retry` is one that expects the
condition to clear. Neither skips the record, because a pipeline that skipped a
record it could not read would have lost it silently.

A dead-letter policy writes **the whole batch**, not one record: the failure may
be in any of them, and telling them apart means applying the transform that just
failed. The records are addressed by the dead-letter collection's key, so a
replay of the same batch overwrites the same rows rather than adding a second
copy. The declaration checks that the collection has a `text` or `json` field to
hold the record — a dead letter with nowhere to put it looks like the record was
kept.

## P7-14 — Stream jobs

```text
create stream job requests
  from stream events
  window tumbling 1m by ts
  agg count() as total, avg(latency) as mean
  into metrics key window_start
  allowed lateness 30s
  every 10s
```

Windows are **event time**. A window is `[10:00, 10:01)` by the row's own field,
which is why the field is declared.

### Watermarks

A window closes when the newest event time seen is past its end plus the allowed
lateness. Until then it is open, and **the readings it holds are persisted in the
catalog**: a row that arrives a poll later still joins the window, rather than
the window's count depending on how a batch happened to be cut. The buffer is
bounded at 50,000 readings, which is a bounded error rather than an unbounded
one.

### Exactly once, in effect

A window's row is keyed by its start, so recomputing it after a crash updates
the same row rather than appending a second. The target holds one row per window
however many times a crash forced the window to be recomputed.

A deletion advances the cursor without contributing a reading, so it does not
rewrite a count that already happened.

### What it does not do

Windows are tumbling and hopping. There are no session windows, no per-key
parallel windows beyond what the group-by in the aggregate does, and no output
to anything but a collection.

## Running them

Every feature is a catalog object, so every one survives a restart with its
state. The server runs them on schedules from its configuration:

```json
{
  "lifecycle_interval_secs": 30,
  "transform_interval_secs": 30,
  "pipeline_interval_secs": 5,
  "stream_job_interval_secs": 10
}
```

Omitting a field disables that scheduler. Each is also callable directly
(`run_lifecycle`, `run_transforms`, `run_pipelines`, `run_stream_jobs`), which is
how the tests drive them with an explicit clock instead of waiting.

## Reports

```text
system | stats change_streams   -- name, collection, kinds, cursor, lag
system | stats ilm             -- name, collection, time field, stages, last run
system | stats transforms      -- name, source, target, mode, every, last run, rows, error
system | stats pipelines       -- name, source, sink, on_error, every, checkpoint, last run, rows, error
system | stats stream_jobs     -- name, stream, window, sink, every, cursor, watermark, last run, windows, error
```

Each reports the last failure rather than hiding it: a feature that is present
but failing must be visible.

## Tests

| file                          | tests | what it proves                                  |
|-------------------------------|-------|-------------------------------------------------|
| `tests/changestream.rs`       | 18    | cursors, replay, reopen, predicates, tenancy    |
| `tests/ilm.rs`                | 19    | stage transitions, event-time migration, worker, multi-tenant, resumable batches |
| `tests/transform.rs`          | 14    | upsert vs replace, enrichment join, isolation   |
| `tests/archive_minio.rs`      | 10    | archival against real MinIO                     |
| `tests/pipeline_kafka.rs`     | 14    | pipelines against real Kafka                    |
| `tests/pipeline_memory.rs`    | 8     | pipelines without Docker                        |
| `tests/pipeline_sources.rs`   | 10    | file and HTTP sources                           |
| `tests/archive_memory.rs`     | 7     | archives without Docker                         |
| `tests/streamjob.rs`          | 14    | windows, watermarks, exactly-once in effect     |

## Running without Docker

The MinIO and Kafka suites skip when their environment variables are unset, and
they say so on **stdout**: ever uncovered claim names itself, so a run without
the stack does not read as if it had proved them.

That matters because the counts do not show it. A suite whose tests skip
reports `test result: ok. N passed; 0 failed` in `0.00s`, which looks exactly
like a suite that ran. The width of that gap, measured:

| suite                    | needs       | covers                                  |
|--------------------------|-------------|------------------------------------------|
| `tests/s3_minio.rs`      | MinIO       | 8 — the S3 client against a real server  |
| `tests/archive_minio.rs` | MinIO       | 11 — archives over a real bucket         |
| `tests/ilm_archive_minio.rs` | MinIO   | 4 — the ILM archive stage over a bucket  |
| `tests/kafka_real.rs`    | Kafka       | 6 — the wire protocol, record batches    |
| `tests/pipeline_kafka.rs`| Kafka       | 14 — pipelines over real topics          |

43 tests. Everything else — the archive format, the archive table, the ILM
stage, the pipeline's read-transform-write, the three error policies, the
sources that need no broker — runs without Docker through an **installed**
store and broker:

| suite                       | tests | covers                                |
|-----------------------------|-------|----------------------------------------|
| `tests/archive_memory.rs`   | 7     | archives and the ILM stage, in memory   |
| `tests/pipeline_memory.rs`  | 8     | pipelines and all three error policies  |
| `tests/pipeline_sources.rs` | 10    | file and HTTP sources, resumption       |

The installed store and broker are the **same seam** a deployment uses: an
archive takes its store from `Database::archive_store`, and a pipeline its broker
from `Database::pipeline_broker`, so a test exercises the code a deployment does
rather than a parallel one. What the Docker suites add is the network client
underneath — the S3 signature and the Kafka wire format — and nothing above it.
