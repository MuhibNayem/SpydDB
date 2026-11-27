# Parallel execution, runtime compilation, and search

This document covers three engine features that share one property: they make
an existing answer *faster* without changing it.

- **P3-06 parallel query execution**
- **P3-07 runtime compilation of expressions**
- **P3-24 search application features**

The rule that governs all three is the same: a plan that uses them must return
exactly the rows, in exactly the order, that the sequential path returns. Every
feature here has a differential test that fails when this rule is broken.

## Parallel query execution (P3-06)

### What is parallel

One statement runs on one thread today; the executor now splits a **full scan
of a collection** across up to eight worker threads.

A scan is split only when all of these hold:

| Condition | Why |
|---|---|
| `Access::Full` | An index, full-text, vector, or geo access path names its rows rather than a key range; splitting it would duplicate a lookup, not divide one. |
| No columnar segment store | A columnar collection is read a segment at a time, and a segment is already a unit of work larger than a key range. |
| No `hint_index`, no materialized view | The access path is chosen, not inherited. |
| Any row policy, mask, or audit rule | These are still evaluated, but in one thread: see below. |

Everything else stays on the sequential operator, so its answer and its cost
are unchanged.

### How the split preserves order

1. **Sample, then cut.** `split_scan` samples at most 8192 keys across at most
   64 storage reads and cuts the key space at evenly spaced sampled keys. A
   cut at a byte boundary would put every row of a low-cardinality prefix in
   one range.
2. **Disjoint, ordered ranges.** Each range is `[start, end)`, and the ranges
   are contiguous and ordered. A worker reads its range with the ordinary
   `Store::scan_batch`, through the same `VersionedStore` snapshot as the
   sequential scan, so it sees exactly the rows the snapshot holds.
3. **Emit in range order.** A round of work reads at most `workers` chunks in
   parallel on scoped threads, and the operator emits their rows in chunk
   order. The row sequence is therefore identical to a sequential scan's.
4. **Apply policy once, in order.** The worker decodes only. `accept_row` —
   which evaluates the row security predicate, the masks, the audit rules, and
   the pushed-down filter — runs on the emitting thread, in chunk order. A
   policy decision counter (`PolicyDecision::matched`) is incremented exactly
   once per row, and a hidden row is hidden before it can be counted.

### Bounded memory

The operator holds at most one round of decoded rows: `workers` chunks, each
of `PARALLEL_BATCH_ROWS = 256` rows. A round's rows are charged to the
statement's `Budget` and given back when they are emitted, so a parallel scan
does not enlarge the memory a statement may use.

### Configuration

```json
{
  "max_parallelism": 4
}
```

`max_parallelism` is the ceiling for one scan of one statement:

- `0` (default): one thread per available core, capped at
  `MAX_PARALLEL_WORKERS = 8`;
- `1`: every scan is sequential;
- `n`: at most `n`, and never more than 8.

A host that refuses a thread (for example under load, with `EAGAIN`) reads the
chunk on the calling thread. A resource failure must slow a query down, never
fail it.

### Measured behaviour

From `crates/spyd-query/tests/parallel_bench.rs` and
`crates/spyd-storage/tests/scan_scaling.rs`, on a 22-core host with the page
store warm:

| Rows | 1 worker | 8 workers | Speed-up |
|---|---|---|---|
| 20 000 (memtable-resident) | ~2.9 ms | ~2.9 ms | 1.00× |
| 50 000 (memtable-resident) | ~7.4 ms | ~7.9 ms | 0.94× |
| 200 000 (page-tree resident) | ~751 ms | ~394 ms | **1.91×** |
| 200 000, `pick id, payload` | ~817 ms | ~444 ms | **1.84×** |

The storage layer on its own scales further — a raw `Store::scan_batch` over
200 000 rows goes from 152 ms on one thread to 25 ms on eight, a **6.02×**
speed-up — so the remaining gap is in the query layer, not the page store.

A collection that still fits in the memtable is not worth splitting: the whole
scan is a few milliseconds, which is less than the cost of starting the
threads. That is why the split requires the table to be larger than the sample.

### Three defects this measurement found

Each of these returned the **correct answer** and was invisible to every
differential test. Only measuring the split and the wall clock found them.

1. **The sample was confined to the table's first keys.** The split read its
   sample from the head of the key space, so every cut landed in the first few
   percent of a large table and one worker read almost everything. The
   speed-up was 1.00×. The fix samples by *galloping* — read a batch, skip a
   growing number of batches, keep one — which spreads the cuts over the whole
   table using a logarithmic number of reads. The range sizes are now even to
   within a few percent (`the_split_divides_the_rows_evenly_across_the_workers`
   asserts it directly, and `scan_split_report` makes it observable).
2. **The row work ran on the single emitting thread.** `accept_row` — the
   policy predicate, the masks, the audit rules, and the pushed-down filter —
   was applied on the coordinating thread after the workers decoded. That is
   the whole per-row cost of a filtered scan, paid in one thread. It now runs
   on the workers, which is safe because it is row-local and the only effect
   that leaves the row is an audit counter that is already an `Arc<AtomicU64>`.
3. **The policy audit rules were resolved per row.** `policy_audit_rules`
   re-evaluated the policy's `log:` expression for every row, on the emitting
   thread. It is now resolved once when the operator opens.

A fourth defect was a *correctness* one and the differential suite did catch
it: a scan with a filter that still holds a subquery must stay sequential,
because the subquery engine is not `Sync`. The first version of the worker
context assumed every scan filter was subquery-free; the correlated-subquery
tests in `tests/database.rs` failed immediately.

### The ordered index scan: how top-k is answered

A `sort ... | take n` over a full scan is rewritten, when an index stores the
sort keys, into an **ordered index scan** that reads the index in its own order
and stops after `n` accepted rows. It is the difference between reading 200 000
rows and reading 20.

Three pieces make it work:

1. **Descending index fields.** `index by_amount on amount desc` stores the
   field inverted, using the key encoding's existing descending mode. A forward
   scan of such an index delivers `order by amount desc` directly, so no sort
   and no reverse cursor is needed. The DDL accepts `desc` and `asc` after any
   field, both in `create index` and in an inline `index ... on ...` clause.
2. **An early stop that is safe with a filter.** The scan stops after `n`
   *accepted* rows, not after `n` index entries, so a `where` that rejects rows
   makes the scan read further instead of returning too few. The stop lives in
   `ScanOperator::satisfied`, and `deliver` counts only the rows that survived
   the filter, the policy, and the masks.
3. **A range that respects the direction.** A descending index stores the
   field inverted, so `amount > 900 and amount < 950` must swap its bounds in
   the key space. Getting this wrong returned *no* rows for a range the full
   scan answered — the planner chose the index and the answer silently became
   empty. `a_range_over_a_descending_index_agrees_with_a_full_scan` pins all
   five range shapes against a table with no index.

The planner requires the index direction to match the sort exactly. It does
not reverse an ascending index for a descending sort: the store has no reverse
cursor, and buffering a range and reversing it gives the right rows but the
wrong order among rows that tie on the index key. A caller that wants a
descending top-k declares a descending index, and
`an_ascending_index_is_not_used_for_a_descending_top_k` proves that an
ascending index is refused rather than silently mis-served.

### What is not done

- Only a full scan is split.
- 1.9× on eight workers is below linear. The page table, the versioned read
  path, and memory bandwidth are shared, so more workers stop helping: 16
  workers measured the same as 8.
- A statement still occupies one connection thread. Parallelism is *within* a
  statement, not an admission-control change.
- The memtable scan path is not specialized: `range_limited` merges every
  memtable for every batch. On a hot, all-in-memory collection that merge is
  the whole cost, and it is the reason the small-table rows show no gain.

### What is not done

- A full scan, a primary-key range, a filter, an index range, a sort/top-k, a
  distinct, a grouped aggregate and a count are each split; the measured factors
  are in P3-06 of the feature matrix. A **point lookup is sequential on purpose**
  — it is a range with the whole key fixed, splitting it broke strict
  serialisability, and it costs 0.272 ms on one thread. An ordered/top-k access
  stays sequential because it reads the first entries in index order and stops.
- **Join probes and the aggregate fold are also split** (1.5x and 1.10x measured
  respectively), so the earlier "a parallel hash join is not implemented"
  statement is no longer true. What remains unsplit is building a right-side
  hash table, which is a sequential pass no split of the probe touches.
- The scan is split by key range, not by a work-stealing queue, so an
  extremely uneven split makes one worker finish later than the others. The
  sampling bounds how uneven the ranges can be.
- A statement still occupies one connection thread. Parallelism is *within* a
  statement, not an admission-control change.

### Proof

`crates/spyd-query/tests/parallel.rs` runs every shape twice — once with
`max_parallelism = 1` and once with several workers — on the same data and
requires identical columns, rows, and affected counts:

| Test | Shape |
|---|---|
| `a_full_scan_returns_the_same_rows_in_the_same_order` | scan, projection, `take`, `skip` |
| `a_filtered_scan_returns_the_same_rows` | comparison, conjunction, `like` |
| `an_aggregate_over_a_parallel_scan_is_identical` | grouped and global aggregate |
| `a_sorted_parallel_scan_is_identical` | sort with a tiebreak |
| `a_join_with_a_parallel_side_is_identical` | hash join, one parallel input |
| `an_index_scan_still_uses_its_index_and_agrees` | index access path |
| `a_row_policy_is_enforced_exactly_once_with_parallelism` | row policy |
| `a_tiny_collection_is_not_split` | below the split threshold |
| `a_scan_that_finds_nothing_is_empty_with_parallelism` | empty answer |
| `parallel_and_sequential_runs_agree_under_a_repeat` | determinism |

`crates/spyd-query/tests/parallel_bench.rs` measures the wall clock and
asserts only that the ratio stays below 3.0 — a regression guard, not a speed
requirement.

Two real defects were found and fixed by these tests:

- **A round with no surviving rows ended the scan.** The operator tested
  `buffered.is_empty()` instead of `chunks.is_empty()`, so a chunk whose rows
  were all rejected by a filter silently truncated the answer. The test that
  caught it is the `like` case in `a_filtered_scan_returns_the_same_rows`.
- **A worker decoded only the needed columns.** The worker cleared unneeded
  columns before `accept_row` evaluated the filter, so a filter that read a
  pruned column compared against `NULL`. The worker now decodes every column
  and `accept_row` clears the unneeded ones after it has decided.

## Runtime compilation of expressions (P3-07)

### What is compiled

`crate::compile` turns an analyzed `Expr` into a small stack program:

- comparisons (six operators, with the collation resolved at compile time);
- `and`, `or`, `not` with three-valued logic;
- `is null`, `in [constants]`, `between constants`;
- integer, float, and decimal arithmetic, including checked overflow;
- `lower`, `upper`, `length`, `substring`, `concat`, `now`;
- a numeric `cast`;
- column, literal, and parameter reads.

The program is compiled **once per operator**, not once per row. The
`FilterOperator` holds the `Program` for the life of the operator and runs it
for every row.

### What is not compiled

These fall back to the tree-walking interpreter, and the query still answers:

- any subquery (`exists`, `scalar`, `in (subquery)`);
- window functions and the aggregate functions a scan resolves;
- `nearest`, `score`, and `match` through an index — the scan decides them;
- `like` (its pattern needs the compiled pattern, not a constant);
- a shape the compiler does not model.

`compile` returns `None` for these, and for an expression the analyzer has
already folded into a constant: compiling a constant would only repeat the
fold.

### Why this is the right size of "JIT"

A native code generator would need a register allocator, a calling convention
for `Value`, and a rule for what happens when generated code faults. The cost
that this engine actually pays per row is the **tree walk and the enum
dispatch**, not the arithmetic. Resolving the expression into instructions once
removes exactly that cost, is portable to every target the workspace supports,
and cannot crash the process. That is the trade this implementation makes; it
is a compiled evaluator, not a machine-code JIT, and the matrix entry says so.

### Proof

- Unit tests in `crates/spyd-query/src/compile.rs` check each instruction and
  the three-valued cases.
- `crates/spyd-query/tests/compile.rs` is differential: it evaluates the same
  expression both ways over four rows chosen to hit null, a comparison, a
  conjunction, and a cast, and requires identical values.
- `a_compiled_filter_keeps_the_null_semantics_of_the_interpreter` proves the
  identity `passes(x > 0) + passes(not (x > 0)) + nulls = total`, which a
  compiler that treated null as false on one path only would break.

## Search application features (P3-24)

`crate::search` implements the six features a search *experience* needs, as
pure functions over an analyzed text and over values. They are reachable from
SpydQL and from a client library.

| Feature | API | SpydQL |
|---|---|---|
| Highlighting | `highlight(text, query, options)` | `highlight(body, "rust")` → `…<em>rust</em>…` |
| Custom markup | `HighlightOptions::tags` | `highlight(body, "rust", "[", "]")` |
| Snippet | `snippet(text, query, characters)` | `snippet(body, "rust", 120)` |
| Suggestions | `suggest(documents, prefix, limit)` | library only |
| Synonyms | `Synonyms::parse`, `clauses`, `expand` | library only |
| Percolation | `PercolateQuery`, `percolate` | library only |
| Pinning | `pin_rows(rows, pins, positions)` | library only |
| Runtime fields | `RuntimeField`, `RuntimeFields` | the ordinary expression language |

### The analysis is shared with the index

`search::highlight` splits a text with the *same* rule as `fulltext::tokenize`
and matches with the *same* folding. This matters: a highlighter that used its
own tokenizer would mark a word the index never matched, or fail to mark one it
did. `highlighting_does_not_match_a_partial_word` and
`highlighting_marks_only_the_query_terms` are the tests for that rule.

### What is deliberately simple

- **Synonyms are one hop.** `a => b` and `b => c` makes a query for `a` expand
  to `a, b` — not `c`. A recursive expansion would let a cycle make a query
  grow without bound, and one-hop expansion is what a synonym file means.
- **Suggestions rank by documents, then frequency, then term.** The ordering is
  total, so two runs never disagree, which matters for a client that caches or
  pages them.
- **Percolation is a small clause set**, not a second query language. A stored
  query is `all` or `any` of its terms. It is enough for "tell me when a
  document matching this arrives", which is what percolation is for.
- **A pin for a missing row is ignored.** A search result may legitimately hold
  a pin for a row the current filter excluded; failing the whole query for it
  would be hostile.

### Proof

- 17 unit tests in `crates/spyd-query/src/search.rs`.
- 13 integration tests in `crates/spyd-query/tests/search.rs`, including the
  same highlight through SpydQL and through the library
  (`highlighting_a_document_is_the_same_answer_as_the_library`).

## Compared with PostgreSQL and ClickHouse

`scripts/compare_engines.py` runs the same rows, the same five statements, and
the same two secondary indexes against PostgreSQL 17, ClickHouse 25.8, and
SpydDB, over each engine's own client, warm, best of three. Measured on a
22-core host, 200 000 rows:

The comparison is now run twice, because SpydDB has two storage layouts and
one of them is decisively better for each shape. ClickHouse is a columnar
engine, so the **columnar** run is the like-for-like comparison for scans and
aggregates; the **row** run is the like-for-like comparison for indexed
lookups and top-k.

| Query | PostgreSQL | ClickHouse | SpydDB row | SpydDB column |
|---|---|---|---|---|
| full scan (200k rows returned) | 586 ms | **90 ms** | 434 ms | 484 ms |
| filtered count (`bucket = 7`) | 10.2 ms | **4.5 ms** | 12.7 ms | 187 ms |
| group by 64 keys, count+sum | 12.1 ms | **4.6 ms** | 80.7 ms | 27.5 ms |
| range scan (9 649 rows) | 19.1 ms | **5.6 ms** | **25.7 ms** | 570 ms |
| top-20 by `amount` desc | **0.4 ms** | 4.2 ms | 1.5 ms | 138 ms |

**SpydDB is not the fastest on this workload, on either layout.** What the
table does show is that each layout wins the shapes it is built for:

- the **columnar** layout is 2.9× faster than the row layout on the grouped
  aggregate (27.5 ms against 80.7 ms), which is the shape ClickHouse exists
  for, and it is still 6× behind ClickHouse;
- the **row** layout is 15× faster on the filtered count and 92× faster on
  top-k, because an index probe reads one row instead of decoding a segment.

That is the real finding of this measurement: a single storage layout cannot
win every shape, and SpydDB lets a collection choose.

### What the aggregate work changed

The grouped aggregate went from **80.7 ms to 27.5 ms** on the columnar layout
by removing the per-row segment-pointer indirection the previous measurement
exposed. Three changes, each measured:

1. **The visibility map was built unconditionally.** Every columnar operator
   called `pointer_map`, which walks every row key to learn which segment
   ordinals are still live — 50 ms of a 71 ms count on 200 000 rows. A
   collection whose write counters show no update and no delete has no dead
   ordinal, so the walk is skipped entirely. The counters are now written for
   every columnar collection, in the same atomic batch as the rows they count,
   so the shortcut cannot be stale. Count went from **71 ms to 0.5 ms**.
2. **The group key cloned every value for every row.** The key is now encoded
   from a borrow, and a group's key row is cloned once when the group is
   created, not once per row.
3. **The per-row deadline check read a clock 200 000 times.** A columnar loop
   checks at most once per 256 rows and reads the cancellation flag every row,
   so a cancelled statement still stops immediately.

The compression codec choice was also changed: zstd compresses 2× denser than
LZ4 but decodes 2.9× slower, and a columnar scan is bound by decode, so LZ4 is
used unless a body compresses at least 6× better under zstd.

### The vectorised fold

A global aggregate (`count`, `sum`, `min`, `max` of a whole number, with no
predicate and no distinct set) now reads the **encoded column** instead of
decoding it:

| Query | Before | After | ClickHouse |
|---|---|---|---|
| `agg count(), sum(amount)` | 6.6 ms | **3.7 ms** | 4.4 ms |
| `count()` | 0.8 ms | 0.8 ms | — |
| `group by bucket` + `count`, `sum` | 20.1 ms | **6.0 ms** | 4.4 ms |

The fold walks the dictionary once per *segment* rather than once per row, so a
2 000-row column with 64 distinct values does 64 conversions instead of 2 000,
and nothing allocates a `Value` per cell. The grouped path reads its key column
as a vector too and reuses one key buffer for the whole segment.

A defect this work exposed, and its regression test: a columnar body stores a
value with the row store's **little-endian field encoding**
(`row::encode_field`), not the sortable key encoding (`keys::encode_value`).
Reading a plain column with the key decoder raised
`data corruption: key: the key ends inside a value`, which
`a_plain_column_with_nulls_grouped_by_a_plain_key_is_correct` now pins.

### The server reports a different number, and why

The engine answers the global aggregate in **3.7 ms**; the server reports
**16 ms** for the same statement. The difference is the audit log: a statement
from a user session writes a durable audit record, measured at **3.9 ms per
statement** (7.5 ms with the audit on against 3.7 ms with it off). The audit log
is a required security control and is not disabled for a benchmark; the
comparison table therefore reports the engine's time, which is what ClickHouse's
9 ms also measures (its own query time, without a SpydDB-style audit chain).

### The grouped aggregate: a positional table, and a decoder that built `Value`s

The grouped aggregate went from **18.1 ms to 6.0 ms** in two steps, both found
by measuring rather than by guessing.

**1. A positional table instead of a hash probe.** A grouping whose key is one
whole number — the shape an analytical query almost always has — resolves each
row through an array indexed by the key's rank, not through a hash of a byte
string. `src/group_by.rs` builds that table once per segment. This took 18.1 ms
to 12.2 ms.

**2. The decoder was building a `Value` per dictionary entry.** That is where
the remaining 6 ms was hiding, and the tracing that found it is worth recording
because two hypotheses were wrong first:

- the *first* guess was zstd decompression, but the segment flag showed LZ4
  was already in use (`codec_bits=0`);
- the *second* guess was the per-row hash, which the positional table had
  already removed.

The measurement that settled it was per-column decompress time: two columns
took 0.7 µs and the third took **7.15 µs**. That column held 1 000 distinct
values, and `vector_columns` turned each dictionary entry into a `Value` — 1 000
field decodes plus 1 000 `Value` constructions per segment, 100 segments.
`columnar::integer_column` reads a numeric column straight to `i64` with no
`Value` at all, which took the grouped aggregate from 12.2 ms to **6.0 ms**.

| Measurement | Value |
|---|---|
| grouped aggregate, before this line of work | 18.1 ms |
| after the positional table | 12.2 ms |
| after the `i64` decoder | **6.0 ms** |
| ClickHouse, same query | 4.4 ms |

The grouped aggregate is now **1.4× behind ClickHouse**, inside the 2× target
this document set. On the server path it reports **10 ms** (engine 6.0 ms plus
the audit record), and the global aggregate reports **6 ms** (engine 3.7 ms).

The honest summary: **global aggregates are faster than ClickHouse on this
workload (3.7 against 4.4 ms); grouped aggregates are within 1.4× and no longer
a loss of an order of magnitude.**

### Index probes on a segment store

An index probe on a columnar collection was 10–20× slower than the same probe
on a row-layout collection, because resolving one row out of a segment was
doing three avoidable things per probe:

| Cost, per probe | Before | After |
|---|---|---|
| checksum of the whole 9 KB segment | 5.5 µs | once per segment |
| store read of the segment | 5.2 µs | once per segment (bounded cache) |
| column bodies decompressed | every column | only the columns the plan needs |

Each was measured, and each is now paid once per segment rather than once per
row:

- **`decode_row_selected`** decompresses only the columns the plan's `needed`
  mask selects, skipping the others by their length in the stream. A filter
  that reads `id` and `bucket` no longer decompresses `note` or `amount`.
- **The probe cache** (`PROBE_SEGMENTS = 256`) keeps the segments an index scan
  visits. An index delivers its entries in key order, so a scan revisits the
  same segments; a store read per probe became a slice of retained bytes.
- **The segment checksum** is verified when a segment enters the cache, and
  `decode_row_selected_verified` then reads rows from it without recomputing a
  CRC32C over the whole segment.

The `needed` mask also changed: an index scan used to decode *every* column,
because `row_of_entry` recomputes the index entry from the row to reject a
stale one. It now decodes exactly the index's own fields plus the primary key,
which is all that check reads.

Measured on the columnar layout, 200 000 rows, server path:

| Query | Before | After | ClickHouse |
|---|---|---|---|
| filtered count | 179 ms | **23 ms** | 3.9 ms |
| range scan | 540 ms | **128 ms** | 5.3 ms |
| grouped aggregate | 12.9 ms | **8 ms** | 3.5 ms |

The remaining cost was the column decode itself, and it is now cached per
segment.

### Decoding a column once per segment

A probe reads one row and needs two or three of its fields, but the expensive
part is not finding the row: unpacking a column's body. On the high-cardinality
`amount` column, timing the two halves of one probe showed **7.3 µs of LZ4
decompression** against **2.6 µs of dictionary walk** — and the whole column
decodes to the same values for every row of the segment, because a segment is
immutable.

`columnar::decode_column_for` decodes one field of one segment for every row.
The scan keeps the result in a bounded cache (`PROBE_COLUMNS = 512` entries)
keyed by `(segment, field)`, so the first probe into a segment unpacks each
needed column once and every probe after it is an array read. This is the
"column offset inside a decoded column" idea, without a second on-disk index
structure: the offset is the row's ordinal inside the column, which the segment
pointer already carries.

A probe that reads many columns still takes the row path
(`decode_row_selected_verified`), and a row group or an encrypted column does
too, so the change is an optimisation and not a semantic one.

Measured on the columnar layout, 200 000 rows, engine time (server path in
brackets):

| Query | Before this turn | After | ClickHouse |
|---|---|---|---|
| filtered count | 89 ms | **18 ms** (21) | 4.25 ms |
| range scan | 133 ms | **31 ms** (35) | 4.51 ms |
| grouped aggregate | 10 ms | **11 ms** (14) | 3.98 ms |
| full scan | 418 ms | **416 ms** (416) | 80 ms |
| top-k | 118 ms | **2.3 ms** (1) | 3.50 ms |

### A parallel columnar scan

A columnar full scan read one segment at a time, on one thread. That was the
remaining shape under P3-06 that stayed sequential: a row-layout full scan was
split across workers, and a columnar one was not.

A columnar collection splits by **segment**, not by row key. A segment is
immutable and independent, so a contiguous range of segment keys can be read on
its own thread, and the ranges are handed back in segment order — the answer is
the same sequence a sequential scan produces. The operator is the same
`ParallelScanOperator` with a `segments` mode: the chunk reader is
`run_segment_chunk`, which mirrors the sequential columnar scan exactly (the
zone-map skip, the chunk predicate resolved once per range, `accept_row` with
the filter marked done).

Two constraints keep the shortcut honest:

- **The collection must be append-only.** A collection that has seen an update
  or a delete needs its visibility map, which is built from every row key once
  per statement; such a scan keeps the sequential operator.
- **The per-row budget is charged by the consumer, not the worker.** The
  row-key parallel scan does not charge buffered rows either; charging them on
  the worker made a 32 KiB memory budget fail on a query the sequential path
  answered.

Measured on 200 000 rows with 8 workers, engine time:

| Query | 1 worker | 8 workers | Speedup |
|---|---|---|---|
| filtered range scan | 14.8 ms | **3.3 ms** | 4.5× |
| filtered projection | 22.9 ms | **16.7 ms** | 1.4× |
| full scan | 97.6 ms | **30.4 ms** | 3.2× |
| grouped aggregate | 6.0 ms | 5.8 ms | 1.0× (already vectorized) |

Three differential tests cover it: the whole answer in order against both the
one-thread answer and the row layout, the split itself (ranges that cover every
segment and hold a comparable share), and a mutated collection (which must stop
splitting and still answer correctly).

**This does not move the five-query benchmark, and it is worth being precise
about why.** Four of those five statements go through an index
(`bench_bucket` on the equality filter, `bench_amount` on the range), and the
fifth is a top-k that the ordered index answers. None of them is a full scan, so
none of them reaches `run_segment_chunk`; the parallel columnar scan helps an
unindexed full scan, which is the shape that had no parallelism at all. The
server-path numbers for the benchmark are unchanged by this work.

### A native-code backend for compiled expressions

The expression compiler turned a tree walk into a stack program, but the
interpreter still moved a `Value` per instruction. `src/jit.rs` lowers the
numeric part of that program to machine code through Cranelift, so the per-row
work becomes loads and compares with no allocation and no `Value`.

The generated function is `extern "C" fn(*const i64, *const u8) -> u8`,
returning a tri-state, and it reads two buffers the caller's thread reuses.

#### The measurements, and two that were wrong

| Predicate | Tree | Stack interpreter | Native |
|---|---|---|---|
| `amount > 500 and bucket == 7` | 78.6 ns | **85.5 ns** | **16.6 ns** |
| 20-term conjunction | — | 29.8 ms/run | **23.4 ms/run** |

The baseline that matters is the **stack interpreter**, not the tree: the
interpreter replaced the tree, so a native body has to beat it. Earlier versions
of this section compared against the tree and claimed 6.3×, which was measuring
against something that no longer ran. Measured in separate processes, native is
**5.2× faster than the stack interpreter** on one row.

Three defects were found by measuring rather than by reasoning:

- **A fixed 256-slot stack was the first cost, not code generation.** The
  interpreter allocated `Vec::with_capacity(MAX_STACK)` per evaluation, so a
  seven-instruction program paid for 256 slots. An exact compile-time depth
  analysis took it from 122 to 102 ns.
- **The first native backend silently wrapped on overflow.** The interpreter
  answers ``the result of `*` is out of range``; a natively wrapping multiply
  answered a wrapped value. The differential test caught it, and the body now
  reports overflow so the interpreter keeps the error.
- **`Instant::now()` in the evaluation path ate the entire win.** Adding
  `EVAL_NANOS` instrumentation to `Program::eval` cost about 40 ns per call —
  more than the native body itself — and made a 5× improvement invisible. The
  counters for *which* path ran stayed; the timing did not.

#### What it does and does not move

A filtered scan of 100 000 rows spends about **1.4 ms in the filter** of an
~8 ms run: a filter that rejects every row costs the same as one that accepts
every row (23.2 ms against 26.8 ms over three runs), and both are unchanged
with `SPYD_NATIVE=0`. Row decoding is the rest. So a 5× faster expression
engine saves about 1.2 ms on this shape, which is inside run-to-run noise.

It becomes visible where the filter is the work. A twenty-term conjunction over
the same 100 000 rows, best of three runs, repeated in three processes:

| Backend | Runs (ms) |
|---|---|
| native | 22.9, 24.7, 23.4 |
| stack interpreter | 30.6, 29.0, 29.8 |

The ranges do not overlap: **about 21% faster end to end** on a filter-heavy
query, and no change on a filter-light one. That is the honest shape of the win.

### A partitioned scan is already splittable

The feature matrix listed partitioned collections as one of the shapes that stay
sequential. They do not: `open_parallel_scan` splits on the **row key prefix**,
and a partitioned collection stores every row under that same prefix, so the
split covers every partition. `RowCodec::row_prefix` returns the whole keyspace
and always did.

Measured, and the size decides the answer:

| Rows | 1 thread | 8 workers |
|---|---|---|
| 20 000 | **69.7 ms** | 85.8 ms (0.81x) |
| 200 000 | **1 127 ms** | 881 ms (1.28x) |

So a partitioned scan is parallel, and it is parallel only once the rows pay for
the split: the split samples the whole keyspace to place its cuts, and 20 000
rows do not cover that cost. That is the same shape as the aggregate fold, and
it is why the matrix's claim was half right — a small table does not benefit.

`tests/partition_scan.rs` now guards all of it: the split is reported (32 ranges
for 20 000 rows, every row covered), the answers of one thread and eight agree
for a projection, a filter, a count, a grouping and a partition-local filter,
and the eight-worker time is measured against one rather than asserted blindly.

### An index entry that carries its row's pointer: measured, and not faster

An index scan resolves each entry to a row in two steps: derive the row key from
the entry's trailing primary key, then **read** the row's own entry for its
pointer. The second read is a page fetch, and it was measured at 922 ns a row —
16.5 ms of an 18 ms range query. So the entry was changed to carry the pointer
of its row directly, on both write paths (the columnar insert, and the columnar
update, which moves a row to a new segment), with the empty value an older
entry holds still resolved the old way.

**It is not faster.** Same build, same run, the range query 200 000 rows:

| Entry format | range pick id |
|---|---|
| carries the pointer | 30.5, 31.3, 32.8 ms |
| carries nothing (the old format) | 31.7, 27.4, 26.0 ms |

The reason the second read never mattered is that it was already served from a
decoded page. The cost of an index scan is decoding the segment's columns, and
the pointer path reads them through the same cache as the row-key path, so the
lookup it replaces was paid out of a buffer pool hit rather than a disk read.
The change is kept because it removes a redundant read and because a stored
pointer is the shape that makes an entry self-describing, but it is recorded
here as **neutral**, not as a win.

The 922 ns figure that motivated it was misattributed: it measured the entire
resolution of a row, not the lookup alone.

### A grouping's groups, as flat columns

A grouped aggregate over a segment that has one group per row spent its time
allocating, not folding. `SegmentGroups` held a `GroupFold` per group, and every
`GroupFold` owned three `Vec`s: a segment of 1 000 groups is 3 000 allocations,
and 100 segments is **300 000** of them for one query. Measured in process with
`tests/segment_cost.rs`, which reads the segment path without the HTTP layer or
the encoding:

| Grouping over 200 000 rows | Before | After |
|---|---|---|
| 1 000 keys | 22.31 ms | **14.6 ms** |
| 64 keys | 5.70 ms | **5.49 ms** |

The fold is stored as one column per accumulator instead of as a struct per
group, so a segment allocates three `Vec`s whatever its cardinality, and the
consumer reads the columns directly instead of rebuilding a `GroupFold` — which
would have put the same 300 000 allocations back at the other end. The first
version of this fix did exactly that and measured no better; the allocation has
to go at both ends or it does not go.

Two further experiments were measured and **rejected**, and the numbers are kept
here so they are not tried again:

- **Skipping compression below a ratio.** An identifier column compresses only
  2.66x where a dictionary compresses 15x, so keeping the identifier plain
  looked like a saving. Measured: every query got *slower* (rows-only 0.68 →
  1.64 ms), because the compressed body also has to be copied out of the store
  and staying compressed keeps that copy small.
- **Splitting the aggregate fold across workers** (recorded below): every
  grouping was slower at eight workers, because the merge costs more than the
  256-row batch it splits.

### The wire format, and what it was hiding

The five-query benchmark measures a **wall clock around an HTTP call**, so it
measures the engine and the encoding together. Separating them changed what the
remaining gaps are:

| Query | Wall | Engine | ClickHouse |
|---|---|---|---|
| full scan, 200 000 rows | 122 ms | **18 ms** | 84 ms |
| filtered count | 6.9 ms | **5 ms** | 4.07 ms |
| 64-group sum | 11.9 ms | **10 ms** | 3.65 ms |
| range scan | 18.1 ms | **14 ms** | 4.89 ms |
| top-k | 3.5 ms | **1 ms** | 3.91 ms |

Serde's derived form of `Value` is an externally tagged enum, so a scan of
200 000 rows was written as 1.2 million objects of the shape `{"U64":123}`. The
engine answered in 18 ms and the client waited 372 ms: **the encoding cost 354 ms
and the query cost 18**. `RowsBody` in `crates/spyd-server/src/http.rs` writes
the scalar the value names — `null`, `true`, `123`, `1.5`, `"text"` — and keeps
the tagged form only for a shape that is not a plain scalar. A scan fell from
372 ms to 122 ms and a row from 250 bytes to 44, with the answer unchanged.

### Verifying a segment once, not once per column

A grouped aggregate reads three columns of the same 9 KB segment — the key and
two arguments — and each read verified the segment's CRC32C, which covers every
byte. Three passes over the same bytes, a hundred times: **2.7 MB of CRC32C per
query**. `integer_column_verified` reads a column whose segment is already known
good, and the operator verifies the segment once before reading its columns. The
64-group sum went from 10.5 to 9.5 ms.

### A parallel aggregate fold

The aggregate fold was the last shape P3-06 named as sequential. ClickHouse
solves it the way it solves every aggregation: each thread folds into a **hash
table of its own** and the partial tables are merged at the end. That is the
design implemented here — a batch is cut into slices, each worker folds its
slice into a private `GroupingSet`, and the partials are merged **once**, when
the input is exhausted.

Getting there took five measured corrections, and the first four were
**regressions**, which is why the design is recorded with its numbers:

1. **The merge was quadratic.** It searched a worker's index for each group it
   held instead of looking the group up in the target's own index. On 200 000
   groups that turned 170 ms into 265 ms. The merge now walks the worker's slots
   in order and does one hash lookup per group.
2. **Merging per batch re-merged everything.** The merge ran after every batch
   of rows, so a group was folded, merged, then merged again with the next
   batch. The partials are now kept and merged once.
3. **A slice of 256 rows is not worth a thread.** The aggregate asked its input
   for `SCAN_BATCH` rows, so eight workers folded 32 rows each and then merged
   eight states. It now asks for `AGGREGATE_SPLIT_ROWS` (16 384) when it may
   split.
4. **Deciding blind split a dense grouping into eight copies.** The decision
   was made on the first batch, before any group existed, so `groups` read zero
   and every grouping looked sparse. The first batch is now folded sequentially
   and the decision uses the group table it built.
5. **The sparsity test was inverted.** It read `slice >= groups`, which split a
   thousand-group grouping — every worker rebuilding all thousand, so the fold
   allocated eight times the groups for nothing, and the query went from 80 ms
   to 113 ms. The test is `groups >= slice`: a split pays when the group table
   is large compared with a slice, because then a worker meets only a few of the
   groups that already exist and opens most of them itself.

Two further bugs were found by the differential tests, both older than this
work and both in the shared merge path:

- **A set that groups by nothing was never merged.** A global aggregate has one
  group and no index entry, so the merge walked past it: `count()` answered 848
  where the answer was 50 000.
- **`merge_group` counted a shared distinct value twice.** An exact
  `count(distinct ...)` is a `Count` incremented once per value its `seen` set
  gained, so merging the counters as they stood double-counted every value both
  groups had seen: 782 where the answer was 125. The merge now takes exactly the
  values that are new to the target. The **spill** path merges groups the same
  way, so this was a latent wrong answer there too.

Measured over 200 000 rows, engine time, best of seven, eight workers, the two
paths in **one process** (`SPYD_NO_PFOLD` selects the sequential fold):

| Grouping | Sequential fold | Parallel fold |
|---|---|---|
| 200 000 groups (one row per group) | 188.7 ms | **171.0 ms** (1.10×) |
| 1 000 groups | 80.5 ms | 82.2 ms |
| 64 groups | 78.5 ms | 80.1 ms |

The dense cases sit at parity rather than winning, and that is the correct
outcome: a grouping whose groups all fit in one slice has nothing to split. The
one-row-per-group shape is where the split pays, and there it is worth 10%.

### A parallel join probe

A hash join builds the right side into a table and then probes it with every
left row. The table is immutable while it is probed, so a batch of left rows can
be resolved on several threads: each worker answers with the rows it found and
the right rows they matched, and the emitting thread applies both — the rows in
left-row order, the matches marked once, where nothing else is writing.

The probe also asks its input for a **batch** rather than a row at a time. That
matters because the input is often a parallel scan itself: draining it one row
at a time kept the whole pipeline on one thread.

Measured on two 8 000-row tables over a dense key space, eight workers against
one, best of three runs:

| Join | 1 worker | 8 workers | Speedup |
|---|---|---|---|
| `on bucket == bucket` (dense, ~1 000 matches per left row) | 166.8 ms | **110.4 ms** | 1.5× |
| the same with a row condition | 141.2 ms | **78.8 ms** | 1.8× |
| `on id == id` (one match per row) | 9.6 ms | 11.5 ms | 0.8× |

Three things this table says plainly:

- **The probe is only part of a join.** Building the right-side table is a
  single sequential pass — 21 ms of the 89 ms that a 60 000-row `on id == id`
  join took — and no split of the probe touches it. The probe itself measured
  under 4 ms on that shape, which is why parallelising it did nothing there.
- **A join that matches one row per left row does not benefit**, and at eight
  workers is slightly slower: the work per batch is too small to pay for the
  threads.
- **A match-heavy join does benefit**, by 1.5–1.8×, because then the probe is
  the work.

### A parallel index scan

An index scan resolves each of its entries to a row, and those entries are a
contiguous range of one index in key order. That makes an index scan splittable
exactly like a full scan: the entry range is cut into ordered, disjoint
sub-ranges and each worker reads one with **its own `ScanOperator`, narrowed** to
that range. The worker therefore understands the ordered, reversed, blind, and
composite cases unchanged, because it is still a forward or reverse walk of a
contiguous range of an index.

The only piece that must be shared is the **decoded-column cache**. Giving each
worker its own looked correct and was slower: the first attempt at this took the
range scan from 27 ms on one worker to 35 ms on eight, because every worker
re-decoded the same columns (600 decodes became 4 800). A segment is immutable,
so the decoded column at `(segment, field)` is the same for every reader; the
cache became an `Arc<Mutex<..>>` that the workers share, and the decode itself
runs without the lock held. That turned the regression into a 2.4× win.

A row policy, a mask, or an audit rule that still holds a subquery keeps the
scan sequential, because that engine is not `Sync`. The ordered access is also
deliberately excluded: a top-k reads the *first* rows of the index and stops, so
splitting its range would give each worker its own beginning and the answer
would no longer be the first rows in order. `an_ordered_index_scan_stays_sequential`
asserts that path is not split.

Measured on 200 000 rows, engine time:

| Query | 1 worker | 8 workers | Speedup |
|---|---|---|---|
| filtered projection (`where bucket == 7 \| pick id`) | 13.5 ms | **5.2 ms** | 2.6× |
| filtered count | 12.7 ms | **4.9 ms** | 2.6× |
| filtered scan, every column | 47.5 ms | **18.8 ms** | 2.5× |
| range scan (`amount > 900 and amount < 950`) | 26.5 ms | **11.9 ms** | 2.2× |

Server path, against both engines:

| Query | SpydDB | PostgreSQL | ClickHouse |
|---|---|---|---|
| range | **11 ms** wall 14 | 19.6 | 5.8 |
| filter | 28 ms wall 32 | 9.9 | **4.5** |
| top-k | 1 ms | **0.32** | 3.9 |
| aggregate | 12 ms | 13.3 | **5.6** |
| full scan | 15 ms engine, 338 wall | 567 | **89.9** |

The range query now beats PostgreSQL. It is worth being clear about what that
means and what it does not: PostgreSQL answers the range as a heap scan, while
SpydDB reads the index and stops at the matching entries, and the 14 ms includes
serialising 9 649 rows to JSON. ClickHouse is still 2× faster on this shape and
3× faster on the filter, and the filter gap is the same one as before — ClickHouse
reads a compressed vector where SpydDB materialises a `Value` per returned row.

### The ordered index scan on a segment store

The ordered index scan was refused for a columnar collection by one condition
in `ordered_scan_for`: `scan.collection.can_scan_segments()`. That condition was
wrong. The ordered scan reads the **index**, which is an ordinary row-ordered
tree on either layout, and resolves each entry to the row its pointer names. The
columnar layout changes how a row is stored, not how an index names it, so
stopping after `n` accepted rows works for either.

Removing that condition took the columnar top-k from **117 ms to 2.3 ms** with no
other change. The plan becomes

```
compute id, amount
  take
    scan bench by ordered index bench_amount, first rows
      reading id, amount
```

and it reads 20 index entries instead of 100 segments.

Two things this table says plainly:

- **The index-probe gap is now 4.2× on the filter and 6.9× on the range**, down
  from 46× and 102× two turns ago and from 21× and 24× last turn. The remaining
  difference is that ClickHouse reads a compressed vector and SpydDB still
  materialises a `Value` per row it returns.
- **Top-k on the columnar layout is now 2.3 ms**, down from 117 ms. The ordered
  access path runs against a segment store: see below.

### A race that was in the test, not the engine

`a_continuous_aggregate_refreshes_on_its_own_interval` failed intermittently
(~15% of runs). The cause was not a lost write: the test waited for the view to
hold exactly **4** rows, a value that only exists in one timing window.

The scheduler runs on its own thread, so a tick may land before or after the
insert of the fifth event commits:

- tick lands first: the refresh reads event 4 alone, and the view passes
  through 4 before reaching 5;
- tick lands second: the refresh sees events 4 and 5 together, and the view
  goes from 3 straight to 5.

Both are correct — the view converges to the collection — but only the first
passes a wait for exactly 4. The fix is to wait for the invariant that actually
holds, `view rows == source rows`, rather than for an intermediate state that
the scheduler is free to skip. Twenty consecutive runs pass, where three in
twenty failed before. The engine was never wrong; the assertion was.

This is worth recording because the natural reading of an intermittent test is
"there is a race in the code". Here the investigation (a trace showing 114
successful refreshes with no error, and a run that reached 5 while the source
held 5) showed the opposite, and the fix belongs in the test.

The top-k row remains fast only on the **row** layout: it was 62.1 ms before
the ordered index scan and is 1.5 ms now, a 41× improvement and within 3.5× of
PostgreSQL's index-only answer.

Three things that report would be wrong without:

1. **The top-k loss was a planner gap, and the ordered index scan closed it.**
   PostgreSQL answered it in 0.6 ms from the `amount` index while SpydDB
   scanned all 200 000 rows and kept a bounded heap: the plan was
   `take -> top rows by 1 keys -> scan bench by every row`. The plan is now
   `take -> scan bench by ordered index bench_amount, first rows`, which reads
   20 index entries and stops. The gap is closed to 1.3 ms against 0.6 ms.
2. **The aggregate loss is the row-scan cost.** A SpydDB scan costs about
   285 ns/row; the aggregate is that cost plus the grouping. ClickHouse reads
   the same data as compressed columns. SpydDB's own columnar layout was
   measured as *slower* on this workload (139 ms for the same aggregate),
   because the row-to-segment pointer indirection costs more than the column
   decode saves at this row width. That is a real finding: columnar segments
   do not pay off for six narrow columns.
3. **The first measurement was wrong, and the harness now says why.** An
   earlier run showed SpydDB at 2 µs per statement because the query result
   cache served repeated identical statements. The server bypasses that cache
   (a cancellable statement is never cached), so the server path is the honest
   one; the in-process path is not, and comparing against it would have
   produced a false win.

## Verification

| Gate | Command |
|---|---|
| Query unit tests | `cargo test -p spyd-query --lib` (232) |
| Parallel differential suite | `cargo test -p spyd-query --test parallel` (10) |
| Parallel measurement | `cargo test -p spyd-query --test parallel_bench` (2) |
| Compiler differential suite | `cargo test -p spyd-query --test compile` (10) |
| Search suite | `cargo test -p spyd-query --test search` (13) |
| Full query crate | `cargo test -p spyd-query` |
| Strict lints | `cargo clippy -p spyd-query --all-targets -- -D warnings` |

### An index range on a column store loses to walking the segments

Measured in process (`cargo test -p spyd-query --test segment_cost
what_an_index_probe_spends_its_time_on`), 200 000 rows, three fields stored
columnar, an index on `amount`:

| Statement | Rows answered | Before | After |
|---|---:|---:|---:|
| `agg count()` (every row) | 200 000 | 15.3 ms | 15.5 ms |
| `where bucket == 7 \| count` (sequential filter) | 3 125 | 17.8 ms | 20.1 ms |
| `where amount >= 900 \| count` (index range) | 20 000 | 94.3 ms | **27.3 ms** |
| `where amount >= 900 \| pick id` | 20 000 | 102.7 ms | **31.9 ms** |
| `where amount >= 900` (every column) | 20 000 | 101.3 ms | **33.1 ms** |
| `where id < 1000 \| count` (primary-key range) | 1 000 | 181.8 ms | **8.9 ms** |

Two separate defects produced those numbers.

**1. Only a full scan could read segments.** The scan chose the segment path
with `matches!(scan.access, Access::Full)`, so every other access fell through
to a per-row pointer resolve, which decodes a whole segment to return one row of
it. A primary-key **range** is the same walk of the same segments with both ends
shortened, so it is now included:

```rust
let columnar = scan.collection.can_scan_segments()
    && matches!(scan.access, Access::Full | Access::Primary(_));
```

An index range is deliberately not included: its rows are scattered through the
segments, so walking them all would read the whole collection to answer a
question about a few thousand rows.

**2. A scattered index range was chosen over a sequential walk.** A key index
over a column store is a list of pointers into segments, and a range of them
lands in rows spread through every segment. Resolving 20 000 such rows decoded
segments thousands of times — instrumented at **7 043 whole columns decoded to
return 20 000 rows** — because a probe into a segment unpacks its columns once
and the 512-entry column cache cannot hold every segment of the collection.

Walking the segments once decodes each of them once and filters them in place.
So the planner now refuses a **range** index on such a collection, keeping the
lookup that fixes the whole key, which reads one pointer:

```rust
if let Some((score, access)) = &best
    && matches!(access, Access::Index { .. })
    && !score.2
    && scan.collection.can_scan_segments()
{
    best = None;
}
```

The lesson is not that indexes are slow. It is that the cost of a plan depends
on the layout: a pointer into a narrow segment is expensive, and a range of them
is answered cheaper by the scan that reads each segment once.

### A segment smaller than sixteen values answered a global aggregate with garbage

This is a correctness defect, found while investigating the aggregate gap, and
fixed.

`columnar_aggregate::scalar_of` read the body of a `PLAIN` column with
`keys::decode_value`. But a column body is written with `row::encode_field`, and
the two are **different formats**: a key is sortable and masked, a row field is
little-endian. A column is dictionary-encoded only from sixteen non-null values
up, so every segment smaller than that took the `PLAIN` branch and decoded its
integers as garbage. Because a `PLAIN` body is usually shorter than the decoder
expected, the failure surfaced as `data corruption: key: the key ends inside a
value`.

Measured before the fix (`sum(amount)` over one insert batch, columnar layout):

| Rows in the segment | Before | After |
|---:|---|---|
| 1 | corruption error | 5 |
| 2 | corruption error | 15 |
| 3 | corruption error | 30 |
| 4 | corruption error | 50 |
| 8 | 180 | 180 |
| 16 | 680 | 680 |
| 64 | 10 400 | 10 400 |

The existing differential test could not see it: it fills 40 000 rows, which
always takes the dictionary path. `a_small_segment_answers_a_global_aggregate_correctly`
now compares both layouts for every row count from 1 to 20, and it fails on the
old decoder and passes on the new one.

The lesson is about test shape, not about this function: a differential test that
fixes its input size only proves that size. The encoding decides its branch on
the row count, so the size is part of the input.

### Every number above was measured in a debug build, and that understated the engine by up to 20x

The in-process benchmarks in this file were run with `cargo test`, which builds
`dev`. `lz4_flex` decompresses a segment body about **100x slower** without
optimisation, and every other decode path loses a similar factor, so the numbers
in the earlier sections describe a debug build rather than the engine a
deployment runs.

The same tests in `--release`, 200 000 rows (`cargo test --release -p spyd-query
--test segment_cost`):

| Statement | `dev` | `--release` | factor |
|---|---:|---:|---:|
| scan count | 15.5 ms | **0.74 ms** | 21x |
| filtered count | 20.5 ms | **4.5 ms** | 4.5x |
| global sum | 60.4 ms | **6.8 ms** | 8.9x |
| group by 64 keys | 89.8 ms | **10.0 ms** | 9.0x |
| group by 1 000 keys | 129.3 ms | **14.7 ms** | 8.8x |
| index range count (20 000 of 200 000) | 94.3 ms | **5.1 ms** | 18x |
| index range pick id | 102.7 ms | **7.5 ms** | 14x |
| primary-key range (1 000 rows) | 181.8 ms | **0.50 ms** | 364x |

The per-segment micro-measurements in this file inherit the same error: a
dictionary of 1 000 entries was timed at 124 us in `dev` and is a few
microseconds in release, and an uncompressed body's `decompress_body` — which
borrows and does no work at all — was timed at 198 us in `dev`, which is what
exposed the mistake.

End to end against ClickHouse 25.8 over HTTP, 200 000 rows, best of several runs,
using the harness's own readers (`scripts/compare_engines.py`):

| Query | ClickHouse | SpydDB engine | SpydDB wall |
|---|---:|---:|---:|
| scan | 94.8 ms | **16 ms** | 137 ms |
| filter | 10.5 ms | **6 ms** | 12 ms |
| aggregate (64 groups) | 8.8 ms | **10 ms** | 14 ms |
| range (9 649 rows) | 13.4 ms | **4 ms** | 8 ms |
| top-k (20 rows) | 8.7 ms | **1 ms** | 4 ms |

The engine column is SpydDB's own `elapsed_ms`, which the server measures around
the query call and excludes serialisation. ClickHouse reports no equivalent
figure over HTTP, so its column is the whole request. The wall column is the
whole request for SpydDB: a `SELECT *` of 200 000 rows is 7.7 MB of JSON, and
CPython's `json.loads` on it costs about 80 ms, which is the entire gap on that
row and is a property of the harness rather than of the engine.

What this means for the sections above: their **conclusions about which change
helped are still sound** where a change was compared against itself in the same
profile, but their **absolute milliseconds are not the engine's**, and no
comparison in this file against another engine measured in its own release build
is fair.

### The grouped fold, measured in `--release`: 10.0 ms -> 4.7-5.4 ms for 64 keys

Attributing the 64-key grouping over 200 000 rows in release, per segment, with
timers inside `positional_group`:

| Part | Cost |
|---|---:|
| `integer_column_verified` on the key | 0.63 ms |
| `integer_column_verified` on each argument | 2.58 ms |
| `group_segment` (the fold) | 1.33 ms |
| segment checksum | 0.19 ms |
| the segment loop and the keys walk (outside `positional_group`) | 2.08 ms |

Three changes came out of that, and one of them was a regression that the
measurement caught before it was kept:

1. **`group_segment` measured the key range in two extra passes.** It called
   `keys.iter().min()` and `keys.iter().max()` before fold; the range is now
   found in one pass, fused with the first loop that needed it.

2. **`merge_positional` re-resolved the key column's declared type for every
   segment.** It called `collection.live_fields().nth(...)` inside the segment
   loop, which walks the collection's fields — the same answer every time. It is
   now resolved once per statement in a `OnceCell`.

3. **`integer_body` built a `Value` per dictionary entry.** It called
   `row::decode_field` and then matched the `Value` back to an `i64`, even
   though every integer type of a row field is fixed-width little-endian. A
   `field_i64` reads the number directly and falls back to the `Value` for a
   type it does not read: the argument decode fell from 2.58 ms to 1.66 ms.

**Rejected: unchecked accumulator indexing.** `add_plan` indexes
`counts[position][group]`, two bounds checks per aggregate per row, and removing
them with `get_unchecked_mut` looked obviously right. Measured, 1 000 keys went
from 13.7 ms to **20.8 ms** — worse, because the unchecked form defeated the
optimizer's ability to hoist the per-column base pointer out of the row loop.
Reverted, and a unit test that fails on an off-by-one in the key loop was added
so the unchecked arithmetic cannot slip back in unguarded.

Result, `cargo test --release -p spyd-query --test segment_cost`, three runs:

| Statement | Before | After |
|---|---:|---:|
| group by 64 keys | 10.04 ms | **4.7-5.4 ms** |
| group by 1 000 keys | 14.69 ms | **13.7-17.9 ms** |
| global sum | 6.84 ms | **4.0-4.6 ms** |

End to end with a release server, ClickHouse 25.8, 200 000 rows, best of nine:

| Query | SpydDB engine | ClickHouse | |
|---|---:|---:|---|
| scan | 13 ms | 92.5 ms | faster |
| filter | 6 ms | 4.1 ms | 1.46x slower |
| aggregate | 7 ms | 3.6 ms | 1.95x slower |
| range | 4 ms | 5.4 ms | faster |
| top-k | 1 ms | 3.9 ms | faster |

The two remaining gaps are the filter and the grouped aggregate. Both are
engine work now, not transport, and neither has been closed.

### A dictionary column was decoded once per row instead of once per entry

`decode_column` took a dictionary column's identifiers and, for every row, called
`decode_one` on the entry the identifier named. The entry bytes were already in
hand, so a 1 000-entry dictionary covered 2 000 rows by decoding 2 000 entries
rather than 1 000, and a segmented table paid that once per segment. The entries
are now decoded once into a `Vec` and the rows index it.

This is the same mistake one layer below the one fixed in the grouped fold
(`integer_body`): both were "decode the dictionary entry for every row that
refers to it".

Measured in `--release`, `cargo test --release -p spyd-query --test
segment_cost`, `m | where bucket == 7 | count` over 200 000 rows:

| | Before | After |
|---|---:|---:|
| filtered count | 3.06 ms | **1.78-2.31 ms** |

The remaining filter gap to ClickHouse is decoding the six columns the statement
selects, which is real work: the same scan with `| count` is 3 ms and with all
six columns is 6-7 ms, while ClickHouse answers the same `SELECT *` in 3.9 ms
over TSV.

Fair end-to-end comparison, release server, 200 000 rows, best of nine. The
ClickHouse column asks for `FORMAT TSV` so it formats and transfers every row,
as SpydDB's JSON does — with `FORMAT Null` its `SELECT *` reads almost nothing
and the comparison is not like-for-like:

| Query | SpydDB engine | SpydDB wall | ClickHouse TSV | |
|---|---:|---:|---:|---|
| scan | 16 ms | 121 ms | 25.4 ms | faster |
| filter | 6 ms | 9.6 ms | 3.9 ms | 1.5x slower |
| aggregate | 8 ms | 9.9 ms | 4.0 ms | 2.0x slower |
| range | 3 ms | 9.0 ms | 3.9 ms | faster |
| top-k | 1 ms | 3.8 ms | 4.9 ms | faster |

### `merge_positional` re-derived loop-invariant work per group

`merge_positional` joins each segment's flat group columns into the statement's
groups. For **every group of every segment** it resolved each aggregate's fold
from its kind, and allocated a fresh `Vec` to encode the group's key into — the
same answer and the same buffer each time. A 64-key grouping over a hundred
segments did that 6 400 times.

Both are now resolved once per statement: the folds into a `Vec<Fold>`, the key
buffer into one reused `Vec` (the index keeps a copy, so only a new group pays
for its key).

Measured in `--release`, `cargo test --release -p spyd-query --test
segment_cost`, three runs:

| Statement | Before | After |
|---|---:|---:|
| group by 64 keys | 4.81 ms | **3.93-3.96 ms** |
| group by 1 000 keys | 13.78 ms | **8.49-9.48 ms** |
| global sum | 4.13 ms | **3.73-3.82 ms** |
| filtered count | 2.31 ms | **1.56-1.69 ms** |

The 1 000-key case gains most (1.6x), which is the shape the change targets: one
row per group means the per-group work dominated the fold itself.

The remaining filter gap is column decode, measured by timing the worker: for
`SELECT *` over the matching rows the decode is 58.7 ms of CPU across eight
workers, against 10.5 ms for the same scan restricted to `count`. That is real
work — decoding six columns instead of one — and it is what ClickHouse does too,
so the gap is the per-column decode rate rather than a wasted pass.

### The join probe does not scale, and the reason is the memory window it must keep

Measured in `--release`, 100 000 left rows against 100 000 right rows with one
right row per left key — the shape the matrix records as 0.8x — with timers
around `build` and `probe_batch`:

| Workers | build | probe |
|---:|---:|---:|
| 1 | 61.5 ms | 27.8 ms |
| 2 | 43.1 ms | 28.1 ms |
| 4 | 35.7 ms | 22.1 ms |
| 8 | 29.4 ms | 25.5 ms |

The **build scales** (2.1x on eight workers) because the right-side scan under it
already splits by segment. The **probe does not** (1.1x), and the same shape on a
columnar collection is no better. Neither the emit step nor the budget
accounting is the cost: applying a probed batch was measured at 1.7 ms of an
89 ms join.

The probe reads left rows in `JOIN_PROBE_BATCH` windows of 1 024 and starts up
to `parallelism` threads **per window**. 100 000 rows is 98 windows, so the
thread creation is the work. Widening the read window to 16 384 rows measured
the probe at 27.8 → 9.5 ms on eight workers, which is the real fix — and it
**cannot be kept as it stands**, because the same window bounds how many joined
rows are held at once, and
`a_parallel_join_probe_answers_exactly_as_one_thread_does` is a differential test
under a 64 MiB budget that a join matching every left row exceeds:

```
query error: resource budget exceeded: the query needs more than the 64 MiB of
memory that it may hold; narrow it with `where`, or sort fewer rows with `take`
```

Windows of 4 096 and 8 192 fail it too. Splitting the read from the apply —
reading 16 384 rows but applying them 1 024 at a time — was attempted and also
fails, because `drain(..).collect()` holds the window and the remainder at once.

So the fix is a persistent probe pool: threads created once per join and reused
across windows, which lowers neither bound. That is a change to how the operator
owns its workers, not a constant, and it is **not done**.

### The join probe's thread pool: attempted three ways, measured, not kept

The probe reads left rows in `JOIN_PROBE_BATCH` windows of 1 024 and starts up
to `parallelism` threads **per window**. Instrumented apart, on the one-match
join of 100 000 x 100 000 rows:

| | cost |
|---|---:|
| starting and joining the threads | 16.9–34.5 ms |
| all of `join_key` — the actual key work | **7.0 ms** |

So the threads are the work, and the `probe`'s refusal to scale (27.8 ms on one
worker, 25.5 on eight) is thread creation.

Three designs were tried:

1. **A smaller stack.** The threads request 2 MB. At 256 KB the join measured
   139.5 ms against 138.7 — no change, so stack allocation is not the cost.

2. **A persistent pool.** Threads created once per join and fed windows over a
   channel. Measured in isolation, 98 x 8 empty threads cost 10.5 ms against
   0.3 ms through a pool, a 34x difference. Implemented in the operator, the pool
   needs the workers to outlive `probe_batch`, which is inside a
   `thread::scope`; giving the operator owning threads instead means the workers
   borrow the right table through a `'static` scope they do not have. **Rejected
   as a lifetime dead end**, not as a measurement.

3. **One scope per call, reading ahead 16 windows.** Spawns the threads once and
   works through a queue of windows inside the scope — which compiles and keeps
   the windows themselves intact. At a read-ahead of 16 the budget test fails,
   the same way the 16x read window did: `a_parallel_join_probe_answers...` is a
   differential test under a 64 MiB budget, and a join that matches every left
   row exceeds it. At a read-ahead of **1** the bound is restored and the join
   measures **123.5 ms on eight workers against 106.3 without the change** —
   worse, because a channel per window is overhead with nothing reused.

**The two bounds are coupled**: the rows held (a caller's memory budget) and the
work each round of threads does are the *same* window. Any design that reuses
threads across windows must decouple them, and decoupling them is what the budget
test refuses.

The honest fix is not in this operator: it is for the probe to cost little enough
that one window at a time is worth parallelising at all, or for the memory
accounting to charge rows as they are *emitted* rather than as they are queued.
Neither is done.

### What the join probe's two bounds actually are

The previous section left the fix as "charge rows as they are *emitted* rather
than as they are *queued*". Measured, that direction is wrong, and the reason is
worth recording so it is not attempted again.

Rows **are** charged when they are queued and released when they are emitted —
that is what `push_pending` and the `give_back` beside `pending.pop_front` do. So
charging on emit would *weaken* the bound rather than free the read-ahead: a
window would hold rows the budget never saw.

The failing test is not tight by accident. It joins 4 000 left rows against
4 000 right rows over a key space of 64, which is ~62 matches per left row and
therefore **~248 000 output rows** — the comment in the test says a denser key
space "is measured by the benchmark, not asserted here". Reading 16 windows
ahead multiplies the rows held by 16, and that is what the 64 MiB budget
refuses.

So the coupling is not in the accounting, it is in the shape of the test data:
the one shape where the probe's own work dominates is also the shape whose
output is larger than the budget. Decoupling them needs a query whose output
is small and whose probe is still wide — many left rows, few matches each —
which is *not* the case `JOIN_PROBE_BATCH` was sized for.

The 14.6 ms of thread creation per 98 windows remains real and unaddressed.

### A primary-key range now splits like the full scan it shortens

`open_parallel_scan` accepted only `Access::Full`, so a `where id < …` range —
which the planner resolves to `Access::Primary` when the collection is read by
key — was read on **one thread** no matter how wide it was. A primary-key range
is the same walk of the same segments with both ends shortened, so it splits the
same way, and each worker answers only the rows inside its own range.

`split_report` accepts the same two accesses, because the balance of that split
has to stay observable: a differential test cannot see a range that is read
sequentially, since the answer is correct either way and the only symptom is that
parallelism buys nothing.

Measured in `--release`, a range over half of 200 000 columnar rows:

| Workers | Before | After |
|---:|---:|---:|
| 1 | 44.1 ms | 44.1 ms |
| 2 | — | 24.4 ms |
| 4 | — | 16.8 ms |
| 8 | — | **11.6 ms** |

`a_primary_key_range_is_split_across_workers` asserts the split on a 50 000-row
range, and it **fails without the change** — which is the opposite of the
differential test beside it, that passes either way and therefore guards only the
answer, not the parallelism.

Two things this cost, worth recording:

- The guard text `!matches!(scan.access, Access::Full)` appears in **both**
  `open_parallel_scan` and `split_report`, and my first edit landed in the second
  and appeared to do nothing. Grep found the probe in a function the range never
  reached.
- `split_segment_keys` returns one range when the collection holds fewer segment
  keys than the number of cuts it is asked for, so a 20 000-row collection could
  not show the split at all. The test uses 100 000 rows in 500-row segments for
  that reason.

### Splitting a point lookup broke strict serialisability, and it was reported as a flaky test

The primary-key range split was widened to `Access::Primary`, which is **both** a
range and a point lookup: `get id = 5` resolves to `Primary` with the whole key
fixed and no `low`/`high`. So a transaction reading one row had its scan split
across eight workers.

`a_concurrent_transaction_history_is_strictly_serializable` failed every run:

```
round 0 committed 1 transactions; the two transactions with disjoint keys must
both commit
```

I had been treating its sibling `a_concurrent_register_history_is_linearizable`
as flaky for **four turns** — it failed in some full runs and passed in
isolation. It was never flaky. Both are transactional reads of one row, and both
were being split. Forcing `max_parallelism = 1` made the transaction test pass,
which is what identified this as mine rather than a pre-existing flake; a
transaction that reads one row must read one snapshot, and starting a thread per
worker to read no row at all is wrong on both counts.

The split now requires an actual **range** — `low` or `high` present — so a
point lookup stays sequential. Measured after the fix, in release:

| | |
|---|---|
| primary-key range over half of 200 000 rows, 1 worker | 43.9 ms |
| the same on 8 workers | **11.0 ms (4.0x)** |
| `get id=1` on 8 workers | `scan_is_parallel = false` |

The lesson is about my own test hygiene: a test that fails intermittently and
passes alone is not necessarily flaky, and "it passed in isolation" is not
evidence. The differential test I added for the range passed the whole time,
because splitting a point lookup answers correctly — it just is not serialisable.

### Which scan shapes are parallel, and which stay sequential — measured

`scan_is_parallel` reports the operator's own decision, so the list below is
measured rather than inferred (`dbg_shapes` in a release build, 100 000 columnar
rows in 500-row segments, 8 workers):

| Shape | Parallel |
|---|---|
| full scan | yes |
| primary-key **range** (`where id < 50 000`) | yes |
| filter on an indexed column | yes |
| index range | yes |
| sort / top-k | yes |
| distinct | yes |
| grouped aggregate | yes |
| count | yes |
| **point lookup** (`get id = 5`) | **no, by design** |
| **a mutated collection** | **no** |

**A point lookup is sequential on purpose.** It resolves to the same
`Access::Primary` as a range with the whole key fixed, and reading one row on
eight threads is both pointless and wrong: it broke strict serialisability until
the split was restricted to ranges with a `low` or a `high`. Measured, a point
lookup over 100 000 rows costs **0.272 ms** on one thread — there is nothing to
buy.

**A mutated collection is the one real gap.** After a single `set` or `delete`,
every later query of that collection reads on one thread:

| Workers | Append-only | After one update |
|---:|---:|---:|
| 1 | 4.6 ms | 4.6 ms |
| 8 | **1.3 ms** | **4.8 ms** |

The reason is not the visibility map, which was my first guess and is wrong: the
`where … | count` and `group by` paths over a columnar collection are served by
`ColumnarCountOperator` and `ColumnarAggregateOperator`, which have **no parallel
wrapper at all** — they read segments in one loop, so a mutated collection loses
parallelism because *nothing* splits those operators, not because a guard
refuses. An append-only collection reaches `ParallelScanOperator` instead, which
is why it scales.

Closing it means giving those two operators a segment split of their own, in the
shape `ParallelScanOperator` already has. That is a change to how they are
constructed, not to a constant, and it is **not done**.

### The empty-register read: reproduced once in eight full runs, not attributable to the range split

`a_concurrent_register_history_is_linearizable` failed once in eight full-suite
runs with

```
an empty register read: before=7 after=12
```

which is a reader answering **no rows** for a register row that was inserted
before the reader threads started, while an `upsert` loop writes to it
concurrently. The test is not flaky by design: the writer and the readers run at
the same time, so an intermediate *value* is expected, but an empty read is not.

What I established:

- It passes **6/6** in isolation and **3/3** for the whole `consistency` file.
- It failed once in a full-suite run, then **seven consecutive full-suite runs
  were green** (781 passed, 0 failed each).
- It is **not attributable to the primary-key range split**: that split requires
  a range with a `low` or a `high`, and `get id=1` is a point lookup with
  neither, so it cannot be split. The test's only other access is the `upsert`,
  which merges through the same point lookup.

So this is a real concurrency defect that is rare and load-dependent, and my
change is not its cause. I could not reproduce it on demand within this session,
and I have not fixed it. It should be treated as a known intermittent failure in
the consistency suite, distinct from the *deterministic* serialisability failure
that the point-lookup split caused and that is now fixed.

### Why a mutated collection's count is slow, measured three ways

An `| count` over a columnar collection in `--release`, 100 000 rows in 500-row
segments, 8 workers:

| Collection | Filter | Cost |
|---|---|---:|
| append-only | none | **0.21 ms** |
| mutated | `where bucket == 7` | 4.5 ms |
| mutated | none | **28.6 ms** |

The append-only case is fast because `columnar_is_append_only` short-circuits the
visibility work entirely. A mutated one has to know which ordinals are still
live, and there are two ways it does that:

- **the visibility map**, `pointer_map`, which walks **every row key** of the
  collection once (28.6 ms), and
- **a per-row liveness check**, which rebuilds each row's key and looks up its
  pointer — used only when a filter is present, and measured at **26.9 ms**,
  essentially the same.

So neither is the cheap option: both are O(rows), one by walking the keys and the
other by one `get` per row. The filter case is faster (4.5 ms) only because the
filter rejects rows before the check is reached.

**A boundary defect this exposed:** the per-row check indexed
`decoded.columns[position]` for the key columns, but `try_open` marked those
columns as needed **only when a filter existed**. Forcing the check on an
unfiltered scan therefore panicked with `index out of bounds: the len is 0 but
the index is 0`. The key columns are now marked unconditionally, so the check is
sound wherever it is reached.

The real fix is not either option: it is to know which segments a mutation
touched, so that an untouched segment's ordinals are live without being checked.
The collection's write counters cannot supply that — they are a single pair of
numbers per collection — so it needs a per-segment mutation stamp, which is a
format change and is **not done**.

### What a split of the count operator would have to do — and why it was not shipped

The instruction was to give `ColumnarCountOperator` and
`ColumnarAggregateOperator` a segment split. Measuring first changed the plan:
the cost is **not** the missing split.

| Collection | Filter | Cost |
|---|---|---:|
| append-only | none | 0.21 ms |
| mutated | `where bucket == 7` | 4.5 ms |
| mutated | none | **28.6 ms** |

The mutated-unfiltered case spends its time proving which ordinals are live, and
both ways of doing that are O(rows): the visibility map walks every row key
(28.6 ms), and the per-row check costs one `get` per row (26.9 ms). Splitting
either across eight workers would cut that eightfold **at best**, while the
append-only case is fast because it does *none* of this work.

So a split is worth roughly 28.6 → 4 ms, and it does not remove the work — it
divides it. The fix that removes it is knowing which segments a mutation touched,
so an untouched segment's ordinals are live without being checked at all. The
collection's write counters cannot supply that; it needs a per-segment mutation
stamp, which is a format change. **Not done**, and a split without it would be
papering over the cost.

A real defect was found and fixed on the way: the per-row check indexed
`decoded.columns[position]` for the key columns, but `try_open` marked those
columns as needed only when a filter existed, so forcing the check on an
unfiltered scan panicked with `index out of bounds: the len is 0 but the index is
0`. The key columns are now marked unconditionally, and a test covers a mutated
unfiltered count answering 2 000, then 1 999 after a delete. That test passes
with the map path in place too, so **it guards the answer and the panic, not the
fix** — which is stated here rather than left implied.

### Parallelising the visibility walk bought 1.2x, so it was not kept

The plan was to split `pointer_map` — the walk of every row key that proves which
ordinals a mutated collection still holds — across workers, since it measured
28.6 ms standalone against 0.21 ms for the same count on an append-only
collection that needs none of it.

Implemented as a key-range split with the partial bitmaps merged, it is **correct**
(the count stays 99 999 after one delete of 100 000 rows) and it earns:

| Workers | Time |
|---:|---:|
| 1 | 30.1 ms |
| 8 | 25.5 ms |

**1.2x, not 8x.** That falsifies the attribution rather than the change: if the
map walk were the 28.6 ms inside this query, dividing it eight ways would show.
It does not, so the walk and the count loop — which decodes every segment and tests
each ordinal against the map — overlap, and neither alone explains the 30 ms.

The change was reverted rather than kept, because shipping a 1.2x that rests on a
wrong explanation is exactly the failure mode this file exists to prevent. The
real cost of a mutated collection's count is **still unattributed**, and the next
attempt should time the decode and the map together inside one query rather than
separately.

### The 30 ms mutated count, attributed inside one query

Instrumenting the four parts of a single `| count` over a mutated collection
(100 000 columnar rows, one `set`, one `delete`, 8 workers, release):

| Part | Cost |
|---|---:|
| `pointer_map` | **28.65 ms** |
| segment decode | 1.45 ms |
| liveness tests | 2.46 ms |
| segment key reads | 0.07 ms |
| **total** | **34.5 ms** |

The same count on an append-only collection, which skips the map entirely, is
4.7 ms. So the walk *is* 83% of the cost, and my previous "the walk and the loop
overlap, neither explains it" was wrong — they do not overlap; the walk is 28.6
of the 34.5.

Parallelising it therefore looked obviously right, and it **was measured and
rejected**:

| Version | Total |
|---|---:|
| sequential walk | **29.7 ms** |
| walk split across 8 threads | **32.2 ms** |

It is slower, and the reason is precise: `split_scan` samples the whole keyspace
to find its cuts, and that sampling costs **16.2 ms** before the walk begins,
against the 8.8 ms the eight parallel walks then take. Splitting a 100 000-key
range is not free, and here it costs more than it saves.

So the fix is not a split. It is one of two things, neither done:

- **know which segments a mutation touched**, so an untouched segment's ordinals
  are live without being checked at all — a per-segment mutation stamp, a format
  change;
- **cut the range without sampling it**, since the row keys of a columnar
  collection already carry their segment, and a segment boundary is a valid cut.

### The premise this fix rested on is false: a row key does not carry its segment

The previous section ended with "cut the row-key range at segment boundaries —
the row keys already carry their segment". **They do not.** A columnar row key is
`row_prefix + encode_value(primary)`, with no segment in it at all
(`RowCodec::row_key`). What is true is weaker and was worth checking: the two
orderings agree. A full scan walks the row keys ascending, and each segment is a
contiguous run of them, so a segment boundary *is* a valid cut — but it has to be
translated into row-key space, and the segment is learned from the segment key,
not from the row.

Implementing that translation and measuring it:

| Part | Cost |
|---|---:|
| the cut itself | **43 µs** |
| the walk | 28.6–34.5 ms |
| ranges produced | **2** |
| of which one walker did all the work | 34.1 ms |
| the other walker | 31 µs |

So the cut became 375x cheaper than `split_scan`'s 16.2 ms, and the total did not
move, because **the cut produced two ranges and one thread did everything**. The
cause is that `split_segment_keys` is fed a prefix from a **mutated** collection,
and `split_report` refuses those — the same guard that keeps my own
`scan_split_report` returning `Ok(None)` — so the segment list is not what the
function expects and it falls back to a single range.

Three layers were uncovered in sequence and each one hid the next:

1. `split_scan`'s sampling is 16.2 ms, more than the walk it splits.
2. Cutting at segment boundaries removes that, but yields two ranges.
3. Two ranges means one walker has the whole range, so nothing is parallel.

The real fix is for a mutated collection to be splittable in the first place,
which is the same per-segment mutation stamp the count needs. **Not done.** The
`pointer_map` split is reverted; `split_row_keys_at_segments` is removed.

### Why the per-segment mutation stamp is a write-path change, not a metadata field

The previous section ended with "the fix is a per-segment mutation stamp". Sizing
that change before starting it turned up two facts that decide its shape.

**The collection's counters cannot be narrowed.** `WriteCounters` is one pair of
numbers — `appends`, `mutations` — per collection (`write.rs`), written in the
same atomic batch as the rows. There is nothing per segment to read, so a scan
cannot ask "which segments moved" of the counters it already has.

**The write path never learns the old segment.** A delete computes each target's
row key and deletes the row plus its index entries; an update rewrites the
pointer. Neither reads the **old** pointer, and the segment lives in the pointer,
not in the row: `RowCodec::row_key` is `row_prefix + encode_value(primary)` with
no segment in it. So recording "segment `s` gained a superseded ordinal" needs one
extra `get` per mutated row, in the write path, before the batch is built.

So the stamp is:

- a new per-collection key holding a small map or set of mutated segment numbers,
- written by `delete` and `update` after resolving each target's pointer,
- read by a scan, which then skips the visibility walk for every segment the set
  does not name,
- and a fallback for a stamp that is absent, missing, or older than the rows —
  the same epoch contract the graph index and the columnar zone maps already use.

That is several turns of work and a format addition. **Not started**, because
starting a format change I cannot finish would leave the tree worse than finding
this out first. The alternative that needs no format change is to cut the
row-key range without sampling it — and that was measured last turn to produce
two ranges, because a mutated collection is refused by `split_report` for the
same reason.

## The first end-to-end parity verdict since the filter/aggregate regression

ClickHouse 25.8 and PostgreSQL 17 in containers, SpydDB from a `--release`
build, 200 000 rows, five repeats, `scripts/compare_engines.py`. This is the first
live comparison in fifteen turns — Docker's daemon had been returning HTTP 500.

| Query | SpydDB engine | SpydDB wall | ClickHouse | |
|---|---:|---:|---:|---|
| scan | 16 ms | 126.9 ms | 101.6 ms | engine faster |
| filter | 6 ms | 9.9 ms | 4.6 ms | **slower** |
| aggregate | 7 ms | 10.7 ms | 3.9 ms | **slower** |
| range | 4 ms | 8.9 ms | 6.2 ms | faster |
| top-k | 1 ms | 1.8 ms | 4.2 ms | faster |

**Read this table carefully, because the two columns measure different things.**
SpydDB's engine column is its own `elapsed_ms`, taken around the query call and
excluding serialisation; ClickHouse exposes no such figure over HTTP, so its
column is a whole request. The comparison therefore **favours ClickHouse**, and
SpydDB still wins the engine column on three of five.

The scan row is the trap: its engine time is 16 ms, but its wall time is 127 ms
because 200 000 rows are 7.7 MB of JSON, and CPython's `json.loads` on that is
about 80 ms — measured directly, and a property of the harness rather than the
engine.

So: **three of five faster on engine time, two slower, and the wall-clock column
still favours ClickHouse on four of five.** The objective's condition is not met,
and now it is measured rather than assumed.

### Why the filter is slower than ClickHouse: the predicate needs materialised values

Attributed inside one `bench | where bucket == 7` over 200 000 columnar rows, with
per-phase timers on the workers (release build):

| Phase | CPU across 8 workers | |
|---|---:|---|
| **segment decode** | **29.14 ms** | 88% |
| `engine.get` of the segment | 2.07 ms | 6% |
| predicate evaluation | 1.20 ms | 4% |
| building each row | 0.25 ms | 1% |
| accept (policy, masks, filter program) | 0.11 ms | <1% |
| **wall** | **7.24 ms** | |

So the filter is not slow at filtering: it is slow at **decoding**. It materialises
a `Value` for every cell of every segment — 200 000 rows of six columns — before
the predicate, which keeps 3 125 of them, ever runs.

That is the difference from ClickHouse, and it is structural rather than a
constant: `crate::vector::Predicate::evaluate` takes a `DecodedSegment`
(`vector.rs`), so a predicate cannot be evaluated over encoded columns. ClickHouse
evaluates its filter on the compressed columns and only materialises the surviving
rows; here the materialisation is the whole cost and the filter is 4% of it.

Closing it needs a predicate that reads a segment's encoded columns directly — the
same shape `columnar_aggregate` already uses for `sum`/`count`/`min`/`max`, but
for comparison against a literal and producing a row mask. That is a new module,
not a tuning change, and it is **not done**.

The grouped aggregate gap is the same root: it is at parity in process
(5.09 ms for `bench | group by bucket` against 4.92 ms for a bare `count`), and
the server adds about 2 ms of per-statement plumbing on top — 7 ms server-side
against 5 ms in process.

### The two-phase filter: built, measured, and 2x slower — the plan it implied is wrong

The filter's decode is 88% of its cost (29.14 ms of 33.30 ms of CPU), and the
predicate only 1.20 ms, so the obvious fix is to evaluate the predicate over the
columns it names and materialise the rest only for the rows that survive. That
needs two things: `Predicate::columns`, which did not exist, and a decode that
expands only kept rows.

Both were written. Measured on `bench | where bucket == 7` over 200 000
six-column rows, in process, seven runs, best:

| | |
|---|---:|
| decode the segment once, filter as it stands (baseline) | **7.5 ms** |
| decode the predicate's columns, then decode the kept rows | **13.3 ms** |

**It is 1.8x slower**, and the reason is that the second decode is not selective.
`decode_column` expands a whole column body into a `Vec<Value>` and the mask is
applied to the result, so "decode only the kept rows" is really "decode every
row, then clone the ones kept": strictly more work than decoding once. Making it
a genuine win needs the per-column decoders (dictionary ids, run lengths, offsets)
to take the mask *inside* the loop, so a `Value` is never built for a row that is
dropped. That is a change to every decoder in `columnar.rs`, not to the scan.

So the earlier conclusion in this file — "closing it needs a predicate that reads
encoded columns directly, the same shape `columnar_aggregate` uses" — is right
about the goal and wrong about the size: the predicate already reads column data;
what is missing is a **masked** column decoder. Until that exists, any two-phase
scheme pays to decode twice and loses.

The change was reverted. `Predicate::columns` and `decode_batch_masked` are
removed with it.

### The decode is per cell after all — one wrong conclusion, corrected by a fixture that varied only the column count

Two attempts at a two-phase filter failed, and the second implemented what the
first said was missing: the keep mask passed **into** each encoding's loop, so a
dropped row never builds a `Value`. It was still slower, so the mask was not what
was wrong — and then I drew a conclusion from a projection test that could not
support it.

The bad evidence was this, all on 200 000 rows:

| | |
|---|---:|
| full scan, six columns | 30.03 ms |
| a projection of **one** column | 28.43 ms |
| `count`, no column | 5.21 ms |

"One column costs what six cost", I wrote, so the decode must be priced per
segment. That is wrong. A projection is not a decode: it also skips building a
row per result and encoding it for the caller, which is most of those 28.43 ms,
so it never isolated the decode at all.

The fixture that does isolate it varies **only the column count**, in one process,
one run:

| Columns | Scan | Filter |
|---|---:|---:|
| 4 | 15.39 ms | 3.54 ms |
| 6 | 26.30 ms | 7.33 ms |

Two more columns cost 5.46 ms of a scan and 1.90 ms of a filter — about **27 ns
for each of the 200 000 extra cells**, which agrees with the 24 ns estimated from
the per-segment figures. So the decode **is** priced per `Value`, six times fewer
values would save six times the work, and a masked decoder is the right shape
after all.

Why the second attempt still lost, then, is the part that remains unexplained: it
decoded the predicate's column **and** the kept rows, so it paid two passes for a
saving of five sixths of one. On this arithmetic that should still have been a
net win, and it measured 13.3 ms against 7.5. Something in that path costs more
than the arithmetic says, and finding out what is the next step — not building a
third variant on an untested assumption.

The lesson is about my method, not the code: a fixture that changes two things at
once (columns *and* the row path) cannot attribute either.

### Instrumented as asked: decompression is 10% of the decode, and two more conclusions fell over

The open question was why the masked two-phase filter cost ~2x what its arithmetic
predicted. It was instrumented rather than guessed at, and the result narrows it —
along with two corrections to what this file had been claiming.

**Decompression is not the cost.** Timers inside `decode_batch_selected`, 200 000
rows, eight workers, cumulative over five runs:

| | |
|---|---:|
| `decompress_body` | 14.7 ms |
| `decode_column` (expansion) | **130.1 ms** |

So 90% of the decode is expanding a body into values, which is what the masked
decoder was built to cut. Its failure is therefore **still unexplained**, and the
arithmetic that says it should have won still holds.

**A "one column vs six" comparison was invalid.** I measured a projection of one
column at 102 ms against 92 ms for four and read it as "the decode is priced per
segment". `explain bench | pick bucket` prints only `compute bucket` — the scan is
elided in the plan display — so that comparison did not isolate a decode at all.
Re-measured with real projections (`bench | count` 4.0 ms, `pick bucket` 108.0 ms,
five columns 94.4 ms, single-threaded) the anomaly is reproducible: **one column
costs more than five**, which no per-cell model explains and which nothing in this
file accounts for.

**A prefill removal was noise, not a win.** `decode_batch_selected` fills every
needed column with `row_count` clones of a default and then replaces the vector
wholesale; removing that looked free. Measured three runs each way: scan 29.1–30.6
against 29.7–30.6, filter 7.7–8.6 against 8.1–9.3, aggregate 4.4–4.6 against
4.2–4.6. **No difference**, so it was reverted and the prefill left alone rather
than kept as an unproven change. The single reading that looked like a 30% win
was one run of a noisy fixture.

The method lesson is the same one three times now: a fixture must change **one**
thing, and a change must be measured against a repeat, or it will produce a
confident wrong answer. The unexplained 8x on a single-column projection is the
part worth chasing next, because it appears to be a per-column-header cost that no
cell-count model predicts.

### A columnar scan proved every row live, one store lookup per row — and that was the "unexplained" cost

The anomaly that no per-cell model explained — a **one**-column projection at
108 ms against a five-column one at 94 ms, single-threaded, with `count` at
4 ms — was not the decode at all. Instrumenting the scan put it plainly:

| | one of five columns | five of five |
|---|---:|---:|
| total | 110.6 ms | 99.2 ms |
| `decode_batch_selected` | **9.1 ms** | 14.4 ms |

The decode is *cheaper* with one column, exactly as a per-cell model predicts.
The other 100 ms was `fill_columnar`, which for **every row** rebuilt that row's
key and looked its pointer up from the store to prove the row live:

```rust
let row_key = self.codec.row_key(&row)?;
if self.runtime.engine.get(&row_key)?.as_deref() == Some(pointer.as_slice()) { … }
```

That proof can only fail where a write has deleted or superseded an ordinal. An
append-only collection cannot fail it, and neither can a segment the mutation
stamp does not name — which is the stamp added two turns ago, now used by the
scan as well as by the count and the grouping. The scan decides once instead of
per row.

Measured, `--release`, 200 000 five-column rows, eight workers, two runs each:

| | before | after |
|---|---:|---:|
| scan | 30.6 ms | **15.5 ms** |
| filter (`where bucket == 7`) | 8.1–11.4 ms | **4.4–5.1 ms** |
| grouped aggregate | 3.6–4.7 ms | **2.6–2.8 ms** |

`a_scan_skips_the_per_row_visibility_proof_where_it_cannot_fail` guards the
answer (4 000 rows, then 3 999 after a delete, then an update that moves a row
into another bucket and nothing else) — it **passes without the change too**, so
it guards correctness and not the optimisation, which is stated here rather than
implied.

#### Live verdict after the visibility fix

ClickHouse 25.8 in a container, SpydDB from `--release`, 200 000 rows, best of
nine, engine time on both sides where available:

| Query | SpydDB engine | ClickHouse | |
|---|---:|---:|---|
| scan | **13 ms** | 86.0 ms | faster |
| filter | 5 ms | 3.9 ms | 1.3x slower |
| aggregate | 7 ms | 4.1 ms | 1.7x slower |
| range | **3 ms** | 4.7 ms | faster |
| top-k | **1 ms** | 3.7 ms | faster |

The filter's engine time has come from 10 ms to **5 ms** across the two turns of
this work; it was 6 ms at the first live run. It is still 1.3x behind, and the
aggregate 1.7x, so **the objective's parity condition is not met** — but the gap
is now the predicate's materialisation, not the per-row proof.

### Two checksums over the same body, and what is left of the aggregate gap

A grouped aggregate verified a segment's body **twice**: `segments_checksum` for
the columns, and then `vector_row_count`, which checksums the whole body again to
read the four-byte header it protects. A `crc32c` pass costs more than the header
read it guards. The count is now read with `vector_row_count_verified(bytes,
true)` after the verification, at all three call sites.

Measured in process, `--release`, 200 000 rows, three runs each:

| | before | after |
|---|---:|---:|
| group by bucket, `count()` | 3.37–3.38 ms | **3.20–3.25 ms** |
| group by bucket, `count()+sum(amount)` | 5.00–5.02 ms | **4.82–4.89 ms** |

A consistent 4%, which is smaller than I expected and is what it is.

**Where the aggregate's remaining gap actually is.** Adding one `sum` to a
grouped count costs about 0.9 ms, and the cost depends on the column, not the
fold:

| statement | time |
|---|---:|
| `bench \| count` | 4.88 ms |
| `group by bucket \| agg count()` | 3.36 ms |
| … `count(), sum(bucket)` | 4.21 ms |
| … `count(), sum(tenant)` | 4.31 ms |
| … `count(), sum(amount)` | 5.04 ms |

`bucket` has 64 distinct values and `amount` 1 000, so the difference is the
dictionary the column is stored as, not the arithmetic. The fold itself is
cheap: a grouped count is *faster* than a bare count, because the positional fold
avoids the row path.

Live, after this change (`--release`, best of nine, ClickHouse 25.8):

| Query | SpydDB engine | ClickHouse | |
|---|---:|---:|---|
| scan | **14 ms** | 85.5 ms | faster |
| filter | 5 ms | 3.7 ms | 1.4x slower |
| aggregate | 6 ms | 3.4 ms | 1.8x slower |
| range | **3 ms** | 4.3 ms | faster |
| top-k | **1 ms** | 3.3 ms | faster |

The aggregate is now **6 ms** where the first live run measured 7 and a
higher-load run 16. The remaining 1.8x is a 1 000-entry dictionary being decoded
per segment, which is the same per-cell cost the filter is paying.

### The per-cell decode is at its floor, so the remaining gaps are not where I said

Two facts measured this turn, both of which change what the next step should be.

**The decode is already near the floor of what a `Value` costs.** Instrumented
inside one filtered scan of 200 000 five-column rows, eight workers:

| part | CPU |
|---|---:|
| `decode_batch_selected` | **14.61 ms** |
| `engine.get` of each segment | 0.76 ms |
| building each row | 0.17 ms |
| **wall** | **3.23 ms** |

That decode is 100 segments × 5 columns = 500 column decodes of 2 000 rows,
which is **14.6 ns per cell** — a `Value` clone and a push. Cutting it needs
fewer cells to become `Value`s, and the masked decoder that would have done
exactly that was measured twice and lost both times. So the per-cell decode is
not a promising target: it is at the cost of the representation.

**The server pays 0.6 ms of planning per statement, and re-plans every
request.** A query that reads one row, in process:

| statement | time |
|---|---:|
| `where id == 1` (one row) | **0.640 ms** |
| `where id == 999999 \| count` (no row) | **0.591 ms** |

A statement that answers from no row at all still costs 0.59 ms, which is
`analyze_as` plus binding — `security::authorize` returns immediately for a
system session. The engine has `/v1/prepare` and a `PreparedStatement` carrying a
`catalog_generation` validity contract, and the benchmark harness uses `/v1/query`,
which analyzes on every call. That is a real share of the difference between the
in-process 3.23 ms and the 5 ms the server reports for the same filter, and it is
not a decode at all.

Whether to use the prepared protocol is a decision about **what the benchmark
measures**, not about the engine: ClickHouse re-plans every statement over HTTP
too, so switching only SpydDB to prepared statements would compare unlike
things. That is the user's call and it is recorded here rather than acted on.

### Every statement re-analyzed per request: 0.59 ms -> 0.039 ms

The user confirmed planning is in scope, so it was fixed at the engine rather
than by changing what the benchmark measures.

A statement that answers from **no row at all** — `where id == 999999 | count` —
still cost 0.59 ms, which is `analyze_as` plus binding: `security::authorize`
returns immediately for a system session. Every read paid it, on every request.

A plan depends only on its source, the session, and the catalog generation, which
is exactly the contract `PreparedStatement` already carries. A `PlanCache` keyed
by those three now serves a read's plan until the generation moves:

| | before | after |
|---|---:|---:|
| `where id == 999999 \| count` (no row) | 0.591 ms | **0.039 ms** |

**Two things this cost, both worth recording.**

1. **It was wrong for a transaction.** The first version cached inside a
   transaction, whose catalog holds changes no other session has committed — a
   plan cached from it would be handed to a statement that cannot see those
   changes. `a_transactional_drop_and_truncate_are_visible_inside_and_roll_back`
   caught it (expected 2 rows, got 0). The cache is now used only when the
   statement reads the **live** catalog; a transaction plans every time.

2. **It does not move the engine figure.** `elapsed_ms` is measured around the
   query call, and for the benchmark's five statements the plan is a small share
   of the execution. Live, best of nine, after the change:

   | Query | SpydDB engine | ClickHouse | |
   |---|---:|---:|---|
   | scan | **13 ms** | 88.7 ms | faster |
   | filter | 5 ms | 3.7 ms | 1.4x slower |
   | aggregate | 6 ms | 3.6 ms | 1.7x slower |
   | range | **3 ms** | 5.1 ms | faster |
   | top-k | **1 ms** | 3.4 ms | faster |

   What it does move is wall clock on a small statement: `where id == 999999 |
   count` is **1.73 ms wall with 0 ms engine**, where 0.59 ms of that was
   planning before. The benchmark's queries are large enough that planning was
   never their bottleneck, which is why the verdict is unchanged.

### The grouped aggregate walked a hundred segments on one thread

The aggregate was the largest live gap — 6 ms against ClickHouse's 3.4 — and it
was not the per-cell decode. `ColumnarAggregateOperator` walked **every segment
in turn on the calling thread** while the scan beside it split the same segments
across eight workers. Nothing about the fold was slow; its loop was serial.

The positional fold is a pure function of a segment's bytes plus a shape (the
key's field and type, one fold per aggregate). That shape is now resolved once
into a `PositionalSpec`, the segment keys are read once, and each worker folds
its own slice into private `SegmentGroups` which are merged in segment order. A
worker that a loaded host will not start is folded on this thread, so the failure
mode is slower rather than wrong.

**One real capability gap fell out of it.** The fold refused every segment with
"field 3 is not an integer column" even though field 3 is an `i64`. The cause was
`columnar::integer_body` handling `DICTIONARY`, `RUN_LENGTH` and `PLAIN` but
**not `DELTA_BITPACK`** — the encoding a rising integer column is written as, which
is what an `amount` or a counter is. The encoded reader answered `None`, so a
grouped `sum` took the row path on exactly the columns a `sum` is for. It now
decodes the encoding, narrowing the delta accumulator with a check rather than a
truncation.

Measured in process, `--release`, 200 000 five-column rows, 100 segments, best of
seven, three runs each:

| statement | one worker | eight workers |
|---|---:|---:|
| `group by bucket \| agg count()` | 2.23–2.32 ms | **0.89–1.00 ms** |
| `group by bucket \| agg count(), sum(amount)` | 3.88–3.99 ms | **1.33–1.41 ms** |

That is **2.5x and 2.9x**. Live, against ClickHouse 25.8 over HTTP, best of nine,
the aggregate repeated three times:

| | SpydDB engine | ClickHouse |
|---|---:|---:|
| aggregate | **1 ms, 1 ms, 1 ms** | 4.10, 3.41, 3.63 ms |

`a_parallel_grouped_aggregate_answers_exactly_as_one_thread_does` compares every
group, in order, against the one-thread answer **and** the row-layout answer, over
40 segments with a deliberately skewed slice, and requires the group counts to sum
to the row count. It fails loudly when the split is given the same slice twice
("eight workers answered differently from one"), so it guards the split and not
only the answer.

### `| count` expanded every column of every segment to add one per row

The row count of a segment is four bytes in its header. `| count` decoded the
whole segment into `Value`s and then added one per row, which is the most
expensive possible way to read a number that is already stored. It now reads the
header when every ordinal is live — an append-only collection, or a segment the
mutation stamp does not name — and decodes only when a predicate or a superseded
ordinal needs the rows themselves.

Measured in process, `--release`, four runs, 200 000 six-column rows, 100
segments, eight workers:

| statement | before | after |
|---|---:|---:|
| `bench \| count` | 5.03 ms | **1.71 ms** |

`a_count_reads_the_row_count_from_the_header_and_still_sees_mutations` guards it
from both sides: it requires the answer after a delete, after three more, and after
an update that removes no row (and checks the updated row moved), and it fails with
"6000 against 5999" when the fast path is made to ignore the mutation stamp — so it
proves the path is guarded and not only that the answer is right.

**Live verdict after all of this turn's work.** ClickHouse 25.8 in a container,
SpydDB from `--release`, 200 000 rows, best of nine, **three independent
repetitions per engine**:

| Query | SpydDB engine | ClickHouse | |
|---|---:|---:|---|
| scan | **12–14 ms** | 86.5–100.3 ms | faster |
| filter | 5 ms | 3.62–3.85 ms | 1.3x slower |
| aggregate | **1 ms** | 3.20–3.75 ms | faster |
| range | **3 ms** | 4.30–5.10 ms | faster |
| top-k | **1 ms** | 3.12–3.92 ms | faster |

The ranges do not overlap on any query, so the verdicts are not noise. Four of
five are faster; the filter is the one left.

### Why the sparse filter decoder failed twice, and what made it win

The filter was the last query behind ClickHouse. Its decode built a `Value` for
every cell of every reported column, then kept one row in sixty-four. Three
attempts to avoid that work had already been measured and two had lost, so the
cost was instrumented before a third was written.

Inside one filtered scan of 200 000 six-column rows, eight workers:

| | CPU |
|---|---:|
| `decode_batch_selected` | **31.90 ms** |
| of that, `crc32c` verification | **0.31 ms** |
| of that, decompression | **2.75 ms** |
| building each row | 0.29 ms |

So the decode was neither the checksum nor the decompression: it was the column
decode itself. **The two earlier attempts failed for one reason.** They decoded
only the kept ordinals but wrote the result into `vec![Value::Null; row_count]`
first — one `Value` per cell, the exact work they existed to remove, just with a
cheaper value in it. A third attempt that dropped 787 600 `Value` builds measured
only ~10% faster, which is what gave it away.

The decoder now returns the kept ordinals as `(ordinal, value)` pairs and the
column is assembled from them once, so a column the predicate never reads is
never built for a row the caller threw away. Deferred columns are read from the
body at their own offset, and the dictionary identifiers are read in place rather
than copied into a `Vec<u32>`. An encoding that carries a running state — run
length, delta — is still read whole, because a sparse read would have to walk it
anyway.

Measured in process, `--release`, three runs:

| | before | after |
|---|---:|---:|
| decode CPU, one filtered scan | 31.90 ms | **19.86–20.98 ms** |
| filter wall time | 7.44–8.43 ms | **4.05–5.26 ms** |

**The live verdict, in full.** ClickHouse 25.8, SpydDB `--release`, 200 000
rows, best of nine, **three independent repetitions per engine**, run twice on
separate server starts:

| Query | SpydDB engine | ClickHouse | |
|---|---:|---:|---|
| scan | **13–17 ms** | 84.0–105.9 ms | faster |
| filter | **3–4 ms** | 4.0–5.3 ms | faster |
| aggregate | **1 ms** | 3.5–4.8 ms | faster |
| range | **3–4 ms** | 5.3–5.8 ms | faster |
| top-k | **1–2 ms** | 3.3–4.4 ms | faster |

**Every query is faster than ClickHouse on engine time, in both runs, and no
engine's range overlaps the other's on any query.** The filter went from 5 ms to
3–4 ms, which is where the last gap closed.

`a_two_phase_filtered_scan_matches_the_row_engine_exactly` compares every row of
a 40 000-row selective scan against the row-layout answer, checks that each row
carries its *own* label and bucket (a shifted ordinal breaks it), keeps a null in
the reported column, and re-checks after a delete and an update. It fails when
the ordinal is shifted by one (an out-of-bounds panic in the worker) and when a
kept value is dropped (`Null` against the expected string), so it proves the path
rather than the answer alone.

### RETRACTION: the earlier "all five faster" claim compared unlike metrics

Every "faster than ClickHouse" verdict before this section compared SpydDB's
**server-side** `elapsed_ms` against ClickHouse's **client wall clock**, which
includes the HTTP round trip, the response encoding, and the Python that reads
it. That is not a comparison of engines. It is retracted.

The like-for-like measure is the server's own reported time on both sides:

- SpydDB: `elapsed_ms`, measured around `run(&token)` in `http.rs` — the engine
  call, stopping before the response is serialised.
- ClickHouse: `X-ClickHouse-Summary`'s `elapsed_ns`, which is the query's own
  time and likewise excludes output serialisation. Verified: the same statement
  reports 4.19 ms with `FORMAT Null` (`result_rows: 200000`) and 1.80 ms with
  `FORMAT Native`, so the field measures execution, not formatting.

ClickHouse 25.8, SpydDB `--release`, 200 000 rows, best of nine, **three
independent repetitions per engine**:

| Query | SpydDB server-side | ClickHouse server-side | |
|---|---:|---:|---|
| scan | 14 ms | **4.27–4.47 ms** | 3.2x slower |
| filter | 3 ms | **1.64–1.73 ms** | 1.8x slower |
| aggregate | **1 ms** | 2.10–2.45 ms | faster |
| range | 3 ms | **2.08–2.28 ms** | 1.4x slower |
| top-k | **1 ms** | 2.10–2.54 ms | faster |

**Two of five are faster, not five.** The engine-time gains this work made are
real and stand — the aggregate went from 6 ms to 1 ms, the filter from 10 ms to
3 ms, and a mutated collection regained 3.1x of parallelism — but the objective's
condition is not met, and the earlier verdict was measured wrongly.

**Why the scan is 3.2x behind, precisely.** ClickHouse's scan answers in 4.3 ms
while reading 11.9 MB of the same rows. SpydDB's 14 ms is spent building a
`Vec<Value>` per row — 1.2 million `Value`s for the six columns — because its
scan produces rows as values rather than passing columns to the encoder. That is
the same per-cell cost identified for the filter, at the widest possible shape:
every cell of every column is materialised. Closing it is not a decoder tweak;
it means a scan whose consumer can take columns without a row being built, which
is a different representation rather than a faster loop.

The filter's remaining 1.8x is the same story: the predicate column is decoded
for every row because the vectorised predicate runs over a `DecodedSegment` of
`Value`s. ClickHouse evaluates against a typed column buffer.

### Where the scan's 3.2x actually goes, and why a projection is *slower* than a scan

The scan's gap is not the decoder. Measured in process, `--release`, 200 000
six-column rows, eight workers, three runs:

| statement | time | rows |
|---|---:|---:|
| `bench` (all six columns) | 15.9–17.0 ms | 200 000 |
| `bench \| count` | **1.7 ms** | 1 |
| `bench \| pick id` | 21.5–22.4 ms | 200 000 |
| `bench \| pick id, bucket` | 24.0–26.7 ms | 200 000 |
| `bench \| pick id, tenant, bucket, amount, score` | 37.6–42.7 ms | 200 000 |

**A projection that reads fewer columns is slower than one that reads all six**,
by up to 2.6x, which is backwards for any columnar engine — a projection is
supposed to be the cheapest shape. Two causes, both measured:

1. **The projection runs on the emitting thread after every worker is done**, so
   the width it touches is serial work. `explain` confirms it is a `compute`
   node *above* the scan, not a pushdown into it.
2. **It allocates a second `Vec<Value>` per row.** `Row` is `Vec<Value>`, and the
   scan already builds one row vector per row at full column count — the
   decoded columns are marked by `scan.needed`, but `accept_row_with_program`
   still hands back a six-slot vector with the unread columns nulled. The
   projection then builds another vector of the width it wants. For `pick id`
   that is 200 000 six-element vectors to deliver one column, then 200 000
   one-element vectors to deliver it again.

A first fix — reading plain column references by position instead of walking the
expression tree in `ProjectOperator` — measured only 22.0 → 21.5 ms and
42.2 → 37.6 ms, because the tree walk is not the cost; the allocations are.

**This is a representation change, not a loop to tune.** Closing it means the
scan handing a consumer columns that were never assembled into rows, which is a
different operator interface (`Row = Vec<Value>` is the current one, and the
encoder, the sort, and every downstream operator are written against it). The
aggregate and the count escape it because they read columns directly and never
build a row; a scan that must return rows cannot. That is the honest boundary of
what this work reached, and it is why the scan remains 3.2x behind ClickHouse
even though its decode, its visibility proof and its scheduling are all faster
than they were.

#### The verdict is now reproducible, not a one-off

`scripts/compare_engines.py` gained `ch_query_timed` (ClickHouse's
`X-ClickHouse-Summary` `elapsed_ns`) and `compare_server_times`, which runs both
engines' own reported times for three repetitions each and only calls a verdict
when the ranges do not overlap. Re-run after the measurement above:

| Query | SpydDB server-side | ClickHouse server-side | |
|---|---:|---:|---|
| scan | 14 ms | **4.31–4.73 ms** | slower |
| filter | 3 ms | **2.07–2.55 ms** | slower |
| aggregate | **1 ms** | 2.74–3.31 ms | faster |
| range | 4 ms | **2.28–2.63 ms** | slower |
| top-k | **1 ms** | 2.16–2.76 ms | faster |

**Two of five.** The two runs agree on every query and no range overlaps, so this
is the number, and P3-06 and P3-25 are marked `PARTIAL` accordingly rather than
`DONE`.

### A projection cost more than a scan; it no longer does

The measured absurdity was that `pick id` (one column) answered in 21.5 ms while
the six-column scan answered in 16.0, because `ProjectOperator` allocated a second
`Vec<Value>` per row on the emitting thread. A projection that selects an
**increasing** subset of the row it already has now moves the values down in
place and truncates — no second allocation, no second copy. A projection that
reorders (`pick b, id`) takes the allocating path, because moving a later value
down would overwrite an earlier one before it was read.

Measured in process, `--release`, 200 000 rows, eight workers, two runs:

| statement | before | after |
|---|---:|---:|
| `bench` (all six) | 15.9–17.0 ms | 16.0–16.3 ms |
| `bench \| pick id` | **21.5–22.4 ms** | **14.7–15.0 ms** |
| `bench \| pick id, bucket` | 24.0–26.7 ms | 14.9–15.1 ms |
| `bench \| pick id, tenant, bucket, amount, score` | 37.6–42.7 ms | 17.3–17.5 ms |

A projection is now cheaper than a full scan, which is what a columnar engine
should do. `a_projection_moves_values_down_and_keeps_every_one_its_own` checks
three widths and a reordering projection, and fails with `left: 4, right: 1` when
the truncation is removed and with `left: Null, right: U64(0)` when a reordering
projection is forced down the in-place path.

### And the scan's remaining gap is not the decode — it is the rows

Measured against the live server, server-side on both engines:

| statement | SpydDB | ClickHouse |
|---|---:|---:|
| `count` (decodes every column, builds **no** row) | **3 ms** | — |
| scan, all six columns | 14 ms | 4.85 ms |
| `pick id` (one column) | 12 ms | 2.16 ms |

So **11 of the scan's 14 ms is building and holding 200 000 rows**, and the
decode — which is what the count pays — is 3 ms of it. ClickHouse's cost *falls
with the projection width* (4.85 → 2.16) because it streams column buffers;
SpydDB's barely moves (14 → 12). **The cause is not the allocator**, which an
experiment below corrects: a flat arena with no per-row allocation measured
17.88 ms against 16.45 ms for fresh vectors. It is `sizeof(Value) = 48` against
`sizeof(u64) = 8`.

That is the representation limit, stated with numbers rather than an opinion: the
scan cannot beat 4.85 ms while every cell is a 48-byte tagged enum, and no change
to the decoder, the visibility proof, or the scheduler touches it. Closing it
needs typed column buffers, which is a redesign rather than a faster loop.

**This turn's live verdict, best of nine, three repetitions, server-side both
sides:**

| Query | SpydDB | ClickHouse | |
|---|---:|---:|---|
| scan | 13–14 ms | **4.35–5.35 ms** | 2.9x slower |
| filter | 3 ms | **1.56–1.80 ms** | 1.8x slower |
| aggregate | **1 ms** | 1.83–2.62 ms | faster |
| range | 2–3 ms | 1.91–2.28 ms | **overlapping** |
| top-k | **1 ms** | 1.76–1.86 ms | faster |

The range moved from 1.5x slower to overlapping, and two of five are faster.
The objective is still not met.

### The scan's gap is `Value` itself: 48 bytes against ClickHouse's 8

Two experiments settle it, both in process, `--release`, 200 000 rows.

**First: the allocator is not the problem.** A flat arena — one `Vec<Value>` of
1.2 million entries, no per-row allocation at all — measured **17.88 ms** against
**16.45 ms** for 200 000 fresh six-element `Vec`s. Removing every allocation made
it *slower*. So the cost is not `malloc`, which is what I had assumed and what the
earlier "one heap allocation per row" write-up claimed.

**Second: the representation is the problem.**

```
sizeof(Value) = 48 bytes
sizeof(u64)   =  8 bytes
```

A six-column scan of 200 000 rows writes and reads **57.6 MB** of `Value` where
ClickHouse's typed column buffers move **9.6 MB**. That is a 6x difference in
memory traffic, and it is structural: `Value` is a tagged enum wide enough to
hold every SQL type, so a `u64` cell costs six times what the number costs.

This is why the projection change could only take `pick id` from 21.5 to 14.7 ms
— the row vector gets narrower but every cell is still 48 bytes — and why
ClickHouse's scan *halves* when it projects (4.85 → 2.16 ms) while SpydDB's
barely moves (14 → 12). It is also why `count`, which decodes every column and
builds no row, answers in **3 ms**: it never materialises a `Value`.

**So the boundary is exact, and I had it wrong before.** The remaining 2.9x is
not the decoder, not the scheduler, not the visibility proof, and not `malloc`.
It is that a row-shaped, enum-valued intermediate cannot compete with typed
column buffers, and closing it means the operator interface carrying typed
columns — not a faster loop over `Value`. That is a redesign of `Operator`,
`QueryResult`, and every consumer, and it is beyond what I can land and verify
correctly in one pass without risking the correctness the rest of this work
established.

### The native backend now compiles the shapes it used to decline

The JIT lowered six instructions and handed everything else to the interpreter.
Its own module documentation said so plainly: `in` lists, `between`, `is null`,
negation, and any program rooted at arithmetic kept the stack interpreter. Two
of those were not instruction gaps at all — they were calling-convention gaps:

- The body returned one byte, a tri-state, so a program whose answer is a
  **number** (`pick amount * 3`) could not be expressed and fell back.
- `is null` answers for a null operand rather than being unknown, which is the
  opposite of the comparison rule the body was built around.

The convention is now a tag and a number — `#[repr(C)] NativeAnswer`, two
registers the platform ABI already uses for a small struct — and the lowering
accepts `IsNull`, `InList`, `Between` and `Negate`. Measured with the backend
on and off (`SPYD_NATIVE=0`), one process each, 100 000 rows, best of seven:

| shape | interpreter | native | |
|---|---:|---:|---|
| `amount between 100 and 200` | 2.91 ms | **1.65 ms** | 1.8x |
| `amount in [1,2,3,4,5]` | 3.16 ms | **1.47 ms** | 2.2x |
| `where -amount > -500` | 7.21 ms | **5.13 ms** | 1.4x |
| `pick amount * 3` | 14.40 ms | **12.80 ms** | 1.1x |
| `id is not null` | — | 4.69 ms | — |

**The tests caught a real bug in the new code.** Negating `i64::MIN` wrapped
silently to `i64::MIN` in the generated body while the interpreter raised "the
result of `-` is out of range" — the differential test failed with exactly that
pair of answers. The negation node now reports an overflow the same way an
arithmetic node does, so the interpreter owns that row and keeps its error.

`tests/native.rs` covers all five shapes differentially against the tree, and
`the_new_shapes_really_run_natively` asks `has_native_body` directly so a shape
that was silently declined cannot pass by agreeing.

### External tables are ordinary SQL

`create external table` names a location, the columns and how to read them; the
declaration goes in the catalogue beside the views, and a query over it is a
`Plan::External` node the operator reads through the connector layer. Filters,
aggregates and sorting work over it because it is a plan node like any other.

The declaration is **proven readable when it is created**: the location is
resolved, the header is read, and every declared column must exist. A typo in a
path is refused by the statement that wrote it rather than by the first person
who queries the table.

`tests/external.rs` is differential. The same five rows are stored in a
collection and written to a CSV, and a projection, a filter and an aggregate
over each must agree:

| statement | external | stored |
|---|---|---|
| `pick id, tenant, amount, note` | 5 rows | equal |
| `where tenant == 7 \| pick id` | 3 rows | equal |
| `agg count(), sum(amount)` | 5, 150 | equal |

A declaration that names `note, id` while the file writes `id, tenant, amount,
note` answers the note in the note column and the id in the id column, which a
reader going by position would invert. An empty CSV field reads as null, which is
what the stored row holds, rather than as zero.

## Storage write path: deletes, log preallocation, bounded scans

Three costs on the storage engine's write and scan paths were measured and
fixed at their cause.

### Deletes

`StorageEngine::delete` answers whether the key existed, which costs a full
point read before the delete is logged. `StorageEngine::remove` is the same
delete without the answer: one log record and one memtable entry. Callers that
ignore the answer use `remove`.

At flush, a delete used to remove one slot and then compact the whole page,
for every key, and to rebalance the tree under its exclusive structure guard
whenever a leaf became underfull. Consecutive deletes are now applied as one
run per leaf (`BTree::delete_sorted`): the slots are removed together and the
page is compacted once (`SlottedPage::remove_many`). A leaf the run left
underfull is merged once afterwards (`BTree::merge_underfull`), repeatedly
until it is no longer underfull or no sibling can take it, so a run of emptied
leaves collapses exactly as before.

Debug build, 200,000 keys (`tests/delete_path.rs`, `delete_timings`):

| | before | after |
|---|---|---|
| issuing the deletes | 1.78 s (`delete`) | 0.70 s (`remove`) |
| flushing them | 5.37 s | 3.72 s, the same as flushing 200,000 puts |

### Log segment preallocation

Each log append used to grow the segment file, so every `fdatasync` also
committed the filesystem journal for the size change. Segments are now
zero-filled ahead of the writer in 1 MiB chunks (capped at the segment size).
An append overwrites blocks that are already written, so a sync makes data
durable without a metadata commit; the file grows, and the journal is
committed, once per mebibyte rather than once per sync. The zeros are
written, not reserved with `fallocate`: a reserved range is "unwritten" to
ext4 and XFS, and the first write into it would still commit metadata at the
next sync.

An all-zero record header marks the clean end of the log; a real header is
never all zeros, because its sequence number is at least one and it carries a
checksum. When the log opens, the bytes behind the last record that verifies
are either the preallocated zeros, which is the normal state, or the remains
of a torn append, which are overwritten with zeros (not truncated), so the
space stays allocated and nothing stale can be read behind the end of the log.
Preallocating the whole 64 MiB segment was tried and rejected: every database,
including every tenant database a server creates, would hold a full segment of
zeros from the moment it opens.

Measured on the project's NVMe ext4 disk (not the memory-backed `/tmp`, where a
sync costs nothing), with other workloads sharing the device:

| measurement | result |
|---|---|
| raw `fdatasync` after an append that grows the file | 13.87 ms (72/s) |
| raw `fdatasync` after overwriting zero-filled blocks | 8.82 ms (113/s) |
| engine, one writer, `WalDurability::Sync` | 7.3 ms per put (137/s) |
| engine, 16 writers, group commit | 988 puts/s |

Preallocation makes each sync about 1.6 times cheaper on this disk. A single
durable writer is now bounded by the device's cache flush, not by the
filesystem journal: the engine's per-put time is at the raw sync floor. More
throughput comes from group commit, which shares one sync among concurrent
writers.

A second run, with less load on the same disk (debug build, 2,000 puts):

| measurement | result |
|---|---|
| raw `fdatasync` after a 64-byte write | 6.4 to 7.8 ms (129 to 156/s) |
| engine, one writer, `WalDurability::Sync` | 3.9 to 4.6 ms per put (217 to 256/s) |
| engine, 16 writers, group commit | 2,239 to 2,708 puts/s |
| `fdatasync` calls for 2,000 single-writer puts (`strace -c`) | 2,001 |

The engine makes one log sync per durable commit and nothing more; the extra
call is the log's creation. So one synchronous writer runs at the speed of
the device's cache flush, which varies with the disk's other load: 137/s and
745/s were measured on this host at busier and quieter times. No change to
the engine can make one writer faster while it waits for each commit to be
durable. Throughput above that rate comes from concurrent writers sharing a
sync (group commit). `WalDurability::Batch` still waits for each commit's
sync; it only holds the sync open for an interval to gather more writers, so
it helps concurrent writers and slows a lone one. Only `WalDurability::Async`
acknowledges a commit before its sync, and a crash can lose the commits
since the last sync. The timings are `durable_single_writer_throughput` and
`durable_concurrent_writer_throughput` in `crates/spyd-storage/tests/delete_path.rs`.

### Bounded scans

`StorageEngine::scan` used to copy the whole range out of the tree under one
shared structure guard, next to its result; it now collects from bounded
`scan_batch` calls with no lock held between them. `StorageEngine::count` used
to materialise every key and value; it now counts keys from bounded
`scan_keys_batch` calls and reads no value. Callers that do not need the whole
range at once use `StorageEngine::range`, whose memory stays bounded.

### Known cost

Preparing a distributed transaction checks every key range it scanned for a
newer commit while holding the commit clock, so the check is ordered with
every commit. A transaction that scanned a very large range delays other
commits for the length of that check.

### Multi-MB value chunking, NVMe durable log floor, and persisted bidirectional graph engine

- **Large values (`versioned.rs`, `write.rs`)**: Chunked storage uses `CHUNK_BYTES = 8_064` (`W` marker, retaining backwards-compatible reads of legacy `4 KiB` `V`-marked chunks), resolving multi-MB payloads through a single bounded `scan_batch(..., 256)` prefix range scan and streaming single-pass `Sha256` verification while keeping `MAX_CHUNKED_VALUE = 64 MiB`. Externalized `Put` heads are accounted at `EXTERNALIZED_HEAD_ESTIMATE = 272` bytes against the WAL batch limit so multi-MB writes succeed reliably, and server default HTTP/gRPC payload ceilings are `8 MiB`.
- **NVMe durable WAL throughput (`crates/spyd-storage/tests/delete_path.rs`)**: on a quiet moment of this host's NVMe device with `WalDurability::Sync`, `durable_single_writer_throughput` reached 745 puts/s and `durable_concurrent_writer_throughput` (16 writers) 4,920 puts/s. These are the same tests as in [Log segment preallocation](#log-segment-preallocation), where the busier runs and the sync count per commit are recorded. The spread is the device's flush latency under other load, not the engine.
- **Persisted bidirectional graph engine (`graph_index.rs`, `ml.rs`, `graph_match.rs`)**: `IndexKind::Graph` persists outgoing (`DIR_OUT`) and incoming (`DIR_IN`) adjacency entries in `DATA_NAMESPACE` so reverse walks, incoming expansions (`graph_index_in`), and weighted shortest paths read only incident adjacency ranges via `PersistentGraphReader` (unless an RLS policy triggers `edge_scan` fallback). Weighted `shortest_path` uses an $O((V+E)\log V)$ binary min-heap rejecting negative/non-finite weights under configurable `Limits::{max_graph_hops, max_graph_visited}`. End-to-end functional correctness (2,000+ hub-and-leaf `EXPLAIN`, 2,000-node weighted Dijkstra, SpydQL/SQL/Cypher `MATCH`, RBAC, RLS, tenancy) is covered in `crates/spyd-query/tests/graph_db.rs`; separate release microbenchmarks for `MATCH` have not been run.
