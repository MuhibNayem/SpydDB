# SonicDB

SonicDB is a storage engine written in Rust for mixed operational workloads. It
combines a row store with a log-structured write path, and it is built so that
every committed write survives a crash without being acknowledged before it is
durable.

The project is organised in phases. This repository currently holds **Phase 1**:
the storage foundation that every later phase builds on.

| Phase | Scope | Status |
| --- | --- | --- |
| 1 | Core types, write-ahead log, memtable, B+ tree row store, memory-mapped region, buffer pool, microbenchmarks | **Complete** |
| 2 | SonicQL parser, analyzer, planner, and optimizer | Planned |
| 3 | Columnar segments, compression, vectorised execution | Planned |
| 4 | Role-based access control, row-level security, column encryption, audit log, authentication | Planned |
| 5 | Transactions, isolation levels, multi-version concurrency control | Planned |
| 6 | SonicWire protocol, gRPC server, command line interface | Planned |
| 7 | Hot and cold data migration | Planned |
| 8 | OpenTelemetry, built-in diagnostics | Planned |
| 9 | Distribution | Future |

## Layout

```
crates/sonic-core      Value model, schema, configuration, error types
crates/sonic-storage   Write-ahead log, memtable, B+ tree, buffer pool, mmap, engine
benches                Acceptance harness and criterion microbenchmarks
docs                   Architecture, security model, and phase roadmap
```

## Design in one page

**The write path.** A write is staged in the write-ahead log and then published
to the memtable. Both steps happen under one lock, so the order of records in
the log is exactly the order in which they become visible. The engine waits for
the log to become durable *after* the lock is released, which keeps the group
commit of the log effective: concurrent writers share a single `fsync` instead
of each paying for their own. A writer that fills the memtable freezes it and
hands it to the flusher, and when `max_immutable_count` frozen memtables are
already waiting, the writer waits for the flusher. The memory of the engine,
and the length of the log that a recovery replays, are therefore bounded
however fast the writers are.

**The flush path.** The background flusher freezes the memtable while holding
the write lock. Every record that reached the log before the freeze is inside
the memtable that is being frozen, which makes the flush boundary exact: the
highest sequence number of the frozen memtable is also the highest sequence
number that is safely applied to the row store. The frozen memtable is applied
to the tree in the order of the log, so the sequence number that a page
records is the newest change that the page holds.

**Durability.** The row store pages are written and flushed before the metadata
page that claims they exist, and the metadata page is written before the log
segments it covers are released. A crash at any point leaves the store
recoverable, and a write is only acknowledged after the log record that
describes it is durable. Page-cache writeback is never made durable on its own,
because the log can rebuild it.

**Torn pages.** A page reaches the store with a single sixteen kilobyte write,
and a power loss during that write leaves a page that cannot be interpreted.
Every page is therefore copied into a double write buffer first, and that
buffer is made durable before the page reaches the store. The next start of
the engine restores a torn page from the buffer before it reads the metadata,
so a crash in the middle of a flush cannot leave a store that cannot be
opened.

**The row store.** The B+ tree uses 16 KiB slotted pages with CRC32C page
checksums. Writers take the leaf latch exclusively and publish a split upward
under an exclusive structure guard, which keeps the ancestor chain valid while
a separator travels to the root. A reader descends without holding a latch and
answers as soon as it reaches the leaf that owns the key; a reader that does
not find the key descends a second time while the structure guard is held in
shared mode, so that no split can move the key while the answer is decided. A
split allocates every page that it needs before it moves the first entry, so a
split that cannot get a page leaves the tree exactly as it was. A key and its
value may take at most half of a page (8,152 bytes together), so that every
page that overflows can be split in two: a store that accepted an entry it
could not split would fail every flush and every recovery that followed. A leaf
that deletes leave less than a quarter full is merged with its sibling, and the
pages that merges release are wiped and kept on a free list in the metadata,
which every checkpoint commits together with the tree. New pages come from
that list before the file grows, so the space of deleted data is reused; the
file itself does not shrink.

**The buffer pool.** Pages are cached in frames that are managed by a CLOCK
sweep. A frame is only reused after its page has been written back, and the
dirty flag of a frame is only cleared when the frame still holds the page that
was written. The pages that the pool evicts are written back in batches, and
the staging area is made durable once for a whole batch: a synchronisation
costs a few milliseconds, and a pool that synchronised once per evicted page
would spend most of a flush waiting for the disk.

## Performance

The acceptance criterion of Phase 1 is a ninety-ninth percentile point-read
latency below 500 microseconds against a store that holds one million records.

Measured on an Apple Silicon host with 1,000,000 records of 100 byte values:

| Scenario | p50 | p99 | p99.9 | Buffer pool | Hit rate |
| --- | --- | --- | --- | --- | --- |
| Hot, fully cached | 3.71 µs | 164.08 µs | 1.11 ms | 8192 frames | 85.7% |
| Warm, read through the memory mapped region | 15.88 µs | 119.92 µs | 481.00 µs | 3480 frames | 74.7% |

The table gives the worst value that was observed for every measurement across
every run of the harness, and it was taken while the host was busy with work
that had nothing to do with the engine, so it is an upper bound and not a
typical run. On an idle host the worst p99 of a run was between 10.62 µs and
63.50 µs, and the flush into the row store took between 3.78s and 5.85s. The
flush writes every page twice, once into the double write buffer and once into
the store, which is the price of the torn page guarantee, and the pages that
the buffer pool evicts during the flush are staged as well. Every run of the
criterion passed, and the margin against the budget never fell below three
times.

Run the acceptance harness with:

```bash
cargo build --release -p sonic-bench
./target/release/sonic-bench --records 1000000 --reads 200000
```

The harness exits with a non-zero status when the ninety-ninth percentile
leaves the budget. The same measurement is also a benchmark target, so
`cargo bench` reports the outcome of the exit criterion:

```bash
cargo bench -p sonic-bench --bench acceptance -- --records 1000000 --reads 200000
```

The component level benchmarks live in `cargo bench` as well:

```bash
cargo bench -p sonic-bench --bench micro
```

## Building and testing

```bash
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets
cargo audit
```

The test suite covers the happy path and the edges around it: torn log tails,
crashes between the log and the row store, pages torn by a power loss during
a flush, corrupt pages, oversized values, concurrent writers against
concurrent flushes, and permission failures on the store directory.

`crates/sonic-storage/tests/security.rs` is the hostile half of the suite. It
feeds the engine the bytes that it did not write itself — a flipped bit in
every byte of a page header, a file that was cut short, a metadata page that
describes a store the file cannot be, a staging area full of pages that name
slots beyond the store, a slot directory that is forged and sealed again so
that it passes every checksum — and it requires the same answer every time:
the engine reports an error, and it never crashes, hangs, or loses the data it
already held.

## Security

The engine refuses to start a production configuration that switches off a
security control: row-level security, the audit log, role-based access
control, a master key, TLS, mutual TLS, synchronous log writes, or synchronous
log durability.

Phase 1 implements the storage controls among them: synchronous log writes and
durability, owner-only permissions, and the exclusive lock of the store.
Row-level security, the audit log, access control, column encryption, and TLS
arrive with Phases 4 to 6. Until then their switches only shape the
configuration; switching them on does not protect anything yet.

The store creates its directories and files with owner-only permissions, and in
production it refuses to touch an existing file or directory that the group or
other users can reach. It takes an exclusive lock on the store before it opens
any file of it, so a second engine cannot open the same store.

Every number that the store reads out of a file is treated as an attacker
supplied number. The metadata page is checked against the size of the file
that holds it, the identifier of a page is multiplied by the size of a page
with a checked multiplication, and the identifier counter is not allowed to
wrap.

A page is checked against itself as well, because a checksum is not a
signature: the slot directory of a page is verified when the page is read, so
every slot has to point inside the tuple region, the keys of the slots have to
be in ascending order, and the tuples must not overlap. A page that
contradicts itself is refused instead of being interpreted.

`crates/sonic-storage/tests/security.rs` holds the penetration suite. Every
hostile input in it has to end in a reported error, and none of them may crash
the engine, hang it, or lose the data that the store already held.

`docs/SONICDB_ARCHITECTURE.md` holds the full security model, including the
threat model, the planned column encryption scheme, and the row-level security
design.

## Licence

Apache-2.0. See [LICENSE](LICENSE).
