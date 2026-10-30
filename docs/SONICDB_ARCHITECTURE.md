# SonicDB — Complete Architecture Document

> **"The speed of sound, the safety of a vault."**

SonicDB is a next-generation, Rust-native database engine that combines PostgreSQL-grade security with ClickHouse-level analytical speed and CockroachDB-class distributed resilience — all in a minimal resource footprint that starts as an embeddable library and graduates to a fully distributed cluster.

---

## Table of Contents

1. [Design Philosophy](#1-design-philosophy)
2. [System Overview](#2-system-overview)
3. [SonicQL — Query Language](#3-sonicql--query-language)
4. [Storage Engine](#4-storage-engine)
5. [Execution Engine](#5-execution-engine)
6. [Transaction Manager](#6-transaction-manager)
7. [Security Subsystem](#7-security-subsystem)
8. [Catalog & Schema Management](#8-catalog--schema-management)
9. [Networking Layer](#9-networking-layer)
10. [Distribution Layer](#10-distribution-layer)
11. [Observability](#11-observability)
12. [Project Structure](#12-project-structure)
13. [Phased Roadmap](#13-phased-roadmap)
14. [Benchmarking Strategy](#14-benchmarking-strategy)

---

## 1. Design Philosophy

### Core Principles

| Principle | What It Means |
|---|---|
| **Zero-Cost Security** | Security checks compile into the query plan — no runtime overhead for disabled policies |
| **Adaptive Storage** | Hot data in row-store for point lookups, cold data auto-migrates to columnar for analytics |
| **Memory Sovereignty** | mmap for reads (zero-copy), custom arena allocator for writes (no OS cache pollution) |
| **Fearless Concurrency** | Rust's ownership model guarantees data-race freedom at compile time |
| **Tunable Everything** | Consistency, isolation, durability — all tunable per-query |
| **Embed-to-Distribute** | Same engine binary works as `libsonicdb.so` (embedded) or as a distributed node |

### Non-Negotiable Constraints

- **Sub-millisecond** point reads on hot data (p99 < 500μs)
- **Zero unsafe code** in security-critical paths (audit, RLS, encryption)
- **No garbage collector** — deterministic latency via Rust ownership
- **SIMD-first** vectorized execution for analytical scans
- **< 50MB RSS** for an idle embedded instance

---

## 2. System Overview

```mermaid
flowchart TB
    subgraph Client["Client Layer"]
        CLI["sonic-cli"]
        SDK["Embedded SDK<br/>libsonicdb"]
        GRPC["gRPC Client"]
    end

    subgraph Gateway["Network Gateway"]
        PROTO["SonicWire Protocol<br/>(Binary, TLS 1.3)"]
        GRPCS["gRPC Server<br/>(tonic + mTLS)"]
        CONN["Connection Pool<br/>(io_uring / kqueue)"]
    end

    subgraph Security["Security Fortress"]
        AUTH["Authenticator<br/>(mTLS / Token / SCRAM)"]
        RBAC["RBAC Engine"]
        ABAC["ABAC Policy Engine"]
        RLS["Row-Level Security"]
        MASK["Field Masker"]
        ENC["Column Encryptor<br/>(AES-256-GCM)"]
        AUDIT["Immutable Audit Log"]
        TENANT["Tenant Isolator"]
    end

    subgraph Query["Query Engine"]
        LEXER["SonicQL Lexer"]
        PARSER["SonicQL Parser"]
        ANALYZER["Semantic Analyzer"]
        PLANNER["Cost-Based Optimizer"]
        IR["Intermediate Repr."]
    end

    subgraph Execution["Execution Engine"]
        PIPELINE["Push-Based Pipeline"]
        VEC["Vectorized Operators<br/>(SIMD: NEON/AVX-512)"]
        ADAPTIVE["Adaptive Executor"]
        CACHE["Result Cache"]
    end

    subgraph Storage["Dual Storage Engine"]
        subgraph RowStore["Row Store (Sonic-B+)"]
            BPT["B+ Tree Index"]
            HEAP["Heap Pages"]
            BLOOM["Bloom Filters"]
        end
        subgraph ColStore["Column Store (Sonic-Column)"]
            PARQ["PAX Pages"]
            DICT["Dictionary Encoding"]
            RLE["RLE / Delta / BitPack"]
            ZONE["Zone Maps"]
        end
        WAL["Write-Ahead Log"]
        BUF["Buffer Pool Manager<br/>(Write Path)"]
        MMAP["mmap Reader<br/>(Read Path)"]
        COMPACT["Background Compactor"]
    end

    subgraph TXN["Transaction Manager"]
        MVCC["MVCC Controller"]
        ISO["Isolation Engine<br/>(Serializable → Eventual)"]
        LOCK["Lock-Free Readers"]
        RECOVERY["Crash Recovery"]
    end

    subgraph Distributed["Distribution Layer (Phase 2)"]
        RAFT["Raft Consensus"]
        SHARD["Consistent Hashing"]
        COORD["2PC Coordinator"]
        GOSSIP["Gossip Protocol"]
    end

    Client --> Gateway
    Gateway --> AUTH
    AUTH --> RBAC & ABAC
    RBAC --> Query
    ABAC --> Query
    LEXER --> PARSER --> ANALYZER --> PLANNER --> IR
    PLANNER -.->|"injects RLS filters"| RLS
    PLANNER -.->|"injects field masks"| MASK
    IR --> Execution
    VEC --> MMAP
    PIPELINE --> BUF
    Execution --> TXN
    TXN --> Storage
    MVCC --> WAL
    Storage -.->|"replication log"| Distributed
    ENC -.->|"encrypt/decrypt"| ColStore
    AUDIT -.->|"log all ops"| WAL
    TENANT -.->|"namespace isolation"| Storage
```

### Data Flow (Read Path)

```mermaid
sequenceDiagram
    participant C as Client
    participant N as Network (TLS 1.3)
    participant A as Auth (mTLS/SCRAM)
    participant S as Security (RBAC+ABAC)
    participant Q as Query Compiler
    participant RLS as RLS Engine
    participant E as Executor (SIMD)
    participant M as mmap Reader
    participant Cache as Result Cache

    C->>N: SonicQL query (binary frame)
    N->>A: Authenticate connection
    A->>S: Check permissions (RBAC + ABAC)
    S->>Q: Authorized query
    Q->>RLS: Inject row filters + field masks
    RLS->>Q: Augmented AST
    Q->>E: Optimized physical plan
    E->>Cache: Check result cache
    alt Cache Hit
        Cache-->>C: Cached result (< 10μs)
    else Cache Miss
        E->>M: Zero-copy mmap read
        M-->>E: Raw pages (no memcpy)
        E->>E: SIMD vectorized filter/agg
        E-->>C: Result batch (columnar Arrow format)
    end
```

### Data Flow (Write Path)

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Auth + Security
    participant Q as Query Compiler
    participant T as TXN Manager (MVCC)
    participant W as WAL
    participant B as Buffer Pool
    participant AU as Audit Log

    C->>A: Write request
    A->>Q: Compile mutation
    Q->>T: Begin transaction
    T->>W: Append WAL entry (fsync)
    W-->>T: WAL LSN confirmed
    T->>B: Write to buffer pool (dirty pages)
    T->>AU: Append audit record
    T-->>C: Commit ACK (< 200μs for SSD)
    Note over B: Background flush to<br/>row-store / col-store
```

---

## 3. SonicQL — Query Language

### Design Goals

- **Minimal boilerplate** — no `SELECT * FROM` ceremony
- **Pipe-based composition** — chain operations naturally
- **Security-first** — policies are first-class language constructs
- **Type-safe** — compile-time type checking before execution

### Syntax Overview

#### Basic Queries

```sonicql
-- Point lookup (sub-millisecond)
users | get id=42

-- Filtered scan
users | where age > 25 and status == "active" | pick name, email | sort name

-- Aggregation
orders
  | where created_at > now() - 7d
  | group by customer_id
  | agg count() as order_count, sum(total) as revenue
  | sort -revenue
  | take 10

-- Multi-line pipe (readable complex queries)
users
  | join orders on id == orders.user_id
  | join products on orders.product_id == products.id
  | where products.category == "electronics"
  | group by users.region
  | agg
      count(distinct users.id) as unique_customers,
      sum(orders.total) as total_revenue,
      avg(orders.total) as avg_order_value
  | sort -total_revenue
```

#### Window Functions

```sonicql
sales
  | window
      rank() over (partition by region sort by -revenue) as sales_rank,
      sum(revenue) over (partition by region) as region_total
  | where sales_rank <= 5
```

#### Mutations

```sonicql
-- Insert
users | insert { name: "Alice", email: "alice@example.com", age: 30 }

-- Bulk insert
users | insert [
  { name: "Bob", age: 25 },
  { name: "Carol", age: 35 }
]

-- Update
users | where id == 42 | set { status: "inactive", updated_at: now() }

-- Upsert
users | upsert on email {
  name: "Alice",
  email: "alice@example.com",
  age: 31
}

-- Delete
users | where status == "inactive" and last_login < now() - 90d | delete
```

#### Schema Definition

```sonicql
-- Create collection with typed schema
create collection users {
  id       : u64 primary auto_increment,
  name     : string(255) not_null,
  email    : string(320) unique not_null,
  age      : u16,
  ssn      : string(11) encrypted,          -- column-level encryption
  status   : enum("active", "inactive", "banned") default "active",
  metadata : json,                           -- semi-structured data
  created  : timestamp default now(),
  
  index idx_email on email using hash,       -- hash index for exact lookups
  index idx_age on age using btree,          -- B+ tree for range scans
  index idx_name_ft on name using fulltext,  -- full-text search index
  
  store row for (id, name, email, status),   -- hot columns in row-store
  store column for (age, metadata, created)  -- analytical columns in col-store
}
```

#### Security Policies (First-Class)

```sonicql
-- Row-Level Security
policy user_data_isolation on users {
  -- Users can only see their own rows (unless admin)
  filter: session.user_id == row.owner_id
       or session.role in ["admin", "superadmin"]
  
  -- Mask SSN for non-admin roles
  mask ssn: "***-**-" + right(row.ssn, 4)
    for role("viewer", "analyst")
  
  -- Mask email for external roles
  mask email: "***@" + domain(row.email)
    for role("external")
  
  -- Encrypt sensitive columns with tenant key
  encrypt ssn with key("tenant:{session.tenant_id}")
}

-- ABAC Policy
policy geo_compliance on orders {
  filter: row.region in session.allowed_regions
  deny where row.classification == "restricted"
    and session.clearance < 3
  audit: all   -- log every access
}

-- Audit configuration
audit on users {
  track: read, write, delete, schema_change
  retention: 7 years
  tamper_proof: true   -- hash-chained entries
}
```

#### Tunable Consistency

```sonicql
-- Serializable for financial transactions
accounts | where id == 42 | set { balance: balance - 100.00 }
  | consistency serializable

-- Snapshot isolation for reports
orders | group by month(created) | agg sum(total)
  | consistency snapshot

-- Eventual for analytics dashboards
events | where type == "page_view" | agg count() by hour(ts)
  | consistency eventual

-- Read-your-writes for user-facing apps
users | where id == session.user_id
  | consistency read_your_writes
```

#### Advanced: Time-Series & Streaming

```sonicql
-- Time-series with automatic downsampling
create collection metrics {
  ts     : timestamp primary,
  host   : string(64),
  cpu    : f64,
  memory : f64,
  
  retention 90d,
  downsample {
    after 1d  : avg per 1m,
    after 7d  : avg per 1h,
    after 30d : avg per 1d
  }
}

-- Continuous aggregate (materialized view)
create continuous agg hourly_cpu from metrics {
  | group by host, hour(ts)
  | agg avg(cpu) as avg_cpu, max(cpu) as peak_cpu
  | refresh every 5m
}
```

### Grammar (EBNF Summary)

```
query       := source ("|" operation)*
source      := identifier | subquery | "(" query ")"
operation   := where | pick | sort | take | skip | join | group
             | agg | window | set | insert | upsert | delete
             | get | consistency | distinct | explain | with_hint

where       := "where" expression
pick        := "pick" field_list
sort        := "sort" sort_field ("," sort_field)*
sort_field  := "-"? identifier          -- prefix "-" for descending
take        := "take" integer
group       := "group" "by" field_list
agg         := "agg" agg_expr ("," agg_expr)*
join        := ("join"|"left_join"|"cross_join") source "on" expression
get         := "get" predicate           -- optimized point-lookup path
consistency := "consistency" level
level       := "serializable" | "snapshot" | "read_your_writes" | "eventual"
```

---

## 4. Storage Engine

### Dual-Store Architecture

```mermaid
flowchart LR
    subgraph Write["Write Path"]
        W1["Client Write"]
        W2["WAL Append<br/>(Sequential I/O)"]
        W3["Buffer Pool<br/>(Arena Allocator)"]
        W4["MemTable<br/>(Lock-Free Skip List)"]
    end

    subgraph Flush["Background Flush"]
        F1["Row-Store Flush<br/>(B+ Tree Pages)"]
        F2["Col-Store Flush<br/>(PAX Segments)"]
        F3["Migration Engine<br/>(Hot → Cold)"]
    end

    subgraph Read["Read Path"]
        R1["Client Read"]
        R2["mmap Pages<br/>(Zero-Copy)"]
        R3["Zone Map Check"]
        R4["Bloom Filter"]
        R5["Decoded Data"]
    end

    W1 --> W2 --> W3 --> W4
    W4 --> F1 & F2
    F1 -.-> F3
    F3 -.-> F2
    R1 --> R4 -->|"probably exists"| R2 --> R3 -->|"in range"| R5
    R4 -->|"definitely not"| R1
    R3 -->|"out of range"| R1
```

### 4.1 Row Store — Sonic-B+

Purpose: Sub-millisecond point lookups, OLTP transactions, recent/hot data.

**Page Layout (16KB pages)**:

```
┌─────────────────────────────────────────────────┐
│ Page Header (64 bytes)                          │
│ ┌──────────┬──────────┬────────┬───────────────┐│
│ │ page_id  │ page_type│ lsn    │ checksum      ││
│ │ (8B)     │ (1B)     │ (8B)   │ (4B CRC32C)   ││
│ ├──────────┼──────────┼────────┼───────────────┤│
│ │ free_ptr │ slot_cnt │ flags  │ reserved      ││
│ │ (2B)     │ (2B)     │ (2B)   │ (37B)         ││
│ └──────────┴──────────┴────────┴───────────────┘│
│                                                 │
│ Slot Array (grows downward →)                   │
│ ┌────┬────┬────┬────┬─────────────────────────┐ │
│ │ S0 │ S1 │ S2 │ S3 │  ...                    │ │
│ └────┴────┴────┴────┴─────────────────────────┘ │
│                                                 │
│              ← Free Space →                     │
│                                                 │
│ Tuple Data (grows upward ←)                     │
│ ┌─────────────────────────────────────────────┐ │
│ │ Tuple N │ ... │ Tuple 2 │ Tuple 1 │ Tuple 0│ │
│ └─────────────────────────────────────────────┘ │
│                                                 │
│ Each Tuple:                                     │
│ ┌──────────┬───────┬──────┬──────────────────┐  │
│ │ txn_id   │ null  │ len  │ column values    │  │
│ │ (8B)     │ bitmap│ (2B) │ (variable)       │  │
│ └──────────┴───────┴──────┴──────────────────┘  │
└─────────────────────────────────────────────────┘
```

**B+ Tree Properties**:
- Fanout: ~500 keys per internal node (16KB pages)
- Leaf-level linked list for range scans
- Optimistic lock coupling for concurrent traversal
- Prefix compression, suffix truncation, and the transaction identifier in the
  tuple header are Phase 2 work; Phase 1 stores the key and the payload in a
  length-prefixed tuple

**Page header (Phase 1)**:

| Offset | Field | Size | Purpose |
|---|---|---|---|
| 0 | `page_id` | 8B | Identity of the page, verified against the slot it was read from |
| 8 | `page_type` | 1B | Meta, internal, or leaf |
| 9 | `flags` | 1B | Reserved |
| 10 | `slot_count` | 2B | Number of slots in the slot array |
| 12 | `data_end` | 2B | First free byte of the tuple region |
| 16 | `lsn` | 8B | Log sequence number of the newest change that the page holds |
| 24 | `checksum` | 4B | CRC32C over the page, verified on read |
| 28 | `right_link` | 8B | Next leaf in the chain, or the sentinel |
| 36 | `version` | 8B | Incremented on every mutation; the basis of the optimistic validation and of the ordering of two copies of a page |
| 44 | `magic` | 4B | `SNPG` — the page was written by SonicDB |
| 48 | `format` | 2B | Version of the page layout |

The magic and the identity check are what make an unwritten page a rejected
page rather than an empty one. Without them, a page that was never written is
indistinguishable from an empty page, and an extended or truncated file is
read as valid storage instead of being reported as damage.

**The slot directory of a page.** Every slot points at a tuple by its offset
and its length, and the two numbers come out of the page itself. Three things
therefore have to hold for a page to mean what it says, and all three are
checked when a page is read:

- Every slot points at a tuple that lies inside the tuple region of the page.
  A slot that points into the page header or past the end of the page is
  refused, so a damaged page can never expose header bytes as the key of an
  entry, and never drives an access outside the page.
- The keys of the slots are in ascending order. The row store searches a page
  with a binary search, which is only correct while the keys are ordered. An
  insert that would break the order is refused, so a page that the store
  would refuse to read back cannot be built in the first place.
- The tuples fill the tuple region exactly, so that every byte of the region
  belongs to exactly one entry and no two entries claim the same bytes.

A page that breaks one of these rules contradicts itself, and it is refused
instead of being interpreted. The reason is not the crash that a broken slot
directory could cause, which the bounds check removes on its own, but the
wrong answer: a page whose slots are out of order can make a binary search
return an entry that does not hold the key that was asked for, and no later
write can repair an answer that was already given.

The tuple region of a healthy page is filled exactly. An insert appends its
tuple and shifts the slots, so no tuple is ever orphaned, and a removal
compacts the region, so no space is ever left behind. A page whose tuples do
not fill the region is a page whose slot directory claims a tuple that the
region does not hold, and it is refused.

**The log sequence number of a page.** The number is the position in the log of
the newest mutation whose effect the page holds, and it never moves backwards:
a change that carries an older number leaves the page as it is, because the
page already holds something newer. The row store is updated in the order of
the log — the entries of a memtable are sorted by the number that they carry
before they are written into the tree — so the number of a page is exact
rather than an approximation. The metadata page carries the number that it
describes, and the metadata page has a version of its own for the same reason
that the other pages have one: two copies of the metadata page have to be
orderable, because a recovery decides between them.

**Ordering two copies of a page.** The version of a page is what orders the
copy that the store holds against the copy that the staging area holds
(§4.5). The version counts the modifications of the page and is therefore
monotonic for the lifetime of the page. The log sequence number answers a
different question — it names the position in the log — and the two are not
interchangeable.

**Concurrency protocol**:

| Path | Latch order | Protocol |
|---|---|---|
| Read that finds the key | None held across the descent | Descend optimistically. The leaf is read under its own latch, and a key lives in exactly one leaf, so the value that was read is the value of the key |
| Read that does not find the key | Structure guard in shared mode, then the leaf | Descend a second time while the structure guard keeps every split out, so the shape of the tree is stable and the answer is final |
| Write that fits | Leaf only | The leaf is latched exclusively and the value is written in place |
| Write that splits | Leaf, then the ancestor chain from the parent upwards | The split is published under an exclusive **structure guard**, which freezes the shape of the tree for the whole publication |

**A read never restarts.** The first version of the read validated the version
of every page that the descent had visited and started over when any of them
had changed. That validation was far too coarse: a write to *another* key of
the same leaf rewrites the leaf, and a split in *another* part of the tree
rewrites an interior node of the path. Neither can change the answer, and
both are the common case under load. A reader that competed with a writer for
the same leaf therefore restarted until it ran out of attempts and reported
contention, even though it had the answer in hand the whole time.

The read is now split into two steps. The first descends without a latch and
stops at the leaf that owns the key. If the leaf holds the key, the read
answers at once: a key lives in exactly one leaf, the leaf is read under its
own latch, and no other leaf can hold a competing copy, so the value that was
read was the value of the key at that moment. A write that changed the key
afterwards is a later change, and the read is ordered before it.

The second step runs only when the first step did not find the key. That
descent alone cannot answer the question, because a split that is in flight
has already moved the entries of the upper half of a leaf into a sibling that
is not published yet, so the leaf that the descent reached does not hold the
key even though the key exists. The second descent therefore runs while the
structure guard is held in shared mode, which keeps every split out. The shape
of the tree is stable for the whole descent, the leaf that is reached owns the
key, and the answer is final. No read is ever reported as contended, and no
read can be delayed by a writer that rewrites an unrelated page.

**A split is atomic.** A split needs a page for the new sibling, and a page
for every ancestor that the split propagates into, and a page for the new root
when the root itself grows. All of those pages are allocated *before* the
first entry moves. A split that cannot get a page therefore fails while the
tree still holds every entry that it held before, instead of leaving entries
in a page that the tree cannot reach. Without that order, a split that failed
after it had moved the entries stranded the keys of those entries: they were
gone from the page that the tree routes to, and a scan reported them from the
unreachable page that still held them. The pages that the cascade needs are
computed by a plan that walks the ancestor chain and reads it, and the plan is
then applied exactly as it was computed, so the two can never disagree.

**A write that replaces a value splits the leaf for the replacement.** The
first descent of a write decides whether the leaf can take the entry, and it
makes that decision under a shared structure guard, because the shape of the
tree may still change. A writer that is waiting for the exclusive guard can
insert the key in the meantime, and the write that comes back then finds a
key that it never saw, in a leaf that it never looked at. A write that finds
the key where it is not expecting it is a replacement, and the replacement has
to be carried out: the entry that is replaced leaves the page, the entry that
replaces it takes its place, and the split has to be chosen so that the half
which receives the new entry has room for it. The cost of the entry that is
replaced is therefore not part of the cost of the page any more, and the
split point is computed with that in mind. A write that treated the key as
absent would have left the tree with two entries under one key, and a write
that refused it would have failed a write that the store was able to carry.

**The key that the tree can route.** A key is copied into the interior nodes
of the tree whenever a node splits, and an interior node holds at least two
keys, because a node with a single child carries no separator. Two keys
therefore have to fit into an interior page, and the tree refuses a key that
is larger than 8144 bytes before the entry reaches it. The key and the value
together may not exceed 16316 bytes, which is what a page can hold. Both
limits are checked before the entry is written to the log, so a write that the
tree could never store is refused instead of being accepted and then failing
in the middle of a split.

**A split is chosen by the space and not by the number of entries.** A single
entry can fill a page almost completely, so splitting by the number of entries
could place that entry in a half together with entries that no longer fit. The
split point is chosen so that both halves fit into a page, and a value that
replaces an entry that is already there is credited with the space that the
entry it replaces occupies, so a growing value never causes a split.

The structure guard is the part that is easy to get wrong. A writer that
descends to a leaf and later publishes a separator into its parent can race
with a concurrent split of that parent: the parent may have been split, and
the leaf may now be owned by the parent's right sibling, so the separator
arrives in a page that no longer owns the new child. The subtree below the new
child then becomes unreachable, and the rows in it are gone. The guard makes
the shape of the tree stable while a separator travels to the root, so the
ancestor chain that the writer captured still describes the tree when it is
used.

### 4.2 Column Store — Sonic-Column

Purpose: Analytical scans, aggregations, ClickHouse-class throughput.

**Segment Layout**:

```
┌──────────────────────────────────────────────────┐
│ Segment Header                                   │
│ ┌─────────────┬──────────┬──────────┬──────────┐ │
│ │ magic       │ version  │ row_count│ col_count│ │
│ │ "SONIC"     │ (2B)     │ (8B)     │ (2B)     │ │
│ └─────────────┴──────────┴──────────┴──────────┘ │
│                                                  │
│ Zone Map (per-column min/max/null_count)          │
│ ┌──────────────────────────────────────────────┐ │
│ │ col_0: min=1, max=9999, nulls=0             │ │
│ │ col_1: min="a", max="zzz", nulls=12         │ │
│ │ col_2: min=0.01, max=99999.99, nulls=0      │ │
│ └──────────────────────────────────────────────┘ │
│                                                  │
│ Column Chunks (compressed, SIMD-aligned)         │
│ ┌──────────────────────────────────────────────┐ │
│ │ Column 0: [encoding: DICT | data: ...]      │ │
│ │ Column 1: [encoding: RLE  | data: ...]      │ │
│ │ Column 2: [encoding: DELTA| data: ...]      │ │
│ │ Column 3: [encoding: PLAIN| data: ...]      │ │
│ └──────────────────────────────────────────────┘ │
│                                                  │
│ Bloom Filters (per-column, optional)             │
│ Footer + Checksum                                │
└──────────────────────────────────────────────────┘
```

**Compression Encodings**:

| Encoding | Best For | Compression Ratio | Decode Speed |
|---|---|---|---|
| Dictionary | Low-cardinality strings | 10-100x | ~4GB/s |
| RLE (Run-Length) | Sorted/repeated values | 5-50x | ~8GB/s |
| Delta | Timestamps, incrementing IDs | 3-10x | ~6GB/s |
| BitPacking | Small integers, booleans | 2-8x | ~10GB/s (SIMD) |
| LZ4 | Fallback for random data | 2-4x | ~4GB/s |
| ZSTD | Cold archival data | 3-8x | ~1.5GB/s |

### 4.3 Write-Ahead Log (WAL)

```
WAL Segment File Layout (64MB segments):

┌────────────────────────────────────────┐
│ Segment Header (512 bytes)             │
│ segment_id, created_at, prev_segment   │
│ format version, CRC32C over the header │
├────────────────────────────────────────┤
│ Record 1: [len|type|lsn|crc|payload]  │
│ Record 2: [len|type|lsn|crc|payload]  │
│ Record 3: [len|type|lsn|crc|payload]  │
│ ...                                    │
│ (page-aligned, group commit batching)  │
└────────────────────────────────────────┘

Record Types:
  INSERT  = 0x01
  UPDATE  = 0x02
  DELETE  = 0x03
  TXN_BEGIN = 0x10
  TXN_COMMIT = 0x11
  TXN_ABORT  = 0x12
  CHECKPOINT = 0x20
  SCHEMA_CHANGE = 0x30
```

**Every record carries a checksum over its own header and its payload.** The
checksum is verified *before* the type and the length of the record are
looked at. A record whose header was damaged therefore ends the replay of its
segment instead of aborting it: the reader never interprets a length or a type
out of bytes that it has not verified. The largest payload that a record may
carry is one mebibyte; a value that does not fit is refused before it reaches
the log.

**The header of a segment is checksummed as well, and it can be rebuilt.** The
identity of a segment comes from its file name, and the sequence number of its
first record comes from the first record that verifies. A segment whose header
was damaged is therefore still readable, and the damage is reported instead of
hiding the records behind it. A segment that carries the empty checksum of the
older format is reported as an unsupported format rather than as damage, so
that a store written by an older build is refused with a clear reason.

**A torn tail is repaired when the log is opened.** The last segment of the
log is truncated to the end of its last record that verifies. A log that a
power loss cut short therefore does not make the store unopenable, and the
repair is reported through the recovery report so that an operator can see
that it happened. The sequence number of the next record is taken from the
last record of the log that verifies, and it never falls below the sequence
number that the metadata page records, so a record that was already applied is
never handed out a second time.

**The replay is per segment.** A segment is replayed up to its first record
that does not verify, and the segments behind it are still replayed. A gap in
the sequence numbers that the replay reports is acceptable for a log that
records logical changes, and stopping the whole replay at the first damaged
segment would throw away every record that came after it.

**Durability Modes** (tunable per-query):
- `sync`: fsync every commit (strongest, ~200μs latency on NVMe)
- `batch`: group commit every 1ms (good throughput, ~1ms latency)
- `async`: write to OS buffer, don't fsync (fastest, risk of last-ms data loss)

### 4.4 Buffer Pool Manager

- **Authoritative page cache** — reads are served from the pool and fall back to the
  memory mapped region on a miss. The pool is the single place that decides which
  version of a page the engine sees, so a page cannot be read from the file while a
  newer version of it is still in memory.
- **Arena allocator** — pre-allocated 2MB huge pages
- **Clock-sweep eviction** — O(1) amortized page replacement, with a usage count that
  grants each frame a second chance before it becomes a candidate
- **Dirty page tracking** — per frame flag, cleared only when the frame still holds
  the page that was written back
- **Pre-fetcher** — sequential scan detection triggers ahead-of-time I/O
- **No `malloc` in hot path** — all allocations from pre-reserved arenas

> [!NOTE]
> The original design placed the buffer pool on the write side only and let reads go
> straight to the mapping. The implementation uses the pool as the authoritative
> cache instead, because the write-back path and the read path then agree on the
> contents of every page. A reader that went to the file while a newer version of
> the page was still in memory would read a value that the engine had already
> replaced. The change costs one copy on a miss and removes a class of stale-read
> bugs.

**Frame reuse and the dirty flag.** A frame is only reused after its page has been
written back, and the dirty flag of a frame is cleared only when the frame *still*
holds the page that was written and that page has not changed since. Comparing the
page version alone is not enough: a frame can be evicted and handed to a different
page while a write-back is in flight, and two different pages can carry the same
version. Clearing the flag of the wrong page leaves it unwritten, and the store then
reads a page that was never persisted — silent data loss that only appears at scale.

**The pool never writes a page to the store on its own.** A page that it evicts
goes into the staging area (§4.5), and the store only changes when a checkpoint
commits. The evicted pages are written to the staging area in batches and
without a synchronisation, because only the commit has to be durable; the batch
keeps the locks of the write back from being taken for every single eviction.

**An evicted page is never out of reach.** A dirty page is handed to the pending
list in the same critical section that removes it from the page table, so a
reader that misses the page in the table always finds it in the pending list,
and never reads the older copy that the store still holds, or a slot that was
never written. Removing the page first and handing it over later, after a wait
for the lock of the write back, left a window in which a reader found the page
in neither place: the reader saw a page that was rolled back, the next change
to it lost every change since, or the read failed with a corruption error on a
healthy store.

**A page is loaded exactly once.** A page that is read in is registered to its
frame before it is read, and the latch of the frame is held until the content
is in place. A second reader finds the frame and waits for the latch instead of
reading a second copy, which could otherwise overwrite a newer one that a
writer installed in the meantime.

**A write back keeps the newest copy of every page.** A page can have a copy in
the pending list and a newer one in a frame, when it was read back and changed
after its eviction. Every page is written once, with its newest copy, so the
order of the writes cannot decide which copy the store keeps.

**Read ahead never reads ahead.** The prefetcher recognises a forward scan and
reads the pages that follow into the pool. A prefetched page does not trigger a
read ahead of its own, because the read ahead would then nest as deeply as the
number of pages that the pool can hold: every level of the nesting holds a pin on
its own page, and the nesting overflows the stack of the thread that performs the
scan and aborts the process. The read ahead is therefore one level deep, which is
also how the kernel does it.

**The arena of a memtable is released with the memtable.** Every memtable owns its
own arena, so the memory that a flushed memtable took is given back when the
memtable is released. A single arena that every memtable shared would keep the
memory of every memtable that was ever flushed, and the store would grow without
bound under a workload that writes steadily.

### 4.5 Staging Area — Atomic Checkpoints and Torn Page Recovery

The store file changes only through a committed checkpoint. A change to the
tree can touch several pages at once: a split rewrites the leaf, fills a new
sibling, and adds a separator to the parent, and a merge empties a page and
removes its entry from the parent. The log records the key that was written,
not the pages that changed, so recovery can only redo the records behind the
last checkpoint. A store that received some pages of a split but not the
others would lose the keys that the split moved, because those keys came from
before the checkpoint and no record behind it brings them back. Between two
checkpoints the store therefore holds exactly the last one.

A page that the buffer pool evicts goes into the staging area
(`doublewrite.db`) and not into the store, and it is read back from there.
Every page has one slot in the staging area, and a slot is only ever replaced
by a newer version of its page. The evicted pages are written without a
synchronisation, because only the commit has to be durable.

```
Checkpoint order:

  1. stage every changed page and the metadata page   (doublewrite.db)
  2. append the commit footer, which carries a digest
     of the checksum of every staged page
  3. make the staging area durable                    (one fsync)
  4. copy the staged pages into the store file
  5. make the store durable                           (fsync)
  6. empty the staging area                           (truncate)
  7. record the checkpoint in the log
  8. release the log segments that it covers
```

The footer only verifies when every staged page reached the disk with the
content that the digest describes, so a single synchronisation suffices for
the commit: a crash that lets the footer reach the disk before a page leaves a
digest that does not match, and the checkpoint counts as never committed. That
is safe, because the store is not touched before step three returns. The
truncation of step six needs no synchronisation of its own: the store is
durable by then, and a crash that loses the truncation leaves either the
committed checkpoint, which recovery copies into the store again without
changing it, or a commit whose pages were overwritten by later evictions,
which no longer verifies and is discarded.

**Recovery.** A staging area with a commit footer whose digest matches every
staged page holds a whole checkpoint, and recovery copies it into the store
again. That repairs a store page that a power loss tore while the checkpoint
was being copied, which is the purpose of the double write buffer of InnoDB,
and it is harmless when the copy had completed. A staged page is copied only
when the store does not hold an intact copy that is at least as new, so a
staging area cannot roll the store back. A staging area without a valid
footer holds a checkpoint that never committed, or pages that were evicted
since the last one; the store never saw them, so they are discarded and the
log is replayed from the checkpoint that the store holds.

**Versions only grow.** Every copy of a page that reaches the staging area is
at least as new as the one it holds, because the pool writes a page back with
its newest copy and the version of a page only grows. A page that the tree
reuses from its free list, and the pages that a split installs over it,
continue the version of the page they replace. Staging a copy that is older
than the staged one is refused as the defect that it is, instead of being
dropped: either way a write would be lost.

**Space reclamation.** A leaf that deletes leave less than a quarter full is
merged with its sibling under the same parent, the released page is wiped and
put on a free list that the metadata page records, and every checkpoint
commits the list together with the tree. New pages come from the list before
the file grows. A page that the list names has to be a released page, so a
damaged or forged list is reported instead of handing out a page in use.

### 4.6 Hot/Cold Data Migration

```mermaid
stateDiagram-v2
    [*] --> MemTable: Write
    MemTable --> RowStore: Flush (every 64MB)
    RowStore --> ColumnStore: Migrate (age > threshold)
    ColumnStore --> Archive: Compress (age > retention)
    Archive --> [*]: Purge (expired)

    note right of RowStore
        Hot data: < 24h old
        Point lookups, updates
        B+ tree indexed
    end note

    note right of ColumnStore
        Warm/cold data: > 24h
        Analytics, batch scans
        Compressed segments
    end note
```

**Migration triggers**:
- Time-based: data older than configurable threshold (default: 24h)
- Access-pattern: data with < N reads in last hour → cold
- Manual: `users | migrate to column where created < now() - 7d`

### 4.7 Read-Only Mode

A store can be opened for reading only. The setting is `storage.read_only`, and
a store that carries it answers reads and refuses writes.

**The lock of the store is held in shared mode.** A writer changes the shape of
the tree while it runs, and a reader that walked the tree at the same time
could reach a page that the writer has already released and given to another
part of the tree, so a writer and a reader cannot share a store. Several
readers can share it, because a reader does not change the shape of the tree.
A writer that opens a store that a reader holds is refused, and a reader that
opens a store that a writer holds is refused in the same way.

**The reader never writes.** It holds no log, it never checkpoints, it never
repairs the store, and it opens the store file without the permission to write
and without growing it. Every write on it is refused with a `StoreIsReadOnly`
error: a put, a delete, a batch, and an explicit flush.

**What the reader answers is the store as of its last checkpoint.** The
records that the log holds and that the tree has not received are not applied
to it, because a reader has no log to replay them from.

**A checkpoint that the store has not received is applied.** A checkpoint that
committed before a crash and that the store file has not received yet is the
newest complete image of the store. The reader opens the staging area for
reading and serves the pages of that checkpoint instead of the pages of the
store (§4.5), so that it never shows a store that is older than the newest
complete image of it. The version of a page decides between the two copies,
exactly as it decides in the recovery of a store that is opened for writing
(§4.5), so a store that holds a newer copy of a page still wins.

### 4.8 Operating Limits

Two settings bound the size of a store and the space that it leaves on the
filesystem it lives on. `storage.max_bytes` is the largest the store may hold,
in bytes, and zero means no limit. `storage.reserve_bytes` is the free space
that the engine keeps on the filesystem for its own write path, and zero means
no reserve. The engine needs room for the log, for the copy of the pages that a
checkpoint stages, and for the pages that the tree adds, and a reserve of at
least one log segment plus the largest checkpoint is what keeps it able to
checkpoint.

The limit covers the pages that the store holds. The file that holds them is
larger, because the engine reserves room in it for the pages that the store
adds later, and the log and the staging area live beside it and are bounded by
their own settings.

**The limit is checked before the log.** A write that would break either limit
is refused before its record reaches the log, so that a refused write never
leaves a record behind that the store will not apply. A write that was
refused after it reached the log would either be applied behind the caller's
back or be lost without the caller knowing. The refusal names the limit that
was broken. The reserve is not enforced against a filesystem that cannot be
measured, because a store that cannot measure its filesystem cannot be told
how much of it is left. The free space of the filesystem is measured at most
once a second, because the reserve is checked on every write and the
filesystem does not change fast enough for the check to be worth a system call
on every write.

**The engine makes room before it gives up.** A write that the limit refuses
does not always mean that the store is full. The memtable may hold deletions
that release pages, and the free list only names the pages that the tree has
released so far. The engine therefore freezes the memtable and applies it to
the tree before it refuses the write: the deletions release their pages, the
free list names them, and the write is measured again against the room that is
left. A store that deleted a lot of data therefore accepts writes that it
would otherwise refuse.

**A deletion never grows the store.** A write that adds a row may land in a
leaf that is full and has to be split, so it may need a page of its own, and a
batch is measured by the number of writes in it that add a row. A write that
removes a row never needs a page: it may even release one, which the free list
then holds. A deletion is therefore never refused by the limit.

**The footprint is visible.** `EngineStats` reports `store_bytes` for the pages
that the store holds, `store_file_bytes` for the file that holds them,
`wal_bytes`, `staging_bytes` for the staging area, and `free_bytes` for the
free space of the filesystem.

---

## 5. Execution Engine

### Vectorized Pipeline (Push-Based)

All operators process data in **batches of 1024 rows** (Arrow-compatible columnar format), enabling SIMD and CPU cache-friendly execution.

```mermaid
flowchart LR
    SCAN["Scan Operator<br/>(mmap zero-copy)"] --> FILTER["Filter<br/>(SIMD predicate)"]
    FILTER --> PROJECT["Project<br/>(column selection)"]
    PROJECT --> AGG["Aggregate<br/>(hash-based)"]
    AGG --> SORT["Sort<br/>(pdqsort)"]
    SORT --> LIMIT["Limit/Take"]
    LIMIT --> RESULT["Result Batch<br/>(Arrow format)"]

    style SCAN fill:#e8f5e9
    style FILTER fill:#fff3e0
    style AGG fill:#e3f2fd
    style RESULT fill:#f3e5f5
```

### SIMD Operations

| Operation | Scalar | NEON (ARM) | AVX-512 (x86) |
|---|---|---|---|
| Integer comparison (1024 i64) | ~800ns | ~100ns | ~50ns |
| String prefix match (1024×32B) | ~3.2μs | ~400ns | ~200ns |
| Sum aggregation (1024 f64) | ~600ns | ~80ns | ~40ns |
| Null bitmap AND (1024 bits) | ~128ns | ~16ns | ~8ns |

### Join Strategies

```mermaid
flowchart TD
    Q["Join Query"] --> STATS["Cardinality Estimator"]
    STATS -->|"small × small<br/>(< 10K rows)"| NL["Nested Loop Join"]
    STATS -->|"medium × medium<br/>(10K - 1M rows)"| HJ["Hash Join<br/>(partitioned)"]
    STATS -->|"sorted inputs"| MJ["Merge Join<br/>(zero-copy)"]
    STATS -->|"large × huge<br/>(> 1M rows)"| GHJ["Grace Hash Join<br/>(disk-spilling)"]
```

### Adaptive Execution

The executor can **switch strategies mid-query** based on runtime statistics:

1. Cardinality misestimate detected → switch join algorithm
2. Memory pressure → spill hash table to disk
3. Skewed data distribution → switch from hash-agg to sort-agg
4. Index selectivity poor → fall back to full scan

---

## 6. Transaction Manager

### MVCC (Multi-Version Concurrency Control)

```
Tuple Version Chain:

 ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
 │ Version 3    │───→│ Version 2    │───→│ Version 1    │
 │ txn: 1005    │    │ txn: 998     │    │ txn: 950     │
 │ begin: T3    │    │ begin: T2    │    │ begin: T1    │
 │ end: ∞       │    │ end: T3      │    │ end: T2      │
 │ data: {...}  │    │ data: {...}  │    │ data: {...}  │
 └──────────────┘    └──────────────┘    └──────────────┘
       ↑ (current)
```

### Tunable Isolation Levels

| Level | Anomalies Prevented | Performance | Use Case |
|---|---|---|---|
| **Serializable** | All (phantom, write skew) | Slowest (SSI validation) | Financial transactions |
| **Snapshot** | Dirty/non-repeatable reads | Fast (MVCC timestamp) | Reports, dashboards |
| **Read Committed** | Dirty reads only | Faster | General OLTP |
| **Read Your Writes** | Session-local consistency | Fast (causal tracking) | User-facing apps |
| **Eventual** | None (best-effort) | Fastest (no coordination) | Analytics, metrics |

### Lock-Free Readers

- Readers **never block** writers (and vice versa)
- Readers see a consistent snapshot via MVCC timestamp
- Old versions garbage-collected by background vacuum
- Epoch-based reclamation for safe memory deallocation

### Crash Recovery

1. On startup: restore the pages that a power loss tore from the double write
   buffer (§4.5), before the metadata is read
2. On startup: scan WAL from last checkpoint
3. Redo all committed transactions
4. Undo all uncommitted transactions
5. Rebuild in-memory indexes from base pages
6. Resume normal operation

**Recovery time target**: < 2 seconds for 1GB WAL

**Implemented (Phase 1)**: steps one, two and three. The log is replayed from
the sequence number that the metadata page records, and what it replays is
always a contiguous prefix of the log. Damage at the end of the last segment is
the remains of an append that a crash interrupted: the replay stops there, and
the records that verify behind the damage are counted in the recovery report,
because a power loss can keep a later record of the last, unacknowledged batch
and lose an earlier one. Damage in any other segment, or a gap between the
sequence numbers of two records, means that acknowledged records were lost,
and the store refuses to open instead of applying the records behind the
gap. Steps four, five, and six belong to the transaction manager of Phase 5.

**The repair of the log is reported.** Before the replay begins, the last
segment of the log is truncated to the end of its last record that verifies, so
that a log that a power loss cut short does not make the store unopenable. A
segment whose header was damaged is read through the identity of its file name
and the first record that verifies, so that damage to the header does not hide
the records behind it. The recovery report carries the number of bytes that
were discarded, the number of headers that were recovered, and the number of
headers that were rewritten, so that an operator can see that the store was
repaired rather than opened intact.

---

## 7. Security Subsystem

> [!CAUTION]
> Security is not a layer — it's woven into every stage of query compilation and execution. RLS filters are injected at the optimizer level, not bolted on at the result level.

### 7.0 Threat Model

Security work that is not derived from a threat model produces controls that
are either missing where they matter or present where they cost nothing.
SonicDB's threat model is the following, and every control in this section
traces back to one of these rows.

**Assets, ordered by the damage an attacker does with them:**

| Asset | Why it matters |
|---|---|
| Column plaintext and the encryption keys | Irreversible disclosure |
| Row-level policy decisions | One unauthorized read defeats the isolation model |
| The audit trail | Its loss defeats detection and forensics after the fact |
| Availability of the store | A database that stops answering is a failed service |
| Query results, including their cardinality | A side channel leaks data without ever decrypting a row |

**Adversaries and what each of them can reach:**

| Adversary | Reach | Primary defence |
|---|---|---|
| Another tenant of the same instance | The query surface of its own namespace, and indirectly the shared caches | Namespace isolation, tenant-partitioned buffer pool, per-tenant quotas |
| A local user on the host | The data directory, the log directory, the process memory, the core dump | Owner-only permissions, refusal to start in production, redaction, no plaintext in dumps |
| A network attacker | The wire | TLS 1.3 without fallback, mutual TLS, certificate pinning |
| An attacker with a copy of the data directory | The stored bytes, offline and at leisure | Column encryption, keyed blind index, page and log checksums |
| A crash, a torn write, a full disk, a bad sector | The pages and the log | CRC32C per page and per log record, point-in-time replay, fail-closed audit |
| A curious or compromised operator | The store files and the logs | Append-only hash-chained audit trail, key hierarchy rooted in a KMS, redacted diagnostics |

**Trust boundaries:** process ↔ filesystem, process ↔ network, tenant ↔ tenant,
engine ↔ operator. The engine never trusts a byte it did not write itself. A
page carries its own magic, its own identifier, and its own checksum, so an
unwritten, misplaced, or damaged page is rejected rather than interpreted.

**Out of scope, stated plainly:** a root attacker on the host, a kernel-level
attacker, and physical side channels such as cache timing on shared silicon.
SonicDB does not defend against those, and this document does not pretend that
it does.

### 7.1 Row-Level Security (RLS)

**Implementation**: RLS policies compile into filter predicates that are **injected into the query plan** during optimization. This means:

- The storage engine never reads unauthorized rows
- Zone maps can skip entire segments based on RLS predicates
- No post-filtering overhead (unlike application-level security)

```mermaid
flowchart LR
    Q["SonicQL Query"] --> P["Parser"]
    P --> A["Analyzer"]
    A --> RLS["RLS Policy<br/>Injection"]
    RLS --> OPT["Optimizer<br/>(with RLS predicates)"]
    OPT --> EXEC["Executor"]

    style RLS fill:#ffcdd2
```

**Policy evaluation cost**: ~50ns per policy check (compiled to native Rust closures).

#### 7.1.1 Security-barrier semantics

> [!IMPORTANT]
> Injecting the policy predicate is not sufficient on its own. If the optimizer is free to evaluate a user-supplied predicate *before* the policy predicate, the engine can disclose the existence of rows the user may not see: the number of rows returned, the time the query took, and the error raised for a type mismatch all become a side channel. This is the same class of bug that PostgreSQL closed with `security_barrier` views, and SonicDB adopts the same model.

The RLS compiler therefore marks every plan node it produces with a
**security level**, and the optimizer honours three rules:

| Rule | Behaviour |
|---|---|
| **Ordering** | A security qual is evaluated *before* any user qual on the same relation. The plan keeps them in separate nodes rather than merging them into one conjunction, so the evaluation order survives optimization. |
| **No flattening** | A security-barrier subtree is never flattened into its parent, and a user qual is never pushed *below* a security qual on the same relation. |
| **Leakproof functions only** | Only functions marked `LEAKPROOF` may be evaluated below a security qual. A user-defined function is `LEAKPROOF` only if it is declared so, and a `SECURITY_DEFINER` function never is. |

The equivalent of PostgreSQL's `securityQuals` and `security_level` is a field
on the plan node:

```rust
pub enum SecurityLevel {
    /// The expression may be evaluated below a security qual.
    Leakproof,
    /// The expression observes the row and must be evaluated above every
    /// security qual.
    Restricted,
}
```

A function that can observe a row — a user-defined function, a regex match
that reports a match count, an external table function — is `Restricted` by
default and only becomes `Leakproof` through an explicit declaration that the
operator must audit.

**What this does not fix.** The barrier removes the *ordering* side channel. It
does not remove the *timing* side channel: an executor that visits more
partitions takes longer, and an observer with the ability to time queries
repeatedly can still infer the presence of rows. PostgreSQL has the same
residual property. The mitigation is operational — rate limits, jitter, and
not exposing raw timing to untrusted tenants — and it is called out here
rather than papered over.

### 7.2 Column-Level Encryption

- **Algorithm**: AES-256-GCM-SIV (RFC 8452), see §7.2.1 for the reason this is
  not plain AES-GCM
- **Key management**: Per-tenant keys, rotatable without re-encryption (envelope encryption)
- **Where**: Encryption happens in the buffer pool (write path), decryption in the executor (read path, only if authorized)
- **Key hierarchy**:

```
Master Key (HSM / KMS)
  └── Tenant Key (encrypted by Master)
       └── Column Key (encrypted by Tenant Key)
            └── Data (encrypted by Column Key)
```

#### 7.2.1 Nonce strategy — why GCM-SIV and not GCM

> [!CAUTION]
> AES-GCM fails catastrophically and silently when a `(key, nonce)` pair is reused. The failure is not "the ciphertext is wrong"; the authentication key is recoverable from two messages that share a nonce. A database that generates nonces with a counter and restarts from zero, or that uses random nonces at a volume above the birthday bound, is one unlucky restart away from leaking its key material. The standard mitigation — deriving the nonce from the key and the plaintext — turns that catastrophic failure into a benign one.

SonicDB uses **AES-256-GCM-SIV** (RFC 8452):

| Property | AES-256-GCM | AES-256-GCM-SIV (RFC 8452) |
|---|---|---|
| Nonce reuse | Catastrophic: the authentication key is recoverable | Benign: the derived IV differs, only plaintext equality leaks |
| Nonce length | 96 bits | 96 bits, but the counter is derived, not chosen freely |
| Throughput | ~1.5–3 GB/s with AES-NI + CLMUL | ~15% lower than GCM, same instructions |
| Hardware | AES-NI, CLMUL | AES-NI, CLMUL |

The nonce is **never random per record**. It is derived:

```
nonce = key_version (16 bits) || tenant_id (32 bits) || counter (48 bits)
```

- The counter is allocated from a per-`(tenant, column key)` counter that is
  persisted in the keyring, so a restart never reuses a counter value. This
  is the property that a purely in-memory counter would lose.
- The tenant identifier is part of the nonce, so two tenants that happen to
  use the same counter value still never share a `(key, nonce)` pair.
- The key version travels with the ciphertext, so a rotation does not require
  re-encrypting the data: old rows keep their old version and are decrypted
  with the retired key, which stays available for reads.

The alternative for platforms without AES hardware acceleration is
**XChaCha20-Poly1305** with a 192-bit nonce, which is random-nonce safe over
the volume a single tenant can write; and where a stream cipher with
misuse resistance is required, ChaCha20-Poly1305-PSIV (IACR 2025) provides
the same property under a standard AEAD interface.

#### 7.2.2 Blind indexing — searching an encrypted column

> [!IMPORTANT]
> Encryption destroys equality. A column that is encrypted cannot be filtered with `WHERE email = '...'`, cannot join, and cannot back a unique constraint. Without a second, searchable representation of the value, column encryption is unusable for anything but bulk storage — so the obvious "fix" is to store the plaintext next to the ciphertext, which defeats the whole exercise.

SonicDB stores a **keyed blind index** beside the ciphertext:

```
blind_index = HMAC-SHA256(blind_index_key, tenant_id || column_id || plaintext)
```

| Property | Decision |
|---|---|
| Key | Derived from the tenant key through a dedicated key-derivation step; never the encryption key itself, so that a blind index oracle does not become a decryption oracle |
| Scope | Bound to `tenant_id` and `column_id`, so the same plaintext produces different indexes in different columns and different tenants |
| Storage | Stored as a separate column, and matched with a constant-time comparison to avoid a timing oracle on the index itself |
| Leakage | Equality and frequency only. A caller who can measure match counts can still infer how many rows share a value — the same residual that a plaintext index has, and no more |
| Salt rotation | A per-tenant salt version can be rotated, which changes every index and requires a background re-index |

A blind index is optional per column. A column that is only ever scanned as a
range, or that is never filtered, does not need one, and the storage cost of
an index that nobody queries is not paid.

### 7.3 Field-Level Masking

Masking rules compile into **projection operators** in the execution plan:

| Mask Type | Example Input | Masked Output |
|---|---|---|
| `partial_right(4)` | `123-45-6789` | `***-**-6789` |
| `email_domain` | `alice@corp.com` | `***@corp.com` |
| `hash` | `secret_value` | `a1b2c3d4...` |
| `null` | `any_value` | `NULL` |
| `range` | `salary: 150000` | `salary: 100K-200K` |

### 7.4 Immutable Audit Log

```
Audit Record:
┌───────────┬──────────┬──────────┬──────────┬────────┬──────────────┐
│ timestamp │ user_id  │ tenant   │ action   │ target │ prev_hash    │
│ (8B)      │ (8B)     │ (8B)     │ (1B)     │ (var)  │ (32B SHA256) │
└───────────┴──────────┴──────────┴──────────┴────────┴──────────────┘

Hash chain: H(record_N) = SHA256(H(record_N-1) || record_N)
```

- **Append-only**: no updates, no deletes
- **Tamper-evident**: hash-chained entries (detect any modification)
- **Configurable retention**: per-policy (e.g., 7 years for compliance)
- **Queryable**: `audit_log | where user == "alice" and action == "read" | take 100`

#### 7.4.1 Fail-closed audit

> [!CAUTION]
> An audit log that records failures is worthless for the failures it was supposed to catch. If the engine continues when it cannot write the audit record, then an attacker who can exhaust the disk, fill the log volume, or break the audit sink has silently disabled the audit trail — and they did it by causing the engine to do exactly what it was told.

The audit sink is on the commit path, and the failure modes are:

| Failure | Engine behaviour |
|---|---|
| The audit sink cannot be written (disk full, permission denied, broken pipe) | The transaction is **aborted**. The operation is not performed |
| The audit sink is unavailable (the remote collector is down) | The audit record is written to the local durable log; the transaction proceeds. The local log is the system of record and the remote collector is a replica |
| The audit hash chain is broken (a record was altered or removed) | The engine refuses to start and reports the break, with the first divergent record identified |
| The audit log is full and cannot be rotated | Writes that require an audit record are refused. Reads continue |

The engine distinguishes *cannot write* from *cannot deliver*, because only
the first can be handled by refusing the operation. A remote collector that is
down must not take the database down with it; a local disk that is full must
not silently drop the record.

### 7.5 Multi-Tenant Isolation

- **Namespace isolation**: each tenant's data in separate B+ tree / column segments
- **Resource quotas**: max memory, max CPU time, max storage per tenant
- **Cross-tenant queries impossible**: enforced at storage layer, not application
- **Tenant-aware buffer pool**: prevent one tenant from evicting another's pages

#### 7.5.1 Tenant-partitioned buffer pool

> [!IMPORTANT]
> A single shared buffer pool gives every tenant the same denial-of-service lever. A tenant that writes enough data evicts the pages of every other tenant, so their working set stops being cached and their latency collapses — a noisy neighbour with no need for a single malformed packet. It is also a small side channel: the cache hit ratio of a request is observable, and a shared pool lets one tenant's access pattern disturb another's timing.

The buffer pool is therefore partitioned:

| Element | Decision |
|---|---|
| Shards | One pool shard per tenant, sized from the tenant's quota, plus a shared overflow shard |
| Eviction | First-come within a shard. A tenant never evicts another tenant's pages |
| Overflow | A tenant that exceeds its shard borrows from the overflow shard; it may not evict another tenant's pages from it |
| Saturation | A tenant that cannot get a frame waits for its own shard to free one. It never blocks another tenant's progress |
| Page tables | Each shard owns its own page table, so a tenant's pages cannot be found, counted, or prefetched through another tenant's index |

The cost is a lower hit rate when the tenants have very different working set
sizes, which is the correct trade: the isolation is worth more than the
hit rate, and the per-tenant quota lets an operator trade it back explicitly.

### 7.6 RBAC + ABAC

**RBAC** (Role-Based):
```sonicql
create role analyst {
  grant read on collections(users, orders, products)
  deny write on collections(users)
  grant execute on functions(aggregate, window)
}
```

**ABAC** (Attribute-Based):
```sonicql
create policy geo_restrict {
  when session.country not in row.allowed_countries
  then deny
  log: true
}
```

**Combined evaluation**: RBAC checked first (fast bit-mask), ABAC only if RBAC passes.

### 7.7 mTLS & Authentication

- **TLS 1.3** for all connections (no fallback)
- **mTLS**: client certificate verification (optional, configurable)
- **SCRAM-SHA-256**: password authentication (no plaintext)
- **Token-based**: JWT/PASETO for stateless auth
- **Certificate pinning**: prevent MITM even with compromised CA

### 7.8 Memory Hygiene

> [!CAUTION]
> Decrypted data that stays in memory is data that has escaped the column. The threat is not the attacker who steals the process memory — that is a lost cause — but the plain ones: the core dump that is written to the disk on a crash, the swap file that holds a copy of the page that was paged out, the log line that prints a value because a `Debug` implementation was derived rather than written, and the heap that returns a decrypted page to the allocator without wiping it.

| Control | Decision | Status |
|---|---|---|
| Page buffers | `zeroize` on drop, so a released page does not keep the last row it held in the heap | **Implemented (Phase 1)** |
| Arena chunks | `zeroize` on release, so a freed arena does not keep the value it stored | **Implemented (Phase 1)** |
| Value diagnostics | `Value` has a hand-written `Debug` that replaces every bulk payload with its length. The derived implementation printed the plaintext, and a derived `Debug` is exactly the kind of thing that reaches a log line | **Implemented (Phase 1)** |
| Core dumps | The engine sets `RLIMIT_CORE` to zero in a production deployment, so a crash does not write the plaintext to the disk | Planned (Phase 4) |
| Swapping | The buffer pool and the arena are `mlock`ed so that decrypted pages cannot be paged out to swap | Planned (Phase 4) |
| Error messages | No error message, panic payload, or log line carries a value. Errors carry the identifier and the length | **Implemented (Phase 1)** |
| Keys | Key material is held in a zeroizing buffer and is never formatted | Planned (Phase 4) |

The rule that the rest of the engine follows: **a value is data, and data does
not go into diagnostics**. The `Debug` implementation of a value is the single
place where that rule is easiest to break by accident, which is why it is
hand-written and covered by a test that asserts the payload never appears.

### 7.9 Store Filesystem Permissions

> [!IMPORTANT]
> A database file that is world-readable hands the entire dataset to every account on the host. The default umask of a service process is frequently `022`, which means that a file created with the ordinary API is world-readable — the encryption in §7.2 protects the columns, but the row keys, the counts, and the metadata are still exposed, and a store that does not use column encryption at all is exposed in full.

The store applies the following policy:

| Object | Mode | Rule |
|---|---|---|
| Data directory | `0700` | Created with owner-only permissions; other users cannot enter it |
| Log directory | `0700` | Same |
| Data file | `0600` | Created with owner-only permissions |
| Log segment | `0600` | Same |
| Staging file | `0600` | The double write buffer holds complete copies of pages, so it carries the same data as the store file |

In a **production** deployment the engine additionally **refuses to start** when
a path that already exists is reachable by the group or by other users. It
does not silently repair the permissions: an operator who deliberately widened
them, or an attacker who widened them, would both be silently undone by a
repair, and the operator would never learn that the store had been exposed.
Refusing to start is the only response that is honest about what happened.

**Implemented (Phase 1).**

### 7.10 Storage Integrity

The storage layer treats every byte it reads as untrusted input, because the
bytes may have been damaged by the disk, torn by a crash, or replaced by a
local attacker who has write access to the data directory.

| Control | Decision | Status |
|---|---|---|
| Page magic | Every page carries a four byte format magic and a page format version. A page that was never written is not a page | **Implemented (Phase 1)** |
| Page identity | The identifier stored in a page has to match the slot the page was read from. A page moved to another slot is rejected | **Implemented (Phase 1)** |
| Page checksum | CRC32C over the page, verified when a page is read from the store and recomputed when it is written back | **Implemented (Phase 1)** |
| Log record checksum | CRC32C over the header and the payload of every record, verified during replay. The checksum is verified before the type and the length of the record are read, so a damaged header ends the segment instead of being interpreted | **Implemented (Phase 1)** |
| Log segment checksum | CRC32C over the header of every segment. A damaged header is rebuilt from the identity of the file name and the first record that verifies, so that damage to the header does not hide the records | **Implemented (Phase 1)** |
| Point-in-time replay | The log replay stops at the first record that fails its checksum and keeps every record before it. The replay is per segment, so a damaged segment does not throw away the records behind it | **Implemented (Phase 1)** |
| Torn tail | A log that was cut short by a crash is truncated at the first incomplete frame when the log is opened, instead of being reported as a corrupt store | **Implemented (Phase 1)** |
| Log repair report | The bytes that were discarded, the headers that were recovered and the headers that were rewritten are reported through the recovery report | **Implemented (Phase 1)** |
| Sequence number floor | The writer never hands out a sequence number that the metadata page has already recorded, so a record that was already applied is never applied twice | **Implemented (Phase 1)** |
| Metadata magic | The metadata page carries its own magic and format version, so a store written by an incompatible build is rejected instead of being misinterpreted | **Implemented (Phase 1)** |
| Double write buffer | Every page is copied into a staging area and made durable before it reaches the store, so a page that a power loss tore is restored instead of making the store unopenable. The eviction path stages as well | **Implemented (Phase 1)** |
| Append only staging area | Staging a page appends it and never empties the area, so the eviction of a page cannot destroy the staged batch of a flush. A page that is staged more than once is harmless, because the newest version of a page is the one that is restored | **Implemented (Phase 1)** |
| Monotonic page version | The version of a page orders the copy in the store against the copy in the staging area, so a leftover staging area cannot roll the store back to an older state | **Implemented (Phase 1)** |
| Bounded key size | A key that the tree could never route, and a tuple that no page could hold, are refused before the entry reaches the log, so a write that the tree cannot store never reaches it | **Implemented (Phase 1)** |
| Atomic split | Every page that a split needs is allocated before the first entry moves, so a split that fails leaves the tree exactly as it was instead of stranding entries in a page that the tree cannot reach | **Implemented (Phase 1)** |
| A replacement that splits | A write that finds its key in a leaf that it cannot take another entry in carries out the replacement: the entry that is replaced leaves the page, the entry that replaces it takes its place, and the split is chosen with the cost of the page in mind | **Implemented (Phase 1)** |
| Metadata against the file | The metadata states how many pages the store has, and the file is the ground truth for that number. A metadata page that claims more pages than the file holds, or a root beyond its page count, is refused when the store is opened rather than acted upon | **Implemented (Phase 1)** |
| Bounded page identifiers | The identifier of a page is multiplied by the size of a page to reach the offset of the page in the file, and the multiplication is checked. A counter that would wrap is refused, so the identifier of the metadata page is never handed out twice and no write ever lands at a wrapped offset | **Implemented (Phase 1)** |
| Bounded staging read | A staged page that names a slot beyond the end of the store can never be restored, so it is skipped while the staging area is read rather than after it has been held in memory. A staging area that was replaced with a file that the store cannot justify therefore costs nothing | **Implemented (Phase 1)** |
| Validated slot directory | The offset and the length of every tuple come out of the page itself, so a page is checked when it is read: every slot has to point inside the tuple region, the keys of the slots have to be in ascending order, and the tuples have to fill the tuple region exactly. A page that contradicts itself is refused instead of being interpreted, because a page whose slots are out of order can answer a read with an entry that does not hold the key that was asked for | **Implemented (Phase 1)** |
| Bounded compaction | The compaction of a page resolves every slot through the same bounds check that the readers of a slot use, and refuses to write a tuple region that does not fit. A page whose slot directory is damaged is therefore reported instead of being copied out of bounds | **Implemented (Phase 1)** |
| A total payload reader | A value that is shorter than the header of a memtable value cannot describe a live value, so it carries no payload. The reader of a payload never panics on a value whose length it does not know | **Implemented (Phase 1)** |
| Read-only mode | A store that is opened for reading holds the lock of the store in shared mode, holds no log, never checkpoints and never repairs the store, and refuses every write with a `StoreIsReadOnly` error. A checkpoint that committed before a crash and that the store has not received is served from the staging area, so that the reader never shows a store that is older than the newest complete image of it | **Implemented (Phase 1)** |
| A limit on the size of the store | `storage.max_bytes` bounds the bytes of the pages that the store holds, and `storage.reserve_bytes` keeps free space on the filesystem for the write path of the engine. Both are checked before the record of a write reaches the log, so a refused write leaves no record behind. A write that removes a row never needs a page of its own, so it is never refused by the limit | **Implemented (Phase 1)** |
| Room made before a refusal | The engine applies the memtable to the tree before it refuses a write that the limit of the store refuses, so that the deletions it holds release their pages and the write is measured again | **Implemented (Phase 1)** |

### 7.11 Penetration Testing

A control that is never exercised is a claim, not a control. The hostile
inputs are therefore tested directly, in `crates/sonic-storage/tests/security.rs`,
and the property that every one of them has to satisfy is the same: **the
engine reports an error, and it never crashes, hangs, or loses the data that
it already held.**

| Hostile input | Expected behaviour |
|---|---|
| A single flipped bit in every byte of the metadata page header | The store opens and answers, or refuses to open with a reported error. Never a crash |
| A single flipped bit in the header of the page that holds the root of the tree | The same. A damaged page is reported, not interpreted |
| A single flipped bit in the log | The replay stops at the record that fails its checksum and keeps the records before it |
| A data file that was cut short at a page boundary and inside a page | The store refuses to open with a reported error |
| A log that was cut short | The torn tail is truncated and the store opens |
| A metadata page that claims a page count the file cannot back | The store refuses to open, and the store that was there before the forgery is untouched |
| A metadata page whose root is beyond its own page count | The store refuses to open |
| A staging area full of pages that name slots beyond the store | The pages are ignored while the area is read, and the store opens |
| A staging area whose length is not a multiple of a page | The store opens |
| A key or a value of any size, including the sizes at the limits | The write is accepted or refused with a reported error, and the engine keeps answering |
| A slot of a page that points past the end of the page | The page is refused with a reported error. The write that would have compacted it fails instead of reading outside the page |
| A slot of a page that points into the header of the page | The same. The header bytes are never exposed as the key of an entry |
| Two slots of a page that claim the same tuple | The same. The page contradicts itself and is refused |
| Two slots of a page that hold their keys out of order | The same. A search of the page is a binary search, so a page whose keys are not ordered cannot be answered with |

The tests catch a panic rather than merely reporting one, and they give every
operation a budget, so a deadlock is a failure of the same kind as a crash.
They also require that a store which opens after the damage still holds the
key that it held before it. A page that does not identify itself, or that
fails its checksum, is reported, and reporting it is the correct answer: the
damage is refused, not served. A key that comes back with a different value,
or that is not there any more, is a loss, and the tests fail on it.

The tests forge a page the way an adversary with write access to the data
directory would: the slot directory is rewritten and the checksum is computed
again, so the page passes every check that the read path makes. A checksum is
not a signature, and a page that verifies is not therefore a page that is
true. The engine therefore checks the page against itself as well — every slot
has to point inside the tuple region, the keys have to be in ascending order,
and the tuples must not overlap — because a page that contradicts itself can
answer a read with an entry that does not hold the key that was asked for.
A forgery that is internally consistent cannot be told apart from a page that
the engine wrote, and the engine does not claim that it can.

The one input that a penetration test found was a metadata page that claimed
more pages than the file holds. The page count is the identifier that the
engine hands out next, and the identifier of a page is multiplied by the size
of a page to reach the offset of the page in the file. A count that was large
enough to overflow that multiplication wrapped the offset around to a small
one, and the pages that followed were written on top of the pages that lived
there: the store destroyed its own data while it was running, and reported
nothing. In a build with the overflow checks enabled the same input panicked
instead. The metadata is now checked against the size of the file, the
multiplication is checked, and the counter is not allowed to wrap.

The second input that a penetration test found was a slot directory that
points outside the page that holds it. The compaction of a page copied the
tuples that its slots named without checking that they lay inside the page,
so a slot that named an offset past the end of the page read outside it and
panicked. The panic happened in the thread that flushes the memtable, so the
engine did not crash: it stopped making progress, and every write that it had
already acknowledged was never applied. The slot directory is now resolved
through the same bounds check that the readers of a slot use, and the page is
refused instead of being read out of bounds.

---

## 8. Catalog & Schema Management

### Schema Evolution

- **Non-blocking DDL**: schema changes don't lock tables
- **Lazy migration**: old data decoded with old schema, new data with new schema
- **Schema versioning**: every schema change gets a monotonic version ID
- **Backward-compatible changes**: add column, add index → online
- **Breaking changes**: drop column, change type → requires migration plan

### Catalog Storage

The catalog is itself stored in SonicDB (bootstrapped):

```
_system.collections    — collection metadata
_system.columns        — column definitions and types  
_system.indexes        — index metadata
_system.policies       — RLS/ABAC policies
_system.roles          — RBAC role definitions
_system.tenants        — tenant configuration
_system.audit_config   — audit policy configuration
```

---

## 9. Networking Layer

### SonicWire Protocol (Custom Binary)

```
Frame Layout:
┌──────────┬──────────┬──────────┬──────────────────┬──────────┐
│ Magic    │ Version  │ Msg Type │ Payload Length   │ Payload  │
│ (2B)     │ (1B)     │ (1B)     │ (4B)             │ (var)    │
│ 0x534E   │ 0x01     │          │                  │          │
└──────────┴──────────┴──────────┴──────────────────┴──────────┘

Message Types:
  0x01 = Query
  0x02 = QueryResult
  0x03 = Prepare
  0x04 = Execute
  0x05 = Error
  0x06 = Ping/Pong
  0x07 = Auth
  0x08 = AuthOK
  0x09 = Cancel
```

### Async I/O

- **Linux**: `io_uring` for zero-syscall I/O
- **macOS**: `kqueue` (via tokio)
- **Connection pooling**: bounded pool with backpressure
- **Pipelining**: multiple queries in flight per connection

### gRPC Server

- **tonic** (Rust gRPC framework)
- Full protobuf service definition
- Streaming results for large queries
- mTLS enforcement configurable

---

## 10. Distribution Layer (Phase 2+)

### Architecture

```mermaid
flowchart TB
    subgraph Cluster["SonicDB Cluster"]
        subgraph Node1["Node 1 (Leader)"]
            E1["Engine"]
            R1["Raft<br/>(Leader)"]
        end
        subgraph Node2["Node 2 (Follower)"]
            E2["Engine"]
            R2["Raft<br/>(Follower)"]
        end
        subgraph Node3["Node 3 (Follower)"]
            E3["Engine"]
            R3["Raft<br/>(Follower)"]
        end
    end

    C["Client"] --> Node1
    R1 <-->|"Raft Log"| R2
    R1 <-->|"Raft Log"| R3

    subgraph Sharding["Consistent Hash Ring"]
        S1["Shard 1<br/>keys: A-F"]
        S2["Shard 2<br/>keys: G-N"]
        S3["Shard 3<br/>keys: O-Z"]
    end
```

- **Raft consensus** for leader election and log replication
- **Consistent hashing** for automatic sharding
- **Range-based splits**: shards split when exceeding size threshold
- **Cross-shard transactions**: 2-phase commit with coordinator
- **Gossip protocol**: cluster membership and failure detection

---

## 11. Observability

### OpenTelemetry Integration

- **Traces**: every query gets a trace ID, spans for parse/plan/execute/storage
- **Metrics**: query latency histograms, buffer pool hit rates, WAL throughput
- **Logs**: structured logging with trace context
- **Exporters**: OTLP (Jaeger, Tempo), Prometheus metrics endpoint

### Built-in Diagnostics

```sonicql
-- Query execution stats
explain analyze users | where age > 25 | sort name

-- Buffer pool stats
system | stats buffer_pool

-- WAL stats
system | stats wal

-- Active queries
system | queries active

-- Collection stats (row count, size, compression ratio)
system | stats collection users
```

---

## 12. Project Structure

### 12.1 Phase 1 — as implemented

```
sonicdb/
├── Cargo.toml                          # Workspace root
├── Cargo.lock
├── README.md
├── LICENSE                             # Apache-2.0
├── .gitignore
├── .github/workflows/ci.yml            # Test, clippy, audit, acceptance benchmark
│
├── crates/
│   ├── sonic-core/                     # Shared types, errors, configuration
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── error.rs                # SonicError and its subsystems
│   │   │   ├── config.rs               # Configuration, environment, validation
│   │   │   ├── types/
│   │   │   │   ├── mod.rs
│   │   │   │   ├── datum.rs            # DataType, Value
│   │   │   │   └── schema.rs           # Schema, Field
│   │   │   └── util/mod.rs             # Alignment, varint
│   │   └── tests/edge_cases.rs
│   │
│   ├── sonic-query/                    # SonicQL compiler (Phase 2)
│   │   ├── Cargo.toml
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── token.rs                # Token kinds, keywords, spans
│   │   │   ├── lexer.rs                # Token stream from SonicQL text
│   │   │   ├── ast.rs                  # Statements, operations, expressions
│   │   │   ├── parser.rs               # Syntax tree from the token stream
│   │   │   ├── analyzer.rs             # Name resolution and type checking
│   │   │   ├── plan.rs                 # Plan tree, access paths, optimizer
│   │   │   ├── exec.rs                 # Operators that pull rows from the store
│   │   │   ├── catalog.rs              # Collection schemas, persisted catalog
│   │   │   ├── database.rs             # The entry point of the crate
│   │   │   ├── expr.rs                 # Expressions after analysis, and evaluation
│   │   │   ├── keys.rs                 # Keys that sort like the values they encode
│   │   │   ├── row.rs                  # The stored form of a row
│   │   │   ├── types.rs                # The meaning of values
│   │   │   ├── write.rs                # Insert, upsert, update, and delete
│   │   │   └── diagnostic.rs           # Errors that point at the query text
│   │   └── tests/
│   │       ├── parser.rs
│   │       └── database.rs
│   │
│   └── sonic-storage/                  # Storage engine
│       ├── Cargo.toml
│       ├── src/
│       │   ├── lib.rs
│       │   ├── engine.rs               # StorageEngine facade, recovery, flush
│       │   ├── page.rs                 # 16KB slotted page, header, checksum
│       │   ├── meta.rs                 # Metadata page, magic, format version
│       │   ├── double_write.rs         # Staging area, torn page recovery
│       │   ├── security.rs             # Store file permissions
│       │   ├── wal/
│       │   │   ├── mod.rs
│       │   │   ├── record.rs           # Framed records, CRC32C
│       │   │   ├── segment.rs          # Segment files, torn tail detection
│       │   │   ├── writer.rs           # Append, group commit, rotation
│       │   │   └── reader.rs           # Point-in-time replay
│       │   ├── memtable/
│       │   │   ├── mod.rs              # Mutable plus immutable queue
│       │   │   └── skiplist.rs         # Lock-free skip list over an arena
│       │   ├── row_store/
│       │   │   ├── mod.rs
│       │   │   ├── btree.rs            # B+ tree, splits, structure guard
│       │   │   └── cursor.rs           # Leaf chain iterator
│       │   ├── buffer_pool/
│       │   │   ├── mod.rs
│       │   │   ├── pool.rs             # Frames, CLOCK sweep, dirty tracking
│       │   │   ├── arena.rs            # Bump allocator, zeroizing release
│       │   │   └── prefetch.rs         # Sequential read-ahead
│       │   └── mmap/
│       │       ├── mod.rs
│       │       └── region.rs           # Mapping lifecycle, page writes
│       └── tests/
│           ├── common/mod.rs           # Deterministic generator, timeouts
│           ├── edge_cases.rs
│           ├── properties.rs
│           ├── engine.rs
│           ├── batch.rs                # A batch is one write
│           ├── crash.rs                # A crash of a real process
│           ├── scan.rs                 # Bounded scans
│           ├── read_only.rs            # A store that is opened for reading
│           ├── quota.rs                # The limits of the store
│           └── security.rs              # Penetration tests, hostile input
│
├── benches/                            # Benchmark and acceptance harness
│   ├── Cargo.toml
│   ├── src/
│   │   ├── lib.rs                      # Options, generator, percentiles
│   │   ├── storage_bench.rs            # The acceptance scenarios
│   │   └── main.rs                     # Command line entry point
│   └── benches/
│       ├── micro.rs                    # Criterion component benchmarks
│       └── acceptance.rs               # The Phase 1 acceptance measurement
│
└── docs/
    └── SONICDB_ARCHITECTURE.md
```

### 12.2 Planned layout

The crates that are not written yet follow the structure below. The
`sonic-security` crate carries the security subsystem and `sonic-column` the
columnar store. The `sonic-query` crate exists already and is listed in §12.1;
it carries the SonicQL compiler, and the security barrier and the leakproof
function annotations described in §7.1.1 still belong to it. The
`sonic-security` crate carries the GCM-SIV cipher, the blind index, and the
fail-closed audit sink described in §7.2, §7.2.2, and §7.4.1.

```
crates/
├── sonic-column/      # Segment writer, codecs, zone maps, vectorised scan
├── sonic-security/    # RLS, encryption, masking, audit, RBAC, authentication
├── sonic-transaction/ # MVCC, snapshot isolation, SSI, garbage collection
└── sonic-server/      # SonicWire server, gRPC server, CLI
```

---

## 13. Phased Roadmap

### Phase 1: Foundation (The Heartbeat) — **Complete**
> Build the core storage engine and prove sub-millisecond performance.

| # | Task | Deliverable | Status |
|---|---|---|---|
| 1.1 | Core types & error handling | `sonic-core` crate | Done |
| 1.2 | WAL implementation | Append, replay, group commit, checksum | Done |
| 1.3 | MemTable (skip list) | Lock-free concurrent write buffer | Done |
| 1.4 | B+ Tree row store | Insert, get, range scan, page splits | Done |
| 1.5 | mmap reader | Zero-copy page reads | Done |
| 1.6 | Buffer pool | Arena allocator, clock-sweep eviction | Done |
| 1.7 | Microbenchmarks | Prove < 500μs point reads | Done |

**Exit criteria**: `cargo bench` shows p99 point-read latency < 500μs on 1M records.

**Measured**: 1,000,000 records, 200,000 point reads. The worst p99 that was
observed across repeated runs is **164.08µs**, against a budget of 500µs, and
every run passed with a margin of at least three times the budget. On an
idle host the worst p99 of a run was between 10.62µs and 63.50µs. The full
table is in §14.

**What Phase 1 adds beyond the original plan**, because each of these was a
defect that the plan did not anticipate:

| Addition | Reason |
|---|---|
| A structure guard on the B+ tree | A writer could publish a separator into a parent that a concurrent split had already moved the child out of. The subtree became unreachable and the rows in it were lost |
| A page magic, an identity check, and a verified checksum | A page that was never written was accepted as valid storage instead of being rejected |
| A page-identity check on the dirty flag of a buffer pool frame | A frame that was handed to another page during a write-back lost its dirty flag, and the page was never persisted |
| Owner-only permissions on the store files, and a refusal to start in production | The store files were created with the umask of the process, which is commonly world-readable |
| A redacted `Debug` for `Value` | The derived implementation printed the plaintext into every log line that formatted a value |
| A tombstone tag on the memtable | An empty value was indistinguishable from a delete |
| `u32` lengths in the log framing | A `u16` length silently corrupted every value above 64KiB |
| A double write buffer | A page that a power loss tore while it was written could not be interpreted, and the tree cannot descend past an unreadable page, so the store could not be opened at all |
| An idempotent close | The drop of an engine closed it a second time, and the second flush failed against a closed log in the middle, which left the staging area populated and hid a corrupted metadata page on the next start |
| A log sequence number on every page | The page header documented a field that the tree never wrote, and the flush applied the memtable in key order rather than in the order of the log |
| A report when a page that is not resident is marked dirty | The buffer pool dropped the modification silently, which is a bug that only shows up as missing data much later |
| A read ahead that never reads ahead | The read ahead triggered itself, and the nesting grew as deep as the pool was large. A forward walk over consecutive pages overflowed the stack of the thread and aborted the process |
| A read that answers instead of restarting | The read validated the version of every page of its path, so a write to another key of the same leaf restarted it. A reader that competed with a writer ran out of attempts and reported contention even though it had the answer in hand |
| A split that is atomic | The pages that a split needs were allocated while the split was already moving entries, so a split that could not get a page left those entries in a page that the tree cannot reach, and their keys were gone |
| A split that is chosen by the space | A split that was chosen by the number of entries could place an entry that fills a page together with entries that no longer fit, and the tree could not carry the write |
| A limit on the size of a key | A key that the tree could never route was accepted, and the tree could not grow around it |
| A checksum over the header and the payload of a log record | A damaged record header was interpreted, and a length or a type was read out of bytes that were never verified |
| A checksum over the header of a segment, and a rebuild of it | A segment whose header was damaged hid every record behind it |
| A repair of the log when it is opened | A log that a power loss cut short was not truncated at its last record that verifies, so the store could not be opened |
| A floor under the sequence number of the log | The writer could hand out a sequence number that the metadata page had already recorded, and a record that was already applied was applied again |
| An arena per memtable | The arena of every memtable that was ever flushed stayed allocated, and the store grew without bound under a steady write load |
| A staging of every page that reaches the store | The eviction path wrote a page into the store without a staged copy, so a page that a power loss tore while it was evicted could not be interpreted |
| A memtable that is released only after the flush succeeded | A flush that failed dropped the memtable, and the next checkpoint stepped over the entries that it held |
| A memtable that stays visible until it is released | A flush made the committed writes invisible, because the reader stopped looking at the memtable as soon as the flush began |
| The metadata checked against the file | A metadata page that claimed more pages than the file holds made the identifier of the next page wrap around, so the pages that followed were written over the pages that lived there. The store destroyed its own data while it was running and reported nothing |
| A counter of page identifiers that cannot wrap | The identifier of the metadata page was handed out a second time when the counter wrapped, so a page overwrote the metadata of the store |
| A bounded read of the staging area | A staged page that named a slot beyond the end of the store was held in memory before it was skipped, so a staging area that was replaced with a file the store cannot justify cost the store its memory |
| A replacement that splits | A write that found its key in a leaf that it never looked at was refused, because a concurrent writer had inserted the key between the two descents of the write |
| A slot directory that is verified | The compaction of a page copied the tuples that its slots named without checking that they lay inside the page, so a slot that named an offset past the end of the page read out of bounds. The panic happened in the thread that flushes the memtable, so the engine stopped making progress instead of crashing, and the writes that it had acknowledged were never applied |
| An insert that keeps the keys of a page in order | A page could be built whose keys were out of order, which the binary search of the row store cannot answer with, and which the store refused to read back |
| A payload reader that cannot slice past the end | A value that was shorter than the header of a memtable value panicked the reader of the payload, because the tag byte alone was taken as proof that the value carried a header |

---

### Phase 2: The Voice (SonicQL Parser)
> Give the engine a language.

| # | Task | Deliverable | Status |
|---|---|---|---|
| 2.1 | Lexer / tokenizer | Token stream from SonicQL text | Done |
| 2.2 | Parser / AST builder | Full SonicQL grammar → AST | Done |
| 2.3 | Semantic analyzer | Type checking, name resolution | Done |
| 2.4 | Logical planner | AST → logical plan tree | Done |
| 2.5 | Physical planner | Logical → physical plan with cost model | Not done |
| 2.6 | Basic optimizer | Predicate pushdown, projection pruning | Done |

**Exit criteria**: Parse, plan, and execute `users | where age > 25 | pick name | sort name | take 10`.

The exit criteria are met: the query runs end to end in the tests of the
`sonic-query` crate. The crate carries a single plan representation, so there
is no separate physical plan and no cost model, and the access path is chosen
when the plan is optimized instead (2.5). Window functions and subqueries in
expressions are refused by the analyzer, which names the phase that will carry
them, so both belong to Phase 3.

---

### Phase 3: The Engine (Vectorized Execution)
> ClickHouse-class scan performance.

| # | Task | Deliverable | Status |
|---|---|---|---|
| 3.1 | Columnar segment writer | PAX segments with encoding | Not done |
| 3.2 | Compression codecs | Dictionary, RLE, delta, bitpack | Not done |
| 3.3 | Zone maps | Min/max skip for segment pruning | Not done |
| 3.4 | Vectorized scan operator | Batch-of-1024 columnar reads | Not done |
| 3.5 | SIMD filter kernels | NEON (ARM) filter/compare/aggregate | Not done |
| 3.6 | Hash join + merge join | Both strategies with cardinality switching | Not done |
| 3.7 | Hash aggregate | Grouped aggregation | Not done |
| 3.8 | Sort operator | pdqsort + external sort | Not done |
| 3.9 | Window functions | rank, row_number, sum-over | Not done |
| 3.10 | Pipeline scheduler | Morsel-driven parallelism | Not done |
| 3.11 | Subqueries | `in (subquery)`, `exists`, scalar subqueries, decorrelation | Not done |
| 3.12 | Full-text index | Tokenizer, inverted index, `using fulltext`, relevance ranking | Not done |
| 3.13 | Geospatial types | `geo_polygon`, containment and distance predicates, R-tree index | Not done |

**Exit criteria**: TPC-H Q1 on 10GB dataset completes in < 2 seconds.

None of the columnar work is written yet, and the crate that carries it does
not exist. The row engine already matches a join through a hash table and
groups an aggregation, but the vectorised forms, the merge join, and the
columnar segments belong to this phase. A window function and a subquery in an
expression are refused by the analyzer with the phase that will carry them.

---

### Phase 4: The Shield (Security)
> PostgreSQL-grade security, woven into the engine.

| # | Task | Deliverable | Design |
|---|---|---|---|
| 4.1 | RBAC engine | Roles, grants, permission checks | |
| 4.2 | RLS compiler | Policy → filter predicate injection | Security barrier, leakproof functions, §7.1.1 |
| 4.3 | Column encryption | AES-256-GCM-SIV with key hierarchy | Derived nonces, persisted counters, §7.2.1 |
| 4.4 | Blind index | Keyed HMAC index beside the ciphertext | Per tenant and per column, §7.2.2 |
| 4.5 | Field masking | Mask rules in projection operators | |
| 4.6 | ABAC policy engine | Attribute-based access evaluation | |
| 4.7 | Immutable audit log | Hash-chained append-only log | Fail-closed on a write failure, §7.4.1 |
| 4.8 | Multi-tenant isolation | Namespace separation + quotas | Tenant-partitioned buffer pool, §7.5.1 |
| 4.9 | Authentication | SCRAM-SHA-256 + mTLS + token auth | |
| 4.10 | Memory hygiene | Core dumps disabled, locked pages, zeroizing keys | §7.8 |

**Exit criteria**: RLS-filtered query on 10M rows adds < 5% overhead vs. unfiltered.

The security work that Phase 1 already delivered is not repeated here: the
store file permissions and the refusal to start in production (§7.9), the
page integrity controls (§7.10), and the redacted diagnostics (§7.8) are part
of the foundation rather than of the shield.

---

### Phase 5: The Pulse (Transactions)
> ACID guarantees with tunable consistency.

| # | Task | Deliverable |
|---|---|---|
| 5.1 | MVCC version store | Version chains, visibility checks |
| 5.2 | Snapshot isolation | MVCC timestamp-based reads |
| 5.3 | Serializable (SSI) | Write-write conflict detection |
| 5.4 | Read-your-writes | Causal consistency tracking |
| 5.5 | Eventual consistency | Relaxed reads for analytics |
| 5.6 | Crash recovery | WAL replay, redo/undo |
| 5.7 | Garbage collection | Epoch-based version reclamation |

**Exit criteria**: ACID compliance verified with Jepsen-style testing.

---

### Phase 6: The Wire (Networking)
> Client-server mode with custom protocol.

| # | Task | Deliverable |
|---|---|---|
| 6.1 | SonicWire protocol | Binary frame codec |
| 6.2 | TCP server (tokio) | Async accept + connection handling |
| 6.3 | TLS 1.3 | rustls integration |
| 6.4 | Connection pooling | Bounded pool with backpressure |
| 6.5 | gRPC server (tonic) | Protobuf service definition |
| 6.6 | CLI client (REPL) | Interactive query shell |

**Exit criteria**: Remote client achieves < 1ms round-trip for point queries on localhost.

---

### Phase 7: The Migration (Hot/Cold Tiering)
> Automatic data lifecycle management.

| # | Task | Deliverable |
|---|---|---|
| 7.1 | Migration engine | Row-store → column-store mover |
| 7.2 | Access tracking | Per-page access counters |
| 7.3 | Policy engine | Time-based + access-based triggers |
| 7.4 | Background scheduler | Non-blocking async migration |
| 7.5 | Time-series features | Retention policies, downsampling |
| 7.6 | Continuous aggregates | `create continuous agg`, incremental refresh on a schedule |

---

### Phase 8: The Eyes (Observability)
> Full OpenTelemetry integration.

| # | Task | Deliverable |
|---|---|---|
| 8.1 | Trace instrumentation | Per-query trace spans |
| 8.2 | Metrics collection | Prometheus-format metrics |
| 8.3 | Structured logging | JSON logging with trace context |
| 8.4 | System diagnostics | `explain analyze`, `system stats` |
| 8.5 | Dashboard templates | Grafana dashboards |

---

### Phase 9: The Swarm (Distribution) — Future
> Graduate from single-node to distributed cluster.

| # | Task | Deliverable |
|---|---|---|
| 9.1 | Raft consensus | Leader election, log replication |
| 9.2 | Consistent hashing | Automatic shard placement |
| 9.3 | Range splits | Dynamic shard splitting |
| 9.4 | Cross-shard queries | Distributed query execution |
| 9.5 | 2PC coordinator | Distributed transactions |
| 9.6 | Gossip protocol | Membership + failure detection |

---

## 14. Benchmarking Strategy

### Targets

| Metric | Target | Comparison |
|---|---|---|
| Point read (hot, cached) | < 100μs p99 | Redis: ~100μs |
| Point read (warm, mmap) | < 500μs p99 | PostgreSQL: ~1ms |
| Scan 1M rows (columnar) | < 50ms | ClickHouse: ~100ms |
| Insert (single, sync WAL) | < 200μs | PostgreSQL: ~500μs |
| Insert (batch 1K, async) | < 1ms | ClickHouse: ~2ms |
| TPC-H Q1 (10GB) | < 2s | ClickHouse: ~3s |
| Memory (idle, 1M rows) | < 50MB RSS | SQLite: ~30MB |
| Binary size | < 20MB | SQLite: ~1MB |

### Phase 1 measurement

Measured on an Apple Silicon host, 1,000,000 records of 100 byte values,
200,000 point reads per scenario. The acceptance harness exits with a
non-zero status when the ninety-ninth percentile leaves the budget, and it
runs both as the `sonic-bench` binary and as the `acceptance` benchmark
target, so `cargo bench` reports the outcome of the exit criterion.

| Scenario | p50 | p95 | p99 | p99.9 | max | Buffer pool | Hit rate |
|---|---|---|---|---|---|---|---|
| Hot, fully cached | 3.71µs | 25.46µs | 164.08µs | 1.11ms | 45.84ms | 8192 frames | 85.7% |
| Warm, read through the mapping | 15.88µs | 25.88µs | 119.92µs | 481.00µs | 8.87ms | 3480 frames | 74.7% |

The table gives the worst value that was observed for every measurement
across every run of the harness, so it is an upper bound and not a typical
run, and it was taken while the host was busy with work that had nothing to
do with the engine. The write phase took between 0.96s and 2.78s and the
flush of the row store took between 3.78s and 40.95s.

The three conditions that were measured are worth separating, because they
differ by more than an order of magnitude. On an idle host the worst p99 of a
run was between 10.62µs and 63.50µs, and the flush took between 3.78s and
5.85s. A host that was running the test suite at the same time pushed the
flush to 40.95s and the worst p99 to 63.50µs. A host that was busy with
unrelated work, with a load average above thirteen, pushed the worst p99 to
164.08µs and the flush to 12.61s. Every run of the criterion passed, and the
margin against the budget never fell below three times the budget.

The engine was measured against the revision before the security controls of
§7.11, on the same host and under the same load, to show that the controls
cost nothing: the flush of the pre-security revision took 6.13s, 6.35s and
6.57s, and the flush of the revision with the controls took 5.81s, 6.60s and
6.81s, and the two distributions of the ninety-ninth percentile overlap.

The slot directory of a page is verified when the page is read (§4.1), which
costs 3.8µs for a page of six hundred entries. The engine was measured
against the revision without that verification, on the same host, alternating
between the two binaries so that both saw the same load: the flush of the
revision without the verification took 7.14s, 8.07s, 10.09s and 7.27s, and
the flush of the revision with the verification took 6.71s, 10.66s, 7.46s and
6.70s. The two distributions overlap, and the fastest run of the revision with
the verification was faster than the fastest run of the revision without it,
so the verification costs nothing that a measurement can see. The host ran
under a load average above twenty for the whole of that comparison, which is
why the spread of both distributions is so wide and why the ninety-ninth
percentile of that comparison is not quoted: it moved by more than the
difference between the two revisions.

The flush is slower than it was before the double write buffer, and that is
the price of the guarantee: every page is written twice, once into the
staging area and once into the store, and the staging area is made durable
before the store is. The pages that the buffer pool evicts while the flush
runs are staged as well, so the staging area holds more than the pages of
the flush alone. The alternative is a store that a power loss can leave
unopenable, which is not a trade worth making.

Component level numbers from the criterion benchmarks, which isolate the
parts of the request:

| Component | Time | Note |
|---|---|---|
| Slotted page insert | 82ns | Includes the tuple copy and the slot shift |
| Slotted page lookup | 68ns | Binary search over the slot array |
| Page checksum | 818ns | CRC32C over 16KiB, hardware accelerated |
| B+ tree point read | 236ns | The complete descent and the lookup |
| B+ tree insert | 1.27µs | Includes the descent and the in-page write |
| Log record encode | 165ns | Framing, CRC32C, and the allocation |
| Log record decode | 73ns | Framing and the checksum verification |
| Memtable lookup | 74ns | Lock-free skip list, arena-backed value |

Two of these numbers are worth keeping in mind. The page checksum costs more
than the lookup it protects, which is why it is computed on writeback and on a
read from the store, and not on every access to a resident page. And the
write-back path must never be made durable on its own: a synchronisation for
every evicted page made the flush of a million records take 65.88s instead of
3.78s, and made an insert into a growing tree cost 71.3µs instead of 16.6µs.
The staging area is therefore made durable once for a whole batch of pages.
The log can rebuild every page that a write back did not reach, so a write
back that is not durable is a question of performance and not of correctness.

### Benchmark Suite

- **Microbenchmarks**: B+ tree ops, WAL append, encoding/decoding, SIMD kernels
- **Component benchmarks**: Storage read/write, query compilation, execution operators
- **End-to-end**: TPC-H, TPC-C, YCSB workloads
- **Latency distribution**: p50, p99, p999 histograms
- **Resource profiling**: RSS, CPU, I/O bandwidth, syscall count

---

> [!IMPORTANT]
> This architecture document is the blueprint. Phase 1 — the storage engine foundation, the heartbeat of SonicDB — is complete and measured against its exit criterion. Every subsequent phase builds on the previous one. No shortcuts, no placeholders, no TODOs.

---

*SonicDB — Breaking the sound barrier of database performance.*
