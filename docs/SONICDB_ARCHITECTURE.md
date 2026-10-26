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
- Prefix compression for string keys
- Suffix truncation in internal nodes
- Optimistic lock coupling for concurrent traversal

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

**Durability Modes** (tunable per-query):
- `sync`: fsync every commit (strongest, ~200μs latency on NVMe)
- `batch`: group commit every 1ms (good throughput, ~1ms latency)
- `async`: write to OS buffer, don't fsync (fastest, risk of last-ms data loss)

### 4.4 Buffer Pool Manager

- **Write-side only** — reads go through mmap
- **Arena allocator** — pre-allocated 2MB huge pages
- **Clock-sweep eviction** — O(1) amortized page replacement
- **Dirty page tracking** — bitmap for efficient flush
- **Pre-fetcher** — sequential scan detection triggers ahead-of-time I/O
- **No `malloc` in hot path** — all allocations from pre-reserved arenas

### 4.5 Hot/Cold Data Migration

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

1. On startup: scan WAL from last checkpoint
2. Redo all committed transactions
3. Undo all uncommitted transactions
4. Rebuild in-memory indexes from base pages
5. Resume normal operation

**Recovery time target**: < 2 seconds for 1GB WAL

---

## 7. Security Subsystem

> [!CAUTION]
> Security is not a layer — it's woven into every stage of query compilation and execution. RLS filters are injected at the optimizer level, not bolted on at the result level.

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

### 7.2 Column-Level Encryption

- **Algorithm**: AES-256-GCM (authenticated encryption)
- **Key management**: Per-tenant keys, rotatable without re-encryption (envelope encryption)
- **Where**: Encryption happens in the buffer pool (write path), decryption in the executor (read path, only if authorized)
- **Key hierarchy**:

```
Master Key (HSM / KMS)
  └── Tenant Key (encrypted by Master)
       └── Column Key (encrypted by Tenant Key)
            └── Data (encrypted by Column Key)
```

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

### 7.5 Multi-Tenant Isolation

- **Namespace isolation**: each tenant's data in separate B+ tree / column segments
- **Resource quotas**: max memory, max CPU time, max storage per tenant
- **Cross-tenant queries impossible**: enforced at storage layer, not application
- **Tenant-aware buffer pool**: prevent one tenant from evicting another's pages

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

```
sonicdb/
├── Cargo.toml                          # Workspace root
├── README.md
├── LICENSE
│
├── crates/
│   ├── sonic-core/                     # Shared types, errors, config
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── types/                  # DataType, Value, ScalarValue
│   │       │   ├── mod.rs
│   │       │   ├── datum.rs            # Core datum types
│   │       │   ├── schema.rs           # Schema, Field, ColumnDef
│   │       │   └── arrow_interop.rs    # Arrow format integration
│   │       ├── error.rs                # SonicError enum, Result alias
│   │       ├── config.rs               # Configuration structs
│   │       └── util/                   # CRC32C, checksums, hash utils
│   │
│   ├── sonic-storage/                  # Storage engine
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── wal/                    # Write-Ahead Log
│   │       │   ├── mod.rs
│   │       │   ├── writer.rs           # WAL append (group commit)
│   │       │   ├── reader.rs           # WAL replay (recovery)
│   │       │   ├── segment.rs          # 64MB segment files
│   │       │   └── record.rs           # WAL record types
│   │       ├── row_store/              # B+ Tree row store
│   │       │   ├── mod.rs
│   │       │   ├── btree.rs            # B+ tree implementation
│   │       │   ├── page.rs             # Page layout (16KB)
│   │       │   ├── node.rs             # Internal/leaf nodes
│   │       │   ├── cursor.rs           # Iterator/cursor
│   │       │   └── bloom.rs            # Bloom filter per page
│   │       ├── column_store/           # Columnar storage
│   │       │   ├── mod.rs
│   │       │   ├── segment.rs          # Column segment file
│   │       │   ├── encoding/           # Compression codecs
│   │       │   │   ├── mod.rs
│   │       │   │   ├── dictionary.rs
│   │       │   │   ├── rle.rs
│   │       │   │   ├── delta.rs
│   │       │   │   ├── bitpack.rs
│   │       │   │   └── lz4.rs
│   │       │   ├── zone_map.rs         # Min/max per segment
│   │       │   └── writer.rs           # Segment builder
│   │       ├── buffer_pool/            # Write-path buffer manager
│   │       │   ├── mod.rs
│   │       │   ├── pool.rs             # Page pool + clock sweep
│   │       │   ├── arena.rs            # Arena allocator
│   │       │   └── prefetch.rs         # Sequential I/O prefetcher
│   │       ├── mmap/                   # Read-path mmap manager
│   │       │   ├── mod.rs
│   │       │   └── region.rs           # mmap region lifecycle
│   │       ├── memtable/               # In-memory write buffer
│   │       │   ├── mod.rs
│   │       │   └── skiplist.rs         # Lock-free skip list
│   │       ├── migration/              # Hot → cold data mover
│   │       │   ├── mod.rs
│   │       │   └── policy.rs           # Time/access-based triggers
│   │       └── compaction/             # Background compaction
│   │           ├── mod.rs
│   │           └── strategy.rs         # Tiered / leveled
│   │
│   ├── sonic-query/                    # SonicQL compiler
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── lexer/                  # Tokenizer
│   │       │   ├── mod.rs
│   │       │   ├── token.rs            # Token types
│   │       │   └── scanner.rs          # Character scanner
│   │       ├── parser/                 # AST builder
│   │       │   ├── mod.rs
│   │       │   ├── ast.rs              # AST node types
│   │       │   ├── expr.rs             # Expression parser
│   │       │   └── stmt.rs             # Statement parser
│   │       ├── analyzer/               # Semantic analysis
│   │       │   ├── mod.rs
│   │       │   ├── type_check.rs       # Type inference/checking
│   │       │   ├── resolver.rs         # Name resolution
│   │       │   └── validator.rs        # Semantic validation
│   │       ├── planner/                # Query planning
│   │       │   ├── mod.rs
│   │       │   ├── logical.rs          # Logical plan nodes
│   │       │   ├── physical.rs         # Physical plan nodes
│   │       │   ├── optimizer.rs        # Cost-based optimizer
│   │       │   ├── statistics.rs       # Cardinality estimation
│   │       │   └── rules/              # Optimization rules
│   │       │       ├── mod.rs
│   │       │       ├── predicate_pushdown.rs
│   │       │       ├── projection_pushdown.rs
│   │       │       ├── join_reorder.rs
│   │       │       └── rls_injection.rs  # Security filter injection
│   │       └── ir/                     # Intermediate representation
│   │           ├── mod.rs
│   │           └── batch_ir.rs         # Vectorized IR
│   │
│   ├── sonic-executor/                 # Vectorized execution
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── pipeline/               # Push-based pipeline
│   │       │   ├── mod.rs
│   │       │   └── scheduler.rs        # Morsel-driven parallelism
│   │       ├── operators/              # Physical operators
│   │       │   ├── mod.rs
│   │       │   ├── scan.rs             # Table scan (row + col)
│   │       │   ├── filter.rs           # SIMD-accelerated filter
│   │       │   ├── project.rs          # Column projection
│   │       │   ├── hash_join.rs        # Hash join (partitioned)
│   │       │   ├── merge_join.rs       # Merge join
│   │       │   ├── nested_loop.rs      # Nested loop join
│   │       │   ├── hash_aggregate.rs   # Hash-based aggregation
│   │       │   ├── sort.rs             # pdqsort / external sort
│   │       │   ├── limit.rs            # Take/skip
│   │       │   ├── window.rs           # Window functions
│   │       │   └── union.rs            # Union / intersect
│   │       ├── simd/                   # SIMD kernels
│   │       │   ├── mod.rs
│   │       │   ├── filter_kernel.rs    # Vectorized predicate eval
│   │       │   ├── aggregate_kernel.rs # Vectorized sum/min/max/avg
│   │       │   ├── compare_kernel.rs   # Vectorized comparison
│   │       │   └── hash_kernel.rs      # Vectorized hashing
│   │       ├── cache/                  # Result cache
│   │       │   ├── mod.rs
│   │       │   └── lru.rs              # LRU eviction
│   │       └── adaptive/              # Runtime plan switching
│   │           └── mod.rs
│   │
│   ├── sonic-txn/                      # Transaction manager
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── mvcc/                   # MVCC implementation
│   │       │   ├── mod.rs
│   │       │   ├── version_store.rs    # Version chain management
│   │       │   ├── timestamp.rs        # Hybrid logical clocks
│   │       │   └── garbage.rs          # Version GC (epoch-based)
│   │       ├── isolation/              # Isolation levels
│   │       │   ├── mod.rs
│   │       │   ├── serializable.rs     # SSI (Serializable Snapshot)
│   │       │   ├── snapshot.rs         # Snapshot isolation
│   │       │   ├── read_committed.rs
│   │       │   └── eventual.rs
│   │       └── recovery/               # Crash recovery
│   │           ├── mod.rs
│   │           └── checkpoint.rs       # Fuzzy checkpointing
│   │
│   ├── sonic-security/                 # Security subsystem
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── rls/                    # Row-Level Security
│   │       │   ├── mod.rs
│   │       │   ├── policy.rs           # Policy definition
│   │       │   ├── compiler.rs         # Policy → filter predicate
│   │       │   └── evaluator.rs        # Runtime evaluation
│   │       ├── encryption/             # Column-level encryption
│   │       │   ├── mod.rs
│   │       │   ├── aes_gcm.rs          # AES-256-GCM
│   │       │   ├── key_manager.rs      # Key hierarchy + rotation
│   │       │   └── envelope.rs         # Envelope encryption
│   │       ├── masking/                # Field-level masking
│   │       │   ├── mod.rs
│   │       │   ├── rules.rs            # Mask type definitions
│   │       │   └── applicator.rs       # Apply masks in projection
│   │       ├── audit/                  # Immutable audit log
│   │       │   ├── mod.rs
│   │       │   ├── logger.rs           # Append-only log writer
│   │       │   ├── hasher.rs           # Hash chain (SHA-256)
│   │       │   └── query.rs            # Audit log querying
│   │       ├── auth/                   # Authentication
│   │       │   ├── mod.rs
│   │       │   ├── scram.rs            # SCRAM-SHA-256
│   │       │   ├── token.rs            # JWT/PASETO
│   │       │   └── mtls.rs             # Mutual TLS
│   │       ├── rbac/                   # Role-Based Access Control
│   │       │   ├── mod.rs
│   │       │   ├── role.rs             # Role definitions
│   │       │   ├── grant.rs            # Permission grants
│   │       │   └── checker.rs          # Permission evaluation
│   │       ├── abac/                   # Attribute-Based Access
│   │       │   ├── mod.rs
│   │       │   ├── policy.rs           # ABAC policy engine
│   │       │   └── context.rs          # Session context
│   │       └── tenant/                 # Multi-tenant isolation
│   │           ├── mod.rs
│   │           ├── namespace.rs        # Namespace boundaries
│   │           └── quota.rs            # Resource quotas
│   │
│   ├── sonic-catalog/                  # Schema & metadata
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── schema.rs               # Collection schema
│   │       ├── index.rs                # Index metadata
│   │       ├── evolution.rs            # Schema evolution
│   │       └── bootstrap.rs            # System catalog init
│   │
│   ├── sonic-net/                      # Networking
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── protocol/               # SonicWire binary protocol
│   │       │   ├── mod.rs
│   │       │   ├── frame.rs            # Frame encoding/decoding
│   │       │   └── message.rs          # Message types
│   │       ├── server/                 # TCP/TLS server
│   │       │   ├── mod.rs
│   │       │   ├── listener.rs         # Accept loop
│   │       │   └── handler.rs          # Connection handler
│   │       ├── grpc/                   # gRPC server (tonic)
│   │       │   ├── mod.rs
│   │       │   └── service.rs          # gRPC service impl
│   │       └── connection/             # Connection management
│   │           ├── mod.rs
│   │           └── pool.rs             # Connection pool
│   │
│   ├── sonic-distributed/              # Distribution (Phase 2+)
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── raft/                   # Raft consensus
│   │       ├── sharding/               # Consistent hashing
│   │       └── coordinator/            # 2PC coordinator
│   │
│   ├── sonic-telemetry/                # Observability
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── traces.rs               # OpenTelemetry traces
│   │       ├── metrics.rs              # Prometheus metrics
│   │       └── logging.rs              # Structured logging
│   │
│   └── sonic-embedded/                 # Embedded library API
│       ├── Cargo.toml
│       └── src/
│           └── lib.rs                  # pub fn open(path) -> SonicDB
│
├── bins/
│   ├── sonic-server/                   # Server binary
│   │   ├── Cargo.toml
│   │   └── src/
│   │       └── main.rs
│   └── sonic-cli/                      # CLI client (REPL)
│       ├── Cargo.toml
│       └── src/
│           └── main.rs
│
├── proto/                              # Protobuf definitions
│   └── sonic/
│       └── v1/
│           ├── service.proto           # gRPC service
│           ├── query.proto             # Query messages
│           └── types.proto             # Common types
│
├── benches/                            # Benchmarks
│   ├── Cargo.toml
│   └── src/
│       ├── storage_bench.rs
│       ├── query_bench.rs
│       └── e2e_bench.rs
│
├── tests/                              # Integration tests
│   ├── storage_tests.rs
│   ├── query_tests.rs
│   ├── security_tests.rs
│   └── txn_tests.rs
│
├── docs/                               # Documentation
│   ├── sonicql-spec.md                 # Language specification
│   ├── wire-protocol.md                # Protocol specification
│   └── security-model.md              # Security architecture
│
└── docker/                             # Container configs
    ├── Dockerfile                      # Multi-stage build
    └── docker-compose.yml              # Dev/test cluster
```

---

## 13. Phased Roadmap

### Phase 1: Foundation (The Heartbeat)
> Build the core storage engine and prove sub-millisecond performance.

| # | Task | Deliverable |
|---|---|---|
| 1.1 | Core types & error handling | `sonic-core` crate |
| 1.2 | WAL implementation | Append, replay, group commit, checksum |
| 1.3 | MemTable (skip list) | Lock-free concurrent write buffer |
| 1.4 | B+ Tree row store | Insert, get, range scan, page splits |
| 1.5 | mmap reader | Zero-copy page reads |
| 1.6 | Buffer pool (write path) | Arena allocator, clock-sweep eviction |
| 1.7 | Microbenchmarks | Prove < 500μs point reads |

**Exit criteria**: `cargo bench` shows p99 point-read latency < 500μs on 1M records.

---

### Phase 2: The Voice (SonicQL Parser)
> Give the engine a language.

| # | Task | Deliverable |
|---|---|---|
| 2.1 | Lexer / tokenizer | Token stream from SonicQL text |
| 2.2 | Parser / AST builder | Full SonicQL grammar → AST |
| 2.3 | Semantic analyzer | Type checking, name resolution |
| 2.4 | Logical planner | AST → logical plan tree |
| 2.5 | Physical planner | Logical → physical plan with cost model |
| 2.6 | Basic optimizer | Predicate pushdown, projection pruning |

**Exit criteria**: Parse, plan, and execute `users | where age > 25 | pick name | sort name | take 10`.

---

### Phase 3: The Engine (Vectorized Execution)
> ClickHouse-class scan performance.

| # | Task | Deliverable |
|---|---|---|
| 3.1 | Columnar segment writer | PAX segments with encoding |
| 3.2 | Compression codecs | Dictionary, RLE, delta, bitpack |
| 3.3 | Zone maps | Min/max skip for segment pruning |
| 3.4 | Vectorized scan operator | Batch-of-1024 columnar reads |
| 3.5 | SIMD filter kernels | NEON (ARM) filter/compare/aggregate |
| 3.6 | Hash join + merge join | Both strategies with cardinality switching |
| 3.7 | Hash aggregate | Grouped aggregation |
| 3.8 | Sort operator | pdqsort + external sort |
| 3.9 | Window functions | rank, row_number, sum-over |
| 3.10 | Pipeline scheduler | Morsel-driven parallelism |

**Exit criteria**: TPC-H Q1 on 10GB dataset completes in < 2 seconds.

---

### Phase 4: The Shield (Security)
> PostgreSQL-grade security, woven into the engine.

| # | Task | Deliverable |
|---|---|---|
| 4.1 | RBAC engine | Roles, grants, permission checks |
| 4.2 | RLS compiler | Policy → filter predicate injection |
| 4.3 | Column encryption | AES-256-GCM with key hierarchy |
| 4.4 | Field masking | Mask rules in projection operators |
| 4.5 | ABAC policy engine | Attribute-based access evaluation |
| 4.6 | Immutable audit log | Hash-chained append-only log |
| 4.7 | Multi-tenant isolation | Namespace separation + quotas |
| 4.8 | Authentication | SCRAM-SHA-256 + mTLS + token auth |

**Exit criteria**: RLS-filtered query on 10M rows adds < 5% overhead vs. unfiltered.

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

### Benchmark Suite

- **Microbenchmarks**: B+ tree ops, WAL append, encoding/decoding, SIMD kernels
- **Component benchmarks**: Storage read/write, query compilation, execution operators
- **End-to-end**: TPC-H, TPC-C, YCSB workloads
- **Latency distribution**: p50, p99, p999 histograms
- **Resource profiling**: RSS, CPU, I/O bandwidth, syscall count

---

> [!IMPORTANT]
> This architecture document is the blueprint. Phase 1 starts with the storage engine foundation — the heartbeat of SonicDB. Every subsequent phase builds on the previous one. No shortcuts, no placeholders, no TODOs.

---

*SonicDB — Breaking the sound barrier of database performance.*
