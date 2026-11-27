# Schemas, Types & Indexes

SpydDB enforces strong static typing on declared fields while optionally permitting flexible JSON metadata via `schemaless` collections and structured `json` / composite / array types.

## Scalar, Document & Specialized Data Types

| Category | Types | Notes |
|---|---|---|
| **Unsigned Integers** | `u8`, `u16`, `u32`, `u64` | Full 64-bit unsigned range preserved natively across binary `SPD2` and tagged JSON |
| **Signed Integers** | `i8`, `i16`, `i32`, `i64` | Two's-complement exact signed integers |
| **Floating Point** | `f32`, `f64` | IEEE-754 single and double precision |
| **Fixed-Precision** | `decimal(precision, scale)` | Arbitrary exact financial arithmetic (`scale <= 38`, backed by 128-bit mantissa) |
| **Boolean** | `bool` | Strict `true` / `false` (distinct from `null`) |
| **Strings & Text** | `string(max_len)`, `text` | Bounded UTF-8 string or unbounded UTF-8 text (`collation` supported) |
| **Binary** | `bytes` | Raw arbitrary byte sequences |
| **Date & Time** | `timestamp`, `date` | Microsecond-precision UTC `timestamp` and calendar `date` |
| **Identifiers** | `uuid` | Canonical 16-byte / hyphenated UUID |
| **Document & Semi-Structured** | `json`, `hstore`, `xml` | Nested JSON documents, string key/value maps, XML values |
| **Vector & Spatial** | `vector(dim)`, `geo_point`, `geo_polygon` | Float32 embedding vectors, WGS84 points (`{lat, lng}`), and GeoJSON polygons |
| **Network & Bits** | `inet`, `cidr`, `macaddr`, `bit(n)`, `varbit(n)` / `bit varying(n)` | IP addresses, prefixes, MAC addresses, fixed & variable-length bit strings |
| **Ranges** | `int4range`, `int8range`, `daterange`, `tsrange` | Half-open / closed continuous integer, date, and timestamp intervals |
| **Structured** | `enum("a", ...)`, `{ k: type }`, `T[]` / `T[][]` | Enum variants, named or inline composites, multi-dimensional arrays (max nesting 8) |

For deep usage and query examples across every specialized type, see [Rich & Specialized Data Types](/docs/advanced-data-types).

## Creating Collections

A collection definition specifies fields, constraints, storage layout (`store column for`), inline indexes, foreign keys, and optional partitioning:

```spydql
create collection if not exists users {
  id: u64 primary auto_increment,
  email: string(160) unique not null,
  name: string(80) not null,
  ssn: string(20) encrypted,
  balance: decimal(12, 2) default cast("0.00" as decimal(12, 2)),
  active: bool not null default true,
  tags: string(32)[],
  created_at: timestamp default now(),

  index by_name on name asc,
  unique index by_ssn on (ssn) using blind
}
```

### Field Modifiers

- `primary` — declares the primary key field
- `auto_increment` — monotonic ID allocation on insert when omitted
- `not null` / `nullable` — explicit NULL policy (`nullable` unless constrained)
- `unique` — enforces uniqueness (use `using blind` on `encrypted` fields)
- `default <expr>` — computed default expression (such as `now()`, literal values, or `cast(...)`)
- `check (<expr>)` — row-level check invariant enforced at commit
- `encrypted` — field-level AES-256-GCM-SIV envelope encryption (bound to collection, field, and tenant)
- `collation <name>` — custom collation order for string comparisons/sorting

### Hybrid Row + Columnar & Schemaless Declarations

Combine OLTP primary-key lookups with analytical columnar storage on hot analytical fields, or allow dynamic JSON documents:

```spydql
-- Hybrid OLTP + Columnar storage layout
create collection telemetry_events {
  id: u64 primary auto_increment,
  ts: timestamp not null,
  service: string(80) not null,
  status_code: u16 not null,
  latency_ms: f64 not null,
  payload: json,
  store column for (ts, service, status_code, latency_ms)
}

-- Schemaless document collection (flexible extra fields accessible via `document` / `json_text`)
create collection event_docs {
  id: u64 primary,
  title: text,
  schemaless
}
```

### Foreign Keys & Exclusion Constraints

```spydql
create collection order_items {
  id: u64 primary auto_increment,
  order_id: u64 not null,
  sku: string(64) not null,
  qty: u32 not null check (qty > 0),

  foreign key fk_order (order_id) references orders (id) on delete restrict on update restrict,
  exclude uniq_order_sku (order_id with =, sku with =)
}
```

### Partitioned & Time-Series Collections

```spydql
create collection metrics_by_day {
  id: u64 primary,
  day_bucket: date not null,
  metric_name: string(80) not null,
  val: f64 not null,
  partition by range (day_bucket) ("2026-01-01", "2026-04-01", "2026-07-01", "2026-10-01")
}

create collection sensor_readings {
  id: u64 primary,
  recorded_at: timestamp not null,
  value: f64 not null,
  timeseries (recorded_at, bucket 1h),
  retention 90d,
  downsample { after 1d : avg per 1h, after 30d : max per 1d }
}
```

> Duration literals in SpydQL are unquoted integers followed by `ns`, `us`, `ms`, `s`, `m`, `h`, `d`, or `w` (for example `1h`, `7d`, `90d`).

## Schemas, Alteration & Maintenance

```spydql
-- Logical schemas (namespaces)
create schema if not exists analytics
drop schema if exists analytics restrict

-- Evolve collections online without rewriting healthy pages
alter collection users {
  add region: string(32) default "us-east",
  add index idx_users_region on (region),
  rename name to full_name,
  drop legacy_flag
}

-- Empty all rows cleanly or trigger immediate MVCC version GC & compaction
truncate collection scratch_events
maintain
```

## Indexes & Index Types

SpydDB supports **seven** transactional index kinds (`btree`, `hash`, `blind`, `fulltext`, `hnsw`, `rtree`, and `graph`), maintained atomically inside the same WAL/SSI transaction:

```spydql
-- 1. Ordered B-Tree index (ascending or descending key direction avoids runtime sorts)
create index idx_orders_created on orders (created_at desc, id desc)

-- 2. Hash equality index (exact equality lookups)
create index idx_sessions_tok on sessions (session_hash) using hash

-- 3. Unique B-Tree index
create unique index idx_users_slug on users (slug)

-- 4. Transactional BM25 full-text index
create index idx_articles_fts on articles (title, body) using fulltext

-- 5. Exact vector similarity index (DDL kind `using hnsw`; evaluates exact flat top-k with zero approximate recall loss)
create index idx_docs_vec on documents (embedding) using hnsw

-- 6. 2D geospatial cell index (DDL kind `using rtree`; exact cell index for geo_point & geo_polygon)
create index idx_places_geo on places (location) using rtree

-- 7. Keyed HMAC blind index for exact equality on `encrypted` columns
create unique index idx_people_ssn on people (ssn) using blind

-- 8. Bidirectional property-graph adjacency index (outgoing + incoming edges with optional numeric weight)
create index idx_knows_graph on knows (from_id, to_id, weight) using graph
```

Maintain or remove indexes with:

```spydql
reindex index idx_articles_fts on articles
reindex collection articles
drop index if exists idx_articles_fts on articles
```

## Views, Sequences, Custom Types, Triggers & Routines

```spydql
-- Named composite type
create type address as { street: text, city: string(80), zip: string(20) }

-- Sequence & nextval
create sequence invoice_seq
nextval invoice_seq

-- Logical View
create view paid_orders as orders | where status == "paid" | pick id, customer_id, total

-- Materialized View (full or watermark-based incremental refresh)
create materialized view daily_revenue as
  orders | group by date_trunc("day", placed_at) | agg sum(total) as total_rev
refresh materialized view daily_revenue

-- User-defined routines, triggers & custom aggregates
create or replace function normalize_email(raw: text) -> text language spydql as lower(raw)
```

For full documentation on triggers, procedures, PL/pgSQL, WebAssembly UDFs, table-valued functions, and custom aggregates, see [Programmability](/docs/procedures-and-plpgsql).
