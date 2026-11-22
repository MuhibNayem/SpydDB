# Load ceilings and acceptance measurements

A load ceiling is a measured property of a source tree, host, and workload. Do
not copy a number from another machine into a production promise.

## Published single-host ceiling

Measured on 2026-11-03 with a release build:

| Field | Value |
|---|---|
| Source | commit `37b7770`, dirty working tree (137 entries) |
| Source digest | `a6e2fe33b25810caa3d0852f57dbefa1cd5cf833c5596d1891c13942311dda0c` |
| CPU | Intel Core Ultra 7 155H, 16 cores / 22 logical CPUs |
| Memory | 30.3 GiB |
| Storage | ext4 on NVMe, `/dev/nvme0n1p3` |
| Kernel | Linux 7.0.0-38-generic |
| Build | `cargo bench` / `cargo run --release` |

| Workload | Scale | Throughput | p50 | p99 | Store bytes |
|---|---|---|---|---|---|
| Point read, hot pool | 1,000,000 records, 200,000 reads | 194,869 ops/s | 2.01 µs | 13.42 µs | not reported by harness |
| Point read, warm mmap | 1,000,000 records, 200,000 reads | 209,139 ops/s | 5.71 µs | 7.99 µs | not reported by harness |
| TPC-B-like, synchronous commits | 1,000 accounts, 1,000 transactions | 5,674.65 tx/s | 125.79 µs | 485.56 µs | 68,655,296 |
| YCSB-like, 50/50 reads/updates | 100,000 records, 100,000 operations | 33,063.69 ops/s | 29.64 µs | 154.00 µs | 83,647,711 |
| HTTP point query, loopback, 8 clients | 20,000 rows, 5 seconds | 4,410.2 QPS | 1.629 ms | 4.739 ms | not reported by harness |

The source digest covers every tracked and untracked file outside `.gitignore`
at measurement time. The working tree was not committed.

## Reproduce

Point-read acceptance:

```sh
cargo bench -p sonic-bench --bench acceptance --locked \
  -- --records 1000000 --reads 200000
```

TPC-B-like transactions:

```sh
cargo run --release -p sonic-bench --bin sql_bench -- \
  --accounts 1000 --transactions 1000
```

YCSB-like reads and updates:

```sh
cargo run --release -p sonic-bench --bin ycsb_bench -- \
  --records 100000 --operations 100000 --read-percent 50
```

HTTP point queries, after starting a release server on loopback with a token:

```sh
python3 scripts/http_bench.py \
  --url http://127.0.0.1:8080 \
  --token "$SONIC_TOKEN" \
  --rows 20000 --threads 8 --seconds 5
```

The acceptance harness writes one million records and performs two hundred
thousand point reads. It reports the hot-pool and warm-mmap scenarios and fails
if the p99 exceeds 500 µs.

## Scope

- This is a **single-host reference ceiling**, not a distributed or
  multi-tenant capacity promise.
- The HTTP result uses loopback, plaintext HTTP, one token, and eight
  keep-alive clients. TLS, WAN latency, and connection churn will change it.
- The TPC-B-like and YCSB-like workloads are deterministic and seeded, but they
  are not official TPC or YCSB benchmark results.
- The point-read harness uses asynchronous WAL durability for its load phase;
  the TPC-B-like workload commits with synchronous WAL durability.
- Cross-engine comparisons were not run and are not claimed.

## Current concrete bounds

- Query memory: `Limits::max_query_memory`.
- Result rows: `Limits::max_result_rows`.
- Write rows: `Limits::max_write_rows`.
- Server connections: `SonicConfig::network.max_connections`.
- Frame size: `ServerConfig::max_frame_bytes`.
- Tenant connection/query admission: `ServerConfig::tenant_quotas`.
- Workload connection/query admission: `ServerConfig::workload_quotas`,
  keyed by the authenticated session's `workload` attribute; each class also
  sets query memory, wall-clock time, and result-row bounds.
- Hash aggregation spills partial groups and merges them under the query memory
  budget; window partitions spill by partition key and restore input order;
  uncorrelated `IN` subquery sets spill to bucketed files; grace hash joins
  partition both equality inputs when the in-memory build side exceeds budget.
- WAL segment, memtable, pool, and storage bounds: validated in
  `SonicConfig::validate`.
