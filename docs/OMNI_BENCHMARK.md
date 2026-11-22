# Omni benchmark

## Protocol

- Fixed workload: 2,000 documents, deterministic vectors, 32 text tokens, 20×20 geographic grid, four regions.
- Indexes: full-text on `body`, HNSW on `v`, geo on `p`.
- Query: `nearest(v, $1, 50)` ∩ `match(body, "token0")` ∩ `geo_within(p, -1, -1, 20, 20)` ∩ `region == 0`.
- 200 warm runs after seed and one validation query.
- One process, one data directory, no network client.
- Synchronous WAL durability.

## Command

```sh
cargo run --release -p sonic-query --example omni_bench
```

## Measured

```json
{"documents":2000,"runs":200,"rows":2,"ingest_ms":4816.702,"p50_ms":4.596,"p95_ms":4.987,"p99_ms":6.295}
```

Host: Linux, release build, 2026-11-02. These are single-host numbers for this
workload only.

## Report runner

`scripts/bench_report.py` turns one harness run into a report a reader can
re-check. The report is a JSON document that records:

- the host facts: distribution, kernel, architecture, CPU model, physical and
  logical core counts, memory, filesystem, mount point, free space, and load at
  capture time;
- the toolchain and the exact build command;
- the digest of the source tree, with the per-file digests and the exclusion
  list, so a mismatch names the files that changed;
- the digest and size of the benchmark binary that produced the numbers;
- the exact command line and the parameters;
- the raw counters, the raw latency percentiles in nanoseconds, and the
  per-statement rows for the analytical suites;
- the digest of every captured artifact (raw stdout, raw stderr);
- a result fingerprint: an FNV-1a 64 digest of every value the measured
  statements returned.

The source digest is a SHA-256 over every tracked or untracked file outside
`.gitignore`, listed with `git ls-files -co --exclude-standard` (a filesystem
walk is the fallback), sorted by path, and framed as `sonicdb-source-tree-v1`.
No timestamp, owner, or permission takes part, so the digest is a property of
the content alone.

Run one measurement:

```sh
python3 scripts/bench_report.py run \
  --workload ycsb_bench \
  --output target/bench-reports/smoke/ycsb.json \
  --exclude docs/OMNI_BENCHMARK_REPORT.md \
  -- --records 2000 --operations 2000 --read-percent 50
```

`--workload` selects `ycsb_bench`, `sql_bench`, or `analytical_bench`.
`--profile` selects `debug` (the default) or `release`. Everything after `--`
goes to the workload binary, which is built with
`cargo build -p sonic-bench --bin <workload>` unless `--no-build` is passed.
Artifacts are written under `target/bench-reports/<stamp>-<workload>-<digest>/`,
which `.gitignore` keeps out of the source digest. `--exclude` keeps any other
path out of the digest, which is how a published document that lives in the
repository stays verifiable after it exists.

### Verify a published report

```sh
python3 scripts/bench_report.py verify --report target/bench-reports/smoke/ycsb.json
```

The verifier re-derives the deterministic facts and compares them with the
report:

| Check | What it proves |
|---|---|
| `schema` | the report format is one the verifier knows |
| `declaration` | the report still declares itself non-official |
| `source_digest` | the tree content is the tree that was measured |
| `source_inventory` | which files were added, removed, or changed |
| `binary_digest` | the rebuilt binary is the binary that was measured |
| `parameters` | the recorded command still parses to the recorded parameters |
| `fingerprint` | the same parameters still return the same rows |
| `artifacts` | the captured stdout and stderr are unchanged |
| `host_recorded` | the required host facts are present |

`host_drift` is reported as a warning, never as a failure: a report stays valid
when it is read on another machine. Timings are never compared, because they
are a property of the host and the moment; the report lists the fields the
verifier ignores.

`verify` rebuilds with the recorded command and re-runs the recorded command.
Pass `--no-rebuild`, `--no-rerun`, or `--skip-artifacts` to narrow the check,
and `--json` for a machine-readable result. The exit status is `0` only when
every check passes.

### Compose a published document

```sh
python3 scripts/bench_report.py compose \
  --reports target/bench-reports/smoke/ycsb.json \
            target/bench-reports/smoke/clickbench.json \
  --out docs/OMNI_BENCHMARK_REPORT.md
```

`compose` verifies each report, refuses an unverified one unless
`--allow-unverified` is passed, and writes the Markdown document from the report
data so no number is transcribed by hand.

### Self test

```sh
python3 scripts/bench_report.py selftest
```

The self test builds a synthetic tree in `target/bench-reports/selftest`, and
checks that the tree digest is order-independent and content-sensitive, that an
exclusion removes a path, and that the verifier rejects a report whose source
digest is stale or whose declaration claims an official result.

## TPC-B-like transaction benchmark

`sql_bench` is a deterministic bank workload over the SQL engine, not an
official TPC-B result. Each measured transaction reads an account, a branch,
and a teller, updates all three balances, appends one history row, and commits
with synchronous WAL durability. Branch, teller, and account choices come from
a seeded generator, so a run is repeatable.

```sh
cargo run -p sonic-bench --bin sql_bench -- --accounts 100 --transactions 50
```

Add `--json` to print the machine-readable document instead of the human line.

The options are `--accounts`, `--transactions`, `--seed`, and `--data-dir`.
The report includes transaction throughput, p50/p95/p99 latency, and final
store bytes. This is a smoke measurement, not a capacity claim; a capacity
result needs the release build, the exact host, and the production filesystem.

Measured debug smoke on 2026-11-03:

```text
TPC-B-like: accounts=100 transactions=50 seconds=0.081 tps=616.86 p50=1.55 ms p95=2.05 ms p99=2.13 ms store_bytes=67178248
```

## YCSB-like key/value workload

`ycsb_bench` runs a deterministic autocommit read/update mix against a
primary-key collection. The default is 1,000 records, 1,000 operations, and a
50/50 read/update split; keys and operation choices come from a seeded
generator. It is YCSB-shaped, not an official YCSB driver result.

```sh
cargo run -p sonic-bench --bin ycsb_bench -- \
  --records 1000 --operations 1000 --read-percent 50
```

Measured debug smoke on 2026-11-03:

```text
YCSB-like: records=1000 operations=1000 reads=50% seconds=0.130 ops_per_second=7676.34 p50=123.96 µs p95=187.01 µs p99=292.90 µs store_bytes=67287086
```

The report includes throughput, p50/p95/p99 statement latency, and final store
bytes. This is not a capacity claim.

## ClickBench-like analytical workload

`analytical_bench` creates a deterministic columnar event table and measures
count, filtered count, filtered aggregate, grouped aggregate, top-k, and
distinct grouping. It is ClickBench-shaped, not an official ClickBench result.
`--suite clickbench` is the default; `--suite tpc-h` selects the TPC-H-shaped
subset described below.

```sh
cargo run -p sonic-bench --bin analytical_bench -- \
  --rows 1000 --runs 3 --suite clickbench
```

Measured debug smoke on 2026-11-03:

```text
ClickBench-like: rows=1000 runs=3 seconds=0.041
query                         p50        p95        p99     rows
count                     1.96 ms    2.05 ms    2.05 ms        1
filtered count            1.08 ms    1.10 ms    1.10 ms        1
filtered aggregate        2.24 ms    2.25 ms    2.25 ms        1
grouped aggregate         3.03 ms    3.07 ms    3.07 ms       10
top-k                     1.32 ms    1.87 ms    1.87 ms       10
distinct grouping         3.71 ms    3.75 ms    3.75 ms        5
```

The table is columnar, so the workload exercises the selected column decoder
and columnar aggregate paths. This is not a capacity claim; run the same
command in release on the reference host for a publishable result.

## TPC-H-like analytical suite

`analytical_bench --suite tpc-h` measures three TPC-H-shaped statements against
the same synthetic event table: a grouped aggregate with a sum per group, a
filtered aggregate over a value range, and a top-k over a filtered set. The
names in the output carry the `-like` suffix on purpose.

It is **not** TPC-H. The TPC-H schema has twenty-two queries over eight tables
with a specified data generator; this suite has one synthetic table, three
query shapes, and no official dataset or scale factor. No TPC-H result or
certification is claimed.

```sh
cargo run -p sonic-bench --bin analytical_bench -- \
  --rows 100000 --runs 5 --suite tpc-h
```

## Declared formats

Every harness marks itself non-official in both the human line and the
machine-readable document (`official: false`, `certification: "none"`). The
formats are:

| Format | Binary | Declared shape | Official result? |
|---|---|---|---|
| TPC-B-like | `sql_bench` | Three balance reads, three updates, one insert, one synchronous commit | No |
| TPC-H-like | `analytical_bench --suite tpc-h` | Grouped aggregate, filtered aggregate, top-k | No |
| ClickBench-like | `analytical_bench --suite clickbench` | Count, filtered count, aggregate, group, top-k, distinct | No |
| YCSB-like | `ycsb_bench` | Seeded read/update mix over a primary-key collection | No |

A publishable official result would need the official driver, the official
dataset and scale factor, the audited rules, and an independent review. None of
that exists here, which is why `P8-12` stays `PARTIAL` in
`docs/OMNI_FEATURE_MATRIX.md`.

## Machine-readable output

Each binary accepts `--json` and prints one compact JSON document with schema
`sonic-bench-result/1`: the non-official declaration, the parameters, the
counters, the raw latency percentiles, the per-statement rows, and the result
fingerprint. The human line is unchanged. `scripts/bench_report.py` consumes the
JSON document and never parses the human text.

## Cross-engine status

No PostgreSQL, MongoDB, ClickHouse, or Elasticsearch comparison is published
here. Those systems were not executed for this result, so no cross-engine
ranking is claimed. A fair run requires pinned versions, equivalent schemas,
the same dataset, warm/cold separation, and memory/disk reporting.

## Honest reading

- The flagship query executes and returns the expected rows.
- The intersection path is measured.
- The result is **not** a world-leader claim.
- Cross-engine comparison remains open.
