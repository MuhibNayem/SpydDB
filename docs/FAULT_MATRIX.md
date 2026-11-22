# Fault-injection matrix

This is the published single-host fault matrix for P8-09. It uses real child
processes, truncated logs, torn WAL batches, and a bounded concurrent soak. It
is not a substitute for a multi-day soak or a multi-host chaos campaign.

## Reproduce

```sh
scripts/fault_matrix.sh
```

The script builds the debug test binaries first, then runs each case with a
monotonic timer. A failing case prints its test log and makes the script exit
non-zero.

## Measured matrix

Linux host, debug build, 2026-11-03:

| Fault or load | Invariant checked | Test | Result | Elapsed |
|---|---|---|---|---|
| Kill before commit | uncommitted rows never survive | `a_process_killed_before_commit_leaves_no_uncommitted_row` | passed | 117 ms |
| Kill during commit | commit is all-or-nothing | `a_transaction_commit_is_all_or_nothing_after_a_process_kill` | passed | 186 ms |
| Kill transactional DDL before commit | no catalog or rows survive | `a_transactional_ddl_killed_before_commit_leaves_no_catalog_or_rows` | passed | 110 ms |
| Kill transactional DDL after commit | catalog and rows both survive | `a_transactional_ddl_killed_after_commit_keeps_catalog_and_rows` | passed | 109 ms |
| Kill a writer process | every acknowledged row survives | `a_killed_query_process_keeps_every_acknowledged_row` | passed | 3,968 ms |
| Kill a flash-sale process | stock is never lost or invented | `a_killed_flash_sale_process_keeps_the_stock_invariant` | passed | 2,145 ms |
| Query deadline | cancellation leaves the store usable | `a_deadline_cancels_a_query_without_corrupting_the_store` | passed | 144 ms |
| Crash before materialized-view reclaim | cleanup finishes on reopen | `a_crash_before_a_materialized_view_reclaim_is_finished_on_open` | passed | 144 ms |
| Crash between catalog drop and reclaim | cleanup finishes on reopen | `a_crash_between_a_catalog_drop_and_the_reclaim_is_finished_on_open` | passed | 146 ms |
| Torn WAL batch | the torn batch is dropped whole | `a_torn_batch_is_dropped_whole` | passed | 253 ms |
| Truncated WAL segment | the engine never crashes on open | `a_log_that_was_cut_short_never_crashes_the_engine` | passed | 284 ms |
| Bounded concurrent soak | all acknowledged rows remain visible | `a_heavy_soak_keeps_every_row_visible` | passed | 820 ms |
| Deterministic commit boundaries | data/DDL before or after WAL/commit survives correctly | `a_failpoint_crashes_at_each_commit_boundary_and_recovers` | passed | 6.7 s |

The deterministic failpoint test is feature-gated and runs in a child process:

```sh
cargo test -p sonic-query --features failpoints --test failpoints -- --nocapture
```

It covers `before-data-commit`, `after-data-commit`, `before-wal-commit`,
`after-wal-commit`, `before-ddl-commit`, and `after-ddl-commit`.

The soak case uses eight writer threads, 500 inserts per writer, and sixteen
reader threads issuing 100 count queries each. The test asserts that the final
count is exactly 4,000 and that readers never observe more than that.

## Long-running soak

`scripts/p8_09_soak.sh` is the endurance harness. It keeps its own server,
data directory, append-only event log, metrics samples, resumable ledger, and
checkpoint/restart cycles, and removes its work directory on a clean finish
unless `--keep-workdir always` is given:

```sh
scripts/p8_09_soak.sh --duration 72h --workers 8 --readers 2 \
  --checkpoint-every 30m --keep-workdir always
```

A short smoke run completed here with 2 writers, 1 reader, a 5-second target,
and one `SIGTERM` checkpoint: 1,216 rows were acknowledged and verified across
three server starts, with no rows above the acknowledged frontier and no
leftover processes. A multi-day run is an operator qualification, not a claim
made by this repository.

## Network partitions

`scripts/p8_09_partition.py` places a loopback TCP proxy in front of a real
server and exercises the actual transports without root or host firewall rules:

- SonicWire: reset an authenticated in-flight client, then reconnect.
- pgwire: reset a simple-query client, then reconnect.
- HTTP: black-hole an in-flight request until it times out, then reconnect.

The smoke run passed 11/11 checks: each transport failed during the partition,
the server stayed healthy, and the committed rows were still exactly present
after the partition was lifted. This is transport-level partition coverage, not
a multi-node replication or leader-election campaign.

## Limits

- This is a single-host matrix. The partition harness exercises client
  transports; it does not exercise leader failover or multi-node clock skew.
- The soak harness can run for days, but this repository records only a short
  smoke run. The deterministic failpoint API is test-only and enabled with the
  `failpoints` feature; production builds compile it as a no-op.
- The matrix is a debug-build qualification aid, not a production capacity
  measurement.
