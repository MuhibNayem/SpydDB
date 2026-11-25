# Replication spine

This page describes the asynchronous Phase 1 log-shipping primitive. A separate
[durable Raft storage core](RAFT.md) now implements quorum storage commits, but
its remaining server/state-transfer work prevents a database HA claim.

The asynchronous primitive described below is **not** Phase 9 high availability.

## Contract

- One primary writer.
- Asynchronous base + WAL shipping to a filesystem standby.
- RPO is bounded by the configured archive interval.
- Promotion is manual and exact-LSN.
- No leader election, fencing, multi-writer, or automatic failover.

## API

```rust
let spine = spyd_query::start_replication_spine(
    &database,
    PathBuf::from("/srv/spyd-standby"),
    Duration::from_secs(5),
)?;

let status = spine.status()?;
let promoted = spyd_query::promote_replica(
    Path::new("/srv/spyd-standby"),
    Path::new("/srv/spyd-promoted"),
    status.archived_lsn,
    &config,
)?;
```

Standby layout:

```text
/srv/spyd-standby/
├── base/       base backup and backup.json
└── wal/        refreshed WAL segments and wal.json
```

The base is created once. The WAL archive is refreshed by the background
archiver. A promotion refuses a target before the base LSN or after the
archived LSN.

## Proof

```sh
cargo test -p spyd-query --test replication -- --nocapture
```

Complete database consensus/failover activation, multi-region placement, and
service-level split-brain qualification remain Phase 9 work. Do not operate this spine as an
HA cluster.
