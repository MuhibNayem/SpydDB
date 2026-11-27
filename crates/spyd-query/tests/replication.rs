//! Replication-spine tests: base shipping, WAL shipping, and exact-LSN
//! promotion. Full consensus and automatic failover are Phase 9 work.

use std::sync::Arc;
use std::time::{Duration, Instant};

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::types::datum::Value;
use spyd_query::{Database, replication};
use tempfile::TempDir;

fn config(directory: &std::path::Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Sync;
    config
}

fn open(directory: &std::path::Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn run(database: &Database, source: &str) {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"));
}

fn count(database: &Database, source: &str) -> u64 {
    match &database.execute(source).unwrap().rows[0][0] {
        Value::U64(value) => *value,
        value => panic!("not a count: {value:?}"),
    }
}

/// Wait until the standby's archive has reached `target`.
fn wait_for_archive(database: &Arc<Database>, standby: &std::path::Path, target: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = replication::replication_status(standby).unwrap();
        if status.archived_lsn >= target {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the standby did not ship LSN {target}: {status:?}"
        );
        let _ = database;
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_standby_ships_a_base_and_wal_then_promotes_at_an_exact_lsn() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let restored = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    let _spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();

    run(
        &database,
        "create collection replicated { id: u64 primary, value: text }",
    );
    run(
        &database,
        "replicated | insert [{ id: 1, value: \"one\" }, { id: 2, value: \"two\" }]",
    );
    let target = database.last_lsn();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = replication::replication_status(standby.path()).unwrap();
        if status.archived_lsn >= target {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the standby did not ship LSN {target}: {status:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let promoted = replication::promote_replica(
        standby.path(),
        restored.path(),
        target,
        &config(restored.path()),
    )
    .unwrap();
    assert_eq!(count(&promoted, "replicated | count"), 2);
    assert_eq!(
        promoted
            .execute("replicated | where id == 2 | pick value")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("two"))]]
    );
}

/// A follower keeps a replica current when the primary writes *after* it is
/// already running.
///
/// This is the whole point of a follower: a promoted snapshot answers with the
/// past. The write happens after the follower started, so the only way the row
/// can appear is the follower catching up on its own.
#[test]
fn a_running_replica_answers_a_row_the_primary_wrote_after_it_started() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let replica_directory = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    let _spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();

    run(
        &database,
        "create collection live { id: u64 primary, value: text }",
    );
    run(&database, "live | insert { id: 1, value: \"before\" }");
    let first = database.last_lsn();
    wait_for_archive(&database, standby.path(), first);

    // The replica starts from a promoted copy of what exists at this moment.
    let replica = Arc::new(
        replication::promote_replica(
            standby.path(),
            replica_directory.path(),
            first,
            &config(replica_directory.path()),
        )
        .unwrap(),
    );
    assert_eq!(count(&replica, "live | count"), 1);

    // It follows, and *then* the primary writes.
    let follower = replication::ReplicaFollower::start(
        Arc::clone(&replica),
        standby.path().join("base"),
        standby.path().to_path_buf(),
        scratch.path().to_path_buf(),
        config(scratch.path()),
        Duration::from_millis(50),
    )
    .unwrap();
    run(&database, "live | insert { id: 2, value: \"after\" }");
    let second = database.last_lsn();
    wait_for_archive(&database, standby.path(), second);

    // The replica must answer the new row without being reopened or promoted.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let current = follower.database();
        let rows = count(&current, "live | count");
        if rows == 2 {
            assert_eq!(
                current
                    .execute("live | where id == 2 | pick value")
                    .unwrap()
                    .rows,
                vec![vec![Value::Text(Arc::from("after"))]]
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the running replica answers {rows} rows; it did not follow the primary"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        follower.applied_lsn() >= second,
        "the follower reports {} but the primary is at {second}",
        follower.applied_lsn()
    );
    // A replica left running must not accumulate a copy of the store per
    // catch-up, so only the one it is using remains.
    let scratch_entries = std::fs::read_dir(scratch.path()).unwrap().count();
    assert!(
        scratch_entries <= 1,
        "the follower left {scratch_entries} catch-up directories behind"
    );
    follower.shutdown();
}

#[test]
fn incremental_catchup_applies_delta_without_rebuilding_or_touching_scratch() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let replica_directory = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    let _spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();

    run(
        &database,
        "create collection items { id: u64 primary, payload: text }",
    );
    // Seed a non-trivial store (~500 rows) before promoting.
    let payload = "x".repeat(512);
    for id in 1..=200u64 {
        run(
            &database,
            &format!("items | insert {{ id: {id}, payload: \"{payload}\" }}"),
        );
    }
    let first = database.last_lsn();
    wait_for_archive(&database, standby.path(), first);

    let replica = Arc::new(
        replication::promote_replica(
            standby.path(),
            replica_directory.path(),
            first,
            &config(replica_directory.path()),
        )
        .unwrap(),
    );
    assert_eq!(count(&replica, "items | count"), 200);
    assert_eq!(
        replica.replica_applied_lsn(),
        Some(first),
        "promoted replica must persist its exact primary LSN"
    );

    let follower = replication::ReplicaFollower::start(
        Arc::clone(&replica),
        standby.path().join("base"),
        standby.path().to_path_buf(),
        scratch.path().to_path_buf(),
        config(scratch.path()),
        Duration::from_millis(30),
    )
    .unwrap();

    // Perform insert, update, delete, and DDL on the primary after follower start.
    run(
        &database,
        "items | insert { id: 201, payload: \"delta-row\" }",
    );
    run(
        &database,
        "items | where id == 1 | set { payload: \"updated-row\" }",
    );
    run(&database, "items | where id == 2 | delete");
    run(
        &database,
        "create collection extra { id: u64 primary, label: text }",
    );
    run(&database, "extra | insert { id: 10, label: \"new-ddl\" }");

    let second = database.last_lsn();
    wait_for_archive(&database, standby.path(), second);

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if follower.applied_lsn() >= second {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "incremental catch-up did not reach LSN {second}: {:?}",
            follower.status()
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    let status = follower.status();
    assert!(
        status.incremental_applies >= 1,
        "expected incremental apply, got {status:?}"
    );
    let expected_delta = second - first;
    assert_eq!(
        status.incremental_records_applied, expected_delta,
        "incremental catch-up must apply only the delta ({expected_delta} records), not replay \
         the 200 seeded rows from LSN 1: {status:?}"
    );
    assert_eq!(
        status.full_rebuilds, 0,
        "expected zero full rebuilds, got {status:?}"
    );
    assert!(!status.stalled);
    assert_eq!(status.consecutive_failures, 0);
    assert_eq!(
        std::fs::read_dir(scratch.path()).unwrap().count(),
        0,
        "incremental catch-up must not write anything into scratch"
    );

    // Same live Arc<Database> handle sees all new rows, updates, deletes, and DDL.
    let current = follower.database();
    assert!(Arc::ptr_eq(&replica, &current));
    assert_eq!(count(&current, "items | count"), 200);
    assert_eq!(
        current
            .execute("items | where id == 201 | pick payload")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("delta-row"))]]
    );
    assert_eq!(
        current
            .execute("items | where id == 1 | pick payload")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("updated-row"))]]
    );
    assert_eq!(
        current
            .execute("items | where id == 2 | pick payload")
            .unwrap()
            .rows
            .len(),
        0
    );
    assert_eq!(
        current
            .execute("extra | where id == 10 | pick label")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("new-ddl"))]]
    );
    follower.shutdown();
}

#[test]
fn scratch_budget_refusal_triggers_backoff_circuit_breaker_and_leaves_store_intact() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let replica_directory = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    let _spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();

    run(
        &database,
        "create collection guarded { id: u64 primary, value: text }",
    );
    run(&database, "guarded | insert { id: 1, value: \"stable\" }");
    let first = database.last_lsn();
    wait_for_archive(&database, standby.path(), first);

    let promoted = replication::promote_replica(
        standby.path(),
        replica_directory.path(),
        first,
        &config(replica_directory.path()),
    )
    .unwrap();
    drop(promoted);

    // Reopen the replica read-only so incremental apply falls back to rebuild_at,
    // where the 1-byte scratch budget must refuse before copying anything.
    let mut ro_config = config(replica_directory.path());
    ro_config.storage.read_only = true;
    let replica = Arc::new(Database::open(&ro_config).unwrap());

    let policy = replication::FollowerPolicy {
        max_backoff: Duration::from_millis(60),
        max_consecutive_failures: 2,
        max_scratch_bytes: 1,
    };
    let follower = replication::ReplicaFollower::start_with_policy(
        Arc::clone(&replica),
        standby.path().join("base"),
        standby.path().to_path_buf(),
        scratch.path().to_path_buf(),
        config(scratch.path()),
        Duration::from_millis(20),
        None,
        policy,
    )
    .unwrap();

    run(&database, "guarded | insert { id: 2, value: \"newer\" }");
    let second = database.last_lsn();
    wait_for_archive(&database, standby.path(), second);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if follower.is_stalled() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "follower circuit breaker did not trip: {:?}",
            follower.status()
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    let status = follower.status();
    assert!(status.stalled);
    assert_eq!(status.consecutive_failures, 2);
    assert_eq!(status.full_rebuilds, 0);
    assert!(
        status
            .last_error
            .as_deref()
            .unwrap_or("")
            .contains("scratch budget"),
        "unexpected error: {:?}",
        status.last_error
    );
    // Refusal happened before copying, so scratch is empty and the old store
    // still answers cleanly.
    assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
    assert_eq!(count(&follower.database(), "guarded | count"), 1);

    // Shutdown must unpark a stalled follower immediately.
    let shutdown_start = Instant::now();
    follower.shutdown();
    assert!(
        shutdown_start.elapsed() < Duration::from_secs(2),
        "shutdown of a stalled follower took too long"
    );
}

#[test]
fn readonly_replica_falls_back_to_bounded_rebuild_when_budget_allows() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let replica_directory = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    let _spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();

    run(
        &database,
        "create collection fallback { id: u64 primary, value: text }",
    );
    run(&database, "fallback | insert { id: 1, value: \"first\" }");
    let first = database.last_lsn();
    wait_for_archive(&database, standby.path(), first);

    let promoted = replication::promote_replica(
        standby.path(),
        replica_directory.path(),
        first,
        &config(replica_directory.path()),
    )
    .unwrap();
    drop(promoted);

    let mut ro_config = config(replica_directory.path());
    ro_config.storage.read_only = true;
    let replica = Arc::new(Database::open(&ro_config).unwrap());

    let follower = replication::ReplicaFollower::start(
        Arc::clone(&replica),
        standby.path().join("base"),
        standby.path().to_path_buf(),
        scratch.path().to_path_buf(),
        config(scratch.path()),
        Duration::from_millis(30),
    )
    .unwrap();

    run(&database, "fallback | insert { id: 2, value: \"second\" }");
    let second = database.last_lsn();
    wait_for_archive(&database, standby.path(), second);

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if follower.applied_lsn() >= second {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "fallback rebuild did not catch up to {second}: {:?}",
            follower.status()
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    let status = follower.status();
    assert!(
        status.full_rebuilds >= 1,
        "expected fallback rebuild: {status:?}"
    );
    assert!(!status.stalled);
    assert_eq!(count(&follower.database(), "fallback | count"), 2);
    follower.shutdown();
}

#[test]
fn restarted_replica_resumes_from_persisted_primary_lsn_without_replaying_history() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let replica_directory = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    let _spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();

    run(
        &database,
        "create collection items { id: u64 primary, value: text }",
    );
    for id in 1..=25u64 {
        run(
            &database,
            &format!("items | insert {{ id: {id}, value: \"seed\" }}"),
        );
    }
    let first = database.last_lsn();
    wait_for_archive(&database, standby.path(), first);

    let replica = Arc::new(
        replication::promote_replica(
            standby.path(),
            replica_directory.path(),
            first,
            &config(replica_directory.path()),
        )
        .unwrap(),
    );
    assert_eq!(replica.replica_applied_lsn(), Some(first));

    let follower = replication::ReplicaFollower::start(
        Arc::clone(&replica),
        standby.path().join("base"),
        standby.path().to_path_buf(),
        scratch.path().to_path_buf(),
        config(scratch.path()),
        Duration::from_millis(25),
    )
    .unwrap();

    run(&database, "items | insert { id: 26, value: \"batch2\" }");
    let second = database.last_lsn();
    wait_for_archive(&database, standby.path(), second);

    let deadline = Instant::now() + Duration::from_secs(10);
    while follower.applied_lsn() < second {
        assert!(
            Instant::now() < deadline,
            "did not reach {second}: {:?}",
            follower.status()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        follower.status().incremental_records_applied,
        second - first
    );
    follower.shutdown();
    drop(replica);

    // Reopen the replica from disk (simulating a server restart). Its local WAL
    // LSN is tiny, so resuming correctly depends on the persisted primary LSN.
    let reopened = Arc::new(Database::open(&config(replica_directory.path())).unwrap());
    assert_eq!(reopened.replica_applied_lsn(), Some(second));

    let follower2 = replication::ReplicaFollower::start(
        Arc::clone(&reopened),
        standby.path().join("base"),
        standby.path().to_path_buf(),
        scratch.path().to_path_buf(),
        config(scratch.path()),
        Duration::from_millis(25),
    )
    .unwrap();

    run(&database, "items | insert { id: 27, value: \"batch3\" }");
    let third = database.last_lsn();
    wait_for_archive(&database, standby.path(), third);

    let deadline = Instant::now() + Duration::from_secs(10);
    while follower2.applied_lsn() < third {
        assert!(
            Instant::now() < deadline,
            "did not reach {third}: {:?}",
            follower2.status()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let status2 = follower2.status();
    assert_eq!(status2.full_rebuilds, 0);
    assert_eq!(
        status2.incremental_records_applied,
        third - second,
        "restarted follower must apply only the new delta ({} records), not replay from local LSN: {status2:?}",
        third - second
    );
    assert_eq!(count(&reopened, "items | count"), 27);
    follower2.shutdown();
}

#[test]
fn pruned_wal_gap_triggers_fallback_rebuild_and_recovers() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let replica_directory = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();

    // Small segment size forces WAL rotation into multiple segments so we can
    // prune the earliest segment in the archive to simulate retention expiry.
    let mut primary_cfg = config(source.path());
    primary_cfg.wal.segment_size = 4 * 1024;
    let database = Arc::new(Database::open(&primary_cfg).unwrap());
    let spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();

    run(
        &database,
        "create collection gapped { id: u64 primary, payload: text }",
    );
    run(&database, "gapped | insert { id: 1, payload: \"initial\" }");
    let first = database.last_lsn();
    wait_for_archive(&database, standby.path(), first);

    // Promote replica at `first`, then stop the archiver while we create a
    // retention gap on a static archive snapshot.
    let replica = Arc::new(
        replication::promote_replica(
            standby.path(),
            replica_directory.path(),
            first,
            &config(replica_directory.path()),
        )
        .unwrap(),
    );
    assert_eq!(count(&replica, "gapped | count"), 1);

    // Write enough data to rotate across multiple WAL segments, take a fresh
    // base backup mid-stream, and write more rows so the archive advances past
    // the new base backup while segment 0 (holding `first + 1`) is pruned.
    let pad = "p".repeat(512);
    for id in 2..=20u64 {
        run(
            &database,
            &format!("gapped | insert {{ id: {id}, payload: \"{pad}\" }}"),
        );
    }
    let fresh_base = TempDir::new().unwrap();
    database.backup_to(fresh_base.path()).unwrap();
    for id in 21..=30u64 {
        run(
            &database,
            &format!("gapped | insert {{ id: {id}, payload: \"{pad}\" }}"),
        );
    }
    let second = database.last_lsn();
    wait_for_archive(&database, standby.path(), second);
    // Stop shipping so we can deterministically prune segment 0 without the
    // background archiver re-copying it.
    drop(spine);

    let wal_dir = standby.path().join("wal");
    let mut segment_files: Vec<_> = std::fs::read_dir(&wal_dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let name = entry.file_name().into_string().ok()?;
            if name.starts_with("spyd-wal-") && name.ends_with(".log") {
                Some((name, entry.path()))
            } else {
                None
            }
        })
        .collect();
    segment_files.sort_by(|a, b| a.0.cmp(&b.0));
    assert!(
        segment_files.len() >= 2,
        "expected multiple WAL segments for pruning test, found {}",
        segment_files.len()
    );
    // Prune the earliest segment so `first_lsn > first + 1` (GapExceeded).
    std::fs::remove_file(&segment_files[0].1).unwrap();

    let follower = replication::ReplicaFollower::start(
        Arc::clone(&replica),
        fresh_base.path().to_path_buf(),
        standby.path().to_path_buf(),
        scratch.path().to_path_buf(),
        config(scratch.path()),
        Duration::from_millis(25),
    )
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while follower.applied_lsn() < second {
        assert!(
            Instant::now() < deadline,
            "gap-exceeded fallback rebuild did not reach {second}: {:?}",
            follower.status()
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    let status = follower.status();
    assert_eq!(
        status.full_rebuilds, 1,
        "expected 1 fallback rebuild: {status:?}"
    );
    assert_eq!(
        status.incremental_applies, 0,
        "expected 0 incremental applies: {status:?}"
    );
    assert!(!status.stalled);
    assert_eq!(count(&follower.database(), "gapped | count"), 30);
    follower.shutdown();
}

#[test]
fn truncated_wal_archive_fails_without_mutating_live_replica() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let replica_directory = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    let spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(20),
    )
    .unwrap();

    run(
        &database,
        "create collection atomic { id: u64 primary, value: text }",
    );
    run(&database, "atomic | insert { id: 1, value: \"clean\" }");
    let first = database.last_lsn();
    wait_for_archive(&database, standby.path(), first);

    let replica = replication::promote_replica(
        standby.path(),
        replica_directory.path(),
        first,
        &config(replica_directory.path()),
    )
    .unwrap();

    run(&database, "atomic | insert { id: 2, value: \"row2\" }");
    run(&database, "atomic | insert { id: 3, value: \"row3\" }");
    let second = database.last_lsn();
    wait_for_archive(&database, standby.path(), second);
    drop(spine);

    // Truncate the tail of the latest archived WAL segment so record `second`
    // is damaged while `wal.json` still claims `last_lsn == second`.
    let wal_dir = standby.path().join("wal");
    let mut segment_files: Vec<_> = std::fs::read_dir(&wal_dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let name = entry.file_name().into_string().ok()?;
            if name.starts_with("spyd-wal-") && name.ends_with(".log") {
                Some((name, entry.path()))
            } else {
                None
            }
        })
        .collect();
    segment_files.sort_by(|a, b| a.0.cmp(&b.0));
    let last_seg = &segment_files.last().unwrap().1;
    // Segments are zero-filled ahead of the writer, so the last record ends
    // well before the end of the file; damage its final bytes, which is what
    // a torn copy of it leaves.
    let mut bytes = std::fs::read(last_seg).unwrap();
    let mut end = spyd_storage::wal::segment::SEGMENT_HEADER_SIZE;
    let mut reader = spyd_storage::wal::segment::SegmentReader::open(last_seg).unwrap();
    while let spyd_storage::wal::segment::SegmentRead::Record(frame) = reader.read_record().unwrap()
    {
        end += frame.len();
    }
    bytes[end - 8..end].fill(0);
    std::fs::write(last_seg, &bytes).unwrap();

    let result =
        replica.apply_wal_archive(&wal_dir, first, second, &config(replica_directory.path()));
    assert!(
        result.is_err(),
        "truncated WAL archive must be rejected, got {result:?}"
    );
    // Pass-1 validation must prevent earlier records in the batch (id=2) from
    // mutating the live replica store.
    assert_eq!(replica.replica_applied_lsn(), Some(first));
    assert_eq!(count(&replica, "atomic | count"), 1);
}

#[test]
fn concurrent_archive_refresh_and_follower_poll_never_observes_partial_writes() {
    let source = TempDir::new().unwrap();
    let standby = TempDir::new().unwrap();
    let replica_directory = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();

    let database = Arc::new(Database::open(&config(source.path())).unwrap());
    let _spine = replication::start_replication_spine(
        &database,
        standby.path().to_path_buf(),
        Duration::from_millis(5),
    )
    .unwrap();

    run(
        &database,
        "create collection stream_rows { id: u64 primary, value: text }",
    );
    run(&database, "stream_rows | insert { id: 1, value: \"seed\" }");
    let first = database.last_lsn();
    wait_for_archive(&database, standby.path(), first);

    let replica = Arc::new(
        replication::promote_replica(
            standby.path(),
            replica_directory.path(),
            first,
            &config(replica_directory.path()),
        )
        .unwrap(),
    );

    let follower = replication::ReplicaFollower::start(
        Arc::clone(&replica),
        standby.path().join("base"),
        standby.path().to_path_buf(),
        scratch.path().to_path_buf(),
        config(scratch.path()),
        Duration::from_millis(5),
    )
    .unwrap();

    // Continuously write rows while the archiver refreshes both WAL segments
    // and `wal.json` every 5ms and the follower polls every 5ms.
    for id in 2..=60u64 {
        run(
            &database,
            &format!("stream_rows | insert {{ id: {id}, value: \"row-{id}\" }}"),
        );
        std::thread::sleep(Duration::from_millis(3));
    }
    let final_lsn = database.last_lsn();
    wait_for_archive(&database, standby.path(), final_lsn);

    let deadline = Instant::now() + Duration::from_secs(10);
    while follower.applied_lsn() < final_lsn {
        assert!(
            Instant::now() < deadline,
            "follower did not catch up to {final_lsn}: {:?}",
            follower.status()
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let status = follower.status();
    assert_eq!(
        status.consecutive_failures, 0,
        "concurrent atomic WAL/manifest publishing must not produce transient errors: {status:?}"
    );
    assert!(
        status.last_error.is_none(),
        "concurrent atomic WAL/manifest publishing must not record an error: {status:?}"
    );
    assert_eq!(status.full_rebuilds, 0);
    assert_eq!(count(&replica, "stream_rows | count"), 60);
    follower.shutdown();
}
