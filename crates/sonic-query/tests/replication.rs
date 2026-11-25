//! Replication-spine tests: base shipping, WAL shipping, and exact-LSN
//! promotion. Full consensus and automatic failover are Phase 9 work.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::{Database, replication};
use tempfile::TempDir;

fn config(directory: &std::path::Path) -> SonicConfig {
    let mut config = SonicConfig::default();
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
