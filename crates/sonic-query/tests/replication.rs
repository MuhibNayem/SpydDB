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
