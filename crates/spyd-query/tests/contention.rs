//! Hot-key queues, independent-row commits and durable visibility.
use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, LockPolicy};
use std::sync::{Arc, Barrier};
use tempfile::TempDir;

fn open(dir: &TempDir) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = dir.path().to_owned();
    config.buffer_pool.pool_size_pages = 128;
    config.memtable.max_size_bytes = 256 * 1024;
    Database::open(&config).unwrap()
}
#[test]
fn fifty_pessimistic_transactions_increment_one_hot_row_without_retry() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.execute("create collection counters { id: u64 primary, n: i64 }")
        .unwrap();
    db.execute("counters | insert [{ id: 1, n: 0 }]").unwrap();
    let start = Arc::new(Barrier::new(50));
    std::thread::scope(|scope| {
        let mut threads = vec![];
        for _ in 0..50 {
            let db = &db;
            let start = start.clone();
            threads.push(scope.spawn(move || {
                let mut tx = db.begin();
                start.wait();
                tx.lock_primary("counters", &[Value::U64(1)], LockPolicy::default(), None)
                    .unwrap();
                tx.execute(
                    &Session::system(),
                    "counters | where id == 1 | set { n: n + 1 }",
                )
                .unwrap();
                tx.commit().unwrap();
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
    });
    assert_eq!(
        db.execute("counters | where id == 1 | pick n")
            .unwrap()
            .rows,
        vec![vec![Value::I64(50)]]
    );
}
#[test]
fn lock_skip_nowait_savepoint_and_drop_release_the_correct_keys() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.execute("create collection jobs { id: u64 primary, n: i64 }")
        .unwrap();
    let mut first = db.begin();
    first
        .lock_primary("jobs", &[Value::U64(1)], LockPolicy::NoWait, None)
        .unwrap();
    first.savepoint("before_second").unwrap();
    first
        .lock_primary("jobs", &[Value::U64(2)], LockPolicy::NoWait, None)
        .unwrap();
    let mut second = db.begin();
    assert!(
        !second
            .lock_primary("jobs", &[Value::U64(1)], LockPolicy::SkipLocked, None)
            .unwrap()
    );
    first.rollback_to("before_second").unwrap();
    assert!(
        second
            .lock_primary("jobs", &[Value::U64(2)], LockPolicy::NoWait, None)
            .unwrap()
    );
    assert!(
        second
            .lock_primary("jobs", &[Value::U64(1)], LockPolicy::NoWait, None)
            .is_err()
    );
    drop(second);
    drop(first);
    let mut third = db.begin();
    assert!(
        third
            .lock_primary("jobs", &[Value::U64(1)], LockPolicy::NoWait, None)
            .unwrap()
    );
    assert!(
        third
            .lock_primary("jobs", &[Value::U64(2)], LockPolicy::NoWait, None)
            .unwrap()
    );
}
#[test]
fn concurrent_point_autocommits_preserve_all_increments() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.execute("create collection counters { id: u64 primary, n: i64 }")
        .unwrap();
    db.execute("counters | insert [{ id: 1, n: 0 }, { id: 2, n: 0 }]")
        .unwrap();
    std::thread::scope(|scope| {
        let mut threads = vec![];
        for i in 0..16 {
            let db = &db;
            threads.push(scope.spawn(move || {
                for _ in 0..10 {
                    db.execute_with(
                        "counters | where id == $1 | set { n: n + 1 }",
                        &[Value::U64(i % 2 + 1)],
                    )
                    .unwrap();
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
    });
    assert_eq!(
        db.execute("counters | sort id | pick n").unwrap().rows,
        vec![vec![Value::I64(80)], vec![Value::I64(80)]]
    );
}

#[test]
fn independent_transactions_share_wal_flushes() {
    use spyd_core::config::WalDurability;
    use std::time::Duration;

    let dir = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = dir.path().to_owned();
    config.buffer_pool.pool_size_pages = 128;
    config.wal.durability = WalDurability::Batch;
    config.wal.group_commit_interval = Duration::from_millis(40);
    let db = Database::open(&config).unwrap();
    db.execute("create collection grouped { id: u64 primary, n: i64 }")
        .unwrap();
    const WRITERS: usize = 16;
    let start = Barrier::new(WRITERS);
    let before = db.engine().durable_wal_groups();
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..WRITERS)
            .map(|i| {
                let db = &db;
                let start = &start;
                scope.spawn(move || {
                    let mut tx = db.begin();
                    let prepared = tx.execute(
                        &Session::system(),
                        &format!("grouped | insert {{ id: {i}, n: 0 }}"),
                    );
                    start.wait();
                    prepared.unwrap();
                    tx.commit().unwrap();
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
    });
    let groups = db.engine().durable_wal_groups() - before;
    assert!(
        (1..WRITERS as u64).contains(&groups),
        "{WRITERS} commits used {groups} WAL flushes"
    );
    assert_eq!(
        db.execute("grouped | count").unwrap().rows,
        vec![vec![Value::U64(WRITERS as u64)]]
    );
    drop(db);
    assert_eq!(
        Database::open(&config)
            .unwrap()
            .execute("grouped | count")
            .unwrap()
            .rows,
        vec![vec![Value::U64(WRITERS as u64)]]
    );
}

#[test]
fn balance_deltas_guard_every_prefix_and_commit_one_net_update() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.execute("create collection balances { id: u64 primary, amount: i64 }")
        .unwrap();
    db.execute("balances | insert { id: 1, amount: 10 }")
        .unwrap();
    let key = [Value::U64(1)];
    let before = db.commit_sequence();
    assert!(
        !db.apply_balance_deltas(
            &Session::system(),
            "balances",
            &key,
            "amount",
            &[-11, 11],
            0..=100,
            None,
        )
        .unwrap()
    );
    assert_eq!(db.commit_sequence(), before);
    assert!(
        db.apply_balance_deltas(
            &Session::system(),
            "balances",
            &key,
            "amount",
            &[-4, 9, -2],
            0..=100,
            None,
        )
        .unwrap()
    );
    assert_eq!(db.commit_sequence(), before + 1);
    assert_eq!(
        db.execute("balances | get id=1 | pick amount")
            .unwrap()
            .rows,
        vec![vec![Value::I64(13)]]
    );
}
