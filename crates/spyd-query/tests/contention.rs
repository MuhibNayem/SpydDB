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

#[test]
fn shared_locks_coexist_block_writers_and_savepoint_downgrades() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.execute("create collection items { id: u64 primary, v: i64 }")
        .unwrap();
    db.execute("items | insert [{ id: 1, v: 10 }, { id: 2, v: 20 }]")
        .unwrap();

    let mut r1 = db.begin();
    let mut r2 = db.begin();
    let mut w = db.begin();

    assert_eq!(
        r1.execute(
            &Session::system(),
            "items | where id == 1 | lock_rows share nowait | pick id",
        )
        .unwrap()
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        r2.execute(
            &Session::system(),
            "items | where id == 1 | lock_rows share nowait | pick id",
        )
        .unwrap()
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert!(
        w.execute(
            &Session::system(),
            "items | where id == 1 | lock_rows update nowait | pick id",
        )
        .is_err(),
        "exclusive lock must be blocked by concurrent shared holders"
    );
    drop(w);

    // Release r1 so r2 is sole shared holder, then upgrade after a savepoint.
    r1.rollback();
    r2.savepoint("before_upgrade").unwrap();
    assert_eq!(
        r2.execute(
            &Session::system(),
            "items | where id == 1 | lock_rows update nowait | pick id",
        )
        .unwrap()
        .rows,
        vec![vec![Value::U64(1)]]
    );

    let mut r3 = db.begin();
    assert!(
        r3.execute(
            &Session::system(),
            "items | where id == 1 | lock_rows share nowait | pick id",
        )
        .is_err(),
        "shared lock must be blocked while r2 holds upgraded exclusive lock"
    );
    drop(r3);

    // Rolling back to savepoint downgrades r2 back to shared (does not drop it).
    r2.rollback_to("before_upgrade").unwrap();
    let mut r3 = db.begin();
    assert_eq!(
        r3.execute(
            &Session::system(),
            "items | where id == 1 | lock_rows share nowait | pick id",
        )
        .unwrap()
        .rows,
        vec![vec![Value::U64(1)]]
    );
    let mut w2 = db.begin();
    assert!(
        w2.execute(
            &Session::system(),
            "items | where id == 1 | lock_rows update nowait | pick id",
        )
        .is_err(),
        "downgraded shared lock must still block exclusive writers"
    );
    drop(w2);
    drop(r3);
    drop(r2);

    let mut w3 = db.begin();
    assert_eq!(
        w3.execute(
            &Session::system(),
            "items | where id == 1 | lock_rows update nowait | pick id",
        )
        .unwrap()
        .rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn join_locking_multi_clause_skip_locked_atomicity_and_outer_join_rules() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.execute("create collection customers { id: u64 primary, name: string }")
        .unwrap();
    db.execute("create collection orders { id: u64 primary, customer_id: u64 }")
        .unwrap();
    db.execute("customers | insert [{ id: 1, name: \"alice\" }, { id: 2, name: \"bob\" }]")
        .unwrap();
    db.execute("orders | insert [{ id: 10, customer_id: 1 }, { id: 20, customer_id: 2 }, { id: 30, customer_id: 99 }]")
        .unwrap();

    // Multi-clause join locking: exclusive on orders, shared on customers.
    let mut tx1 = db.begin();
    let rows = tx1
        .execute(
            &Session::system(),
            "orders | join customers as c on orders.customer_id == c.id | where orders.id == 10 | lock_rows update of orders, share of c | pick orders.id as oid, c.id as cid",
        )
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![Value::U64(10), Value::U64(1)]]);

    let mut probe_order = db.begin();
    assert!(
        probe_order
            .execute(
                &Session::system(),
                "orders | where id == 10 | lock_rows share nowait | pick id",
            )
            .is_err(),
        "orders(10) must be exclusively locked"
    );
    drop(probe_order);

    let mut probe_cust_share = db.begin();
    assert_eq!(
        probe_cust_share
            .execute(
                &Session::system(),
                "customers | where id == 1 | lock_rows share nowait | pick id",
            )
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]],
        "customers(1) should allow concurrent shared lock"
    );
    drop(probe_cust_share);

    let mut probe_cust_excl = db.begin();
    assert!(
        probe_cust_excl
            .execute(
                &Session::system(),
                "customers | where id == 1 | lock_rows update nowait | pick id",
            )
            .is_err(),
        "customers(1) shared lock must block exclusive lock"
    );
    drop(probe_cust_excl);
    tx1.rollback();

    // Atomic SKIP LOCKED across join: skipping (orders=10, customers=1) when
    // customers(1) is locked must release orders(10) immediately.
    let mut blocker = db.begin();
    blocker
        .execute(
            &Session::system(),
            "customers | where id == 1 | lock_rows update nowait | pick id",
        )
        .unwrap();

    let mut worker = db.begin();
    let claimed = worker
        .execute(
            &Session::system(),
            "orders | join customers as c on orders.customer_id == c.id | sort orders.id | lock_rows update skip_locked | take 1 | pick orders.id as oid, c.id as cid",
        )
        .unwrap()
        .rows;
    assert_eq!(claimed, vec![vec![Value::U64(20), Value::U64(2)]]);

    // orders(10) was rolled back when (10, 1) was skipped; no leaked lock!
    let mut check_unleaked = db.begin();
    assert_eq!(
        check_unleaked
            .execute(
                &Session::system(),
                "orders | where id == 10 | lock_rows update nowait | pick id",
            )
            .unwrap()
            .rows,
        vec![vec![Value::U64(10)]],
        "skipped joined row must not leak earlier table's lock"
    );
    drop(check_unleaked);
    drop(worker);
    drop(blocker);

    // Outer join nullability rules.
    let mut oj = db.begin();
    assert!(
        oj.execute(
            &Session::system(),
            "orders | left_join customers as c on orders.customer_id == c.id | lock_rows update | pick orders.id",
        )
        .is_err()
    );
    drop(oj);

    let mut oj2 = db.begin();
    assert!(
        oj2.execute(
            &Session::system(),
            "orders | left_join customers as c on orders.customer_id == c.id | lock_rows update of c | pick orders.id",
        )
        .is_err()
    );
    drop(oj2);

    let mut oj3 = db.begin();
    assert!(
        oj3.execute(
            &Session::system(),
            "orders | full_join customers as c on orders.customer_id == c.id | lock_rows update of orders | pick orders.id",
        )
        .is_err()
    );
    drop(oj3);

    // Locking ONLY the non-nullable side of a LEFT JOIN succeeds.
    let mut oj_ok = db.begin();
    assert_eq!(
        oj_ok
            .execute(
                &Session::system(),
                "orders | left_join customers as c on orders.customer_id == c.id | lock_rows update of orders | sort orders.id | pick orders.id",
            )
            .unwrap()
            .rows,
        vec![
            vec![Value::U64(10)],
            vec![Value::U64(20)],
            vec![Value::U64(30)],
        ]
    );
}
