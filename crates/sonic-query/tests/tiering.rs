use std::sync::Arc;
use std::time::{Duration, Instant};

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::security::Session;
use sonic_query::{Database, MigrationCursor, MigrationPolicy, StorageTier};
use tempfile::TempDir;

fn config(path: &std::path::Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = path.to_path_buf();
    config
}

fn run(db: &Database, sql: &str) -> sonic_query::QueryResult {
    db.execute(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn policy(target: StorageTier, rows: usize) -> MigrationPolicy {
    MigrationPolicy {
        event_time: None,
        target,
        older_than_micros: None,
        batch_rows: rows,
        keep_above_reads: None,
    }
}

fn migrate(
    db: &Database,
    tenant: Option<u64>,
    name: &str,
    target: StorageTier,
    rows: usize,
) -> usize {
    let mut cursor = MigrationCursor::default();
    let mut moved = 0;
    for _ in 0..1_000 {
        let result = db
            .migrate_storage(tenant, name, policy(target, rows), &mut cursor)
            .unwrap();
        assert!(!result.busy);
        assert!(result.scanned <= rows);
        moved += result.moved;
        if result.finished {
            return moved;
        }
    }
    panic!("migration did not finish");
}

fn dataset(db: &Database) {
    run(
        db,
        "create collection events { id: u64 primary, value: i64, note: text }",
    );
    run(
        db,
        r#"events | insert [
        { id: 1, value: 10, note: "one" }, { id: 2, value: 20, note: "two" },
        { id: 3, value: 30, note: null }, { id: 4, value: null, note: "four" }
    ]"#,
    );
    run(db, "create index by_note on events (note)");
}

#[test]
fn cold_migration_preserves_snapshots_indexes_writes_compaction_and_reopen() {
    let dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    dataset(&db);
    let expected = run(&db, "events | sort id | pick id, value, note").rows;
    let mut snapshot = db.begin();
    assert_eq!(migrate(&db, None, "events", StorageTier::Cold, 2), 4);
    assert_eq!(migrate(&db, None, "events", StorageTier::Cold, 2), 0);
    assert_eq!(
        run(&db, "events | sort id | pick id, value, note").rows,
        expected
    );
    assert_eq!(
        snapshot
            .execute(
                &Session::system(),
                "events | sort id | pick id, value, note"
            )
            .unwrap()
            .rows,
        expected
    );
    assert_eq!(
        run(&db, r#"events | where note == "two" | pick id, value"#).rows,
        vec![vec![Value::U64(2), Value::I64(20)]]
    );
    run(
        &db,
        r#"events | get id=2 | set { id: 5, value: 50, note: "five" }"#,
    );
    run(&db, "events | get id=3 | delete");
    assert_eq!(
        snapshot
            .execute(
                &Session::system(),
                "events | sort id | pick id, value, note"
            )
            .unwrap()
            .rows,
        expected
    );
    snapshot.commit().unwrap();
    // Only the updated row became hot again.
    assert_eq!(migrate(&db, None, "events", StorageTier::Cold, 2), 1);
    db.collect_versions_through(db.commit_sequence()).unwrap();
    db.collect_versions_through(db.commit_sequence()).unwrap();
    let expected = run(&db, "events | sort id | pick id, value, note").rows;
    drop(db);
    let db = Database::open(&config(dir.path())).unwrap();
    assert_eq!(
        run(&db, "events | sort id | pick id, value, note").rows,
        expected
    );
    assert_eq!(migrate(&db, None, "events", StorageTier::Hot, 1), 3);
    assert_eq!(migrate(&db, None, "events", StorageTier::Hot, 2), 0);
    assert_eq!(
        run(&db, "events | sort id | pick id, value, note").rows,
        expected
    );
}

#[test]
fn migration_cutoff_and_cursor_reach_eligible_rows_after_hot_rows() {
    let dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    dataset(&db);
    let cutoff = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    // Make the first key too new to migrate; a one-row cursor must advance.
    while std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
        <= cutoff
    {
        std::thread::yield_now();
    }
    run(&db, "events | get id=1 | set { value: 11 }");
    let mut cursor = MigrationCursor::default();
    let mut moved = 0;
    for _ in 0..100 {
        let result = db
            .migrate_storage(
                None,
                "events",
                MigrationPolicy {
                    older_than_micros: Some(cutoff),
                    ..policy(StorageTier::Cold, 1)
                },
                &mut cursor,
            )
            .unwrap();
        assert!(result.scanned <= 1);
        moved += result.moved;
        if result.finished {
            break;
        }
    }
    assert_eq!(moved, 3);
    assert_eq!(migrate(&db, None, "events", StorageTier::Cold, 1), 1);
}

#[test]
fn cold_migration_and_promotion_survive_backup_restore_and_defaults() {
    let dir = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restored_dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    dataset(&db);
    assert_eq!(migrate(&db, None, "events", StorageTier::Cold, 3), 4);
    run(
        &db,
        r#"alter collection events { add extra: text default "old" }"#,
    );
    let expected = run(&db, "events | sort id | pick id, value, note, extra").rows;
    let point = db.commit_sequence();
    db.backup_to(backup.path()).unwrap();
    assert_eq!(migrate(&db, None, "events", StorageTier::Hot, 3), 4);
    let restored = Database::restore_to(
        backup.path(),
        restored_dir.path(),
        sonic_query::RestorePoint::Sequence(point),
        &config(restored_dir.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "events | sort id | pick id, value, note, extra").rows,
        expected
    );
    assert_eq!(migrate(&restored, None, "events", StorageTier::Hot, 3), 4);
}

#[test]
fn background_tiering_rotates_collections_and_stops_promptly() {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(Database::open(&config(dir.path())).unwrap());
    dataset(&db);
    run(
        &db,
        "create collection second { id: u64 primary, value: i64 }",
    );
    run(&db, "second | insert { id: 1, value: 1 }");
    let worker = db
        .start_storage_tiering(Duration::from_millis(2), Duration::ZERO, 1)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut migrated = false;
    while Instant::now() < deadline {
        // Inspect the physical pointers, not merely an unchanged query answer.
        let mut cold = 0;
        for name in ["events", "second"] {
            let codec = sonic_query::exec::RowCodec::new(
                db.catalog().collection_str(name).unwrap().clone(),
            );
            cold += db
                .engine()
                .scan(&codec.row_prefix_all(), None)
                .unwrap()
                .iter()
                .filter(|(key, value)| {
                    key.starts_with(&codec.row_prefix_all())
                        && value.windows(4).any(|window| window == b"SCP\x01")
                })
                .count();
        }
        if cold == 5 {
            migrated = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(migrated, "worker did not migrate both collections");
    let now = Instant::now();
    drop(worker);
    assert!(now.elapsed() < Duration::from_secs(1));
    let worker = db
        .start_storage_tiering(Duration::from_secs(3600), Duration::ZERO, 1)
        .unwrap();
    let now = Instant::now();
    drop(worker);
    assert!(now.elapsed() < Duration::from_secs(1));
}

#[test]
fn invalid_requests_and_rebound_cursors_are_refused() {
    let dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    dataset(&db);
    let mut cursor = MigrationCursor::default();
    assert!(
        db.migrate_storage(None, "events", policy(StorageTier::Cold, 0), &mut cursor)
            .is_err()
    );
    assert!(
        db.migrate_storage(Some(1), "events", policy(StorageTier::Cold, 1), &mut cursor)
            .is_err()
    );
    db.migrate_storage(None, "events", policy(StorageTier::Cold, 1), &mut cursor)
        .unwrap();
    assert!(
        db.migrate_storage(None, "events", policy(StorageTier::Hot, 1), &mut cursor)
            .is_err()
    );
    cursor.reset();
    assert!(
        db.migrate_storage(None, "events", policy(StorageTier::Hot, 1), &mut cursor)
            .is_ok()
    );
    assert!(
        Arc::new(db)
            .start_storage_tiering(Duration::ZERO, Duration::ZERO, 1)
            .is_err()
    );
}

#[test]
fn encrypted_tenant_migration_preserves_isolation_masks_and_row_quotas() {
    let dir = TempDir::new().unwrap();
    let keys = dir.path().join("keys.json");
    sonic_query::Keyring::generate()
        .unwrap()
        .save(&keys)
        .unwrap();
    let mut configuration = config(dir.path());
    configuration.security.multi_tenant_enabled = true;
    configuration.security.column_encryption_enabled = true;
    configuration.security.master_key_path = Some(keys.display().to_string());
    let db = Database::open(&configuration).unwrap();
    db.set_tenant_quota(1, 1024 * 1024, 1);
    db.set_tenant_quota(2, 1024 * 1024, 1);
    run(
        &db,
        "create collection secrets { id: u64 primary, secret: text encrypted }",
    );
    run(
        &db,
        "create role reader { grant select on collection(secrets) }",
    );
    run(
        &db,
        r#"policy hide_secret on secrets { mask secret: "hidden" }"#,
    );
    for (tenant, secret) in [(1, "first-private-secret"), (2, "second-private-secret")] {
        let session = Session::system().with_tenant(tenant);
        db.execute_as(
            &session,
            &format!(r#"secrets | insert {{ id: 1, secret: "{secret}" }}"#),
        )
        .unwrap();
    }
    assert_eq!(migrate(&db, Some(1), "secrets", StorageTier::Cold, 1), 1);
    assert_eq!(migrate(&db, Some(2), "secrets", StorageTier::Hot, 1), 0);
    assert_eq!(migrate(&db, Some(2), "secrets", StorageTier::Cold, 1), 1);
    for (tenant, secret) in [(1, "first-private-secret"), (2, "second-private-secret")] {
        let system = Session::system().with_tenant(tenant);
        assert_eq!(
            db.execute_as(&system, "secrets | get id=1 | pick secret")
                .unwrap()
                .rows,
            vec![vec![Value::Text(secret.into())]]
        );
        let reader = Session::new("reader", ["reader"]).with_tenant(tenant);
        assert_eq!(
            db.execute_as(&reader, "secrets | get id=1 | pick secret")
                .unwrap()
                .rows,
            vec![vec![Value::Text("hidden".into())]]
        );
        assert!(
            db.execute_as(&system, r#"secrets | insert { id: 2, secret: "extra" }"#)
                .unwrap_err()
                .to_string()
                .contains("row quota")
        );
    }
    // Neither plaintext may appear in stored data, including the new segments.
    for (_, value) in db.engine().scan(&[0x02], Some(&[0x03])).unwrap() {
        assert!(
            !value
                .windows(20)
                .any(|bytes| bytes == b"first-private-secret")
        );
        assert!(
            !value
                .windows(21)
                .any(|bytes| bytes == b"second-private-secret")
        );
    }
    assert_eq!(migrate(&db, Some(1), "secrets", StorageTier::Hot, 1), 1);
    drop(db);
    let db = Database::open(&configuration).unwrap();
    assert_eq!(
        db.execute_as(
            &Session::system().with_tenant(2),
            "secrets | get id=1 | pick secret"
        )
        .unwrap()
        .rows,
        vec![vec![Value::Text("second-private-secret".into())]]
    );
}

#[test]
fn a_preexisting_writer_conflicts_instead_of_overwriting_a_migrated_row() {
    let dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    dataset(&db);
    let mut transaction = db.begin();
    transaction
        .execute(&Session::system(), "events | get id=1 | set { value: 99 }")
        .unwrap();
    assert_eq!(migrate(&db, None, "events", StorageTier::Cold, 4), 4);
    assert!(transaction.commit().is_err());
    assert_eq!(
        run(&db, "events | get id=1 | pick value").rows,
        vec![vec![Value::I64(10)]]
    );
    run(&db, "events | get id=1 | set { value: 99 }");
    assert_eq!(
        run(&db, "events | get id=1 | pick value").rows,
        vec![vec![Value::I64(99)]]
    );
}

#[cfg(feature = "failpoints")]
#[test]
fn tiering_crashes_before_or_after_one_atomic_commit_and_recovers() {
    const TEST: &str = "tiering_crashes_before_or_after_one_atomic_commit_and_recovers";
    if let Some(directory) = std::env::var_os("SONIC_TIERING_CRASH_DIRECTORY") {
        let target = if std::env::var("SONIC_TIERING_TARGET").unwrap() == "cold" {
            StorageTier::Cold
        } else {
            StorageTier::Hot
        };
        let point = std::env::var("SONIC_FAILPOINT").unwrap();
        // SAFETY: this child test owns the variable and arms it after setup.
        unsafe {
            std::env::remove_var("SONIC_FAILPOINT");
        }
        let db = Database::open(&config(std::path::Path::new(&directory))).unwrap();
        dataset(&db);
        if target == StorageTier::Hot {
            assert_eq!(migrate(&db, None, "events", StorageTier::Cold, 4), 4);
        }
        // SAFETY: no other test runs in this subprocess.
        unsafe {
            std::env::set_var("SONIC_FAILPOINT", point);
        }
        migrate(&db, None, "events", target, 4);
        panic!("the failpoint did not fire");
    }
    for target in [StorageTier::Cold, StorageTier::Hot] {
        for (point, expected_retry) in [("before-tiering-commit", 4), ("after-tiering-commit", 0)] {
            let dir = TempDir::new().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--test-threads=1"])
                .env("SONIC_TIERING_CRASH_DIRECTORY", dir.path())
                .env(
                    "SONIC_TIERING_TARGET",
                    if target == StorageTier::Cold {
                        "cold"
                    } else {
                        "hot"
                    },
                )
                .env("SONIC_FAILPOINT", point)
                .output()
                .unwrap();
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(
                output.status.signal(),
                Some(6),
                "expected abort at {point}: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            let db = Database::open(&config(dir.path())).unwrap();
            assert_eq!(
                run(&db, "events | sort id | pick id").rows,
                (1..=4).map(|id| vec![Value::U64(id)]).collect::<Vec<_>>()
            );
            assert_eq!(
                migrate(&db, None, "events", target, 4),
                expected_retry,
                "{target:?} {point}"
            );
            assert_eq!(
                run(&db, r#"events | where note == "two" | pick value"#).rows,
                vec![vec![Value::I64(20)]]
            );
        }
    }
}

#[test]
fn migration_resumes_at_the_byte_budget() {
    let dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    run(
        &db,
        "create collection payloads { id: u64 primary, note: text }",
    );
    let note = Value::Text("x".repeat(512 * 1024).into());
    for id in 1..=8 {
        db.execute_with(
            "payloads | insert { id: $1, note: $2 }",
            &[Value::U64(id), note.clone()],
        )
        .unwrap();
    }
    run(&db, r#"payloads | insert { id: 9, note: "after-budget" }"#);
    let mut cursor = MigrationCursor::default();
    let (mut moved, mut large, mut calls) = (0, 0, 0);
    loop {
        let result = db
            .migrate_storage(
                None,
                "payloads",
                policy(StorageTier::Cold, 128),
                &mut cursor,
            )
            .unwrap();
        moved += result.moved;
        large += result.oversized;
        calls += 1;
        assert!(calls < 20, "cursor did not progress");
        if result.finished {
            break;
        }
    }
    assert!(calls > 1, "the byte budget should force more than one call");
    assert_eq!(moved, 9);
    assert_eq!(large, 0);
    assert_eq!(
        run(&db, "payloads | get id=9 | pick note").rows,
        vec![vec![Value::Text("after-budget".into())]]
    );
}

#[test]
fn migration_bounds_wal_batches_with_large_existing_version_heads() {
    let dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    run(
        &db,
        "create collection history { id: u64 primary, note: text }",
    );
    let note = Value::Text("x".repeat(1000).into());
    for id in 1..=150 {
        db.execute_with(
            "history | insert { id: $1, note: $2 }",
            &[Value::U64(id), note.clone()],
        )
        .unwrap();
    }
    for value in ["a", "b", "c"] {
        db.execute_with(
            "history | set { note: $1 }",
            &[Value::Text(value.repeat(1000).into())],
        )
        .unwrap();
    }
    assert_eq!(migrate(&db, None, "history", StorageTier::Cold, 256), 150);
    assert_eq!(
        run(&db, "history | count").rows,
        vec![vec![Value::U64(150)]]
    );
    assert_eq!(
        run(&db, "history | get id=150 | pick length(note)").rows,
        vec![vec![Value::I64(1000)]]
    );
}

#[test]
fn partitioned_tiering_preserves_routing_and_read_only_stores_refuse_migration() {
    let dir = TempDir::new().unwrap();
    let mut configuration = config(dir.path());
    let db = Database::open(&configuration).unwrap();
    run(
        &db,
        "create collection partitioned {
        id: u64 primary, region: u64 primary, note: text, partition by (region)
    }",
    );
    run(
        &db,
        r#"partitioned | insert [
        { id: 1, region: 1, note: "one" }, { id: 2, region: 2, note: "two" }
    ]"#,
    );
    assert_eq!(migrate(&db, None, "partitioned", StorageTier::Cold, 1), 2);
    run(
        &db,
        "partitioned | where id == 1 and region == 1 | set { region: 3 }",
    );
    assert_eq!(
        run(&db, "partitioned | sort id | pick id, region").rows,
        vec![
            vec![Value::U64(1), Value::U64(3)],
            vec![Value::U64(2), Value::U64(2)]
        ]
    );
    assert_eq!(migrate(&db, None, "partitioned", StorageTier::Cold, 1), 1);
    assert_eq!(migrate(&db, None, "partitioned", StorageTier::Hot, 1), 2);
    drop(db);
    configuration.storage.read_only = true;
    let db = Arc::new(Database::open(&configuration).unwrap());
    assert_eq!(
        run(&db, "partitioned | count").rows,
        vec![vec![Value::U64(2)]]
    );
    assert!(
        db.migrate_storage(
            None,
            "partitioned",
            policy(StorageTier::Cold, 1),
            &mut MigrationCursor::default()
        )
        .is_err()
    );
    assert!(
        db.start_storage_tiering(Duration::from_secs(1), Duration::ZERO, 1)
            .is_err()
    );
}

#[test]
fn an_access_frequency_policy_keeps_a_collection_that_is_read_often() {
    // Age alone cannot tell a table written once and read every day from one
    // nobody reads: both are equally old. A policy that demotes by age would
    // turn every one of those reads into a walk over segments, so a collection
    // the database is serving reads for keeps its tier.
    let dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    dataset(&db);

    // A collection nobody has read is demoted, as before.
    let unread_policy = MigrationPolicy {
        target: StorageTier::Cold,
        older_than_micros: None,
        batch_rows: 2,
        event_time: None,
        keep_above_reads: Some(1),
    };
    let mut cursor = MigrationCursor::default();
    let mut moved = 0;
    for _ in 0..100 {
        let batch = db
            .migrate_storage(None, "events", unread_policy, &mut cursor)
            .unwrap();
        assert!(!batch.busy);
        moved += batch.moved;
        if batch.finished {
            break;
        }
    }
    assert_eq!(moved, 4, "a collection with no reads is demoted");

    // A collection that has been read is not, even though it is as old.
    let dir = TempDir::new().unwrap();
    let db = Database::open(&config(dir.path())).unwrap();
    dataset(&db);
    // Three statements that each read the collection. They are written
    // differently on purpose: an identical statement is answered from the
    // result cache, and a cached answer never touched a row, so counting it as
    // a read would report demand for a collection nobody scanned.
    run(&db, "events | agg count() as n");
    run(&db, "events | agg count() as n, sum(value) as total");
    run(&db, "events | where value > 0 | agg count() as n");
    assert_eq!(
        db.collection_reads(0),
        0,
        "the read count is per collection identifier, not a global"
    );
    let catalog = db.catalog();
    let id = catalog.collection_str("events").unwrap().id;
    drop(catalog);
    assert_eq!(db.collection_reads(id), 3, "three statements read it");

    let mut cursor = MigrationCursor::default();
    let batch = db
        .migrate_storage(None, "events", unread_policy, &mut cursor)
        .unwrap();
    assert!(!batch.busy);
    assert_eq!(batch.moved, 0, "a collection read often is not demoted");
    assert!(batch.finished, "the policy answered without doing work");
    // The rows are still where they were, which is what makes the answer true
    // rather than a claim about a plan.
    assert_eq!(
        run(&db, "events | sort id | pick id").rows,
        vec![
            vec![Value::U64(1)],
            vec![Value::U64(2)],
            vec![Value::U64(3)],
            vec![Value::U64(4)],
        ]
    );

    // A different threshold admits the demotion, so the gate is the threshold
    // and not the collection being somehow exempt. The threshold is read from
    // the count rather than written as a constant, because the check above is
    // itself a read.
    let reads = db.collection_reads(id);
    assert!(reads >= 3, "the statements above are reads: {reads}");
    let lenient = MigrationPolicy {
        keep_above_reads: Some(reads + 1),
        ..unread_policy
    };
    let mut cursor = MigrationCursor::default();
    let mut moved = 0;
    for _ in 0..100 {
        let batch = db.migrate_storage(None, "events", lenient, &mut cursor).unwrap();
        moved += batch.moved;
        if batch.finished {
            break;
        }
    }
    assert_eq!(moved, 4, "a threshold above the read count admits it");
}
