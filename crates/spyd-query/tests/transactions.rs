//! Transaction tests: commit, rollback, read-your-writes, isolation, and
//! crash-before-commit behaviour.

use std::io::{BufRead, BufReader};
use std::sync::Arc;
use std::time::Duration;

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{CancellationToken, Database, QueryResult, RestorePoint};
use spyd_storage::{BatchOperation, StorageEngine};
use tempfile::TempDir;

fn config(directory: &std::path::Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Sync;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &std::path::Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn copy_tree(source: &std::path::Path, destination: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn count(result: &QueryResult) -> u64 {
    match result.rows[0][0] {
        Value::U64(value) => value,
        Value::I64(value) => value as u64,
        ref other => panic!("expected a count, got {other:?}"),
    }
}

#[test]
fn a_transaction_reads_its_writes_commits_atomically_and_rolls_back() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection tx { id: u64 primary, body: string(40) }",
    );
    let session = Session::system();

    {
        let mut transaction = database.begin();
        transaction
            .execute(&session, "tx | insert { id: 1, body: \"one\" }")
            .unwrap();
        transaction
            .execute(&session, "tx | insert { id: 2, body: \"two\" }")
            .unwrap();
        assert_eq!(
            count(&transaction.execute(&session, "tx | count").unwrap()),
            2
        );
        assert_eq!(
            transaction
                .execute(&session, "tx | sort id | pick id")
                .unwrap()
                .rows,
            vec![vec![Value::U64(1)], vec![Value::U64(2)]]
        );
        transaction
            .execute(&session, "tx | get id=1 | set { body: \"changed\" }")
            .unwrap();
        transaction.commit().unwrap();
    }
    assert_eq!(count(&run(&database, "tx | count")), 2);
    assert_eq!(
        run(&database, "tx | get id=1 | pick body").rows,
        vec![vec![Value::String(Arc::from("changed"))]]
    );

    {
        let mut transaction = database.begin();
        transaction
            .execute(&session, "tx | insert { id: 3, body: \"rolled back\" }")
            .unwrap();
        transaction
            .execute(&session, "tx | get id=2 | delete")
            .unwrap();
        assert_eq!(
            count(&transaction.execute(&session, "tx | count").unwrap()),
            2
        );
        transaction.rollback();
    }
    assert_eq!(count(&run(&database, "tx | count")), 2);
    assert_eq!(
        run(&database, "tx | get id=2 | pick id").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run(&database, "tx | get id=3 | count").rows,
        vec![vec![Value::U64(0)]]
    );
}

#[test]
fn a_checkpoint_waits_for_an_open_transaction() {
    use std::sync::mpsc;

    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection checkpointed { id: u64 primary, body: string(20) }",
    );
    let (sender, receiver) = mpsc::channel();
    let mut transaction = database.begin();
    transaction
        .execute(
            &Session::system(),
            "checkpointed | insert { id: 1, body: \"committed later\" }",
        )
        .unwrap();
    std::thread::scope(|scope| {
        let checkpoint_database = Arc::clone(&database);
        scope.spawn(move || {
            checkpoint_database.checkpoint().unwrap();
            sender.send(()).unwrap();
        });
        assert!(
            receiver.recv_timeout(Duration::from_millis(50)).is_err(),
            "a checkpoint passed an open transaction"
        );
        transaction.commit().unwrap();
        receiver.recv_timeout(Duration::from_secs(2)).unwrap();
    });
    assert_eq!(count(&run(&database, "checkpointed | count")), 1);
}

#[test]
fn another_session_reads_the_snapshot_beside_an_open_transaction() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection visible { id: u64 primary, body: string(20) }",
    );
    let (sender, receiver) = std::sync::mpsc::channel();
    let mut transaction = database.begin();
    transaction
        .execute(
            &Session::system(),
            "visible | insert { id: 1, body: \"uncommitted\" }",
        )
        .unwrap();

    std::thread::scope(|scope| {
        let thread_database = Arc::clone(&database);
        scope.spawn(move || {
            let result = thread_database.execute("visible | count").unwrap();
            sender.send(count(&result)).unwrap();
        });
    });
    assert_eq!(
        receiver.recv_timeout(Duration::from_secs(2)).unwrap(),
        0,
        "the open transaction leaked an uncommitted row"
    );
    transaction.commit().unwrap();
    assert_eq!(count(&run(&database, "visible | count")), 1);
}

#[test]
fn a_snapshot_keeps_its_view_while_another_session_commits() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection snapshot { id: u64 primary, value: i64 }",
    );
    run(&database, "snapshot | insert { id: 1, value: 1 }");
    let session = Session::system();
    let mut transaction = database.begin();
    run(&database, "snapshot | get id=1 | set { value: 2 }");
    let visible = transaction
        .execute(&session, "snapshot | get id=1 | pick value")
        .unwrap();
    assert_eq!(visible.rows, vec![vec![Value::I64(1)]]);
    transaction.commit().unwrap();
    assert_eq!(
        run(&database, "snapshot | get id=1 | pick value").rows,
        vec![vec![Value::I64(2)]]
    );
}

#[test]
fn a_write_write_conflict_fails_the_later_commit() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection conflict { id: u64 primary, value: i64 }",
    );
    run(&database, "conflict | insert { id: 1, value: 0 }");
    let session = Session::system();
    let mut first = database.begin();
    let mut second = database.begin();
    first
        .execute(&session, "conflict | get id=1 | set { value: 1 }")
        .unwrap();
    second
        .execute(&session, "conflict | get id=1 | set { value: 2 }")
        .unwrap();
    first.commit().unwrap();
    let error = second.commit().unwrap_err();
    assert!(error.to_string().contains("after its snapshot"), "{error}");
    assert_eq!(
        run(&database, "conflict | get id=1 | pick value").rows,
        vec![vec![Value::I64(1)]]
    );
}

#[test]
fn a_pitr_restore_rewinds_data_to_the_requested_sequence() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection pitr { id: u64 primary, value: i64 }",
    );
    run(&database, "pitr | insert { id: 1, value: 1 }");
    let target = database.commit_sequence();
    run(&database, "pitr | get id=1 | set { value: 2 }");
    run(&database, "pitr | get id=1 | set { value: 3 }");
    database.backup_to(backup.path()).unwrap();

    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(target),
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "pitr | get id=1 | pick value").rows,
        vec![vec![Value::I64(1)]]
    );

    let error = Database::restore_to(
        backup.path(),
        &restore.path().join("too-far"),
        RestorePoint::Sequence(database.commit_sequence() + 100),
        &config(restore.path()),
    )
    .err()
    .expect("a target beyond the backup must be refused");
    assert!(error.to_string().contains("backup ends"), "{error}");
}

#[test]
fn a_pitr_restore_reads_out_of_line_version_history() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection pitr_history { id: u64 primary, value: i64 }",
    );
    run(&database, "pitr_history | insert { id: 1, value: 0 }");
    let mut target = database.commit_sequence();
    for value in 1..=5 {
        run(
            &database,
            &format!("pitr_history | get id=1 | set {{ value: {value} }}"),
        );
        if value == 5 {
            target = database.commit_sequence();
        }
    }
    for value in 6..=40 {
        run(
            &database,
            &format!("pitr_history | get id=1 | set {{ value: {value} }}"),
        );
    }
    database.backup_to(backup.path()).unwrap();

    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(target),
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "pitr_history | get id=1 | pick value").rows,
        vec![vec![Value::I64(5)]]
    );
}

#[test]
fn a_timestamp_restore_reads_out_of_line_version_history() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection pitr_history_time { id: u64 primary, value: i64 }",
    );
    run(&database, "pitr_history_time | insert { id: 1, value: 0 }");
    for value in 1..=5 {
        run(
            &database,
            &format!("pitr_history_time | get id=1 | set {{ value: {value} }}"),
        );
    }
    let target = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    std::thread::sleep(Duration::from_millis(5));
    for value in 6..=40 {
        run(
            &database,
            &format!("pitr_history_time | get id=1 | set {{ value: {value} }}"),
        );
    }
    database.backup_to(backup.path()).unwrap();

    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Timestamp(target),
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "pitr_history_time | get id=1 | pick value").rows,
        vec![vec![Value::I64(5)]]
    );
}

#[test]
fn time_retention_keeps_the_checkpoint_snapshot() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection retained { id: u64 primary, value: i64 }",
    );
    run(&database, "retained | insert { id: 1, value: 0 }");
    let target = database.commit_sequence();
    database.record_version_checkpoint().unwrap();
    for value in 1..=20 {
        run(
            &database,
            &format!("retained | get id=1 | set {{ value: {value} }}"),
        );
    }
    database.collect_versions_before(i64::MAX).unwrap();
    database.backup_to(backup.path()).unwrap();

    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(target),
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "retained | get id=1 | pick value").rows,
        vec![vec![Value::I64(0)]]
    );

    let error = Database::restore_to(
        backup.path(),
        &restore.path().join("below-floor"),
        RestorePoint::Sequence(target.saturating_sub(1)),
        &config(restore.path()),
    )
    .err()
    .expect("a target below the GC checkpoint must be refused");
    assert!(error.to_string().contains("retention floor"), "{error}");
}

#[test]
fn a_cancelled_token_stops_a_statement_before_it_runs() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection cancel_test { id: u64 primary }",
    );
    let token = CancellationToken::new();
    token.cancel();
    let error = database
        .execute_as_cancellable(&Session::system(), "cancel_test | count", &token)
        .unwrap_err();
    assert!(error.to_string().contains("cancelled"), "{error}");
}

#[test]
fn a_pitr_restore_reproduces_a_multi_row_snapshot() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection pitr_load { id: u64 primary, value: i64 }",
    );
    for id in 0..200u64 {
        run(
            &database,
            &format!("pitr_load | insert {{ id: {id}, value: 1 }}"),
        );
    }
    let target = database.commit_sequence();
    run(&database, "pitr_load | set { value: 2 }");
    database.backup_to(backup.path()).unwrap();

    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(target),
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "pitr_load | where value == 1 | count").rows,
        vec![vec![Value::U64(200)]]
    );
    assert_eq!(
        run(&restored, "pitr_load | where value == 2 | count").rows,
        vec![vec![Value::U64(0)]]
    );
}

#[test]
fn a_backup_restores_on_an_isolated_host_copy_with_its_rows() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let host = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection host_restore { id: u64 primary, value: text }",
    );
    run(
        &database,
        "host_restore | insert [{ id: 1, value: \"one\" }, { id: 2, value: \"two\" }]",
    );
    let target = database.commit_sequence();
    database.backup_to(backup.path()).unwrap();
    drop(database);

    copy_tree(backup.path(), host.path()).unwrap();
    let verified = Database::verify_backup(host.path(), &config(host.path())).unwrap();
    assert_eq!(verified.rows, 2);
    let started = std::time::Instant::now();
    let restored = Database::restore_to(
        host.path(),
        restore.path(),
        RestorePoint::Sequence(target),
        &config(restore.path()),
    )
    .unwrap();
    let elapsed = started.elapsed();
    eprintln!("isolated-host restore: {elapsed:?}");
    assert!(
        elapsed < Duration::from_secs(30),
        "isolated-host restore exceeded the 30-second bound: {elapsed:?}"
    );
    assert_eq!(count(&run(&restored, "host_restore | count")), 2);
    assert_eq!(
        run(&restored, "host_restore | where id == 2 | pick value").rows,
        vec![vec![Value::Text(Arc::from("two"))]]
    );
}

#[test]
fn an_older_format_rehearses_upgrade_and_backup_rollback() {
    const FORMAT_KEY: [u8; 2] = [0x7F, b'V'];

    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection upgrade_rehearsal { id: u64 primary, value: text }",
    );
    run(
        &database,
        "upgrade_rehearsal | insert [{ id: 1, value: \"kept\" }]",
    );
    let target = database.commit_sequence();
    database.backup_to(backup.path()).unwrap();
    drop(database);

    // Put the store back at the older marker and let the current build stamp
    // the new format on open. This is the fail-closed path a real upgrade
    // takes before any data is read.
    let engine = StorageEngine::open(&config(source.path())).unwrap();
    engine
        .write_batch(&[BatchOperation::Put {
            key: FORMAT_KEY.to_vec(),
            value: 2u64.to_le_bytes().to_vec(),
        }])
        .unwrap();
    drop(engine);

    let started = std::time::Instant::now();
    let upgraded = open(source.path());
    assert_eq!(
        run(&upgraded, "upgrade_rehearsal | pick value").rows,
        vec![vec![Value::Text(Arc::from("kept"))]]
    );
    drop(upgraded);
    let engine = StorageEngine::open(&config(source.path())).unwrap();
    assert_eq!(
        engine.get(&FORMAT_KEY).unwrap(),
        Some(3u64.to_le_bytes().to_vec())
    );
    drop(engine);

    // The rollback path is the pre-upgrade backup, not a binary downgrade
    // over a mutated data directory.
    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(target),
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "upgrade_rehearsal | pick value").rows,
        vec![vec![Value::Text(Arc::from("kept"))]]
    );
    eprintln!("upgrade and rollback rehearsal: {:?}", started.elapsed());
}

#[test]
fn background_collectors_stop_without_waiting_for_their_interval() {
    let source = TempDir::new().unwrap();
    let archive = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    let started = std::time::Instant::now();

    let archiver = database
        .start_wal_archiver(archive.path().to_path_buf(), Duration::from_secs(60))
        .unwrap();
    drop(archiver);
    let collector = database
        .start_version_gc(Duration::from_secs(60), Duration::from_secs(60))
        .unwrap();
    drop(collector);

    // Dropping the archiver runs one final archive pass (a log sync and a
    // copy), which a busy disk can slow to seconds. The bound only has to sit
    // far below the 60-second interval that the handles must not wait out.
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "background handles waited for their interval: {:?}",
        started.elapsed()
    );
}

#[test]
fn a_base_backup_and_wal_archive_restore_to_an_exact_lsn() {
    let source = TempDir::new().unwrap();
    let base = TempDir::new().unwrap();
    let archive = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection wal_restore { id: u64 primary, value: i64 }",
    );
    run(&database, "wal_restore | insert { id: 0, value: 0 }");
    database.backup_to(base.path()).unwrap();
    let mut middle = 0u64;
    for id in 1..=8u64 {
        run(
            &database,
            &format!("wal_restore | insert {{ id: {id}, value: {id} }}"),
        );
        if id == 4 {
            middle = database.last_lsn();
        }
    }
    let target = database.last_lsn();
    let archived = database.archive_wal_to(archive.path()).unwrap();
    assert!(archived >= target);
    let restore_started = std::time::Instant::now();
    let restored = Database::restore_to_lsn(
        base.path(),
        archive.path(),
        restore.path(),
        target,
        &config(restore.path()),
    )
    .unwrap();
    let restore_elapsed = restore_started.elapsed();
    eprintln!(
        "WAL restore drill: last_lsn={archived}, target={target}, elapsed={restore_elapsed:?}"
    );
    assert!(
        restore_elapsed < Duration::from_secs(30),
        "WAL restore exceeded the 30-second drill bound: {restore_elapsed:?}"
    );
    assert_eq!(
        run(&restored, "wal_restore | count").rows,
        vec![vec![Value::U64(9)]]
    );
    let middle_restore = TempDir::new().unwrap();
    let middle_database = Database::restore_to_lsn(
        base.path(),
        archive.path(),
        middle_restore.path(),
        middle,
        &config(middle_restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&middle_database, "wal_restore | count").rows,
        vec![vec![Value::U64(5)]]
    );

    let too_far = TempDir::new().unwrap();
    let error = Database::restore_to_lsn(
        base.path(),
        archive.path(),
        too_far.path(),
        archived + 1,
        &config(too_far.path()),
    )
    .err()
    .expect("an LSN beyond the archive must be refused");
    assert!(error.to_string().contains("ends at LSN"), "{error}");
}

#[test]
fn the_background_archiver_captures_a_restorable_prefix() {
    let source = TempDir::new().unwrap();
    let base = TempDir::new().unwrap();
    let archive = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    run(
        &database,
        "create collection archived { id: u64 primary, value: i64 }",
    );
    database.backup_to(base.path()).unwrap();
    let archiver = database
        .start_wal_archiver(archive.path().to_path_buf(), Duration::from_millis(10))
        .unwrap();
    for id in 0..6u64 {
        run(
            &database,
            &format!("archived | insert {{ id: {id}, value: {id} }}"),
        );
    }
    let target = database.last_lsn();
    drop(archiver);
    let restored = Database::restore_to_lsn(
        base.path(),
        archive.path(),
        restore.path(),
        target,
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "archived | count").rows,
        vec![vec![Value::U64(6)]]
    );
}

#[test]
fn a_restore_below_the_collection_floor_is_refused() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection floor { id: u64 primary, value: i64 }",
    );
    run(&database, "floor | insert { id: 1, value: 0 }");
    let old_target = database.commit_sequence();
    for value in 1..=20i64 {
        run(
            &database,
            &format!("floor | get id=1 | set {{ value: {value} }}"),
        );
    }
    database.collect_versions().unwrap();
    database.backup_to(backup.path()).unwrap();
    let error = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(old_target),
        &config(restore.path()),
    )
    .err()
    .expect("an older restore point must be refused after collection");
    assert!(error.to_string().contains("retention floor"), "{error}");
}

#[test]
fn a_pitr_restore_rewinds_data_to_the_requested_timestamp() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection pitr_time { id: u64 primary, value: i64 }",
    );
    run(&database, "pitr_time | insert { id: 1, value: 1 }");
    let target = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    std::thread::sleep(Duration::from_millis(5));
    run(&database, "pitr_time | get id=1 | set { value: 2 }");
    database.backup_to(backup.path()).unwrap();

    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Timestamp(target),
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "pitr_time | get id=1 | pick value").rows,
        vec![vec![Value::I64(1)]]
    );
}

#[test]
fn version_collection_removes_old_versions_and_keeps_the_latest() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection versions { id: u64 primary, value: i64 }",
    );
    run(&database, "versions | insert { id: 1, value: 0 }");
    for value in 1..=100i64 {
        run(
            &database,
            &format!("versions | get id=1 | set {{ value: {value} }}"),
        );
    }
    let collected = database.collect_versions().unwrap();
    assert!(collected > 0, "no old versions were collected");
    assert_eq!(
        run(&database, "versions | get id=1 | pick value").rows,
        vec![vec![Value::I64(100)]]
    );
    run(&database, "versions | get id=1 | set { value: 101 }");
    assert_eq!(
        run(&database, "versions | get id=1 | pick value").rows,
        vec![vec![Value::I64(101)]]
    );
}

#[test]
fn a_write_skew_is_rejected_by_read_set_validation() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection skew { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "skew | insert [{ id: 1, value: 0 }, { id: 2, value: 0 }]",
    );
    let session = Session::system();
    let mut first = database.begin();
    let mut second = database.begin();
    first
        .execute(&session, "skew | get id=1 | pick value")
        .unwrap();
    second
        .execute(&session, "skew | get id=2 | pick value")
        .unwrap();
    first
        .execute(&session, "skew | get id=2 | set { value: 1 }")
        .unwrap();
    second
        .execute(&session, "skew | get id=1 | set { value: 1 }")
        .unwrap();
    first.commit().unwrap();
    let error = second.commit().unwrap_err();
    assert!(error.to_string().contains("after its snapshot"), "{error}");
}

#[test]
fn an_failed_statement_rolls_back_the_whole_transaction_on_drop() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection failed { id: u64 primary, required: string(10) not_null }",
    );
    let session = Session::system();
    {
        let mut transaction = database.begin();
        transaction
            .execute(&session, "failed | insert { id: 1, required: \"ok\" }")
            .unwrap();
        assert!(
            transaction
                .execute(&session, "failed | insert { id: 2, required: null }")
                .is_err()
        );
        // Dropping without commit discards both the successful and the
        // failed statement.
    }
    assert_eq!(count(&run(&database, "failed | count")), 0);
}

#[test]
fn a_transaction_can_create_use_and_commit_a_collection() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "create collection created_inside { id: u64 primary, value: i64 }",
        )
        .unwrap();
    transaction
        .execute(&session, "created_inside | insert { id: 1, value: 10 }")
        .unwrap();
    assert_eq!(
        count(
            &transaction
                .execute(&session, "created_inside | count")
                .unwrap()
        ),
        1
    );
    assert!(
        database
            .catalog()
            .collection_str("created_inside")
            .is_none()
    );
    transaction.commit().unwrap();
    assert_eq!(count(&run(&database, "created_inside | count")), 1);
    assert_eq!(
        run(&database, "created_inside | get id=1 | pick value").rows,
        vec![vec![Value::I64(10)]]
    );
}

#[test]
fn a_transactional_create_and_rows_roll_back_together() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "create collection rolled_back { id: u64 primary, value: i64 }",
        )
        .unwrap();
    transaction
        .execute(&session, "rolled_back | insert { id: 1, value: 10 }")
        .unwrap();
    transaction.rollback();
    assert!(database.catalog().collection_str("rolled_back").is_none());
    let mut probe = database.begin();
    assert!(
        probe
            .execute(&session, "rolled_back | count")
            .unwrap_err()
            .to_string()
            .contains("no collection")
    );
    probe.rollback();
}

#[test]
fn a_transactional_drop_and_truncate_are_visible_inside_and_roll_back() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    run(
        &database,
        "create collection ddl_rows { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "ddl_rows | insert [{ id: 1, value: 1 }, { id: 2, value: 2 }]",
    );

    let mut transaction = database.begin();
    transaction
        .execute(&session, "truncate collection ddl_rows")
        .unwrap();
    assert_eq!(
        count(&transaction.execute(&session, "ddl_rows | count").unwrap()),
        0
    );
    transaction.rollback();
    assert_eq!(count(&run(&database, "ddl_rows | count")), 2);

    let mut transaction = database.begin();
    transaction
        .execute(&session, "drop collection ddl_rows")
        .unwrap();
    assert!(
        transaction
            .execute(&session, "ddl_rows | count")
            .unwrap_err()
            .to_string()
            .contains("no collection")
    );
    transaction.rollback();
    assert_eq!(count(&run(&database, "ddl_rows | count")), 2);
}

#[test]
fn a_transactional_index_is_visible_only_after_commit() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    run(
        &database,
        "create collection indexed_inside { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "indexed_inside | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    let mut transaction = database.begin();
    transaction
        .execute(&session, "create index by_value on indexed_inside (value)")
        .unwrap();
    assert!(
        transaction
            .execute(&session, "indexed_inside | get id=1 | pick value")
            .is_ok()
    );
    assert!(
        database
            .catalog()
            .collection_str("indexed_inside")
            .unwrap()
            .index("by_value")
            .is_none()
    );
    transaction.commit().unwrap();
    assert!(
        database
            .catalog()
            .collection_str("indexed_inside")
            .unwrap()
            .index("by_value")
            .is_some()
    );
    assert_eq!(
        run(&database, "indexed_inside | where value == 20 | pick id").rows,
        vec![vec![Value::U64(2)]]
    );
}

#[test]
fn a_second_schema_transaction_aborts_on_a_catalog_conflict() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    run(&database, "create collection base { id: u64 primary }");
    let mut first = database.begin();
    let mut second = database.begin();
    first
        .execute(
            &session,
            "create collection first_change { id: u64 primary }",
        )
        .unwrap();
    second
        .execute(
            &session,
            "create collection second_change { id: u64 primary }",
        )
        .unwrap();
    first.commit().unwrap();
    let error = second.commit().unwrap_err();
    assert!(error.to_string().contains("catalog changed"), "{error}");
    assert!(database.catalog().collection_str("first_change").is_some());
    assert!(database.catalog().collection_str("second_change").is_none());
}

const TX_CHILD: &str = "SPYD_TRANSACTION_CHILD_DIRECTORY";
const TX_ATOMIC_CHILD: &str = "SPYD_TRANSACTION_ATOMIC_CHILD_DIRECTORY";

fn run_uncommitted_child(directory: &std::path::Path) -> ! {
    let database = open(directory);
    database
        .execute("create collection uncommitted { id: u64 primary, body: string(20) }")
        .unwrap();
    let session = Session::system();
    let mut transaction = database.begin();
    for id in 1..=100u64 {
        transaction
            .execute(
                &session,
                &format!("uncommitted | insert {{ id: {id}, body: \"open\" }}"),
            )
            .unwrap();
    }
    println!("prepared");
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    loop {
        std::thread::sleep(Duration::from_secs(10));
    }
}

#[test]
fn a_process_killed_before_commit_leaves_no_uncommitted_row() {
    if let Some(directory) = std::env::var_os(TX_CHILD) {
        run_uncommitted_child(std::path::Path::new(&directory));
    }

    let directory = TempDir::new().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_process_killed_before_commit_leaves_no_uncommitted_row",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(TX_CHILD, directory.path())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let prepared = std::time::Instant::now();
    let mut ready = false;
    while prepared.elapsed() < Duration::from_secs(5) {
        if let Some(Ok(line)) = lines.next() {
            if line.contains("prepared") {
                ready = true;
                break;
            }
        } else {
            break;
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(ready, "the child did not reach its prepared transaction");

    let database = open(directory.path());
    assert_eq!(count(&run(&database, "uncommitted | count")), 0);
}

fn run_atomic_child(directory: &std::path::Path) -> ! {
    let database = open(directory);
    database
        .execute("create collection atomic_tx { id: u64 primary, body: string(20) }")
        .unwrap();
    let session = Session::system();
    let mut transaction = database.begin();
    for id in 1..=1_000u64 {
        transaction
            .execute(
                &session,
                &format!("atomic_tx | insert {{ id: {id}, body: \"batch\" }}"),
            )
            .unwrap();
    }
    transaction.commit().unwrap();
    println!("committed");
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    loop {
        std::thread::sleep(Duration::from_secs(10));
    }
}

#[test]
fn a_transaction_commit_is_all_or_nothing_after_a_process_kill() {
    if let Some(directory) = std::env::var_os(TX_ATOMIC_CHILD) {
        run_atomic_child(std::path::Path::new(&directory));
    }

    let directory = TempDir::new().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_transaction_commit_is_all_or_nothing_after_a_process_kill",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(TX_ATOMIC_CHILD, directory.path())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(3) {
        if let Some(Ok(line)) = lines.next() {
            if line.contains("committed") {
                break;
            }
        } else {
            break;
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();

    let database = open(directory.path());
    let recovered = count(&run(&database, "atomic_tx | count"));
    assert!(
        recovered == 0 || recovered == 1_000,
        "a commit was partially recovered: {recovered} rows"
    );
}

#[test]
fn a_large_transaction_commits_one_exact_set() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection bulk { id: u64 primary, body: string(20) }",
    );
    let session = Session::system();
    let mut transaction = database.begin();
    for id in 1..=1_000u64 {
        transaction
            .execute(
                &session,
                &format!("bulk | insert {{ id: {id}, body: \"row\" }}"),
            )
            .unwrap();
    }
    assert_eq!(
        count(&transaction.execute(&session, "bulk | count").unwrap()),
        1_000
    );
    transaction.commit().unwrap();
    assert_eq!(count(&run(&database, "bulk | count")), 1_000);
}

#[test]
fn a_transactional_alter_commits_or_rolls_back_with_its_default() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    run(
        &database,
        "create collection alter_inside { id: u64 primary, value: i64 }",
    );
    run(&database, "alter_inside | insert { id: 1, value: 10 }");

    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            r#"alter collection alter_inside { add note: string default "missing" }"#,
        )
        .unwrap();
    assert_eq!(
        transaction
            .execute(&session, "alter_inside | get id=1 | pick note")
            .unwrap()
            .rows,
        vec![vec![Value::String(Arc::from("missing"))]]
    );
    transaction.rollback();
    assert!(
        database
            .catalog()
            .collection_str("alter_inside")
            .unwrap()
            .field("note")
            .is_none()
    );

    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            r#"alter collection alter_inside { add note: string default "missing" }"#,
        )
        .unwrap();
    transaction.commit().unwrap();
    assert!(
        database
            .catalog()
            .collection_str("alter_inside")
            .unwrap()
            .field("note")
            .is_some()
    );
    assert_eq!(
        run(&database, "alter_inside | get id=1 | pick note").rows,
        vec![vec![Value::String(Arc::from("missing"))]]
    );
}

#[test]
fn a_transactional_truncate_and_drop_commit_their_data_removal() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    run(
        &database,
        "create collection commit_rows { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "commit_rows | insert [{ id: 1, value: 1 }, { id: 2, value: 2 }]",
    );
    let mut transaction = database.begin();
    transaction
        .execute(&session, "truncate collection commit_rows")
        .unwrap();
    transaction.commit().unwrap();
    assert_eq!(count(&run(&database, "commit_rows | count")), 0);
    run(&database, "commit_rows | insert { id: 1, value: 10 }");
    assert_eq!(count(&run(&database, "commit_rows | count")), 1);

    let mut transaction = database.begin();
    transaction
        .execute(&session, "drop collection commit_rows")
        .unwrap();
    assert!(database.catalog().collection_str("commit_rows").is_some());
    transaction.commit().unwrap();
    assert!(database.catalog().collection_str("commit_rows").is_none());
}

#[test]
fn a_transactional_index_includes_uncommitted_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    run(
        &database,
        "create collection index_uncommitted { id: u64 primary, value: i64 }",
    );
    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "index_uncommitted | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
        )
        .unwrap();
    transaction
        .execute(
            &session,
            "create index by_value on index_uncommitted (value)",
        )
        .unwrap();
    assert_eq!(
        transaction
            .execute(&session, "index_uncommitted | where value == 20 | pick id")
            .unwrap()
            .rows,
        vec![vec![Value::U64(2)]]
    );
    transaction.commit().unwrap();
    assert_eq!(
        run(&database, "index_uncommitted | where value == 10 | pick id").rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn a_failed_transactional_ddl_poisons_the_transaction() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "create collection poisoned { id: u64 primary, value: i64 }",
        )
        .unwrap();
    assert!(
        transaction
            .execute(&session, "create index bad on poisoned (missing)")
            .is_err()
    );
    let error = transaction.commit().unwrap_err();
    assert!(error.to_string().contains("aborted"), "{error}");
    assert!(database.catalog().collection_str("poisoned").is_none());
}

#[test]
fn a_data_transaction_aborts_if_schema_changes_meanwhile() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    run(
        &database,
        "create collection schema_race { id: u64 primary, value: i64 }",
    );
    let mut transaction = database.begin();
    transaction
        .execute(&session, "schema_race | insert { id: 1, value: 10 }")
        .unwrap();
    run(&database, "create collection unrelated { id: u64 primary }");
    let error = transaction.commit().unwrap_err();
    assert!(error.to_string().contains("catalog changed"), "{error}");
    assert_eq!(count(&run(&database, "schema_race | count")), 0);
}

const TX_DDL_CHILD: &str = "SPYD_TRANSACTION_DDL_CHILD_DIRECTORY";
const TX_DDL_COMMITTED_CHILD: &str = "SPYD_TRANSACTION_DDL_COMMITTED_CHILD_DIRECTORY";

fn run_uncommitted_ddl_child(directory: &std::path::Path) -> ! {
    let database = open(directory);
    let session = Session::system();
    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "create collection uncommitted_ddl { id: u64 primary, value: i64 }",
        )
        .unwrap();
    transaction
        .execute(&session, "uncommitted_ddl | insert { id: 1, value: 10 }")
        .unwrap();
    println!("prepared");
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    loop {
        std::thread::sleep(Duration::from_secs(10));
    }
}

#[test]
fn a_transactional_ddl_killed_before_commit_leaves_no_catalog_or_rows() {
    if let Some(directory) = std::env::var_os(TX_DDL_CHILD) {
        run_uncommitted_ddl_child(std::path::Path::new(&directory));
    }
    let directory = TempDir::new().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_transactional_ddl_killed_before_commit_leaves_no_catalog_or_rows",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(TX_DDL_CHILD, directory.path())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let started = std::time::Instant::now();
    let mut ready = false;
    while started.elapsed() < Duration::from_secs(5) {
        if let Some(Ok(line)) = lines.next() {
            if line.contains("prepared") {
                ready = true;
                break;
            }
        } else {
            break;
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(ready, "the child did not prepare its catalog transaction");
    let database = open(directory.path());
    assert!(
        database
            .catalog()
            .collection_str("uncommitted_ddl")
            .is_none()
    );
    assert!(
        database
            .execute("uncommitted_ddl | count")
            .unwrap_err()
            .to_string()
            .contains("no collection")
    );
}

fn run_committed_ddl_child(directory: &std::path::Path) -> ! {
    let database = open(directory);
    let session = Session::system();
    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "create collection committed_ddl { id: u64 primary, value: i64 }",
        )
        .unwrap();
    transaction
        .execute(&session, "committed_ddl | insert { id: 1, value: 10 }")
        .unwrap();
    transaction.commit().unwrap();
    println!("committed");
    std::io::Write::flush(&mut std::io::stdout()).unwrap();
    loop {
        std::thread::sleep(Duration::from_secs(10));
    }
}

#[test]
fn a_transactional_ddl_killed_after_commit_keeps_catalog_and_rows() {
    if let Some(directory) = std::env::var_os(TX_DDL_COMMITTED_CHILD) {
        run_committed_ddl_child(std::path::Path::new(&directory));
    }
    let directory = TempDir::new().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_transactional_ddl_killed_after_commit_keeps_catalog_and_rows",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(TX_DDL_COMMITTED_CHILD, directory.path())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let started = std::time::Instant::now();
    let mut ready = false;
    while started.elapsed() < Duration::from_secs(5) {
        if let Some(Ok(line)) = lines.next() {
            if line.contains("committed") {
                ready = true;
                break;
            }
        } else {
            break;
        }
    }
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(ready, "the child did not commit its catalog transaction");
    let database = open(directory.path());
    assert!(database.catalog().collection_str("committed_ddl").is_some());
    assert_eq!(count(&run(&database, "committed_ddl | count")), 1);
}

#[test]
fn a_transactional_alter_index_and_drop_index_commit_cleanly() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    run(
        &database,
        "create collection alter_index { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "alter_index | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "alter collection alter_index { add index by_value on value }",
        )
        .unwrap();
    transaction.commit().unwrap();
    assert!(
        database
            .catalog()
            .collection_str("alter_index")
            .unwrap()
            .index("by_value")
            .is_some()
    );
    assert_eq!(
        run(&database, "alter_index | where value == 10 | pick id").rows,
        vec![vec![Value::U64(1)]]
    );

    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "alter collection alter_index { drop index by_value }",
        )
        .unwrap();
    transaction.commit().unwrap();
    assert!(
        database
            .catalog()
            .collection_str("alter_index")
            .unwrap()
            .index("by_value")
            .is_none()
    );
    assert_eq!(count(&run(&database, "alter_index | count")), 2);
}

#[test]
fn a_pitr_restore_rewinds_the_catalog_with_the_data() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection before_ddl { id: u64 primary, value: i64 }",
    );
    run(&database, "before_ddl | insert { id: 1, value: 10 }");
    let before = database.commit_sequence();
    run(
        &database,
        "create collection after_ddl { id: u64 primary, value: i64 }",
    );
    run(&database, "after_ddl | insert { id: 2, value: 20 }");
    database.backup_to(backup.path()).unwrap();
    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(before),
        &{
            let mut config = SpydConfig::default();
            config.storage.data_dir = restore.path().to_path_buf();
            config
        },
    )
    .unwrap();
    assert!(restored.catalog().collection_str("before_ddl").is_some());
    assert!(restored.catalog().collection_str("after_ddl").is_none());
    assert_eq!(count(&run(&restored, "before_ddl | count")), 1);
    assert!(
        restored
            .execute("after_ddl | count")
            .unwrap_err()
            .to_string()
            .contains("no collection")
    );
}

#[test]
fn a_transactional_catalog_change_is_rewound_by_pitr() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection catalog_before { id: u64 primary }",
    );
    let before = database.commit_sequence();
    let session = Session::system();
    let mut transaction = database.begin();
    transaction
        .execute(
            &session,
            "create collection catalog_after { id: u64 primary }",
        )
        .unwrap();
    transaction.commit().unwrap();
    database.backup_to(backup.path()).unwrap();
    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(before),
        &{
            let mut config = SpydConfig::default();
            config.storage.data_dir = restore.path().to_path_buf();
            config
        },
    )
    .unwrap();
    assert!(
        restored
            .catalog()
            .collection_str("catalog_before")
            .is_some()
    );
    assert!(restored.catalog().collection_str("catalog_after").is_none());
}

#[test]
fn a_pitr_restore_to_zero_uses_the_empty_baseline_catalog() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection later_schema { id: u64 primary }",
    );
    database.backup_to(backup.path()).unwrap();
    let restored =
        Database::restore_to(backup.path(), restore.path(), RestorePoint::Sequence(0), &{
            let mut config = SpydConfig::default();
            config.storage.data_dir = restore.path().to_path_buf();
            config
        })
        .unwrap();
    assert!(restored.catalog().collection_str("later_schema").is_none());
}

#[test]
fn a_range_antidependency_aborts_the_committing_transaction() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection phantom { id: u64 primary, value: i64 }",
    );
    run(&database, "phantom | insert { id: 1, value: 0 }");
    let session = Session::system();
    let mut first = database.begin();
    let mut second = database.begin();
    first
        .execute(&session, "phantom | where id > 0 | count")
        .unwrap();
    second
        .execute(&session, "phantom | where id > 0 | count")
        .unwrap();
    first
        .execute(&session, "phantom | insert { id: 3, value: 3 }")
        .unwrap();
    second
        .execute(&session, "phantom | insert { id: 2, value: 2 }")
        .unwrap();
    first.commit().unwrap();
    let error = second.commit().unwrap_err();
    assert!(error.to_string().contains("cycle"), "{error}");
    assert_eq!(count(&run(&database, "phantom | count")), 2);
}

#[test]
fn partitioned_rows_survive_base_backup_and_wal_pitr() {
    let source = TempDir::new().unwrap();
    let base = TempDir::new().unwrap();
    let archive = TempDir::new().unwrap();
    let restored_directory = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection partitioned_pitr { id: u64 primary, region: u64 primary, value: i64, partition by (region), index by_value on value }",
    );
    run(
        &database,
        "partitioned_pitr | insert [{ id: 1, region: 7, value: 10 }, { id: 2, region: 8, value: 20 }]",
    );
    database.backup_to(base.path()).unwrap();
    run(
        &database,
        "partitioned_pitr | where id == 1 and region == 7 | set { region: 8, value: 11 }",
    );
    let after_move = database.last_lsn();
    run(
        &database,
        "partitioned_pitr | where id == 2 and region == 8 | delete",
    );
    let target = database.last_lsn();
    let archived = database.archive_wal_to(archive.path()).unwrap();
    assert!(archived >= target);

    let middle_directory = TempDir::new().unwrap();
    let middle = Database::restore_to_lsn(
        base.path(),
        archive.path(),
        middle_directory.path(),
        after_move,
        &config(middle_directory.path()),
    )
    .unwrap();
    assert_eq!(
        run(&middle, "partitioned_pitr | count").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run(&middle, "partitioned_pitr | where region == 7 | count").rows,
        vec![vec![Value::U64(0)]]
    );
    assert_eq!(
        run(
            &middle,
            "partitioned_pitr | where region == 8 and id == 1 | pick value"
        )
        .rows,
        vec![vec![Value::I64(11)]]
    );

    let restored = Database::restore_to_lsn(
        base.path(),
        archive.path(),
        restored_directory.path(),
        target,
        &config(restored_directory.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "partitioned_pitr | count").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &restored,
            "partitioned_pitr | where region == 8 and id == 1 | pick value"
        )
        .rows,
        vec![vec![Value::I64(11)]]
    );
    assert_eq!(
        restored
            .catalog()
            .collection_str("partitioned_pitr")
            .unwrap()
            .partition_format,
        1
    );
    drop(restored);
    let reopened = open(restored_directory.path());
    assert_eq!(
        run(&reopened, "partitioned_pitr | count").rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn savepoints_restore_data_and_keep_the_target_savepoint() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection savepoint_rows { id: u64 primary }",
    );
    let session = Session::system();
    {
        let mut transaction = database.begin();
        transaction
            .execute(&session, "savepoint_rows | insert { id: 1 }")
            .unwrap();
        transaction.savepoint("one").unwrap();
        transaction
            .execute(&session, "savepoint_rows | insert { id: 2 }")
            .unwrap();
        transaction.savepoint("two").unwrap();
        transaction
            .execute(&session, "savepoint_rows | insert { id: 3 }")
            .unwrap();
        assert_eq!(
            count(
                &transaction
                    .execute(&session, "savepoint_rows | count")
                    .unwrap()
            ),
            3
        );

        transaction.rollback_to("one").unwrap();
        assert_eq!(
            count(
                &transaction
                    .execute(&session, "savepoint_rows | count")
                    .unwrap()
            ),
            1
        );
        transaction
            .execute(&session, "savepoint_rows | insert { id: 4 }")
            .unwrap();
        transaction.rollback_to("one").unwrap();
        assert_eq!(
            count(
                &transaction
                    .execute(&session, "savepoint_rows | count")
                    .unwrap()
            ),
            1
        );
        assert!(
            transaction.rollback_to("two").is_err(),
            "rollback to a savepoint removed by an earlier rollback must fail"
        );

        transaction
            .execute(&session, "savepoint_rows | insert { id: 5 }")
            .unwrap();
        transaction.release_savepoint("one").unwrap();
        assert!(
            transaction.rollback_to("one").is_err(),
            "a released savepoint cannot be rolled back to"
        );
        transaction.commit().unwrap();
    }
    assert_eq!(
        run(&database, "savepoint_rows | pick id | sort id").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(5)]]
    );
}

#[test]
fn savepoints_restore_updates_and_deletes() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection savepoint_values { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "savepoint_values | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    let session = Session::system();
    {
        let mut transaction = database.begin();
        transaction.savepoint("before_changes").unwrap();
        transaction
            .execute(
                &session,
                "savepoint_values | where id == 1 | set { value: 99 }",
            )
            .unwrap();
        transaction
            .execute(&session, "savepoint_values | where id == 2 | delete")
            .unwrap();
        assert_eq!(
            count(
                &transaction
                    .execute(&session, "savepoint_values | count")
                    .unwrap()
            ),
            1
        );
        transaction.rollback_to("before_changes").unwrap();
        assert_eq!(
            transaction
                .execute(&session, "savepoint_values | pick id, value | sort id")
                .unwrap()
                .rows,
            vec![
                vec![Value::U64(1), Value::U64(10)],
                vec![Value::U64(2), Value::U64(20)],
            ]
        );
        transaction.commit().unwrap();
    }
    assert_eq!(
        run(&database, "savepoint_values | pick id, value | sort id").rows,
        vec![
            vec![Value::U64(1), Value::U64(10)],
            vec![Value::U64(2), Value::U64(20)],
        ]
    );
}

#[test]
fn savepoints_restore_catalog_changes_and_pending_reclaims() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection savepoint_keep { id: u64 primary }",
    );
    run(&database, "savepoint_keep | insert { id: 1 }");
    let session = Session::system();
    {
        let mut transaction = database.begin();
        transaction
            .execute(
                &session,
                "create collection savepoint_new { id: u64 primary }",
            )
            .unwrap();
        transaction
            .execute(&session, "savepoint_new | insert { id: 1 }")
            .unwrap();
        transaction.savepoint("before_changes").unwrap();
        transaction
            .execute(
                &session,
                "create collection savepoint_extra { id: u64 primary }",
            )
            .unwrap();
        transaction
            .execute(&session, "savepoint_extra | insert { id: 1 }")
            .unwrap();
        transaction
            .execute(&session, "drop collection savepoint_keep")
            .unwrap();
        transaction.rollback_to("before_changes").unwrap();

        transaction
            .execute(&session, "savepoint_new | insert { id: 2 }")
            .unwrap();
        transaction.commit().unwrap();
    }
    assert_eq!(count(&run(&database, "savepoint_new | count")), 2);
    assert_eq!(count(&run(&database, "savepoint_keep | count")), 1);
    assert!(
        database.execute("savepoint_extra | count").is_err(),
        "a collection created after the savepoint must not survive the rollback"
    );
}

#[test]
fn a_savepoint_recovers_a_failed_transaction() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection savepoint_failure { id: u64 primary }",
    );
    run(&database, "savepoint_failure | insert { id: 1 }");
    let session = Session::system();
    let mut transaction = database.begin();
    transaction.savepoint("before_failure").unwrap();
    assert!(
        transaction
            .execute(&session, "savepoint_failure | insert { id: 1 }")
            .is_err()
    );
    assert!(
        transaction.savepoint("after_failure").is_err(),
        "a savepoint cannot be created in an aborted transaction"
    );
    assert!(
        transaction.release_savepoint("before_failure").is_err(),
        "a savepoint cannot be released in an aborted transaction"
    );
    transaction.rollback_to("before_failure").unwrap();
    transaction
        .execute(&session, "savepoint_failure | insert { id: 2 }")
        .unwrap();
    transaction.commit().unwrap();
    assert_eq!(count(&run(&database, "savepoint_failure | count")), 2);
}

#[test]
fn savepoint_names_and_stacks_are_checked() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let session = Session::system();
    let mut transaction = database.begin();
    transaction.savepoint("duplicate").unwrap();
    assert!(
        transaction.savepoint("duplicate").is_err(),
        "a duplicate savepoint name must be refused"
    );
    assert!(transaction.rollback_to("missing").is_err());
    assert!(transaction.release_savepoint("missing").is_err());
    transaction.savepoint("later").unwrap();
    transaction.release_savepoint("duplicate").unwrap();
    assert!(
        transaction.rollback_to("later").is_err(),
        "releasing an earlier savepoint must release the later ones"
    );
    transaction.commit().unwrap();
    let _ = session;
}
