//! Values larger than the old 8,136-byte storage entry limit.

use std::path::Path;
use std::sync::Arc;

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::types::datum::Value;
use spyd_query::Database;
use spyd_query::database::RestorePoint;
use tempfile::TempDir;

fn config(directory: &Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn text(value: &Value) -> String {
    match value {
        Value::Text(value) | Value::String(value) => value.to_string(),
        other => panic!("not text: {other:?}"),
    }
}

fn text_parameter(value: &str) -> Value {
    Value::Text(Arc::from(value))
}

#[test]
fn a_row_larger_than_one_storage_entry_round_trips_and_reopens() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection large_docs { id: u64 primary, body: string(40000) }")
        .unwrap();
    let first = "a".repeat(20_000);
    let second = "b".repeat(24_000);
    database
        .execute_with(
            "large_docs | insert { id: 1, body: $1 }",
            &[text_parameter(&first)],
        )
        .unwrap();
    let read = database
        .execute("large_docs | get id=1 | pick body")
        .unwrap();
    assert_eq!(text(&read.rows[0][0]), first);
    database
        .execute_with(
            "large_docs | get id=1 | set { body: $1 }",
            &[text_parameter(&second)],
        )
        .unwrap();
    database.collect_versions().unwrap();
    let read = database
        .execute("large_docs | get id=1 | pick body")
        .unwrap();
    assert_eq!(text(&read.rows[0][0]), second);
    drop(database);

    let reopened = open(directory.path());
    let read = reopened
        .execute("large_docs | get id=1 | pick body")
        .unwrap();
    assert_eq!(text(&read.rows[0][0]), second);
}

#[test]
fn a_columnar_segment_larger_than_one_storage_entry_round_trips() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute(
            "create collection large_events {
                id: u64 primary,
                note: text,
                store column for (id, note)
            }",
        )
        .unwrap();
    let note = "x".repeat(200);
    let mut insert = String::from("large_events | insert [");
    for id in 1..=100 {
        if id > 1 {
            insert.push(',');
        }
        insert.push_str(&format!("{{ id: {id}, note: \"{note}\" }}"));
    }
    insert.push(']');
    database.execute(&insert).unwrap();
    let counted = database.execute("large_events | count").unwrap();
    assert_eq!(counted.rows[0][0], Value::U64(100));
    let row = database
        .execute("large_events | sort id | pick note | take 1")
        .unwrap();
    assert_eq!(text(&row.rows[0][0]), note);
    drop(database);

    let reopened = open(directory.path());
    let row = reopened
        .execute("large_events | sort id | pick note | take 1")
        .unwrap();
    assert_eq!(text(&row.rows[0][0]), note);
}

#[test]
fn pitr_restores_a_large_value_from_history() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    database
        .execute("create collection large_pitr { id: u64 primary, body: text }")
        .unwrap();
    let first = "a".repeat(20_000);
    let second = "b".repeat(20_000);
    database
        .execute_with(
            "large_pitr | insert { id: 1, body: $1 }",
            &[text_parameter(&first)],
        )
        .unwrap();
    let target = database.commit_sequence();
    for _ in 0..20 {
        database
            .execute_with(
                "large_pitr | get id=1 | set { body: $1 }",
                &[text_parameter(&second)],
            )
            .unwrap();
    }
    database.backup_to(backup.path()).unwrap();

    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        RestorePoint::Sequence(target),
        &config(restore.path()),
    )
    .unwrap();
    let read = restored
        .execute("large_pitr | get id=1 | pick body")
        .unwrap();
    assert_eq!(text(&read.rows[0][0]), first);
}

#[test]
fn multi_mb_value_round_trips_in_overlay_and_reopened_store() {
    let directory = TempDir::new().unwrap();
    let payload: String = "M".repeat(4 * 1024 * 1024);
    {
        let database = open(directory.path());
        database
            .execute("create collection blobs { id: u64 primary, body: text }")
            .unwrap();
        let mut tx = database.begin();
        let session = spyd_query::security::Session::system();
        tx.execute_with(
            &session,
            "blobs | insert { id: 1, body: $1 }",
            &[text_parameter(&payload)],
        )
        .unwrap();
        // Read back through the active transaction overlay before committing.
        let in_tx = tx
            .execute(&session, "blobs | get id=1 | pick body")
            .unwrap();
        assert_eq!(text(&in_tx.rows[0][0]), payload);
        tx.commit().unwrap();

        let committed = database.execute("blobs | get id=1 | pick body").unwrap();
        assert_eq!(text(&committed.rows[0][0]), payload);
    }
    let reopened = open(directory.path());
    let read = reopened.execute("blobs | get id=1 | pick body").unwrap();
    assert_eq!(text(&read.rows[0][0]), payload);
}
