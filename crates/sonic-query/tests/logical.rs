//! Snapshot export and logical replication, driven through the public API.
//!
//! Every test here starts from a real `Database` on disk, writes with the
//! ordinary execute path, and reads the change stream exactly as an external
//! consumer would: open the stream, take a slot, read, confirm.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::logical::{ChangeKind, SnapshotHeader};
use sonic_query::security::Session;
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config.logical.max_bytes = 0;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn run(database: &Database, source: &str) {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"));
}

fn people(database: &Database) {
    run(
        database,
        "create collection people { id: u64 primary, name: string(40), age: u32 }",
    );
    run(
        database,
        r#"people | insert [{ id: 1, name: "Ada", age: 36 }, { id: 2, name: "Grace", age: 45 }]"#,
    );
}

fn texts(changes: &[sonic_query::logical::Change], field: usize) -> Vec<String> {
    changes
        .iter()
        .map(|change| {
            let row = change.after.as_ref().or(change.before.as_ref()).unwrap();
            match &row[field] {
                Value::String(text) | Value::Text(text) => text.to_string(),
                other => panic!("unexpected value {other:?}"),
            }
        })
        .collect()
}

#[test]
fn an_insert_is_captured_with_its_complete_after_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let system = Session::system();
    database.start_logical_replication().unwrap();
    people(&database);

    let changes = database.read_logical_changes(&system, 0, 100).unwrap();
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].collection, "people");
    assert_eq!(changes[0].kind, ChangeKind::Insert);
    assert!(changes[0].before.is_none());
    let after = changes[0].after.as_ref().unwrap();
    assert_eq!(after[0], Value::U64(1));
    assert_eq!(texts(&changes, 1), ["Ada", "Grace"]);
    assert_eq!(changes[0].sequence + 1, changes[1].sequence);
}

#[test]
fn an_update_names_the_row_before_and_after() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let system = Session::system();
    database.start_logical_replication().unwrap();
    people(&database);
    run(
        &database,
        r#"people | where id == 1 | set { name: "Ada L." }"#,
    );

    let changes = database.read_logical_changes(&system, 0, 100).unwrap();
    let update = changes
        .iter()
        .find(|change| change.kind == ChangeKind::Update)
        .expect("the update was not captured");
    assert_eq!(
        update.before.as_ref().unwrap()[1],
        Value::String("Ada".into())
    );
    assert_eq!(
        update.after.as_ref().unwrap()[1],
        Value::String("Ada L.".into())
    );
    assert!(!update.key.is_empty(), "the primary key must be named");
}

#[test]
fn a_delete_names_the_row_before_it_vanished() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let system = Session::system();
    database.start_logical_replication().unwrap();
    people(&database);
    run(&database, "people | where id == 2 | delete");

    let changes = database.read_logical_changes(&system, 0, 100).unwrap();
    let removed = changes
        .iter()
        .find(|change| change.kind == ChangeKind::Delete)
        .expect("the delete was not captured");
    assert!(removed.after.is_none());
    assert_eq!(
        removed.before.as_ref().unwrap()[1],
        Value::String("Grace".into())
    );
}

#[test]
fn a_merge_captures_both_the_rows_it_added_and_the_rows_it_changed() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let system = Session::system();
    database.start_logical_replication().unwrap();
    people(&database);
    run(
        &database,
        "create collection incoming { id: u64 primary, name: string(40), age: u32 }",
    );
    run(
        &database,
        r#"incoming | insert [{ id: 2, name: "Grace H.", age: 46 }, { id: 3, name: "Katherine", age: 32 }]"#,
    );
    run(
        &database,
        "merge into people using incoming on people.id == incoming.id \
         when matched then update set { name: incoming.name, age: incoming.age } \
         when not matched then insert { id: incoming.id, name: incoming.name, age: incoming.age }",
    );

    let changes = database.read_logical_changes(&system, 0, 100).unwrap();
    let merge: Vec<_> = changes
        .iter()
        .filter(|change| change.collection == "people" && change.sequence > 2)
        .collect();
    assert_eq!(merge.len(), 2);
    assert!(merge.iter().any(|change| change.kind == ChangeKind::Insert
        && change.after.as_ref().unwrap()[0] == Value::U64(3)));
    assert!(merge.iter().any(|change| change.kind == ChangeKind::Update
        && change.before.as_ref().unwrap()[0] == Value::U64(2)));
}

#[test]
fn a_statement_that_writes_nothing_records_nothing() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.start_logical_replication().unwrap();
    people(&database);
    let before = database.logical_status().unwrap().last_sequence;
    run(&database, "people | where id == 99 | delete");
    run(
        &database,
        r#"people | where id == 99 | set { name: "nobody" }"#,
    );
    assert_eq!(database.logical_status().unwrap().last_sequence, before);
}

#[test]
fn a_slot_confirms_and_reports_progress() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let system = Session::system();
    database.start_logical_replication().unwrap();
    people(&database);

    let slot = database
        .create_replication_slot(&system, "consumer", 0)
        .unwrap();
    assert_eq!(slot.confirmed, 0);
    let changes = database
        .read_logical_changes(&system, slot.confirmed, 1)
        .unwrap();
    assert_eq!(changes.len(), 1);
    let confirmed = database
        .confirm_replication_slot(&system, "consumer", changes[0].sequence)
        .unwrap();
    assert_eq!(confirmed.confirmed, changes[0].sequence);
    let slots = database.replication_slots(&system).unwrap();
    assert_eq!(slots.len(), 1);
    assert_eq!(slots[0].name, "consumer");
    database.drop_replication_slot(&system, "consumer").unwrap();
    assert!(database.replication_slots(&system).unwrap().is_empty());
}

#[test]
fn a_slot_cannot_confirm_past_the_tail_or_backwards() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let system = Session::system();
    database.start_logical_replication().unwrap();
    people(&database);
    database
        .create_replication_slot(&system, "consumer", 0)
        .unwrap();
    let last = database.logical_status().unwrap().last_sequence;
    database
        .confirm_replication_slot(&system, "consumer", last)
        .unwrap();
    assert!(
        database
            .confirm_replication_slot(&system, "consumer", 0)
            .is_err()
    );
    assert!(
        database
            .confirm_replication_slot(&system, "consumer", last + 1)
            .is_err()
    );
    assert!(
        database
            .create_replication_slot(&system, "../escape", 0)
            .is_err()
    );
}

#[test]
fn the_stream_survives_a_reopen_and_continues_its_sequence() {
    let directory = TempDir::new().unwrap();
    let system = Session::system();
    let last;
    {
        let database = open(directory.path());
        database.start_logical_replication().unwrap();
        people(&database);
        last = database.logical_status().unwrap().last_sequence;
    }
    let database = open(directory.path());
    let changes = database.read_logical_changes(&system, 0, 100).unwrap();
    assert_eq!(changes.len() as u64, last);
    assert_eq!(changes.last().unwrap().sequence, last);
    run(
        &database,
        "people | insert [{ id: 3, name: \"Katherine\", age: 32 }]",
    );
    let changes = database.read_logical_changes(&system, last, 100).unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].sequence, last + 1);
}

#[test]
fn a_snapshot_records_the_sequence_a_consumer_starts_from() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let system = Session::system();
    database.start_logical_replication().unwrap();
    people(&database);
    let sequence = database.logical_status().unwrap().last_sequence;

    let target = directory.path().join("snapshot");
    let header: SnapshotHeader = database.export_snapshot(&system, &target).unwrap();
    assert_eq!(header.sequence, sequence);
    assert_eq!(header.collections.len(), 1);
    assert_eq!(header.collections[0].name, "people");
    assert_eq!(header.collections[0].rows, 2);
    assert_eq!(
        header.collections[0].fields,
        ["id".to_owned(), "name".to_owned(), "age".to_owned()]
    );
    assert!(target.join("snapshot.json").is_file());
    let rows = std::fs::read_to_string(target.join("snapshot.ndjson")).unwrap();
    let lines: Vec<_> = rows.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].contains("\"collection_id\""));
    let stored: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(target.join("snapshot.json")).unwrap())
            .unwrap();
    assert_eq!(stored["sequence"], sequence);
}

#[test]
fn a_consumer_that_falls_behind_retention_is_told_to_resynchronise() {
    let directory = TempDir::new().unwrap();
    let mut config = config(directory.path());
    config.logical.max_bytes = 4096;
    let database = Database::open(&config).unwrap();
    let system = Session::system();
    database.start_logical_replication().unwrap();
    run(
        &database,
        "create collection logs { id: u64 primary, body: string(120) }",
    );
    for id in 0..400u64 {
        run(
            &database,
            &format!("logs | insert [{{ id: {id}, body: \"{id}\" }}]"),
        );
    }
    let status = database.logical_status().unwrap();
    assert!(
        status.first_sequence > 1,
        "retention did not advance: {status:?}"
    );
    let error = database
        .read_logical_changes(&system, 0, 10)
        .expect_err("a consumer behind retention must be refused");
    assert!(
        format!("{error}").contains("resynchronise"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_session_without_the_system_privilege_cannot_read_the_stream() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    let reader = Session::new("app", ["reader"]);
    assert!(database.read_logical_changes(&reader, 0, 10).is_err());
    assert!(
        database
            .create_replication_slot(&reader, "consumer", 0)
            .is_err()
    );
    assert!(
        database
            .export_snapshot(&reader, &directory.path().join("x"))
            .is_err()
    );
}

#[test]
fn an_unread_stream_captures_nothing() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    // No consumer opened the stream, so the log directory stays absent and a
    // later consumer starts from the changes written after it opens.
    assert!(!directory.path().join("logical").exists());
    database.start_logical_replication().unwrap();
    assert!(database.logical_status().unwrap().last_sequence == 0);
    run(
        &database,
        "people | insert [{ id: 4, name: \"Dorothy\", age: 41 }]",
    );
    assert_eq!(database.logical_status().unwrap().last_sequence, 1);
}
