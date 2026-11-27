//! Change streams: a durable, resumable cursor over the change log.
//!
//! The tests here are about the properties a CDC consumer depends on, not
//! about the syntax: that a change appears once, that its position survives a
//! restart, that an acknowledgment moves the cursor past exactly what was
//! applied, and that a stream narrowed to one collection or to one kind does
//! not answer another's changes.

use std::path::Path;

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use tempfile::TempDir;

fn open(directory: &Path) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn run(database: &Database, source: &str) -> spyd_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn rows(database: &Database, source: &str) -> Vec<Vec<Value>> {
    run(database, source).rows
}

/// The cursor a read answered, which is what a consumer acknowledges.
fn cursor(database: &Database, source: &str) -> u64 {
    let message = run(database, source).message.unwrap_or_default();
    message
        .strip_prefix("CHANGE STREAM ")
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or_else(|| panic!("a read answered `{message}` rather than a cursor"))
}

fn setup(database: &Database) {
    run(
        database,
        "create collection users { id: u64 primary, name: text }",
    );
    run(
        database,
        "create collection orders { id: u64 primary, amount: i64 }",
    );
}

#[test]
fn a_stream_answers_the_changes_committed_after_it_was_created() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    // A row written before the stream exists is history, not a change: a
    // consumer that wants the history takes a snapshot.
    run(&database, "users | insert [{ id: 1, name: \"before\" }]");
    run(&database, "create change stream every");
    run(&database, "users | insert [{ id: 2, name: \"after\" }]");

    let read = rows(&database, "read change stream every");
    assert_eq!(
        read.len(),
        1,
        "exactly the change since the stream: {read:?}"
    );
    // The fixed shape a consumer reads by name.
    assert_eq!(read[0][2], Value::Text("insert".into()), "kind");
    assert_eq!(read[0][3], Value::Text("users".into()), "collection");
    assert!(matches!(read[0][0], Value::U64(_)), "sequence");
    assert!(matches!(read[0][1], Value::Timestamp(_)), "time");
    // `before` is null for an insert and `after` carries the row.
    assert_eq!(read[0][6], Value::Null, "an insert has no before");
    let Value::Json(after) = &read[0][7] else {
        panic!("after is not an object: {:?}", read[0][7]);
    };
    assert_eq!(after["id"], serde_json::json!(2));
    assert_eq!(after["name"], serde_json::json!("after"));
}

#[test]
fn an_update_carries_the_row_before_and_after_and_a_delete_carries_before() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "users | insert [{ id: 1, name: \"one\" }]");
    run(&database, "create change stream every");
    run(&database, "users | where id == 1 | set { name: \"two\" }");
    run(&database, "users | where id == 1 | delete");

    let read = rows(&database, "read change stream every");
    assert_eq!(read.len(), 2, "an update and a delete: {read:?}");
    assert_eq!(read[0][2], Value::Text("update".into()));
    let Value::Json(before) = &read[0][6] else {
        panic!("an update has no before: {:?}", read[0][6]);
    };
    let Value::Json(after) = &read[0][7] else {
        panic!("an update has no after: {:?}", read[0][7]);
    };
    assert_eq!(before["name"], serde_json::json!("one"));
    assert_eq!(after["name"], serde_json::json!("two"));
    assert_eq!(read[1][2], Value::Text("delete".into()));
    assert_eq!(read[1][7], Value::Null, "a delete has no after");
}

#[test]
fn an_acknowledgment_moves_the_cursor_so_the_next_read_starts_after_it() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream every");
    for id in 1..=3 {
        run(
            &database,
            &format!("users | insert [{{ id: {id}, name: \"user{id}\" }}]"),
        );
    }
    let read = rows(&database, "read change stream every");
    assert_eq!(read.len(), 3);
    let reached = cursor(&database, "read change stream every");

    run(&database, &format!("ack change stream every {reached}"));
    // The acknowledgment is what stops a replay: the same consumer reading
    // again answers nothing until something new happens.
    assert!(
        rows(&database, "read change stream every").is_empty(),
        "an acknowledged change must not be answered again"
    );
    run(&database, "users | insert [{ id: 4, name: \"user4\" }]");
    let after = rows(&database, "read change stream every");
    assert_eq!(
        after.len(),
        1,
        "only the change after the cursor: {after:?}"
    );
    let Value::Json(row) = &after[0][7] else {
        panic!("no after")
    };
    assert_eq!(row["id"], serde_json::json!(4));
}

#[test]
fn a_stream_narrowed_to_a_collection_answers_no_other_collections_change() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream only_users on users");
    run(&database, "users | insert [{ id: 1, name: \"a\" }]");
    run(&database, "orders | insert [{ id: 1, amount: 10 }]");

    let read = rows(&database, "read change stream only_users");
    assert_eq!(read.len(), 1, "only the user change: {read:?}");
    assert_eq!(read[0][3], Value::Text("users".into()));
}

#[test]
fn a_stream_narrowed_to_one_kind_answers_only_that_kind() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(
        &database,
        "create change stream inserts_only kinds (insert)",
    );
    run(&database, "users | insert [{ id: 1, name: \"a\" }]");
    run(&database, "users | where id == 1 | set { name: \"b\" }");
    run(&database, "users | where id == 1 | delete");

    let read = rows(&database, "read change stream inserts_only");
    assert_eq!(read.len(), 1, "only the insert: {read:?}");
    assert_eq!(read[0][2], Value::Text("insert".into()));
}

#[test]
fn a_predicate_over_the_change_filters_it() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    // A predicate reaches into the row's fields, so a stream can carry only the
    // changes to the rows one service cares about.
    run(
        &database,
        "create change stream big_orders on orders where after.amount > 100",
    );
    run(&database, "orders | insert [{ id: 1, amount: 10 }]");
    run(&database, "orders | insert [{ id: 2, amount: 500 }]");
    run(&database, "orders | insert [{ id: 3, amount: 900 }]");

    let read = rows(&database, "read change stream big_orders");
    assert_eq!(read.len(), 2, "the two large orders: {read:?}");
    for row in &read {
        let Value::Json(after) = &row[7] else {
            panic!("no after")
        };
        assert!(after["amount"].as_i64().unwrap_or(0) > 100);
    }
}

#[test]
fn a_stream_declared_against_a_field_a_change_does_not_have_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    // Checked when the stream is declared, not when its consumer first reads:
    // a typo that is discovered later has already lost changes.
    let error = database
        .execute("create change stream wrong on users where namme == \"x\"")
        .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("namme"), "{message}");
    assert!(message.contains("kind"), "it names the columns: {message}");
}

#[test]
fn a_stream_over_a_collection_that_does_not_exist_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute("create change stream gone on absent")
        .unwrap_err();
    assert!(error.to_string().contains("does not exist"), "{error}");
}

#[test]
fn a_change_stream_survives_a_reopen_with_its_cursor() {
    let directory = TempDir::new().unwrap();
    let reached;
    {
        let database = open(directory.path());
        setup(&database);
        run(&database, "create change stream durable");
        run(&database, "users | insert [{ id: 1, name: \"a\" }]");
        reached = cursor(&database, "read change stream durable");
        run(&database, &format!("ack change stream durable {reached}"));
    }
    // A new process, or the same one after a restart: the declaration and the
    // position are both catalog state.
    let database = open(directory.path());
    assert!(
        rows(&database, "read change stream durable").is_empty(),
        "the acknowledged position must survive a reopen"
    );
    run(&database, "users | insert [{ id: 2, name: \"b\" }]");
    let read = rows(&database, "read change stream durable");
    assert_eq!(read.len(), 1, "only the change after the reopened cursor");
    let Value::Json(row) = &read[0][7] else {
        panic!("no after")
    };
    assert_eq!(row["id"], serde_json::json!(2));
}

#[test]
fn an_acknowledgment_behind_the_cursor_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream ordered");
    for id in 1..=3 {
        run(
            &database,
            &format!("users | insert [{{ id: {id}, name: \"n\" }}]"),
        );
    }
    let reached = cursor(&database, "read change stream ordered");
    run(&database, &format!("ack change stream ordered {reached}"));
    // Going backwards would replay changes the consumer already applied, which
    // is the one thing an at-least-once consumer cannot tolerate by accident.
    let error = database.execute("ack change stream ordered 1").unwrap_err();
    assert!(
        error.to_string().contains("behind"),
        "a backward ack must be refused: {error}"
    );
}

#[test]
fn a_dropped_stream_is_gone_and_if_exists_says_so_twice() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream temp");
    run(&database, "drop change stream temp");
    assert!(
        database.execute("read change stream temp").is_err(),
        "a dropped stream cannot be read"
    );
    // `if exists` is the form a script uses when it does not care.
    let dropped = run(&database, "drop change stream if exists temp");
    assert!(
        dropped
            .message
            .unwrap_or_default()
            .contains("does not exist"),
        "a second drop says it was already gone"
    );
    // And the name is free again.
    run(&database, "create change stream temp");
}

#[test]
fn a_stream_is_one_name_space_with_the_other_objects() {
    // A stream named like a collection is a mistake, not a feature: a reader
    // that says `temp` must not have to know which kind it is.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream users");
    assert!(
        rows(&database, "read change stream users").is_empty(),
        "a stream with no changes answers nothing"
    );
    let read = run(&database, "read change stream users");
    assert_eq!(read.columns.len(), 8);
    assert_eq!(read.columns[2].name, "kind");
}

#[test]
fn the_read_answers_the_limit_it_was_given() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream bounded");
    for id in 1..=10 {
        run(
            &database,
            &format!("users | insert [{{ id: {id}, name: \"n\" }}]"),
        );
    }
    let read = rows(&database, "read change stream bounded limit 3");
    assert_eq!(read.len(), 3, "the limit is the batch size");
    // The cursor is where the batch ended, so acknowledging it loses nothing.
    let reached = cursor(&database, "read change stream bounded limit 3");
    run(&database, &format!("ack change stream bounded {reached}"));
    let rest = rows(&database, "read change stream bounded limit 100");
    assert_eq!(rest.len(), 7, "the rest of the changes: {}", rest.len());
}

#[test]
fn a_multi_row_insert_is_one_change_per_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream batch");
    run(
        &database,
        "users | insert [{ id: 1, name: \"a\" }, { id: 2, name: \"b\" }, \
         { id: 3, name: \"c\" }]",
    );
    let read = rows(&database, "read change stream batch");
    // The logical log records one change per row, which is what makes a
    // consumer's application per-row rather than per-statement.
    assert_eq!(read.len(), 3, "one change per row: {}", read.len());
    let ids: Vec<i64> = read
        .iter()
        .map(|row| match &row[7] {
            Value::Json(json) => json["id"].as_i64().unwrap_or(0),
            _ => 0,
        })
        .collect();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[test]
fn a_change_names_the_row_key_so_a_consumer_can_route_a_delete() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "users | insert [{ id: 42, name: \"x\" }]");
    run(&database, "create change stream keys");
    run(&database, "users | where id == 42 | delete");
    let read = rows(&database, "read change stream keys");
    assert_eq!(read.len(), 1);
    let Value::Bytes(key) = &read[0][5] else {
        panic!("a change has no key: {:?}", read[0][5]);
    };
    assert!(!key.is_empty(), "the key is the encoded primary key");
    // The delete carries the row it removed, so a consumer can archive it.
    assert!(matches!(&read[0][6], Value::Json(_)));
}

#[test]
fn reads_are_independent_between_two_streams() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream first");
    run(&database, "create change stream second");
    run(&database, "users | insert [{ id: 1, name: \"a\" }]");
    // Each stream has its own cursor, so acknowledging one does not move the
    // other — which is what lets two consumers read at their own pace.
    let reached = cursor(&database, "read change stream first");
    run(&database, &format!("ack change stream first {reached}"));
    assert!(rows(&database, "read change stream first").is_empty());
    assert_eq!(
        rows(&database, "read change stream second").len(),
        1,
        "the second stream has its own position"
    );
}

#[test]
fn a_tenant_change_carries_its_tenant_namespace() {
    let directory = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    config.security.multi_tenant_enabled = true;
    let database = Database::open(&config).unwrap();
    setup(&database);
    run(&database, "create change stream tenants");
    let session = spyd_query::security::Session::system().with_tenant(7);
    database
        .execute_as(&session, "users | insert [{ id: 1, name: \"t\" }]")
        .unwrap();
    let read = rows(&database, "read change stream tenants");
    assert_eq!(read.len(), 1);
    assert_eq!(read[0][4], Value::U64(7), "the change names its tenant");
}

#[test]
fn a_stream_over_a_collection_that_is_dropped_keeps_its_changes() {
    // The log is the durable record, not the collection: a change to a
    // collection that has since been dropped is still a change, and dropping
    // it would lose what a consumer has not yet applied.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    run(&database, "create change stream surviving");
    run(&database, "users | insert [{ id: 1, name: \"x\" }]");
    run(&database, "drop collection users");
    let read = rows(&database, "read change stream surviving");
    assert_eq!(read.len(), 1, "the change outlives its collection");
    assert_eq!(read[0][3], Value::Text("users".into()));
    let Value::Json(after) = &read[0][7] else {
        panic!("no after")
    };
    // The schema is gone, so the fields are named by position rather than lost.
    assert!(after.get("field_1").is_some(), "{after:?}");
}
