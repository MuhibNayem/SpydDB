use std::sync::Arc;

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;
use tempfile::TempDir;

fn open(directory: &std::path::Path) -> Database {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn count(database: &Database, source: &str) -> u64 {
    match &run(database, source).rows[0][0] {
        Value::U64(value) => *value,
        value => panic!("not a count: {value:?}"),
    }
}

#[test]
fn a_columnar_collection_supports_insert_scan_update_delete_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection events {
            id: u64 primary,
            tenant: u64 not_null,
            amount: i64,
            note: text,
            store column for (id, tenant, amount, note)
        }",
    );
    let mut rows = String::from("events | insert [");
    for id in 1..=200u64 {
        if id > 1 {
            rows.push(',');
        }
        rows.push_str(&format!(
            "{{ id: {id}, tenant: {}, amount: {}, note: \"event-{id}\" }}",
            id % 3,
            id as i64 * 2
        ));
    }
    rows.push(']');
    run(&database, &rows);
    run(&database, "create index by_note on events (note)");
    assert_eq!(
        run(&database, r#"events | where note == "event-100" | pick id"#).rows,
        vec![vec![Value::U64(100)]]
    );
    assert_eq!(
        run(&database, "events | sort tenant, id | pick id | take 3").rows,
        vec![
            vec![Value::U64(3)],
            vec![Value::U64(6)],
            vec![Value::U64(9)],
        ]
    );
    assert_eq!(count(&database, "events | count"), 200);
    assert_eq!(count(&database, "events | where tenant == 1 | count"), 67);
    assert_eq!(
        run(&database, "events | where id == 77 | pick amount, note").rows,
        vec![vec![Value::I64(154), Value::Text(Arc::from("event-77"))]]
    );
    run(&database, "events | where id == 77 | set { amount: 999 }");
    run(&database, "events | where id == 5 | delete");
    assert_eq!(count(&database, "events | count"), 199);
    assert_eq!(
        run(&database, "events | where id == 77 | pick amount").rows,
        vec![vec![Value::I64(999)]]
    );
    assert_eq!(
        run(&database, "events | where id == 5 | count").rows,
        vec![vec![Value::U64(0)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(count(&database, "events | count"), 199);
    assert_eq!(
        run(&database, "events | where id == 77 | pick amount").rows,
        vec![vec![Value::I64(999)]]
    );
}

#[test]
fn a_columnar_collection_keeps_indexes_and_unique_checks_working() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection accounts {
            id: u64 primary,
            email: string(128) unique not_null,
            balance: i64,
            store column for (id, email, balance)
        }",
    );
    run(
        &database,
        r#"accounts | insert [
            { id: 1, email: "a@example.com", balance: 10 },
            { id: 2, email: "b@example.com", balance: 20 }
        ]"#,
    );
    assert_eq!(
        run(
            &database,
            r#"accounts | where email == "b@example.com" | pick balance"#
        )
        .rows,
        vec![vec![Value::I64(20)]]
    );
    let error = database
        .execute(r#"accounts | insert { id: 3, email: "a@example.com", balance: 30 }"#)
        .unwrap_err()
        .to_string();
    assert!(error.contains("unique"), "{error}");
    run(
        &database,
        r#"accounts | where email == "a@example.com" | set { balance: 11 }"#,
    );
    assert_eq!(
        run(
            &database,
            r#"accounts | where email == "a@example.com" | pick balance"#
        )
        .rows,
        vec![vec![Value::I64(11)]]
    );
    run(
        &database,
        r#"accounts | upsert on email { id: 2, email: "b@example.com", balance: 25 }"#,
    );
    assert_eq!(
        run(
            &database,
            r#"accounts | where email == "b@example.com" | pick balance"#
        )
        .rows,
        vec![vec![Value::I64(25)]]
    );
}

#[test]
fn a_columnar_restore_keeps_segments_and_pointers_consistent() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection columnar_history {
            id: u64 primary,
            value: i64,
            note: text,
            store column for (id, value, note)
        }",
    );
    run(
        &database,
        r#"columnar_history | insert [
            { id: 1, value: 10, note: "one" },
            { id: 2, value: 20, note: "two" }
        ]"#,
    );
    let point = database.commit_sequence();
    database.backup_to(backup.path()).unwrap();
    run(
        &database,
        r#"columnar_history | insert { id: 3, value: 30, note: "three" }"#,
    );
    run(
        &database,
        "columnar_history | where id == 1 | set { value: 99 }",
    );
    drop(database);
    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        sonic_query::database::RestorePoint::Sequence(point),
        &{
            let mut config = SonicConfig::default();
            config.storage.data_dir = restore.path().to_path_buf();
            config
        },
    )
    .unwrap();
    assert_eq!(count(&restored, "columnar_history | count"), 2);
    assert_eq!(
        run(&restored, "columnar_history | where id == 1 | pick value").rows,
        vec![vec![Value::I64(10)]]
    );
}

#[test]
fn obsolete_columnar_segments_are_reclaimed_after_the_version_horizon() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_gc {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "columnar_gc | insert [{ id: 1, value: 1 }, { id: 2, value: 2 }, { id: 3, value: 3 }]",
    );
    run(&database, "columnar_gc | delete");
    let _ = database.collect_versions().unwrap();
    let id = database.catalog().collection("columnar_gc").unwrap().id;
    let mut prefix = vec![0x02, 0, 0, 0, 0, 1];
    prefix.extend_from_slice(&id.to_be_bytes());
    let segments = database
        .engine()
        .range(&prefix, None, 1_024)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .collect::<Vec<_>>();
    assert!(
        segments.is_empty(),
        "{} obsolete segment(s) remain",
        segments.len()
    );
    assert_eq!(count(&database, "columnar_gc | count"), 0);
}

#[test]
fn a_columnar_segment_survives_an_added_field_with_its_catalog_default() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_evolution {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "columnar_evolution | insert { id: 1, value: 10 }",
    );
    run(
        &database,
        r#"alter collection columnar_evolution { add note: string default "missing" }"#,
    );
    assert_eq!(
        run(
            &database,
            "columnar_evolution | where id == 1 | pick value, note"
        )
        .rows,
        vec![vec![Value::I64(10), Value::String(Arc::from("missing"))]]
    );
    run(
        &database,
        r#"columnar_evolution | insert { id: 2, value: 20, note: "present" }"#,
    );
    assert_eq!(count(&database, "columnar_evolution | count"), 2);
    assert_eq!(
        run(&database, "columnar_evolution | where id == 2 | pick note").rows,
        vec![vec![Value::String(Arc::from("present"))]]
    );
}

#[test]
fn a_columnar_transaction_reads_the_segment_visible_at_its_snapshot() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_snapshot {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "columnar_snapshot | insert [{ id: 1, value: 1 }, { id: 2, value: 2 }]",
    );
    let session = sonic_query::security::Session::system();
    let mut transaction = database.begin();
    run(
        &database,
        "columnar_snapshot | get id=1 | set { value: 20 }",
    );
    let visible = transaction
        .execute(&session, "columnar_snapshot | get id=1 | pick value")
        .unwrap();
    assert_eq!(visible.rows, vec![vec![Value::I64(1)]]);
    let rows = transaction
        .execute(&session, "columnar_snapshot | sort id | pick value")
        .unwrap();
    assert_eq!(rows.rows, vec![vec![Value::I64(1)], vec![Value::I64(2)]]);
    transaction.commit().unwrap();
    assert_eq!(
        run(&database, "columnar_snapshot | get id=1 | pick value").rows,
        vec![vec![Value::I64(20)]]
    );
}

#[test]
fn a_columnar_full_scan_is_not_mistaken_for_primary_key_order() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_order {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "columnar_order | insert [{ id: 3, value: 30 }, { id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    assert_eq!(
        run(&database, "columnar_order | sort id | pick id").rows,
        vec![
            vec![Value::U64(1)],
            vec![Value::U64(2)],
            vec![Value::U64(3)],
        ]
    );
}
