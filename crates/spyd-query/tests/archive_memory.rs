//! Searchable snapshots and the ILM archive stage, without Docker.
//!
//! The MinIO suite proves the S3 client against a real server. This one proves
//! the archive itself against an in-memory object store, through the **same**
//! code: the store is installed on the database and every archive path takes it
//! from there. A checkout without Docker still covers the format, the manifest,
//! the key range, the ILM stage and the refusal when no store is configured.
//!
//! What it does not cover is the S3 client, which is what `tests/s3_minio.rs`
//! and `tests/archive_minio.rs` exist for.

use std::path::Path;
use std::sync::Arc;

use spyd_connect::store::{MemoryObjectStore, ObjectStore};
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

const DAY: i64 = 86_400 * 1_000_000;

fn stamp(now: i64, days: i64) -> String {
    chrono::DateTime::from_timestamp_micros(now - days * DAY)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp_micros(0).expect("the epoch"))
        .format("%Y-%m-%dT%H:%M:%S%.6fZ")
        .to_string()
}

/// A database with an in-memory bucket and two collections.
fn setup(directory: &Path) -> (Database, Arc<MemoryObjectStore>) {
    let database = open(directory);
    let store = Arc::new(MemoryObjectStore::new("lake"));
    database.install_object_store(store.clone());
    run(
        &database,
        "create collection orders { id: u64 primary, region: text, amount: i64 }",
    );
    run(
        &database,
        "orders | insert [\
         { id: 1, region: \"eu\", amount: 10 }, \
         { id: 2, region: \"us\", amount: 20 }, \
         { id: 3, region: \"eu\", amount: 30 }]",
    );
    (database, store)
}

#[test]
fn an_archived_collection_is_queryable_in_place_without_a_bucket() {
    let directory = TempDir::new().unwrap();
    let (database, store) = setup(directory.path());
    run(
        &database,
        "create archive old_orders from orders to \"s3://lake/orders-2025\"",
    );
    // The archive is a table, so a filter and an aggregate are the engine's.
    let read = rows(&database, "old_orders | sort id | pick id, region, amount");
    assert_eq!(read.len(), 3, "{read:?}");
    assert_eq!(read[0][0], Value::U64(1));
    assert_eq!(
        rows(
            &database,
            "old_orders | where region == \"eu\" | agg count() as n"
        )[0][0],
        Value::U64(2)
    );
    // And the bytes really are in the store, not in the collection.
    let keys = store.list("orders-2025/").unwrap();
    assert_eq!(keys.len(), 2, "the manifest and the rows: {keys:?}");
}

#[test]
fn an_archive_of_a_subset_holds_only_the_rows_the_predicate_selected() {
    let directory = TempDir::new().unwrap();
    let (database, _store) = setup(directory.path());
    run(
        &database,
        "create archive eu_orders from orders to \"s3://lake/eu\" \
         where region == \"eu\"",
    );
    let read = rows(&database, "eu_orders | sort id | pick id, region");
    assert_eq!(read.len(), 2, "{read:?}");
    assert!(read.iter().all(|row| row[1] == Value::Text("eu".into())));
}

#[test]
fn an_archive_keeps_its_types_and_its_key_range() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let store = Arc::new(MemoryObjectStore::new("lake"));
    database.install_object_store(store.clone());
    run(
        &database,
        "create collection typed { id: u64 primary, at: timestamp, ratio: f64, ok: bool }",
    );
    run(
        &database,
        "typed | insert [{ id: 18446744073709551000, at: \"2026-01-02T03:04:05Z\", \
         ratio: 1.5, ok: true }]",
    );
    run(
        &database,
        "create archive typed_back from typed to \"s3://lake/typed\"",
    );
    let read = rows(&database, "typed_back | pick id, at, ratio, ok");
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(
        read[0][0],
        Value::U64(18_446_744_073_709_551_000),
        "a large u64 survives"
    );
    assert_eq!(read[0][2], Value::F64(1.5));
    assert_eq!(read[0][3], Value::Bool(true));
    // The manifest records the range, read back out of the store.
    let body = store.get("typed/archive.json").expect("the manifest");
    let manifest = spyd_query::archive::ArchiveManifest::decode(&body).unwrap();
    assert_eq!(
        manifest.from_key.as_deref(),
        Some("18446744073709551000"),
        "the real key, not null"
    );
}

#[test]
fn a_truncated_archive_in_the_store_is_refused_when_it_is_opened() {
    // The manifest is what makes an archive visible, and the digest is what
    // makes a truncated upload detectable. Here the rows are cut after the
    // manifest was written, which is what an interrupted upload looks like.
    let directory = TempDir::new().unwrap();
    let (database, store) = setup(directory.path());
    run(
        &database,
        "create archive opened from orders to \"s3://lake/cut\"",
    );
    assert_eq!(
        rows(&database, "opened | agg count() as n")[0][0],
        Value::U64(3)
    );
    store.insert("cut/archive.ndjson", b"{\"id\":1}\n");
    let error = database.execute("opened | agg count() as n").unwrap_err();
    assert!(
        error.to_string().contains("incomplete"),
        "a truncated archive is refused: {error}"
    );
}

#[test]
fn an_archive_survives_a_reopen_and_outlives_its_source() {
    let directory = TempDir::new().unwrap();
    let store = Arc::new(MemoryObjectStore::new("lake"));
    {
        let database = open(directory.path());
        database.install_object_store(store.clone());
        run(
            &database,
            "create collection orders { id: u64 primary, region: text, amount: i64 }",
        );
        run(
            &database,
            "orders | insert [{ id: 1, region: \"eu\", amount: 10 }]",
        );
        run(
            &database,
            "create archive kept from orders to \"s3://lake/kept\"",
        );
        run(&database, "drop collection orders");
    }
    // A new process with the same store: the declaration is catalog state and
    // the rows are in the store.
    let database = open(directory.path());
    database.install_object_store(store);
    let read = rows(&database, "kept | pick id, region");
    assert_eq!(read.len(), 1, "the archive outlived its source: {read:?}");
    assert_eq!(read[0][1], Value::Text("eu".into()));
}

#[test]
fn an_archive_without_a_store_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create collection plain { id: u64 primary }");
    // No store installed and no S3 configured: nowhere to put the rows.
    let error = database
        .execute("create archive nowhere from plain to \"s3://lake/x\"")
        .unwrap_err();
    assert!(error.to_string().contains("object store"), "{error}");
}

#[test]
fn the_ilm_archive_stage_moves_rows_to_the_store_and_leaves_them_queryable() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let store = Arc::new(MemoryObjectStore::new("lake"));
    database.install_object_store(store.clone());
    run(
        &database,
        "create collection events { id: u64 primary, ts: timestamp, payload: text }",
    );
    let now = 1_700_000_000_000_000i64;
    for (id, days) in [(1u64, 200i64), (2, 200), (3, 1)] {
        run(
            &database,
            &format!(
                "events | insert [{{ id: {id}, ts: \"{}\", payload: \"p{id}\" }}]",
                stamp(now, days)
            ),
        );
    }
    run(
        &database,
        "create data stream archived on events by ts stages \
         { hot, archive after 30d, delete after 3650d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    let (_, tick) = &outcome[0];
    assert_eq!(tick.archived_rows, 2, "the two old rows: {tick:?}");
    // The rows are out of the collection, so the tier is remote.
    let remaining = rows(&database, "events | sort id | pick id");
    assert_eq!(
        remaining.len(),
        1,
        "only the young row is local: {remaining:?}"
    );
    // And they are readable from the archive table, which is what makes the
    // tier a tier rather than a graveyard.
    let table = database
        .catalog()
        .external_tables()
        .find(|table| table.using == "archive")
        .map(|table| table.name.clone())
        .expect("the archive table was registered");
    let archived = rows(&database, &format!("{table} | sort id | pick id, payload"));
    assert_eq!(archived.len(), 2, "{archived:?}");
    assert_eq!(archived[0][1], Value::Text("p1".into()));
}
