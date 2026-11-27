//! Searchable snapshots and archival, against a real object store.
//!
//! An archive is written to a bucket and read from it in place: nothing is
//! restored, and a query over the archive is an ordinary query. These tests need
//! MinIO and skip, saying so, when it is not configured.

use std::path::Path;

use spyd_connect::s3::S3Config;
use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use tempfile::TempDir;

fn open(directory: &Path) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn configured(test: &str) -> bool {
    if std::env::var("SPYDDB_S3_ENDPOINT").is_ok() {
        return true;
    }
    // Printed to **stdout** for `--nocapture`, and the caller marks the test
    // ignored as well so the summary line says so: `11 passed` and `11 ignored`
    // cannot be confused where 11 passed in 0.00s can.
    println!("SKIP `{test}`: SPYDDB_S3_ENDPOINT is not set");
    false
}

fn run(database: &Database, source: &str) -> spyd_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn rows(database: &Database, source: &str) -> Vec<Vec<Value>> {
    run(database, source).rows
}

/// A prefix no other run has used, so a rerun never reads a previous archive.
fn unique(prefix: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "archives/{prefix}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn setup(database: &Database) {
    database.install_s3(S3Config::from_env().unwrap());
    run(
        database,
        "create collection orders { id: u64 primary, region: text, amount: i64 }",
    );
    run(
        database,
        "orders | insert [\
         { id: 1, region: \"eu\", amount: 10 }, \
         { id: 2, region: \"us\", amount: 20 }, \
         { id: 3, region: \"eu\", amount: 30 }]",
    );
}

#[test]
fn an_archived_collection_is_queryable_in_place() {
    if !configured("an_archived_collection_is_queryable_in_place") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let bucket = S3Config::from_env().unwrap().bucket;
    let prefix = unique("plain");
    run(
        &database,
        &format!("create archive old_orders from orders to \"s3://{bucket}/{prefix}\""),
    );
    // The archive is a table, so a filter, an aggregate and a sort are the
    // engine's own — not a special path.
    let read = rows(&database, "old_orders | sort id | pick id, region, amount");
    assert_eq!(read.len(), 3, "{read:?}");
    assert_eq!(read[0][0], Value::U64(1));
    assert_eq!(read[0][1], Value::Text("eu".into()));
    assert_eq!(read[2][2], Value::I64(30));
    assert_eq!(
        rows(
            &database,
            "old_orders | where region == \"eu\" | agg count() as n"
        )[0][0],
        Value::U64(2)
    );
    assert_eq!(
        rows(&database, "old_orders | agg sum(amount) as total")[0][0],
        Value::I64(60)
    );
}

#[test]
fn an_archive_of_a_subset_holds_only_the_rows_the_predicate_selected() {
    if !configured("an_archive_of_a_subset_holds_only_the_rows_the_predicate_selected") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let bucket = S3Config::from_env().unwrap().bucket;
    let prefix = unique("subset");
    run(
        &database,
        &format!(
            "create archive eu_orders from orders to \"s3://{bucket}/{prefix}\" \
             where region == \"eu\""
        ),
    );
    let read = rows(&database, "eu_orders | sort id | pick id, region");
    assert_eq!(read.len(), 2, "only the eu rows: {read:?}");
    assert!(read.iter().all(|row| row[1] == Value::Text("eu".into())));
}

#[test]
fn an_archive_survives_a_reopen_and_reads_from_the_bucket() {
    if !configured("an_archive_survives_a_reopen_and_reads_from_the_bucket") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let bucket = S3Config::from_env().unwrap().bucket;
    let prefix = unique("reopen");
    {
        let database = open(directory.path());
        setup(&database);
        run(
            &database,
            &format!("create archive durable from orders to \"s3://{bucket}/{prefix}\""),
        );
    }
    // A new process reads the archive from the bucket: the declaration is
    // catalog state and the rows are object storage.
    let database = open(directory.path());
    database.install_s3(S3Config::from_env().unwrap());
    let read = rows(&database, "durable | sort id | pick id");
    assert_eq!(read.len(), 3, "{read:?}");
}

#[test]
fn dropping_the_source_collection_leaves_the_archive_readable() {
    // That is the point of an archive: the rows are somewhere else.
    if !configured("dropping_the_source_collection_leaves_the_archive_readable") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let bucket = S3Config::from_env().unwrap().bucket;
    let prefix = unique("source-gone");
    run(
        &database,
        &format!("create archive kept from orders to \"s3://{bucket}/{prefix}\""),
    );
    run(&database, "drop collection orders");
    let read = rows(&database, "kept | agg count() as n");
    assert_eq!(read[0][0], Value::U64(3), "the archive outlives its source");
}

#[test]
fn dropping_an_archive_removes_the_declaration() {
    if !configured("dropping_an_archive_removes_the_declaration") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let bucket = S3Config::from_env().unwrap().bucket;
    let prefix = unique("dropped");
    run(
        &database,
        &format!("create archive gone from orders to \"s3://{bucket}/{prefix}\""),
    );
    run(&database, "drop archive gone");
    assert!(
        database.execute("gone | agg count() as n").is_err(),
        "a dropped archive is not a table"
    );
    let again = run(&database, "drop archive if exists gone");
    assert!(again.message.unwrap_or_default().contains("does not exist"));
}

#[test]
fn an_archive_without_an_object_store_is_refused() {
    if !configured("an_archive_without_an_object_store_is_refused") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create collection plain { id: u64 primary }");
    // No `install_s3`: there is nowhere to put the rows, and that is the
    // declaration's error rather than a run that writes nothing.
    let error = database
        .execute("create archive nowhere from plain to \"s3://lake/x\"")
        .unwrap_err();
    assert!(error.to_string().contains("object store"), "{error}");
}

#[test]
fn an_archive_of_a_collection_that_does_not_exist_is_refused() {
    if !configured("an_archive_of_a_collection_that_does_not_exist_is_refused") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let error = database
        .execute("create archive bad from absent to \"s3://lake/x\"")
        .unwrap_err();
    assert!(error.to_string().contains("does not exist"), "{error}");
}

#[test]
fn the_archive_keeps_the_types_the_collection_declared() {
    // A `u64` that came back as an `i64` would compare differently, so the
    // archive carries the type rather than leaving it to JSON.
    if !configured("the_archive_keeps_the_types_the_collection_declared") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.install_s3(S3Config::from_env().unwrap());
    run(
        &database,
        "create collection typed { id: u64 primary, at: timestamp, ratio: f64, ok: bool }",
    );
    run(
        &database,
        "typed | insert [{ id: 18446744073709551000, at: \"2026-01-02T03:04:05Z\", \
         ratio: 1.5, ok: true }]",
    );
    let bucket = S3Config::from_env().unwrap().bucket;
    let prefix = unique("types");
    run(
        &database,
        &format!("create archive typed_back from typed to \"s3://{bucket}/{prefix}\""),
    );
    let read = rows(&database, "typed_back | pick id, at, ratio, ok");
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(
        read[0][0],
        Value::U64(18_446_744_073_709_551_000),
        "a large u64 survives"
    );
    assert!(
        matches!(read[0][1], Value::Timestamp(_)),
        "{:?}",
        read[0][1]
    );
    assert_eq!(read[0][2], Value::F64(1.5));
    assert_eq!(read[0][3], Value::Bool(true));
}

#[test]
fn the_columns_the_archive_answers_are_the_collections_own() {
    if !configured("the_columns_the_archive_answers_are_the_collections_own") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let bucket = S3Config::from_env().unwrap().bucket;
    let prefix = unique("columns");
    run(
        &database,
        &format!("create archive shaped from orders to \"s3://{bucket}/{prefix}\""),
    );
    let result = run(&database, "shaped | pick id, region, amount");
    let names: Vec<&str> = result.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["id", "region", "amount"]);
}

#[test]
fn an_archive_of_an_empty_collection_answers_no_rows() {
    if !configured("an_archive_of_an_empty_collection_answers_no_rows") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.install_s3(S3Config::from_env().unwrap());
    run(
        &database,
        "create collection empty_orders { id: u64 primary, region: text }",
    );
    let bucket = S3Config::from_env().unwrap().bucket;
    let prefix = unique("empty");
    run(
        &database,
        &format!("create archive nothing from empty_orders to \"s3://{bucket}/{prefix}\""),
    );
    assert_eq!(
        rows(&database, "nothing | agg count() as n")[0][0],
        Value::U64(0)
    );
}

#[test]
fn the_archive_records_the_key_range_it_covers() {
    // The manifest names the range, so a reader can tell which part of the
    // collection is in the archive without reading every row. A field that is
    // always empty would be a claim without a fact behind it.
    if !configured("the_archive_records_the_key_range_it_covers") {
        return;
    }
    use spyd_connect::s3::S3ObjectStore;
    use spyd_connect::sigv4::Credentials;
    use spyd_connect::store::ObjectStore;

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let config = S3Config::from_env().unwrap();
    let bucket = config.bucket.clone();
    let prefix = unique("range");
    run(
        &database,
        &format!("create archive ranged from orders to \"s3://{bucket}/{prefix}\""),
    );
    // Read the manifest back from the bucket and check the range it names.
    let store = S3ObjectStore::new(
        S3Config::new(
            config.endpoint.clone(),
            bucket,
            Credentials::new(
                &config.credentials.access_key,
                &config.credentials.secret_key,
            ),
        )
        .with_region(config.region.clone()),
    );
    let body = store
        .get(&format!("{prefix}/archive.json"))
        .expect("the manifest is in the bucket");
    let manifest = spyd_query::archive::ArchiveManifest::decode(&body).unwrap();
    assert_eq!(manifest.rows, 3);
    assert_eq!(manifest.from_key.as_deref(), Some("1"), "the lowest id");
    assert_eq!(manifest.to_key.as_deref(), Some("3"), "the highest id");
}
