//! A lake table in a bucket, read by the database.
//!
//! These tests need MinIO and skip, saying so, when it is not configured. The
//! point of them is that nothing about the lake reader changes between a
//! directory and a bucket: the same Delta log, the same Parquet files, the same
//! query. Only the object store underneath is different, and that is what this
//! proves by reading the bytes with a real S3 client.
//!
//!   docker compose -f tests/stack/docker-compose.yml up -d minio
//!   SONICDB_S3_ENDPOINT=http://127.0.0.1:9000 SONICDB_S3_BUCKET=lake \
//!   SONICDB_S3_ACCESS_KEY=sonicdb SONICDB_S3_SECRET_KEY=sonicdb-secret \
//!   cargo test -p sonic-query --test lake_minio

use std::path::Path;

use sonic_connect::s3::{S3Config, S3ObjectStore};
use sonic_connect::sigv4::Credentials;
use sonic_connect::store::ObjectStore;
use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;
use tempfile::TempDir;

#[path = "common/mod.rs"]
mod common;
use common::parquet_fixture;

fn open(directory: &Path) -> Database {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

/// The S3 store, when the environment names one.
fn store() -> Option<S3ObjectStore> {
    S3Config::from_env().ok().map(S3ObjectStore::new)
}

fn configured(test: &str) -> bool {
    if std::env::var("SONICDB_S3_ENDPOINT").is_ok() {
        return true;
    }
    eprintln!("skipping `{test}`: SONICDB_S3_ENDPOINT is not set");
    false
}

/// Upload a Delta table under `prefix` and answer how many objects it holds.
///
/// Two commits, one data file each, exactly as the local-directory test writes
/// them: the same bytes, so a reader that works for one works for the other.
fn upload_delta(store: &S3ObjectStore, prefix: &str) -> usize {
    store
        .put(
            &format!("{prefix}part-0.parquet"),
            &parquet_fixture(&[1, 2], &["a", "b"]),
        )
        .unwrap();
    store
        .put(
            &format!("{prefix}part-1.parquet"),
            &parquet_fixture(&[3], &["c"]),
        )
        .unwrap();
    store
        .put(
            &format!("{prefix}_delta_log/00000000000000000000.json"),
            b"{\"add\":{\"path\":\"part-0.parquet\"}}\n",
        )
        .unwrap();
    store
        .put(
            &format!("{prefix}_delta_log/00000000000000000001.json"),
            b"{\"add\":{\"path\":\"part-1.parquet\"}}\n",
        )
        .unwrap();
    4
}

/// A prefix no other run has used.
///
/// The bucket outlives a test run, so a fixed prefix would let an earlier
/// run's Delta commit change what a later one reads — the tests would then
/// fail on a correct reader. The process id and a counter make each run's
/// table its own.
fn unique(prefix: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "tests/{prefix}-{}-{}/",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn rows(database: &Database, source: &str) -> Vec<Vec<Value>> {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
        .rows
}

#[test]
fn a_delta_table_in_a_bucket_answers_the_rows_its_log_names() {
    if !configured("a_delta_table_in_a_bucket_answers_the_rows_its_log_names") {
        return;
    }
    let store = store().unwrap();
    let bucket = store.bucket().to_owned();
    let prefix = unique("delta-orders");
    assert_eq!(upload_delta(&store, &prefix), 4);

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.install_s3(S3Config::from_env().unwrap());

    database
        .execute(&format!(
            "create external table lake_orders (id i64, name text) using lake \
             \"s3://{bucket}/{prefix}\" format \"delta\""
        ))
        .unwrap();

    let read = rows(&database, "lake_orders | sort id | pick id, name");
    assert_eq!(read.len(), 3, "both files of the snapshot: {read:?}");
    assert_eq!(read[0][0], Value::I64(1));
    assert_eq!(read[0][1], Value::Text("a".into()));
    assert_eq!(read[2][0], Value::I64(3));
    assert_eq!(read[2][1], Value::Text("c".into()));

    // A filter and an aggregate read the same rows a stored collection would.
    assert_eq!(
        rows(&database, "lake_orders | where id > 1 | agg count() as n")[0][0],
        Value::U64(2)
    );
}

#[test]
fn a_commit_that_removes_a_file_hides_its_rows_in_the_bucket_too() {
    if !configured("a_commit_that_removes_a_file_hides_its_rows_in_the_bucket_too") {
        return;
    }
    let store = store().unwrap();
    let bucket = store.bucket().to_owned();
    let prefix = unique("delta-remove");
    upload_delta(&store, &prefix);

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.install_s3(S3Config::from_env().unwrap());
    database
        .execute(&format!(
            "create external table lake_orders (id i64, name text) using lake \
             \"s3://{bucket}/{prefix}\" format \"delta\""
        ))
        .unwrap();
    assert_eq!(rows(&database, "lake_orders | agg count() as n")[0][0], Value::U64(3));

    // A third commit removes the second file. The declaration is read when the
    // statement runs, not when it was created, so the next query sees it.
    store
        .put(
            &format!("{prefix}_delta_log/00000000000000000002.json"),
            b"{\"remove\":{\"path\":\"part-1.parquet\"}}\n",
        )
        .unwrap();
    let after = rows(&database, "lake_orders | sort id | pick id, name");
    assert_eq!(after.len(), 2, "the removed file's row is gone: {after:?}");
    assert_eq!(after[1][0], Value::I64(2));
}

#[test]
fn a_csv_external_table_reads_an_object_from_the_bucket() {
    if !configured("a_csv_external_table_reads_an_object_from_the_bucket") {
        return;
    }
    let store = store().unwrap();
    let bucket = store.bucket().to_owned();
    let key = "tests/orders.csv";
    store.put(key, b"id,note\n7,remote\n8,bucket\n").unwrap();

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.install_s3(S3Config::from_env().unwrap());
    database
        .execute(&format!(
            "create external table remote_orders (id u64, note text) using s3 \
             \"s3://{bucket}/{key}\" format \"csv\""
        ))
        .unwrap();
    let read = rows(&database, "remote_orders | sort id | pick id, note");
    assert_eq!(read.len(), 2);
    assert_eq!(read[0][0], Value::U64(7));
    assert_eq!(read[1][1], Value::Text("bucket".into()));
}

#[test]
fn a_lake_table_over_a_bucket_is_refused_when_no_store_is_configured() {
    if !configured("a_lake_table_over_a_bucket_is_refused_when_no_store_is_configured") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    // No `install_s3`: the declaration names a bucket the binary cannot reach,
    // and that is refused with the reason rather than answering no rows.
    let error = database
        .execute(
            "create external table orphan (id i64) using lake \"s3://elsewhere/x/\" \
             format \"delta\"",
        )
        .unwrap_err();
    assert!(error.to_string().contains("S3 store"), "{error}");
    assert!(error.to_string().contains("install_s3"), "{error}");
}

#[test]
fn a_parquet_file_in_the_bucket_is_read_through_a_ranged_footer() {
    if !configured("a_parquet_file_in_the_bucket_is_read_through_a_ranged_footer") {
        return;
    }
    let store = store().unwrap();
    let bucket = store.bucket().to_owned();
    let key = "tests/direct.parquet";
    let body = parquet_fixture(&[11, 12], &["x", "y"]);
    store.put(key, &body).unwrap();

    // The footer is the last 8 bytes: the length and the magic. Reading it
    // through a range is what a planner does before it decides to read a file,
    // and it must answer the same bytes an un-ranged read would.
    let tail = store.get_range(key, body.len() as u64 - 8, 8).unwrap();
    assert_eq!(&tail[..4], &body[body.len() - 8..body.len() - 4]);
    assert_eq!(&tail[4..], b"PAR1");

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.install_s3(S3Config::from_env().unwrap());
    database
        .execute(&format!(
            "create external table direct_parquet (id i64, name text) using s3 \
             \"s3://{bucket}/{key}\" format \"parquet\""
        ))
        .unwrap();
    let read = rows(&database, "direct_parquet | sort id | pick id, name");
    assert_eq!(read.len(), 2);
    assert_eq!(read[0][0], Value::I64(11));
    assert_eq!(read[1][1], Value::Text("y".into()));
}

#[test]
fn the_credentials_the_database_uses_are_the_ones_that_were_installed() {
    if !configured("the_credentials_the_database_uses_are_the_ones_that_were_installed") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let config = S3Config::from_env().unwrap();
    let bucket = config.bucket.clone();
    database.install_s3(S3Config {
        // A secret that is not the store's: the database must fail rather than
        // reach the bucket with somebody else's authority.
        credentials: Credentials::new(&config.credentials.access_key, "wrong-secret"),
        ..config
    });
    let error = database
        .execute(&format!(
            "create external table denied (id u64) using s3 \"s3://{bucket}/tests/orders.csv\" \
             format \"csv\""
        ))
        .unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("refused") || message.contains("signature"),
        "a wrong secret must be reported, not answered: {message}"
    );
}
