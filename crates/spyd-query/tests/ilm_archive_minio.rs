//! The ILM `archive` stage, against a real object store.
//!
//! The `warm` stage moves rows into compressed segments inside this database.
//! The `archive` stage moves them **out**: they are written to a bucket and
//! removed here, and the archive is registered as a table so the rows are still
//! queryable. That is what makes it a remote tier rather than a graveyard.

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

const DAY: i64 = 86_400 * 1_000_000;

fn stamp(now: i64, days: i64) -> String {
    chrono::DateTime::from_timestamp_micros(now - days * DAY)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp_micros(0).expect("the epoch"))
        .format("%Y-%m-%dT%H:%M:%S%.6fZ")
        .to_string()
}

/// The name of the archive table the last tick registered.
///
/// It carries the run's sequence, so a test reads the catalog rather than
/// guessing the name.
fn archive_table(database: &Database) -> String {
    database
        .catalog()
        .external_tables()
        .find(|table| table.using == "archive")
        .map(|table| table.name.clone())
        .unwrap_or_else(|| panic!("no archive table was registered"))
}

fn setup(database: &Database) {
    database.install_s3(S3Config::from_env().unwrap());
    run(
        database,
        "create collection events { id: u64 primary, ts: timestamp, payload: text }",
    );
}

#[test]
fn the_archive_stage_moves_rows_to_the_bucket_and_leaves_them_queryable() {
    if !configured("the_archive_stage_moves_rows_to_the_bucket_and_leaves_them_queryable") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    // Two rows 200 days old and one a day old.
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
    assert!(
        !tick.archived_to.is_empty(),
        "the archive's location: {tick:?}"
    );
    // The rows are gone from the collection, so the tier is remote.
    let remaining = rows(&database, "events | sort id | pick id");
    assert_eq!(
        remaining.len(),
        1,
        "only the young row is local: {remaining:?}"
    );
    assert_eq!(remaining[0][0], Value::U64(3));

    // And they are still queryable, from the bucket.
    let table = archive_table(&database);
    let archived = rows(&database, &format!("{table} | sort id | pick id, payload"));
    assert_eq!(
        archived.len(),
        2,
        "the archived rows are readable: {archived:?}"
    );
    assert_eq!(archived[0][0], Value::U64(1));
    assert_eq!(archived[0][1], Value::Text("p1".into()));
    // A filter and an aggregate work because the archive is a table.
    assert_eq!(
        rows(
            &database,
            &format!("{table} | where id == 2 | agg count() as n")
        )[0][0],
        Value::U64(1)
    );
}

#[test]
fn the_archive_stage_refuses_when_no_object_store_is_configured() {
    if !configured("the_archive_stage_refuses_when_no_object_store_is_configured") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    // No `install_s3`: the stage has nowhere to put the rows.
    run(
        &database,
        "create collection events { id: u64 primary, ts: timestamp, payload: text }",
    );
    let now = 1_700_000_000_000_000i64;
    run(
        &database,
        &format!(
            "events | insert [{{ id: 1, ts: \"{}\", payload: \"p\" }}]",
            stamp(now, 200)
        ),
    );
    run(
        &database,
        "create data stream nowhere on events by ts stages \
         { hot, archive after 30d, delete after 3650d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    let (_, tick) = &outcome[0];
    assert_eq!(tick.archived_rows, 0, "nothing was archived: {tick:?}");
    assert!(
        tick.failures
            .iter()
            .any(|failure| failure.contains("object store")),
        "the reason is reported: {tick:?}"
    );
    // The row is still there: a failed archive does not delete.
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(1)
    );
}

#[test]
fn the_archive_stage_does_not_re_archive_a_row_the_warm_stage_took() {
    // The stages are ordered, so an archived row is one the earlier stage did
    // not already cover. A second archive of the same rows would double-count
    // and, worse, remove rows the first archive already took.
    if !configured("the_archive_stage_does_not_re_archive_a_row_the_warm_stage_took") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    for (id, days) in [(1u64, 200i64), (2, 100), (3, 1)] {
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
        "create data stream tiered on events by ts stages \
         { hot, cold after 30d, archive after 150d, delete after 3650d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    let (_, tick) = &outcome[0];
    // Only the 200-day row is past the archive stage; the 100-day row is cold.
    assert_eq!(tick.archived_rows, 1, "only the oldest: {tick:?}");
    let remaining = rows(&database, "events | sort id | pick id");
    assert_eq!(
        remaining.len(),
        2,
        "the cold and young rows stay: {remaining:?}"
    );
}

#[test]
fn an_archive_stage_and_a_delete_stage_each_take_what_they_should() {
    // The ages are ordered, so a row 4000 days old is past both the archive and
    // the delete: it must be archived (so it is not lost) and then not be in the
    // local collection. A row 200 days old is archived but kept out of the
    // delete's reach until 3650 days.
    if !configured("an_archive_stage_and_a_delete_stage_each_take_what_they_should") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    setup(&database);
    let now = 1_700_000_000_000_000i64;
    for (id, days) in [(1u64, 4000i64), (2, 200), (3, 1)] {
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
        "create data stream both on events by ts stages \
         { hot, archive after 30d, delete after 3650d }",
    );
    let outcome = database.run_lifecycle(now).unwrap();
    let (_, tick) = &outcome[0];
    // Both the 4000-day and the 200-day row are archived; the 4000-day one is
    // then deleted locally, and it is still in the archive.
    assert_eq!(tick.archived_rows, 2, "both old rows archived: {tick:?}");
    let remaining = rows(&database, "events | sort id | pick id");
    assert_eq!(
        remaining.len(),
        1,
        "only the young row is local: {remaining:?}"
    );
    assert_eq!(remaining[0][0], Value::U64(3));
    // The archived rows are queryable, including the one the delete removed.
    let table = archive_table(&database);
    let archived = rows(&database, &format!("{table} | sort id | pick id"));
    assert_eq!(archived.len(), 2, "both are in the archive: {archived:?}");
    assert_eq!(archived[0][0], Value::U64(1));
}
