//! Is an applied image visible to a query?
//!
//! A replica's store is written by another process, so two things this process
//! caches are stale after an apply: the catalog it loaded at open, and the
//! commit clock that decides which versions a read may see. This establishes
//! that installing an image and then refreshing both is the path that
//! reconstitutes query visibility — which is what a follower needs.

use std::sync::Arc;

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;

fn config(directory: &std::path::Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config
}

fn count(database: &Database, source: &str) -> u64 {
    match &database.execute(source).unwrap().rows[0][0] {
        Value::U64(value) => *value,
        value => panic!("not a count: {value:?}"),
    }
}

/// A database over `directory`, with the image of `origin` installed.
fn replica_of(origin: &Database, directory: &std::path::Path, index: u64) -> Arc<Database> {
    let image = origin
        .engine()
        .replica_apply_handle()
        .unwrap()
        .application_image()
        .unwrap();
    let replica = Arc::new(Database::open(&config(directory)).unwrap());
    replica
        .engine()
        .replica_apply_handle()
        .unwrap()
        .install_image(index, &image)
        .unwrap();
    // The store changed beneath this process: the catalog it loaded at open
    // describes the state before the apply, and so does its commit clock.
    replica.reload_catalog().unwrap();
    replica
}

fn origin(directory: &std::path::Path) -> Database {
    let database = Database::open(&config(directory)).unwrap();
    database
        .execute("create collection live { id: u64 primary, value: text }")
        .unwrap();
    database
        .execute("live | insert [{ id: 1, value: \"one\" }, { id: 2, value: \"two\" }]")
        .unwrap();
    database
}

#[test]
fn an_installed_image_is_visible_to_a_query() {
    let source = tempfile::TempDir::new().unwrap();
    let target = tempfile::TempDir::new().unwrap();
    let origin = origin(source.path());
    let replica = replica_of(&origin, target.path(), 1);

    assert_eq!(
        count(&replica, "live | count"),
        2,
        "an installed image was not visible to a query"
    );
    assert_eq!(
        replica
            .execute("live | where id == 2 | pick value")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("two"))]]
    );
}

#[test]
fn a_row_installed_after_the_first_image_is_visible() {
    // The second install is the case a follower meets: an image that is the
    // same schema with one more row. If the clock were only read at open, the
    // new row's sequence would be above the snapshot and invisible.
    let source = tempfile::TempDir::new().unwrap();
    let target = tempfile::TempDir::new().unwrap();
    let origin = origin(source.path());
    let replica = replica_of(&origin, target.path(), 1);
    assert_eq!(count(&replica, "live | count"), 2);

    origin
        .execute("live | insert { id: 3, value: \"three\" }")
        .unwrap();
    let image = origin
        .engine()
        .replica_apply_handle()
        .unwrap()
        .application_image()
        .unwrap();
    replica
        .engine()
        .replica_apply_handle()
        .unwrap()
        .install_image(2, &image)
        .unwrap();
    replica.reload_catalog().unwrap();

    assert_eq!(
        count(&replica, "live | count"),
        3,
        "a row installed after the first image was not visible"
    );
    assert_eq!(
        replica
            .execute("live | where id == 3 | pick value")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("three"))]]
    );
}
