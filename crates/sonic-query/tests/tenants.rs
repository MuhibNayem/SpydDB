use std::sync::Arc;

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::security::Session;
use tempfile::TempDir;

fn open(directory: &std::path::Path) -> Database {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.security.multi_tenant_enabled = true;
    Database::open(&config).unwrap()
}

fn tenant(tenant: u64) -> Session {
    Session::system().with_tenant(tenant)
}

fn run_as(database: &Database, session: &Session, source: &str) -> sonic_query::QueryResult {
    database
        .execute_as(session, source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn count(database: &Database, session: &Session, source: &str) -> u64 {
    match &run_as(database, session, source).rows[0][0] {
        Value::U64(value) => *value,
        value => panic!("not a count: {value:?}"),
    }
}

#[test]
fn tenants_have_separate_rows_even_with_the_same_primary_key() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection tenant_rows { id: u64 primary, body: string(40), email: string(80) unique }")
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        r#"tenant_rows | insert { id: 1, body: "one", email: "same@example.com" }"#,
    );
    run_as(
        &database,
        &two,
        r#"tenant_rows | insert { id: 1, body: "two", email: "same@example.com" }"#,
    );
    assert_eq!(count(&database, &one, "tenant_rows | count"), 1);
    assert_eq!(count(&database, &two, "tenant_rows | count"), 1);
    assert_eq!(
        run_as(&database, &one, "tenant_rows | get id=1 | pick body").rows,
        vec![vec![Value::String(Arc::from("one"))]]
    );
    assert_eq!(
        run_as(&database, &two, "tenant_rows | get id=1 | pick body").rows,
        vec![vec![Value::String(Arc::from("two"))]]
    );
    assert!(
        database
            .execute("tenant_rows | count")
            .unwrap_err()
            .to_string()
            .contains("tenant")
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(count(&database, &one, "tenant_rows | count"), 1);
    assert_eq!(count(&database, &two, "tenant_rows | count"), 1);
}

#[test]
fn tenant_indexes_and_columnar_segments_are_partitioned() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute(
            "create collection tenant_events {
                id: u64 primary,
                tenant_tag: string(20),
                amount: i64,
                index by_tag on tenant_tag,
                store column for (id, tenant_tag, amount)
            }",
        )
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    for (session, amount) in [(&one, 10), (&two, 20)] {
        run_as(
            &database,
            session,
            &format!("tenant_events | insert {{ id: 1, tenant_tag: \"same\", amount: {amount} }}"),
        );
    }
    assert_eq!(
        run_as(
            &database,
            &one,
            r#"tenant_events | where tenant_tag == "same" | pick amount"#
        )
        .rows,
        vec![vec![Value::I64(10)]]
    );
    assert_eq!(
        run_as(
            &database,
            &two,
            r#"tenant_events | where tenant_tag == "same" | pick amount"#
        )
        .rows,
        vec![vec![Value::I64(20)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run_as(
            &database,
            &one,
            r#"tenant_events | where tenant_tag == "same" | pick amount"#
        )
        .rows,
        vec![vec![Value::I64(10)]]
    );
}

#[test]
fn truncate_and_drop_remove_every_tenant_partition() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection tenant_life { id: u64 primary, value: i64 }")
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    for (session, value) in [(&one, 1), (&two, 2)] {
        run_as(
            &database,
            session,
            &format!("tenant_life | insert {{ id: 1, value: {value} }}"),
        );
    }
    database.execute("truncate collection tenant_life").unwrap();
    assert_eq!(count(&database, &one, "tenant_life | count"), 0);
    assert_eq!(count(&database, &two, "tenant_life | count"), 0);
    run_as(&database, &one, "tenant_life | insert { id: 1, value: 3 }");
    run_as(&database, &two, "tenant_life | insert { id: 1, value: 4 }");
    database.execute("drop collection tenant_life").unwrap();
    assert!(database.catalog().collection("tenant_life").is_none());
}

#[test]
fn an_index_built_after_data_covers_every_tenant() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection tenant_index_build { id: u64 primary, tag: string(20) }")
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        r#"tenant_index_build | insert { id: 1, tag: "one" }"#,
    );
    run_as(
        &database,
        &two,
        r#"tenant_index_build | insert { id: 1, tag: "two" }"#,
    );
    database
        .execute("create index by_tag on tenant_index_build (tag)")
        .unwrap();
    assert_eq!(
        run_as(
            &database,
            &one,
            r#"tenant_index_build | where tag == "one" | pick id"#
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(
            &database,
            &two,
            r#"tenant_index_build | where tag == "two" | pick id"#
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn tenant_row_and_byte_quotas_are_enforced_per_tenant() {
    let directory = TempDir::new().unwrap();
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    config.security.multi_tenant_enabled = true;
    config.security.tenant_max_rows = 1;
    let database = Database::open(&config).unwrap();
    let one = tenant(1);
    let two = tenant(2);
    database
        .execute("create collection quota_rows { id: u64 primary, body: string(80) }")
        .unwrap();
    run_as(
        &database,
        &one,
        r#"quota_rows | insert { id: 1, body: "one" }"#,
    );
    let error = database
        .execute_as(&one, r#"quota_rows | insert { id: 2, body: "two" }"#)
        .unwrap_err();
    assert!(error.to_string().contains("row quota"), "{error}");
    run_as(
        &database,
        &two,
        r#"quota_rows | insert { id: 1, body: "two" }"#,
    );
    assert_eq!(count(&database, &one, "quota_rows | count"), 1);
    run_as(&database, &one, "quota_rows | get id=1 | delete");
    run_as(
        &database,
        &one,
        r#"quota_rows | insert { id: 2, body: "again" }"#,
    );
    assert_eq!(count(&database, &one, "quota_rows | count"), 1);
    database.execute("truncate collection quota_rows").unwrap();
    run_as(
        &database,
        &one,
        r#"quota_rows | insert { id: 3, body: "after truncate" }"#,
    );
    assert_eq!(count(&database, &one, "quota_rows | count"), 1);

    drop(database);
    let mut bytes_config = config;
    bytes_config.security.tenant_max_rows = 0;
    bytes_config.security.tenant_max_bytes = 1;
    let database = Database::open(&bytes_config).unwrap();
    let error = database
        .execute_as(
            &one,
            r#"quota_rows | insert { id: 10, body: "this body is deliberately much too large for the configured tenant byte quota" }"#,
        )
        .unwrap_err();
    assert!(error.to_string().contains("byte quota"), "{error}");
}

#[test]
fn a_tenant_quota_override_beats_the_database_default() {
    let directory = TempDir::new().unwrap();
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    config.security.multi_tenant_enabled = true;
    let database = Database::open(&config).unwrap();
    database.set_tenant_quota(1, 0, 1);
    database
        .execute("create collection quota_override { id: u64 primary }")
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(&database, &one, "quota_override | insert { id: 1 }");
    assert!(
        database
            .execute_as(&one, "quota_override | insert { id: 2 }")
            .unwrap_err()
            .to_string()
            .contains("row quota")
    );
    run_as(&database, &two, "quota_override | insert { id: 1 }");
    run_as(&database, &two, "quota_override | insert { id: 2 }");
    assert_eq!(count(&database, &two, "quota_override | count"), 2);
}

#[test]
fn tenant_query_limits_are_isolated_from_other_tenants() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection query_limits { id: u64 primary, value: i64 }")
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    for id in 1..=50u64 {
        run_as(
            &database,
            &one,
            &format!("query_limits | insert {{ id: {id}, value: {id} }}"),
        );
        run_as(
            &database,
            &two,
            &format!("query_limits | insert {{ id: {id}, value: {id} }}"),
        );
    }
    database.set_tenant_query_limits(1, 1_024, 0, 0);
    let error = database
        .execute_as(&one, "query_limits | sort id | pick id")
        .unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
    run_as(&database, &two, "query_limits | sort id | pick id");

    database.set_tenant_query_limits(1, 0, 0, 1);
    let error = database
        .execute_as(&one, "query_limits | pick id")
        .unwrap_err();
    assert!(error.to_string().contains("rows"), "{error}");
}
