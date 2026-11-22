//! Workload-class query limits.

use std::sync::Arc;

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::security::Session;
use tempfile::TempDir;

fn session(workload: &str) -> Session {
    Session::system().with_attribute("workload".to_owned(), Value::Text(Arc::from(workload)))
}

fn open(directory: &std::path::Path, multi_tenant: bool) -> Database {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.security.multi_tenant_enabled = multi_tenant;
    Database::open(&config).unwrap()
}

fn fill(database: &Database, table: &str) {
    database
        .execute(&format!(
            "create collection {table} {{ id: u64 primary, value: i64 }}"
        ))
        .unwrap();
    for id in 1..=50u64 {
        database
            .execute(&format!("{table} | insert {{ id: {id}, value: {id} }}"))
            .unwrap();
    }
}

#[test]
fn workload_memory_and_result_limits_are_isolated_between_classes() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), false);
    fill(&database, "workload_limits");
    let analytics = session("analytics");
    let reporting = session("reporting");

    database.set_workload_query_limits("analytics", 1_024, 0, 0);
    let error = database
        .execute_as(&analytics, "workload_limits | sort id | pick id")
        .unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
    database
        .execute_as(&reporting, "workload_limits | sort id | pick id")
        .unwrap();

    database.set_workload_query_limits("analytics", 0, 0, 1);
    let error = database
        .execute_as(&analytics, "workload_limits | pick id")
        .unwrap_err();
    assert!(error.to_string().contains("rows"), "{error}");
    database
        .execute_as(&reporting, "workload_limits | pick id")
        .unwrap();
}

#[test]
fn the_stricter_of_the_tenant_and_workload_limit_applies() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path(), true);
    let analytics = session("analytics").with_tenant(1);
    fill_with(&database, &analytics, "tenant_workload_limits");

    database.set_tenant_query_limits(1, 4_096, 0, 0);
    database.set_workload_query_limits("analytics", 1_024, 0, 0);
    let error = database
        .execute_as(&analytics, "tenant_workload_limits | sort id | pick id")
        .unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
}

fn fill_with(database: &Database, session: &Session, table: &str) {
    database
        .execute(&format!(
            "create collection {table} {{ id: u64 primary, value: i64 }}"
        ))
        .unwrap();
    for id in 1..=50u64 {
        database
            .execute_as(
                session,
                &format!("{table} | insert {{ id: {id}, value: {id} }}"),
            )
            .unwrap();
    }
}
