//! Prepared statement parsing, plan reuse, and cache-safety rules.

use std::collections::HashMap;
use std::path::Path;

use sonic_core::SonicError;
use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::error::QueryError;
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::security::Session;
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn setup(directory: &Path) -> Database {
    let database = Database::open(&config(directory)).unwrap();
    database
        .execute("create collection docs { id: u64 primary, name: string(40) }")
        .unwrap();
    database
        .execute("docs | insert [{ id: 1, name: \"Ada\" }, { id: 2, name: \"Grace\" }]")
        .unwrap();
    database
}

fn prepared(database: &Database, sql: &str, values: &[Value]) -> sonic_query::QueryResult {
    let statement = database.prepare_as(&Session::system(), sql).unwrap();
    database
        .execute_prepared_as(
            &Session::system(),
            &statement,
            values,
            &HashMap::new(),
            None,
        )
        .unwrap()
}

#[test]
fn a_read_plan_is_prepared_and_reused() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let statement = database
        .prepare_as(&Session::system(), "docs | where id == $1 | pick id, name")
        .unwrap();
    assert!(statement.read_only());
    assert_eq!(statement.parameters().count(), 1);
    let columns: Vec<String> = statement
        .columns()
        .into_iter()
        .map(|column| column.name)
        .collect();
    assert_eq!(columns, vec!["id", "name"]);

    let one = database
        .execute_prepared_as(
            &Session::system(),
            &statement,
            &[Value::U64(1)],
            &HashMap::new(),
            None,
        )
        .unwrap();
    assert_eq!(one.rows[0][0], Value::U64(1));
    assert_eq!(one.rows[0][1], Value::String("Ada".into()));
    let two = database
        .execute_prepared_as(
            &Session::system(),
            &statement,
            &[Value::U64(2)],
            &HashMap::new(),
            None,
        )
        .unwrap();
    assert_eq!(two.rows[0][0], Value::U64(2));
    assert_eq!(two.rows[0][1], Value::String("Grace".into()));
}

#[test]
fn a_write_prepared_statement_reuses_the_parse() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let statement = database
        .prepare_as(
            &Session::system(),
            "docs | insert { id: 3, name: \"Linus\" }",
        )
        .unwrap();
    assert!(!statement.read_only());
    let result = database
        .execute_prepared_as(&Session::system(), &statement, &[], &HashMap::new(), None)
        .unwrap();
    assert_eq!(result.affected, 1);
    assert_eq!(
        prepared(&database, "docs | count", &[]).rows[0][0],
        Value::U64(3)
    );
}

#[test]
fn a_catalog_change_expires_the_plan() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let statement = database
        .prepare_as(&Session::system(), "docs | count")
        .unwrap();
    database
        .execute("create collection other { id: u64 primary }")
        .unwrap();
    let error = database
        .execute_prepared_as(&Session::system(), &statement, &[], &HashMap::new(), None)
        .unwrap_err();
    assert!(
        matches!(
            error,
            SonicError::Query(QueryError::PreparedStatementExpired)
        ),
        "{error}"
    );
}

#[test]
fn another_session_cannot_execute_the_plan() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let statement = database
        .prepare_as(&Session::system(), "docs | count")
        .unwrap();
    let other = Session::new("alice", ["reader"]);
    let error = database
        .execute_prepared_as(&other, &statement, &[], &HashMap::new(), None)
        .unwrap_err();
    assert!(
        matches!(error, SonicError::Query(QueryError::PermissionDenied(_))),
        "{error}"
    );
}

#[test]
fn a_named_parameter_contract_is_exposed() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let statement = database
        .prepare_as(&Session::system(), "docs | where id == $id | pick name")
        .unwrap();
    assert_eq!(statement.parameters().named, vec!["id".to_owned()]);
    assert_eq!(statement.parameters().count(), 1);
}
