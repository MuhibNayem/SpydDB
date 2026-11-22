//! SQL frontend tests through the engine API, independent of pgwire.

use std::sync::Arc;

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::security::Session;
use tempfile::TempDir;

fn open(directory: &std::path::Path) -> Database {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

#[test]
fn sql_search_path_resolves_unqualified_relations_and_reports_current_schema() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.execute_sql("create schema sales").unwrap();
    let session = Session::system().with_search_path(["sales"]);
    database
        .execute_sql_as(
            &session,
            "create table orders (id bigint primary key, body text)",
        )
        .unwrap();
    database
        .execute_sql_as(&session, "insert into orders values (1, 'one')")
        .unwrap();
    assert_eq!(
        database
            .execute_sql_as(&session, "select body from orders where id = 1")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("one"))]]
    );
    assert_eq!(
        database
            .execute_sql_as(&session, "select current_schema()")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("sales"))]]
    );
    assert_eq!(
        database
            .execute_sql_as(&session, "select current_setting('search_path')")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("sales"))]]
    );
    assert_eq!(
        database
            .execute_sql_as(&session, "show search_path")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("sales"))]]
    );
    database
        .execute_sql_as(&session, "drop table orders")
        .unwrap();
    database.execute_sql("drop schema sales").unwrap();
}

#[test]
fn sql_exposes_schemas_and_schema_qualified_relations() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.execute_sql("create schema sales").unwrap();
    database
        .execute_sql("create schema if not exists sales")
        .unwrap();
    database
        .execute_sql("create table sales.orders (id bigint primary key, body text)")
        .unwrap();
    database
        .execute_sql("insert into sales.orders values (1, 'one'), (2, 'two')")
        .unwrap();
    let result = database
        .execute_sql("select id, body from sales.orders order by id")
        .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::I64(1), Value::Text(Arc::from("one"))],
            vec![Value::I64(2), Value::Text(Arc::from("two"))],
        ]
    );
    database
        .execute_sql("create index by_body on sales.orders (body)")
        .unwrap();
    database
        .execute_sql("update sales.orders set body = 'changed' where id = 2")
        .unwrap();
    assert_eq!(
        database
            .execute_sql("select body from sales.orders where id = 2")
            .unwrap()
            .rows,
        vec![vec![Value::Text(Arc::from("changed"))]]
    );
    database
        .execute_sql("delete from sales.orders where id = 1")
        .unwrap();
    assert_eq!(
        database
            .execute_sql("select count(*) from sales.orders")
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    database.execute_sql("drop table sales.orders").unwrap();
    database.execute_sql("drop schema sales").unwrap();
    database.execute_sql("drop schema if exists sales").unwrap();
    assert!(
        database
            .execute_sql("select count(*) from sales.orders")
            .is_err()
    );

    database.execute_sql("create schema archive").unwrap();
    database
        .execute_sql("create table archive.notes (id bigint primary key, body text)")
        .unwrap();
    database
        .execute_sql("insert into archive.notes values (1, 'kept')")
        .unwrap();
    database.execute_sql("drop schema archive cascade").unwrap();
    assert!(
        database
            .execute_sql("select count(*) from archive.notes")
            .is_err()
    );
}

#[test]
fn sql_creates_and_queries_the_engine_without_the_wire_listener() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute_sql(
            "create table sql_docs (id bigint primary key, body text not null, score bigint)",
        )
        .unwrap();
    database
        .execute_sql("insert into sql_docs (id, body, score) values (1, 'one', 10), (2, 'two', 20)")
        .unwrap();
    let result = database
        .execute_sql("select id, body from sql_docs where score >= 10 order by id")
        .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::I64(1), Value::Text(Arc::from("one"))],
            vec![Value::I64(2), Value::Text(Arc::from("two"))],
        ]
    );
    database
        .execute_sql("update sql_docs set body = 'changed' where id = 2")
        .unwrap();
    let result = database
        .execute_sql("select body from sql_docs where id = 2")
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Text(Arc::from("changed"))]]);
    database
        .execute_sql("delete from sql_docs where id = 1")
        .unwrap();
    let result = database
        .execute_sql("select count(*) from sql_docs")
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::U64(1)]]);
    database.execute_sql("drop table sql_docs").unwrap();
}

#[test]
fn non_aggregate_order_by_keeps_source_columns_and_resolves_output_aliases() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    db.execute_sql("create table ordering (id bigint primary key, value bigint)")
        .unwrap();
    db.execute_sql("insert into ordering values (1, 30), (2, 10), (3, 20)")
        .unwrap();
    assert_eq!(
        db.execute_sql("select value from ordering order by id desc")
            .unwrap()
            .rows,
        vec![
            vec![Value::I64(20)],
            vec![Value::I64(10)],
            vec![Value::I64(30)]
        ]
    );
    assert_eq!(
        db.execute_sql("select value as chosen from ordering order by chosen limit 2")
            .unwrap()
            .rows,
        vec![vec![Value::I64(10)], vec![Value::I64(20)]]
    );
    assert_eq!(
        db.execute_sql("select value + 1 as value from ordering order by value desc")
            .unwrap()
            .rows,
        vec![
            vec![Value::I64(31)],
            vec![Value::I64(21)],
            vec![Value::I64(11)]
        ]
    );
}
