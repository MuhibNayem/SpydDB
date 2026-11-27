//! SQL frontend tests through the engine API, independent of pgwire.

use std::sync::Arc;

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use spyd_query::security::Session;
use tempfile::TempDir;

fn open(directory: &std::path::Path) -> Database {
    let mut config = SpydConfig::default();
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

#[test]
fn sql_catalog_views_enforce_collection_field_schema_and_role_permissions() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    db.execute("create schema hr").unwrap();
    db.execute(
        "create collection customers { id: u64 primary, name: text, email: text, ssn: text }",
    )
    .unwrap();
    db.execute("create index by_email on customers (email)")
        .unwrap();
    db.execute("create collection orders { id: u64 primary, total: u64 }")
        .unwrap();
    db.execute("create collection hr.salaries { id: u64 primary, amount: u64 }")
        .unwrap();
    db.execute("create view customer_names as customers | pick id, name")
        .unwrap();

    db.execute("create role admin { grant all on database(*) }")
        .unwrap();
    db.execute("create role limited_reader { grant select(id, name) on collection(customers) }")
        .unwrap();
    db.execute(
        "create role denied_ssn { \
            grant select on collection(customers) \
            deny select(ssn) on collection(customers) \
        }",
    )
    .unwrap();
    db.execute("create role orders_only { grant select on collection(orders) }")
        .unwrap();

    let text_col = |rows: &[Vec<Value>], col: usize| -> Vec<String> {
        rows.iter()
            .map(|r| match &r[col] {
                Value::Text(s) | Value::String(s) => s.to_string(),
                other => panic!("expected text, got {other:?}"),
            })
            .collect()
    };

    // 1. Field-limited reader sees only `customers` and only `id`, `name`.
    let limited = Session::new("lim", ["limited_reader"]);
    let tables = db
        .execute_sql_as(
            &limited,
            "SELECT table_schema, table_name, table_type FROM information_schema.tables",
        )
        .unwrap();
    assert_eq!(text_col(&tables.rows, 1), vec!["customers"]);

    let cols = db
        .execute_sql_as(
            &limited,
            "SELECT table_name, column_name FROM information_schema.columns",
        )
        .unwrap();
    assert_eq!(text_col(&cols.rows, 1), vec!["id", "name"]);

    let keys = db
        .execute_sql_as(
            &limited,
            "SELECT table_name, column_name FROM information_schema.key_column_usage",
        )
        .unwrap();
    assert_eq!(text_col(&keys.rows, 1), vec!["id"]);

    let schemata = db
        .execute_sql_as(&limited, "SELECT schema_name FROM information_schema.schemata")
        .unwrap();
    assert_eq!(text_col(&schemata.rows, 0), vec!["public"]);

    let pg_class = db
        .execute_sql_as(
            &limited,
            "SELECT relname, relnatts, relhasindex FROM pg_class",
        )
        .unwrap();
    assert_eq!(
        pg_class.rows,
        vec![vec![
            Value::Text(Arc::from("customers")),
            Value::I16(2),
            Value::Bool(false),
        ]]
    );

    // Explicit filter on unauthorized table returns empty, including aliased & parameterized forms.
    let hidden_class = db
        .execute_sql_as(&limited, "SELECT c.relname FROM pg_class c WHERE c.relname = 'orders'")
        .unwrap();
    assert!(hidden_class.rows.is_empty());
    let hidden_param = db
        .execute_sql_with_as(
            &limited,
            "SELECT relname FROM pg_class WHERE relname = $1",
            &[Value::Text(Arc::from("orders"))],
        )
        .unwrap();
    // Since `orders` is invisible, parameter does not resolve to `orders`; either empty or only visible tables.
    assert!(!text_col(&hidden_param.rows, 0).contains(&"orders".to_owned()));

    let pg_attr = db
        .execute_sql_as(&limited, "SELECT relname, attname FROM pg_attribute")
        .unwrap();
    assert_eq!(text_col(&pg_attr.rows, 1), vec!["id", "name"]);

    let pg_roles = db
        .execute_sql_as(&limited, "SELECT rolname FROM pg_roles")
        .unwrap();
    let role_names = text_col(&pg_roles.rows, 0);
    assert_eq!(role_names, vec!["limited_reader", "lim"]);

    // 2. Explicit field deny hides `ssn` everywhere.
    let denied = Session::new("den", ["denied_ssn"]);
    let denied_cols = db
        .execute_sql_as(
            &denied,
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'customers'",
        )
        .unwrap();
    assert_eq!(text_col(&denied_cols.rows, 0), vec!["id", "name", "email"]);
    let denied_attr = db
        .execute_sql_as(
            &denied,
            "SELECT attname FROM pg_attribute WHERE relname = 'customers'",
        )
        .unwrap();
    assert_eq!(text_col(&denied_attr.rows, 0), vec!["id", "name", "email"]);

    // 3. `orders_only` cannot see `customers` via literal WHERE on information_schema or pg_class.
    let orders_only = Session::new("ord", ["orders_only"]);
    let no_cust = db
        .execute_sql_as(
            &orders_only,
            "SELECT t.table_name FROM information_schema.tables t WHERE t.table_name = 'customers'",
        )
        .unwrap();
    assert!(no_cust.rows.is_empty());

    // 4. No-role and unknown-role sessions fail closed with zero tables/columns/catalog roles.
    for empty_sess in [
        Session::new("nobody", std::iter::empty::<&str>()),
        Session::new("ghost", ["no_such_role"]),
    ] {
        assert!(
            db.execute_sql_as(&empty_sess, "SELECT table_name FROM information_schema.tables")
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(
            db.execute_sql_as(&empty_sess, "SELECT column_name FROM information_schema.columns")
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(
            db.execute_sql_as(&empty_sess, "SELECT relname FROM pg_class")
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(
            db.execute_sql_as(&empty_sess, "SELECT attname FROM pg_attribute")
                .unwrap()
                .rows
                .is_empty()
        );
        let roles = db
            .execute_sql_as(&empty_sess, "SELECT rolname FROM pg_roles")
            .unwrap();
        assert_eq!(text_col(&roles.rows, 0), vec![empty_sess.user()]);
    }

    // 5. Manager sees all collections, views, schemas, fields, indexes, and roles.
    let admin = Session::new("root", ["admin"]);
    let admin_tables = db
        .execute_sql_as(&admin, "SELECT table_name FROM information_schema.tables")
        .unwrap();
    let names = text_col(&admin_tables.rows, 0);
    assert!(names.contains(&"customers".to_owned()));
    assert!(names.contains(&"orders".to_owned()));
    assert!(names.contains(&"salaries".to_owned()));
    assert!(names.contains(&"customer_names".to_owned()));

    let admin_schemas = db
        .execute_sql_as(&admin, "SELECT schema_name FROM information_schema.schemata")
        .unwrap();
    let schema_names = text_col(&admin_schemas.rows, 0);
    assert!(schema_names.contains(&"hr".to_owned()));
    assert!(schema_names.contains(&"public".to_owned()));

    let admin_roles = db
        .execute_sql_as(&admin, "SELECT rolname FROM pg_roles")
        .unwrap();
    let admin_role_names = text_col(&admin_roles.rows, 0);
    assert!(admin_role_names.contains(&"admin".to_owned()));
    assert!(admin_role_names.contains(&"limited_reader".to_owned()));
    assert!(admin_role_names.contains(&"denied_ssn".to_owned()));
    assert!(admin_role_names.contains(&"orders_only".to_owned()));
}
