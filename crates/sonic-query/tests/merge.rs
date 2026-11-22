//! MERGE semantics and enforcement.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::security::Session;
use sonic_query::{Database, QueryResult};
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn text(value: &str) -> Value {
    Value::Text(Arc::from(value))
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn error(database: &Database, source: &str) -> String {
    database
        .execute(source)
        .err()
        .unwrap_or_else(|| panic!("expected an error from: {source}"))
        .to_string()
}

fn strings(result: &QueryResult, column: &str) -> Vec<String> {
    result
        .column(column)
        .unwrap_or_else(|| panic!("no column {column}"))
        .iter()
        .map(|value| match value {
            Value::String(text) | Value::Text(text) => text.to_string(),
            other => format!("{other:?}"),
        })
        .collect()
}

const TARGET: &str = "create collection users { id: u64 primary, name: string not_null, age: u16, email: string unique }";
const SOURCE: &str =
    "create collection incoming { id: u64 primary, name: string, age: u16, email: string }";

fn fixture(database: &Database) {
    run(database, TARGET);
    run(database, SOURCE);
    run(
        database,
        r#"users | insert [
            { id: 1, name: "Alice", age: 30, email: "alice@example.com" },
            { id: 2, name: "Bob", age: 25, email: "bob@example.com" }
        ]"#,
    );
}

#[test]
fn matched_update_only() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        r#"incoming | insert { id: 2, name: "Bobby", age: 26, email: "bobby@example.com" }"#,
    );
    let result = run(
        &database,
        "merge into users using incoming on users.id == incoming.id \
         when matched then update set { name: incoming.name, age: incoming.age }",
    );
    assert_eq!(result.affected, 1);
    let rows = run(&database, "users | sort id | pick name, age");
    assert_eq!(strings(&rows, "name"), ["Alice", "Bobby"]);
    assert_eq!(
        rows.column("age").unwrap(),
        vec![Value::U16(30), Value::U16(26)]
    );
}

#[test]
fn unmatched_insert_only() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        r#"incoming | insert [{ id: 2, name: "Bob", age: 99, email: "x@example.com" }, { id: 3, name: "Carol", age: 40, email: "carol@example.com" }]"#,
    );
    let result = run(
        &database,
        "merge into users using incoming on users.id == incoming.id \
         when not matched then insert { id: incoming.id, name: incoming.name, age: incoming.age, email: incoming.email }",
    );
    // id 2 matches, so only the row 3 is inserted.
    assert_eq!(result.affected, 1);
    let rows = run(&database, "users | sort id | pick id, name, age");
    assert_eq!(strings(&rows, "name"), ["Alice", "Bob", "Carol"]);
    assert_eq!(rows.column("age").unwrap()[1], Value::U16(25));
}

#[test]
fn mixed_update_and_insert() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        r#"incoming | insert [
            { id: 1, name: "Alice B", age: 31, email: "alice@example.com" },
            { id: 3, name: "Carol", age: 40, email: "carol@example.com" }
        ]"#,
    );
    let result = run(
        &database,
        "merge into users using incoming on users.id == incoming.id \
         when matched then update set { name: incoming.name, age: incoming.age } \
         when not matched then insert { id: incoming.id, name: incoming.name, age: incoming.age, email: incoming.email }",
    );
    assert_eq!(result.affected, 2);
    let rows = run(&database, "users | sort id | pick id, name, age");
    assert_eq!(strings(&rows, "name"), ["Alice B", "Bob", "Carol"]);
    assert_eq!(
        rows.column("id").unwrap(),
        vec![Value::U64(1), Value::U64(2), Value::U64(3)]
    );
}

#[test]
fn duplicate_source_rows_are_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        "create collection repeated { key: u64 primary, id: u64, name: string }",
    );
    run(
        &database,
        r#"repeated | insert [
            { key: 1, id: 1, name: "First" },
            { key: 2, id: 1, name: "Second" }
        ]"#,
    );
    let message = error(
        &database,
        "merge into users using repeated on users.id == repeated.id \
         when matched then update set { name: repeated.name } \
         when not matched then insert { id: repeated.id, name: repeated.name }",
    );
    println!("duplicate: {message}");
    assert!(
        message.contains("2 rows that match one row of `users`"),
        "{message}"
    );
    // Nothing was applied.
    let rows = run(&database, "users | sort id | pick name");
    assert_eq!(strings(&rows, "name"), ["Alice", "Bob"]);
}

#[test]
fn unsupported_clauses_are_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let message = error(
        &database,
        "merge into users using incoming on users.id == incoming.id \
         when not matched by source then update set { name: incoming.name }",
    );
    println!("by source: {message}");
    let message = error(
        &database,
        "merge into users using incoming on users.id == incoming.id \
         when matched then delete",
    );
    println!("delete: {message}");
    let message = error(
        &database,
        "merge into users using incoming on users.id == incoming.id \
         when matched then update set { name: incoming.name } \
         when matched then update set { age: incoming.age }",
    );
    println!("twice: {message}");
    let message = error(
        &database,
        "merge into users using incoming on users.id == incoming.id \
         when matched and incoming.age > 3 then update set { name: incoming.name }",
    );
    println!("and: {message}");
    let message = error(
        &database,
        "merge into users using incoming on users.id == incoming.id",
    );
    println!("no clauses: {message}");
}

#[test]
fn constraints_hold_in_both_branches() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        "create collection strict { id: u64 primary, age: u16 check age >= 18, name: string not_null }",
    );
    run(
        &database,
        "create collection strict_in { id: u64 primary, age: u16, name: string }",
    );
    run(
        &database,
        r#"strict | insert [{ id: 1, age: 20, name: "one" }]"#,
    );
    run(
        &database,
        r#"strict_in | insert [
            { id: 1, age: 21, name: "updated" },
            { id: 2, age: 7, name: "too young" }
        ]"#,
    );
    let message = error(
        &database,
        "merge into strict using strict_in on strict.id == strict_in.id \
         when matched then update set { age: strict_in.age } \
         when not matched then insert { id: strict_in.id, age: strict_in.age, name: strict_in.name }",
    );
    println!("check: {message}");
    // The update of row 1 was refused by the check of the inserted row, so
    // neither applied.
    let rows = run(&database, "strict | sort id | pick id, age, name");
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(rows.column("age").unwrap(), vec![Value::U16(20)]);

    // A not-null field of an inserted row.
    run(&database, "strict_in | delete");
    run(
        &database,
        r#"strict_in | insert [{ id: 5, age: 30, name: "ok" }]"#,
    );
    let message = error(
        &database,
        "merge into strict using strict_in on strict.id == strict_in.id \
         when not matched then insert { id: strict_in.id, age: strict_in.age }",
    );
    println!("not null: {message}");
    assert!(message.contains("cannot be null"), "{message}");
    assert_eq!(run(&database, "strict | count").rows[0][0], Value::U64(1));

    // A unique field, taken by another row of the same statement.
    run(
        &database,
        r#"incoming | insert [
            { id: 1, name: "Alice", age: 30, email: "other@example.com" },
            { id: 5, name: "Eve", age: 30, email: "eve@example.com" }
        ]"#,
    );
    let message = error(
        &database,
        r#"merge into users using incoming on users.id == incoming.id
           when matched then update set { email: "taken@example.com" }
           when not matched then insert { id: incoming.id, name: incoming.name, email: "taken@example.com" }"#,
    );
    println!("unique: {message}");
    assert!(message.contains("unique"), "{message}");
}

#[test]
fn foreign_keys_hold_in_both_branches() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection parents { id: u64 primary, name: string }",
    );
    run(
        &database,
        "create collection children { id: u64 primary, parent_id: u64, foreign key (parent_id) references parents (id) }",
    );
    run(
        &database,
        r#"parents | insert [{ id: 1, name: "one" }, { id: 2, name: "two" }]"#,
    );
    run(
        &database,
        "create collection child_in { id: u64 primary, parent_id: u64 }",
    );
    run(
        &database,
        "child_in | insert [{ id: 1, parent_id: 2 }, { id: 2, parent_id: 99 }]",
    );
    let message = error(
        &database,
        "merge into children using child_in on children.id == child_in.id \
         when not matched then insert { id: child_in.id, parent_id: child_in.parent_id }",
    );
    println!("foreign key: {message}");
    assert!(
        message.contains("foreign key") || message.contains("references"),
        "{message}"
    );
    assert_eq!(run(&database, "children | count").rows[0][0], Value::U64(0));
}

#[test]
fn parameters_are_bound_as_values() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        r#"incoming | insert [{ id: 1, name: "Alice B", age: 31, email: "alice@example.com" }]"#,
    );
    let mut named = HashMap::new();
    named.insert("bump".to_owned(), Value::I64(10));
    let result = database
        .execute_named(
            "merge into users using incoming on users.id == incoming.id \
             when matched then update set { age: incoming.age + $bump }",
            &named,
        )
        .unwrap();
    assert_eq!(result.affected, 1);
    let rows = run(&database, "users | get id=1 | pick age");
    assert_eq!(rows.rows[0][0], Value::U16(41));

    let positional = database
        .execute_with(
            "merge into users using incoming on users.id == incoming.id \
             when matched then update set { name: $1 }",
            &[text("Renamed")],
        )
        .unwrap();
    assert_eq!(positional.affected, 1);
    assert_eq!(
        strings(&run(&database, "users | get id=1 | pick name"), "name"),
        ["Renamed"]
    );
}

#[test]
fn returning_reports_both_branches() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        r#"incoming | insert [
            { id: 1, name: "Alice B", age: 31, email: "alice@example.com" },
            { id: 9, name: "Nine", age: 9, email: "nine@example.com" }
        ]"#,
    );
    let result = run(
        &database,
        "merge into users using incoming on users.id == incoming.id \
         when matched then update set { name: incoming.name } \
         when not matched then insert { id: incoming.id, name: incoming.name, age: incoming.age, email: incoming.email } \
         | returning id, name",
    );
    println!("returning: {result:?}");
    assert_eq!(result.affected, 2);
    assert_eq!(result.rows.len(), 2);
    assert_eq!(strings(&result, "name"), ["Alice B", "Nine"]);
}

#[test]
fn cte_and_subquery_sources() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        r#"incoming | insert [
            { id: 1, name: "Alice B", age: 31, email: "alice@example.com" },
            { id: 4, name: "Dora", age: 44, email: "dora@example.com" }
        ]"#,
    );
    let result = run(
        &database,
        "with fresh as (incoming | where age > 30) \
         | merge into users using fresh on users.id == fresh.id \
           when matched then update set { name: fresh.name } \
           when not matched then insert { id: fresh.id, name: fresh.name, email: fresh.email }",
    );
    println!("cte: {result:?}");
    assert_eq!(result.affected, 2);

    let result = run(
        &database,
        "merge into users using (incoming | where age > 40) on users.id == incoming.id \
         when matched then update set { age: incoming.age }",
    );
    println!("subquery: {result:?}");
    assert_eq!(result.affected, 1);
    assert_eq!(
        run(&database, "users | get id=4 | pick age").rows[0][0],
        Value::U16(44)
    );
}

#[test]
fn aliases_name_the_two_sides() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(
        &database,
        r#"incoming | insert [{ id: 2, name: "Bobby", age: 26, email: "b@example.com" }]"#,
    );
    // Both sides have `id`, `name`, `age`, and `email`; t`he aliases say which
    // one a name means.
    let result = run(
        &database,
        "merge into users as t using incoming as s on t.id == s.id \
         when matched then update set { name: s.name, age: s.age + 1 }",
    );
    assert_eq!(result.affected, 1);
    let rows = run(&database, "users | get id=2 | pick name, age");
    assert_eq!(strings(&rows, "name"), ["Bobby"]);
    assert_eq!(rows.column("age").unwrap(), vec![Value::U16(27)]);
}

#[test]
fn auto_increment_fills_the_inserted_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection events { id: u64 primary auto_increment, name: string not_null }",
    );
    run(
        &database,
        "create collection events_in { name: string not_null }",
    );
    run(
        &database,
        r#"events_in | insert [{ name: "first" }, { name: "second" }]"#,
    );
    let result = run(
        &database,
        "merge into events using events_in on events.name == events_in.name \
         when not matched then insert { name: events_in.name }",
    );
    assert_eq!(result.affected, 2);
    let rows = run(&database, "events | sort id | pick id, name");
    assert_eq!(
        rows.column("id").unwrap(),
        vec![Value::U64(1), Value::U64(2)]
    );
    assert_eq!(strings(&rows, "name"), ["first", "second"]);
}

#[test]
fn a_merge_into_a_view_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    run(&database, "create view adults as (users | where age >= 18)");
    let message = error(
        &database,
        "merge into adults using incoming on adults.id == incoming.id \
         when matched then update set { age: incoming.age }",
    );
    println!("view: {message}");
    assert!(message.contains("view"), "{message}");
}

#[test]
fn rbac_and_row_policies_apply_to_a_merge() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection docs { id: u64 primary, tenant: u64, body: string }",
    );
    run(
        &database,
        r#"docs | insert [
            { id: 1, tenant: 1, body: "public" },
            { id: 2, tenant: 2, body: "other" }
        ]"#,
    );
    run(
        &database,
        "create collection docs_in { id: u64 primary, tenant: u64, body: string }",
    );
    run(
        &database,
        r#"docs_in | insert [
            { id: 1, tenant: 1, body: "changed" },
            { id: 3, tenant: 1, body: "added" }
        ]"#,
    );
    run(
        &database,
        "create role editor { grant select on collection(docs) grant update on collection(docs) grant insert on collection(docs) grant select on collection(docs_in) }",
    );
    run(
        &database,
        "policy readable on docs { filter: session.user_id == row.tenant }",
    );
    let editor = Session::new("bob", ["editor"]).with_user_id(1);
    let result = database
        .execute_as(
            &editor,
            "merge into docs using docs_in on docs.id == docs_in.id \
             when matched then update set { body: docs_in.body } \
             when not matched then insert { id: docs_in.id, tenant: docs_in.tenant, body: docs_in.body }",
        )
        .unwrap();
    println!("rls: {result:?}");
    assert_eq!(result.affected, 2);
    let all = run(&database, "docs | sort id | pick id, body");
    assert_eq!(
        strings(&all, "body"),
        ["changed", "other", "added"],
        "the row of the other tenant must not change"
    );

    let reader = Session::new("alice", ["reader"]);
    let message = database
        .execute_as(
            &reader,
            "merge into docs using docs_in on docs.id == docs_in.id \
             when matched then update set { body: docs_in.body }",
        )
        .unwrap_err()
        .to_string();
    assert!(message.contains("permission denied"), "{message}");
}
