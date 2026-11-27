//! SpydQL end to end: statements against a real store.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, Limits, QueryResult, QueryStreamSink};
use tempfile::TempDir;

fn config(directory: &Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn open_with_limits(directory: &Path, limits: Limits) -> Database {
    Database::open_with(&config(directory), limits).unwrap()
}

fn text(value: &str) -> Value {
    Value::Text(Arc::from(value))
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

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

/// Run `source` with bound parameters.
fn run_with_parameters(database: &Database, source: &str, parameters: &[Value]) -> QueryResult {
    database
        .execute_with(source, parameters)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn error(database: &Database, source: &str) -> String {
    database
        .execute(source)
        .err()
        .unwrap_or_else(|| panic!("expected an error from: {source}"))
        .to_string()
}

const USERS: &str = r#"create collection users {
    id     : u64 primary auto_increment,
    name   : string(255) not_null,
    email  : string(320) unique not_null,
    age    : u16,
    status : enum("active", "inactive", "banned") default "active",
    created: timestamp default now(),
    index idx_age on age
}"#;

fn people(database: &Database) {
    run(database, USERS);
    let result = run(
        database,
        r#"users | insert [
            { name: "Alice", email: "alice@example.com", age: 30 },
            { name: "Bob", email: "bob@example.com", age: 25 },
            { name: "Carol", email: "carol@example.com", age: 35 },
            { name: "Dave", email: "dave@example.com", age: 41, status: "inactive" },
            { name: "Eve", email: "eve@example.com" },
            { name: "Frank", email: "frank@example.com", age: 26 }
        ]"#,
    );
    assert_eq!(result.affected, 6);
}

#[test]
fn the_exit_criterion_query_runs() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    let result = run(
        &database,
        "users | where age > 25 | pick name | sort name | take 10",
    );
    assert_eq!(result.columns.len(), 1);
    assert_eq!(result.columns[0].name, "name");
    assert_eq!(
        strings(&result, "name"),
        ["Alice", "Carol", "Dave", "Frank"]
    );
}

#[test]
fn a_deep_member_path_is_refused_instead_of_aborting_the_process() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection docs { id: u64 primary, body: json }",
    );

    // A path of members becomes a tree of member accesses, one level per
    // segment. Before the path was bounded, a path of twenty thousand
    // segments overflowed the stack of the thread that analyzed it, and the
    // process aborted instead of reporting an error.
    let path = "body".to_string() + &".x".repeat(20_000);
    let message = error(&database, &format!("docs | where {path} == 1"));
    assert!(
        message.contains("nests deeper") || message.contains("json"),
        "the deep path was refused for the wrong reason: {message}"
    );
}

#[test]
fn a_database_opened_for_reading_serves_the_data_it_holds() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        run(
            &database,
            "create collection people { id: u64 primary, name: string(64) }",
        );
        run(&database, r#"people | insert { id: 1, name: "Ann" }"#);
    }

    // The store is opened for reading: the catalog and the rows are served,
    // and every write is refused.
    let mut reading = config(directory.path());
    reading.storage.read_only = true;
    let database = Database::open(&reading).unwrap();

    let result = run(&database, "people | pick name");
    assert_eq!(strings(&result, "name"), vec!["Ann".to_owned()]);

    let refused = database.execute(r#"people | insert { id: 2, name: "Bob" }"#);
    assert!(
        refused.is_err(),
        "a write on a store that is open for reading was not refused"
    );
}

#[test]
fn a_parameter_takes_the_type_of_the_column_it_meets() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection people { id: u64 primary, age: i64, name: string(64) }",
    );
    run(
        &database,
        r#"people | insert { id: 1, age: 30, name: "Ann" }"#,
    );

    // A parameter of the right type finds the row.
    let found = database
        .execute_with("people | where age == $1", &[Value::I64(30)])
        .unwrap();
    assert_eq!(found.rows.len(), 1);

    // A parameter of the wrong type is refused, rather than compared with a
    // value of another type and quietly matching nothing.
    let refused =
        database.execute_with("people | where age == $1", &[Value::Text(Arc::from("30"))]);
    let message = refused.expect_err("a text parameter was compared with a number column");
    assert!(
        message.to_string().contains("parameter $1"),
        "the parameter was refused for the wrong reason: {message}"
    );

    // The same parameter against two columns of different types is refused as
    // well, because it cannot be one value of two types.
    let refused = database.execute_with(
        "people | where age == $1 or name == $1",
        &[Value::Text(Arc::from("Ann"))],
    );
    assert!(
        refused.is_err(),
        "one parameter was used with two columns of different types"
    );
}

#[test]
fn a_write_that_does_not_fit_in_one_record_is_refused_whole() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection wide { id: u64 primary, body: string(2000) }",
    );

    // A write whose operations do not fit in one record of the log is refused,
    // because the batches of a split write are durable one after the other,
    // and a failure in a later one would leave the earlier ones applied while
    // the statement reported a failure.
    //
    // The statement is made as long as the lexer accepts, because the written
    // form of the rows is a little longer than their text, and only a
    // statement near the limit of the lexer can reach the limit of the record.
    let mut rows = String::new();
    let target = spyd_query::lexer::MAX_QUERY_BYTES - 1_000;
    let mut index = 0u64;
    loop {
        let row = format!("{{ id: {index}, body: \"{}\" }},", "x".repeat(1_800));
        if rows.len() + row.len() > target {
            break;
        }
        rows.push_str(&row);
        index += 1;
    }
    let source = format!("wide | insert [{}]", rows.trim_end_matches(','));
    assert!(
        source.len() < spyd_query::lexer::MAX_QUERY_BYTES,
        "the statement is too long for the lexer to accept, so it proves nothing"
    );

    let refused = database.execute(&source);
    let message = refused.expect_err("a write that does not fit in one record was accepted");
    assert!(
        message.to_string().contains("one write"),
        "the write was refused for the wrong reason: {message}"
    );

    // Nothing was written.
    let count = run(&database, "wide | count");
    assert_eq!(count.rows[0][0], Value::U64(0));
}

#[test]
fn a_truncated_collection_frees_the_room_its_rows_took() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection notes { id: u64 primary, body: string(200) }",
    );
    for chunk in 0..3 {
        let mut values = Vec::new();
        for index in 0..1_500u64 {
            values.push(format!(
                "{{ id: {}, body: \"{}\" }}",
                chunk * 1_500 + index,
                "z".repeat(180)
            ));
        }
        run(
            &database,
            &format!("notes | insert [{}]", values.join(", ")),
        );
    }
    database.engine().flush().unwrap();
    let before = database.engine().stats();
    assert!(before.store_bytes > 0);

    run(&database, "truncate collection notes");

    // The rows of the collection are gone, and the pages they held are on the
    // free list, so that a later write reuses them instead of growing the
    // store.
    let after = database.engine().stats();
    assert_eq!(run(&database, "notes | count").rows[0][0], Value::U64(0));
    assert!(
        after.free_pages > before.free_pages,
        "the pages of the truncated collection were not freed: {} free pages, {} before",
        after.free_pages,
        before.free_pages
    );
}

#[test]
fn a_dropped_collection_frees_the_room_its_rows_took() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection notes { id: u64 primary, body: string(200) }",
    );
    for chunk in 0..3 {
        let mut values = Vec::new();
        for index in 0..1_500u64 {
            values.push(format!(
                "{{ id: {}, body: \"{}\" }}",
                chunk * 1_500 + index,
                "z".repeat(180)
            ));
        }
        run(
            &database,
            &format!("notes | insert [{}]", values.join(", ")),
        );
    }
    database.engine().flush().unwrap();
    let before = database.engine().stats();

    run(&database, "drop collection notes");

    let after = database.engine().stats();
    assert!(
        after.free_pages > before.free_pages,
        "the pages of the dropped collection were not freed: {} free pages, {} before",
        after.free_pages,
        before.free_pages
    );
}

#[test]
fn equal_values_share_a_group() {
    // The key of a group is equal for two values exactly when the values are
    // equal. A document, a decimal and a timestamp are the three that could
    // drift apart, because their written form and their comparison do not
    // look the same.
    let mut first = Vec::new();
    let mut second = Vec::new();
    spyd_query::types::group_key(
        &mut first,
        &Value::Json(serde_json::json!({"a": 1, "b": 2})),
    );
    spyd_query::types::group_key(
        &mut second,
        &Value::Json(serde_json::json!({"b": 2, "a": 1})),
    );
    assert_eq!(
        first, second,
        "two equal documents landed in different groups"
    );

    let mut first = Vec::new();
    let mut second = Vec::new();
    spyd_query::types::group_key(
        &mut first,
        &Value::Decimal {
            mantissa: 10,
            scale: 1,
        },
    );
    spyd_query::types::group_key(
        &mut second,
        &Value::Decimal {
            mantissa: 100,
            scale: 2,
        },
    );
    assert_eq!(first, second, "1.0 and 1.00 landed in different groups");

    let mut first = Vec::new();
    let mut second = Vec::new();
    spyd_query::types::group_key(&mut first, &Value::Timestamp(0));
    spyd_query::types::group_key(&mut second, &Value::Date(0));
    assert_eq!(
        first, second,
        "a timestamp and a date of the same instant landed in different groups"
    );
}

#[test]
fn rows_get_their_defaults_and_identifiers() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    let result = run(&database, "users | get id=5 | pick id, name, status, age");
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0], Value::U64(5));
    assert_eq!(result.rows[0][1], Value::String(Arc::from("Eve")));
    // An enum comes back as the position of its variant.
    assert_eq!(result.rows[0][2], Value::Enum(0));
    assert_eq!(result.rows[0][3], Value::Null);
    let created = run(&database, "users | where created > now() - 1h | count");
    assert_eq!(created.rows[0][0], Value::U64(6));
    let status = run(
        &database,
        r#"users | where status == "inactive" | pick name"#,
    );
    assert_eq!(strings(&status, "name"), ["Dave"]);
}

#[test]
fn insert_if_not_exists_skips_primary_and_unique_duplicates() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection idempotent { id: u64 primary, email: text unique, value: u64 }",
    );
    let first = run(
        &database,
        r#"idempotent | insert if not exists [
            { id: 1, email: "a@example.com", value: 1 },
            { id: 2, email: "b@example.com", value: 2 }
        ]"#,
    );
    assert_eq!(first.affected, 2);

    let second = run(
        &database,
        r#"idempotent | insert if not exists [
            { id: 1, email: "new@example.com", value: 9 },
            { id: 3, email: "b@example.com", value: 3 },
            { id: 4, email: "d@example.com", value: 4 },
            { id: 4, email: "e@example.com", value: 5 },
            { id: 5, email: "d@example.com", value: 6 },
            { id: 6, email: "f@example.com", value: 7 }
        ] | returning id"#,
    );
    assert_eq!(second.affected, 2);
    assert_eq!(second.rows, vec![vec![Value::U64(4)], vec![Value::U64(6)]]);
    assert_eq!(
        run(&database, "idempotent | count").rows,
        vec![vec![Value::U64(4)]]
    );
}

#[test]
fn an_opaque_request_token_makes_insert_retries_idempotent() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection retry_requests {
            id: u64 primary,
            request_token: string(128) unique not_null,
            value: i64
        }",
    );

    let first = run(
        &database,
        r#"retry_requests | insert if not exists { id: 1, request_token: "opaque-token-a", value: 10 }"#,
    );
    assert_eq!(first.affected, 1);
    let retry = run(
        &database,
        r#"retry_requests | insert if not exists { id: 2, request_token: "opaque-token-a", value: 20 }"#,
    );
    assert_eq!(retry.affected, 0);
    assert_eq!(
        run(&database, "retry_requests | count").rows,
        vec![vec![Value::U64(1)]]
    );

    let next = run(
        &database,
        r#"retry_requests | insert if not exists { id: 3, request_token: "opaque-token-b", value: 30 }"#,
    );
    assert_eq!(next.affected, 1);
    assert_eq!(
        run(&database, "retry_requests | count").rows,
        vec![vec![Value::U64(2)]]
    );
}

#[test]
fn writes_change_what_they_say() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);

    let updated = run(
        &database,
        r#"users | where name == "Bob" | set { age: age + 1, status: "banned" } | returning id, age"#,
    );
    assert_eq!(updated.affected, 1);
    assert_eq!(updated.rows, vec![vec![Value::U64(2), Value::U16(26)]]);

    let deleted = run(&database, r#"users | where status == "inactive" | delete"#);
    assert_eq!(deleted.affected, 1);
    assert_eq!(run(&database, "users | count").rows[0][0], Value::U64(5));

    // An upsert updates the row that holds its key, and inserts otherwise.
    run(
        &database,
        r#"users | upsert on email { name: "Alice B", email: "alice@example.com", age: 31 }"#,
    );
    run(
        &database,
        r#"users | upsert on email { name: "Grace", email: "grace@example.com", age: 50 }"#,
    );
    let names = run(&database, "users | sort id | pick name");
    assert_eq!(
        strings(&names, "name"),
        ["Alice B", "Bob", "Carol", "Eve", "Frank", "Grace"]
    );
    let grace = run(
        &database,
        r#"users | where email == "grace@example.com" | pick id"#,
    );
    assert_eq!(grace.rows[0][0], Value::U64(7));
}

#[test]
fn constraints_refuse_bad_rows_and_leave_nothing_behind() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);

    let duplicate = error(
        &database,
        r#"users | insert { name: "X", email: "bob@example.com" }"#,
    );
    assert!(
        duplicate.contains("unique index `email_unique`"),
        "{duplicate}"
    );
    let within = error(
        &database,
        r#"users | insert [{ name: "Y", email: "y@example.com" }, { name: "Z", email: "y@example.com" }]"#,
    );
    assert!(within.contains("unique"), "{within}");
    assert!(
        error(&database, r#"users | insert { email: "n@example.com" }"#)
            .contains("`name` cannot be null")
    );
    assert!(
        error(
            &database,
            r#"users | insert { name: "W", email: "w@example.com", age: 70000 }"#
        )
        .contains("does not fit u16")
    );
    assert!(
        error(
            &database,
            r#"users | insert { name: "W", email: "w@example.com", status: "gone" }"#
        )
        .contains("not one of the variants")
    );
    assert!(
        error(
            &database,
            r#"users | insert { id: 1, name: "W", email: "w@example.com" }"#
        )
        .contains("holds a row with id 1")
    );
    assert!(
        error(
            &database,
            r#"users | where id == 2 | set { email: "alice@example.com" }"#
        )
        .contains("unique")
    );
    // Not one of the refused rows reached the store.
    assert_eq!(run(&database, "users | count").rows[0][0], Value::U64(6));

    // Values may swap between rows within one write.
    run(
        &database,
        r#"users | where id == 1 or id == 2 | set { email: name + "@swap.example" }"#,
    );
    let emails = run(&database, "users | where id <= 2 | sort id | pick email");
    assert_eq!(
        strings(&emails, "email"),
        ["Alice@swap.example", "Bob@swap.example"]
    );
}

#[test]
fn an_update_through_an_index_changes_every_row_once() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    // The rows move ahead of the scan of idx_age as they change.
    let plan = run(&database, "explain users | where age > 25 | pick name");
    assert!(
        strings(&plan, "plan")
            .iter()
            .any(|line| line.contains("index idx_age")),
        "{plan:?}"
    );
    run(&database, "users | where age > 25 | set { age: age + 10 }");
    let ages = run(&database, "users | sort id | pick age");
    assert_eq!(
        ages.column("age").unwrap(),
        vec![
            Value::U16(40),
            Value::U16(25),
            Value::U16(45),
            Value::U16(51),
            Value::Null,
            Value::U16(36)
        ]
    );
    // A primary key that moves ahead of the scan.
    run(&database, "users | where id > 0 | set { id: id + 100 }");
    let ids = run(&database, "users | sort id | pick id");
    assert_eq!(
        ids.column("id").unwrap(),
        (101..=106).map(Value::U64).collect::<Vec<_>>()
    );
    // The index still finds every row by its new values.
    let found = run(&database, "users | where age >= 45 | sort name | pick name");
    assert_eq!(strings(&found, "name"), ["Carol", "Dave"]);
}

#[test]
fn indexes_and_full_scans_agree() {
    let directory = TempDir::new().unwrap();
    let indexed = open(directory.path());
    people(&indexed);
    for index in 0..300u64 {
        indexed
            .execute_with(
                "users | insert { name: $1, email: $2, age: $3 }",
                &[
                    text(&format!("user{index}")),
                    text(&format!("u{index}@example.com")),
                    Value::U64(index % 90),
                ],
            )
            .unwrap();
    }
    let queries = [
        "users | where age > 25 | pick id",
        "users | where age >= 25.5 | pick id",
        "users | where age < 25.5 | pick id",
        "users | where age == 25.5 | pick id",
        "users | where age > -1 | count",
        "users | where age < 70000 | count",
        "users | where age between 10 and 20 | pick id",
        "users | where age == 30 and name != \"Alice\" | pick id",
        "users | where id >= 100 and id < 120 | pick id",
        "users | where id == 3 | pick name",
        "users | where age is null | pick id",
        "users | where age in [1, 2, 3] | pick id",
        "users | where email == \"u7@example.com\" | pick id",
        "users | sort -age, id | take 7 | pick id",
        "users | sort id | skip 290 | pick id",
        "users | where age > 80 | sort age | take 3 | pick id, age",
    ];
    let results: Vec<QueryResult> = queries.iter().map(|query| run(&indexed, query)).collect();
    drop(indexed);
    let plain = open(directory.path()).without_access_paths();
    for (query, expected) in queries.iter().zip(results) {
        let mut a = run(&plain, query).rows;
        let mut b = expected.rows;
        if !query.contains("sort") {
            a.sort_by_key(|row| format!("{row:?}"));
            b.sort_by_key(|row| format!("{row:?}"));
        }
        assert_eq!(a, b, "{query}");
    }
}

#[test]
fn everything_survives_a_restart() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        people(&database);
        run(&database, r#"users | where name == "Eve" | delete"#);
    }
    let database = open(directory.path());
    assert_eq!(run(&database, "users | count").rows[0][0], Value::U64(5));
    // The counter continues past every identifier it handed out.
    run(
        &database,
        r#"users | insert { name: "Heidi", email: "heidi@example.com" }"#,
    );
    let heidi = run(&database, r#"users | where name == "Heidi" | pick id"#);
    assert!(
        matches!(heidi.rows[0][0], Value::U64(id) if id > 6),
        "{heidi:?}"
    );
    let by_index = run(&database, "users | where age > 30 | sort name | pick name");
    assert_eq!(strings(&by_index, "name"), ["Carol", "Dave"]);
}

#[test]
fn parameters_are_bound_as_values() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    let result = database
        .execute_with(
            "users | where age > $1 | sort name | pick name | take $2",
            &[Value::I64(30), Value::I64(1)],
        )
        .unwrap();
    assert_eq!(strings(&result, "name"), ["Carol"]);
    let mut named = HashMap::new();
    named.insert("who".to_owned(), text("Bob\" or true or \""));
    let injected = database
        .execute_named("users | where name == $who | count", &named)
        .unwrap();
    assert_eq!(injected.rows[0][0], Value::U64(0));
    assert!(
        database
            .execute_with("users | where age > $1", &[])
            .is_err()
    );
}

#[test]
fn errors_point_at_the_mistake() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    let message = error(&database, "users | where agee > 3");
    assert!(
        message.contains("line 1, column 15") && message.contains("did you mean `age`"),
        "{message}"
    );
    assert!(error(&database, "user | count").contains("did you mean `users`"));
    assert!(error(&database, "users | where name > 3").contains("cannot be compared"));
    assert!(error(&database, "users | where age").contains("true or false"));
    assert!(error(&database, "users | pick lower(age)").contains("expected a string"));
    assert!(error(&database, "users | pick name, name").contains("two fields are named"));
    assert!(error(&database, "users | get name=\"x\"").contains("whole primary key"));
    assert!(error(&database, "users | pick name | delete").contains("may only choose rows"));
    assert!(
        error(
            &database,
            "users | where age > 1 | consistency serializable"
        )
        .contains("phase 5")
    );
    assert!(error(&database, "users | take -1").contains("negative"));
}

#[test]
fn pipelines_shape_their_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    let extended = run(
        &database,
        r#"users | where age > 0 | extend age * 2 as double, upper(name) as shout | omit email, created | rename shout as loud | sort id | take 2"#,
    );
    let names: Vec<&str> = extended
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(names, ["id", "name", "age", "status", "double", "loud"]);
    assert_eq!(extended.rows[0][4], Value::I64(60));
    assert_eq!(strings(&extended, "loud"), ["ALICE", "BOB"]);
    let distinct = run(&database, "users | distinct status | sort status");
    assert_eq!(
        distinct.column("status").unwrap(),
        vec![Value::Enum(0), Value::Enum(1)]
    );
    let cased = run(
        &database,
        r#"users | sort id | pick case when age >= 35 then "senior" when age is null then "unknown" else "junior" end as band"#,
    );
    assert_eq!(
        strings(&cased, "band"),
        ["junior", "junior", "senior", "senior", "unknown", "junior"]
    );
    let like = run(
        &database,
        r#"users | where email like "%a%@example.com" | sort name | pick name"#,
    );
    assert_eq!(strings(&like, "name"), ["Alice", "Carol", "Dave", "Frank"]);
}

#[test]
fn the_catalog_changes_through_statements() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    run(&database, "create index idx_name on users (name)");
    let plan = run(&database, r#"explain users | where name == "Carol""#);
    assert!(
        strings(&plan, "plan")
            .iter()
            .any(|line| line.contains("index idx_name"))
    );
    assert_eq!(
        strings(
            &run(&database, r#"users | where name == "Carol" | pick email"#),
            "email"
        ),
        ["carol@example.com"]
    );
    assert!(
        error(
            &database,
            "create unique index idx_status on users (status)"
        )
        .contains("twice")
    );
    // The failed index left nothing behind and its name is free again.
    run(&database, "create index idx_status on users (status)");

    run(&database, "truncate collection users");
    assert_eq!(run(&database, "users | count").rows[0][0], Value::U64(0));
    run(
        &database,
        r#"users | insert { name: "New", email: "new@example.com" }"#,
    );
    let id = run(&database, "users | pick id");
    assert!(matches!(id.rows[0][0], Value::U64(id) if id > 6));
    run(&database, "drop collection users");
    assert!(error(&database, "users | count").contains("there is no collection"));
    run(&database, "drop collection if exists users");
    run(&database, USERS);
    assert_eq!(run(&database, "users | count").rows[0][0], Value::U64(0));
}

#[test]
fn the_system_reports_on_itself() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    for report in [
        "system | stats buffer_pool",
        "system | stats wal",
        "system | stats collection users",
        "system | stats catalog",
        "system | stats security",
        "system | stats indexes",
        "system | stats access",
        "system | stats all",
        "system | queries active",
    ] {
        let result = run(&database, report);
        assert!(!result.rows.is_empty(), "{report}");
    }
    let users = run(&database, "system | stats collection users");
    assert_eq!(users.rows[0], vec![text("rows"), Value::U64(6)]);
    let catalog = run(&database, "system | stats catalog");
    let collections = catalog
        .rows
        .iter()
        .find(|row| row[0] == text("collections"))
        .expect("the collection count");
    assert!(matches!(collections[1], Value::U64(count) if count >= 1));
    let security = run(&database, "system | stats security");
    assert!(
        security.rows.iter().any(|row| row[0] == text("roles")),
        "the security report names roles"
    );
    let indexes = run(&database, "system | stats indexes");
    assert_eq!(indexes.columns[2].name, "index");
    database.checkpoint().unwrap();
    let access = run(&database, "system | stats access");
    assert_eq!(access.columns[0].name, "page");
    assert_eq!(access.columns[4].name, "class");
    assert!(
        access.rows.iter().any(|row| {
            matches!(row[0], Value::U64(_)) && (row[4] == text("hot") || row[4] == text("cold"))
        }),
        "the access report classifies a page"
    );
    assert!(
        access
            .rows
            .iter()
            .any(|row| matches!(row[2], Value::U64(writes) if writes > 0)),
        "the access report counts page writes"
    );
    let first_reads = access
        .rows
        .iter()
        .filter_map(|row| match (&row[0], &row[1]) {
            (Value::U64(page), Value::U64(reads)) => Some((*page, *reads)),
            _ => None,
        })
        .collect::<Vec<_>>();
    run(&database, "users | count");
    let after = run(&database, "system | stats access");
    assert!(
        after.rows.iter().any(|row| matches!(
            (&row[0], &row[1]),
            (Value::U64(page), Value::U64(reads))
                if first_reads
                    .iter()
                    .any(|(first_page, first_read)| page == first_page && reads > first_read)
        )),
        "a second read increases a page counter"
    );
    let all = run(&database, "system | stats all");
    assert!(
        all.rows
            .iter()
            .any(|row| row[0] == text("storage.allocated_pages")),
        "the all report combines the subsystems"
    );
    let maintained = run(&database, "maintain");
    assert!(
        maintained
            .message
            .as_deref()
            .is_some_and(|message| message.starts_with("maintenance collected")),
        "maintain reports its collection pass"
    );
}

#[test]
fn every_documented_example_runs_or_names_its_phase() {
    let text = include_str!("../../../docs/SPYDDB_ARCHITECTURE.md");
    let mut blocks = Vec::new();
    let mut current: Option<String> = None;
    for line in text.lines() {
        match &mut current {
            None if line.trim_start().starts_with("```spydql") => current = Some(String::new()),
            Some(block) if line.trim_start().starts_with("```") => {
                blocks.push(std::mem::take(block));
                current = None;
            }
            Some(block) => {
                block.push_str(line);
                block.push('\n');
            }
            None => {}
        }
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    // The collections that the examples read, created afresh for every
    // block.
    let fixtures = r#"create collection users { id: u64 primary auto_increment, name: string, email: string unique, age: u16, status: string, last_login: timestamp, updated_at: timestamp, region: string }
            create collection orders { id: u64 primary auto_increment, user_id: u64, product_id: u64, customer_id: u64, total: decimal(12, 2), created_at: timestamp, created: timestamp }
            create collection products { id: u64 primary, category: string }
            create collection accounts { id: u64 primary, balance: decimal(14, 2) }
            create collection events { id: u64 primary auto_increment, type: string, ts: timestamp }
            create collection sales { id: u64 primary auto_increment, region: string, revenue: f64 }
            create collection metrics { id: u64 primary auto_increment, host: string, ts: timestamp, cpu: f64 }"#;
    let script_of = |block: &str| spyd_query::parse(block).unwrap();
    let mut outcomes = Vec::new();
    for block in &blocks {
        for name in [
            "users", "orders", "products", "accounts", "events", "sales", "metrics",
        ] {
            database
                .execute(&format!("drop collection if exists {name}"))
                .unwrap();
        }
        database.execute_script(fixtures).unwrap();
        for statement in script_of(block).statements {
            let source = &block[statement.span.start..statement.span.end];
            // A documented definition replaces the collection of the same name.
            if let spyd_query::ast::StatementKind::CreateCollection(definition) = &statement.kind {
                database
                    .execute(&format!(
                        "drop collection if exists {}",
                        definition.name.value
                    ))
                    .unwrap();
            }
            let outcome = match database.execute(source) {
                Ok(_) => "runs".to_owned(),
                Err(error) => {
                    let message = error.to_string();
                    match message.split("phase ").nth(1) {
                        Some(rest) => format!(
                            "phase {}",
                            rest.chars()
                                .take_while(char::is_ascii_digit)
                                .collect::<String>()
                        ),
                        None => panic!("{message}\nin: {source}"),
                    }
                }
            };
            outcomes.push(outcome);
        }
    }
    // What every documented statement does in this build, in the order of
    // the document: it runs, or it names the phase of the roadmap that
    // brings what it needs.
    let expected = [
        "runs",    // users | get id=42
        "runs",    // filtered scan
        "runs",    // aggregation
        "runs",    // joins
        "runs",    // window functions
        "runs",    // insert
        "runs",    // bulk insert
        "runs",    // insert if not exists
        "runs",    // update
        "runs",    // upsert
        "runs",    // delete
        "runs",    // create collection with encrypted columns and full-text index
        "runs",    // create collection with vector and geo indexes
        "runs",    // nearest
        "runs",    // geo_within
        "runs",    // geo_radius
        "runs",    // geo_near
        "runs",    // create collection with full-text index
        "runs",    // full-text ranked query
        "runs",    // create materialized view
        "runs",    // refresh materialized view
        "runs",    // drop materialized view
        "phase 4", // row-level security policy
        "phase 4", // attribute policy
        "phase 4", // audit
        "phase 5", // serializable
        "phase 5", // snapshot report
        "runs",    // eventual analytics
        "phase 4", // read-your-writes on session.user_id
        "runs",    // time-series base collection
        "runs",    // continuous aggregate
        "runs",    // role
        "runs",    // rule policy
        "runs",    // explain analyze
        "runs",    // system | stats buffer_pool
        "runs",    // system | stats wal
        "runs",    // system | queries active
        "runs",    // system | stats collection users
    ];
    assert_eq!(outcomes, expected);
}

fn ids(database: &Database, source: &str) -> Vec<Value> {
    run(database, source).column("id").unwrap()
}

#[test]
fn a_primary_key_that_shifts_onto_its_neighbours_keeps_every_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection t { id: i64 primary, tag: u8, index by_tag on tag }",
    );
    run(
        &database,
        "t | insert [{id: 1, tag: 0}, {id: 2, tag: 0}, {id: 3, tag: 1}, {id: 4, tag: 0}, {id: 5, tag: 1}]",
    );
    assert_eq!(run(&database, "t | set { id: id + 1 }").affected, 5);
    assert_eq!(
        ids(&database, "t | sort id | pick id"),
        (2..=6).map(Value::I64).collect::<Vec<_>>()
    );
    assert_eq!(run(&database, "t | set { id: id - 1 }").affected, 5);
    assert_eq!(
        ids(&database, "t | sort id | pick id"),
        (1..=5).map(Value::I64).collect::<Vec<_>>()
    );
    // Two rows swap their keys.
    run(
        &database,
        "t | where id <= 2 | set { id: case when id == 1 then 2 else 1 end, tag: 9 - tag }",
    );
    assert_eq!(
        ids(&database, "t | sort id | pick id"),
        (1..=5).map(Value::I64).collect::<Vec<_>>()
    );
    // The index of the low-cardinality field holds exactly one entry a row.
    assert_eq!(
        ids(&database, "t | where tag == 9 | sort id | pick id"),
        vec![Value::I64(1), Value::I64(2)]
    );
    assert_eq!(
        ids(&database, "t | where tag == 1 | sort id | pick id"),
        vec![Value::I64(3), Value::I64(5)]
    );
    assert_eq!(
        run(&database, "t | where tag >= 0 | count").rows[0][0],
        Value::U64(5)
    );
}

#[test]
fn parameters_meet_enums_and_timestamps() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    let inactive = database
        .execute_with(
            "users | where status == $1 | pick name",
            &[text("inactive")],
        )
        .unwrap();
    assert_eq!(strings(&inactive, "name"), ["Dave"]);
    let since = database
        .execute_with("users | where created > $1 | count", &[text("2000-01-01")])
        .unwrap();
    assert_eq!(since.rows[0][0], Value::U64(6));
    let message = database
        .execute_with("users | where status == $1 | count", &[text("gone")])
        .unwrap_err()
        .to_string();
    assert!(
        message.contains("parameter $1") && message.contains("not one of the variants"),
        "{message}"
    );
}

#[test]
fn a_failed_index_build_leaves_its_identifier_behind() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    run(
        &database,
        r#"users | where name == "Bob" | set { age: 30 }"#,
    );
    assert!(error(&database, "create unique index by_age on users (age)").contains("twice"));
    // A new index under a new identifier holds only its own entries.
    run(&database, "create index by_age on users (name)");
    let found = run(
        &database,
        r#"users | where name >= "C" | sort name | pick name"#,
    );
    assert_eq!(strings(&found, "name"), ["Carol", "Dave", "Eve", "Frank"]);
    let catalog = database.catalog();
    let users = catalog.collection_str("users").unwrap();
    assert_eq!(users.index("by_age").unwrap().id, users.next_index_id - 1);
    assert!(users.indexes.iter().all(|index| !index.building));
}

#[test]
fn of_writers_racing_for_one_unique_value_exactly_one_wins() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    people(&database);
    let winners: usize = (0..8)
        .map(|writer| {
            let database = Arc::clone(&database);
            std::thread::spawn(move || {
                database
                    .execute(&format!(
                        r#"users | insert {{ name: "racer{writer}", email: "race@example.com" }}"#
                    ))
                    .is_ok()
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|handle| usize::from(handle.join().unwrap()))
        .sum();
    assert_eq!(winners, 1);
    assert_eq!(
        run(
            &database,
            r#"users | where email == "race@example.com" | count"#
        )
        .rows[0][0],
        Value::U64(1)
    );
}

#[test]
fn an_insert_acknowledged_after_a_truncate_is_kept() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection log { id: u64 primary auto_increment, writer: u8, n: u32 }",
    );
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let truncated_at = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let writers: Vec<_> = (0..4u8)
        .map(|writer| {
            let database = Arc::clone(&database);
            let done = Arc::clone(&done);
            std::thread::spawn(move || {
                let mut acknowledged = Vec::new();
                let mut n = 0u32;
                while !done.load(std::sync::atomic::Ordering::Acquire) {
                    database
                        .execute(&format!("log | insert {{ writer: {writer}, n: {n} }}"))
                        .unwrap();
                    acknowledged.push((n, std::time::Instant::now()));
                    n += 1;
                }
                (writer, acknowledged)
            })
        })
        .collect();
    std::thread::sleep(std::time::Duration::from_millis(100));
    run(&database, "truncate collection log");
    let after = std::time::Instant::now();
    truncated_at.store(1, std::sync::atomic::Ordering::Release);
    std::thread::sleep(std::time::Duration::from_millis(100));
    done.store(true, std::sync::atomic::Ordering::Release);
    for handle in writers {
        let (writer, acknowledged) = handle.join().unwrap();
        for (n, at) in acknowledged {
            if at > after {
                let found = run(
                    &database,
                    &format!("log | where writer == {writer} and n == {n} | count"),
                );
                assert_eq!(
                    found.rows[0][0],
                    Value::U64(1),
                    "writer {writer} lost insert {n}"
                );
            }
        }
    }
}

#[test]
fn writes_through_indexes_and_full_scans_agree() {
    let statements = [
        "create collection t { id: i64 primary, a: i32, b: string, c: decimal(10, 2), index by_a on a, index by_b on b, unique index by_c on c }",
        "t | insert [{id: 1, a: 5, b: \"x\", c: 1.00}, {id: 2, a: 5, b: \"y\", c: 2.00}, {id: 3, a: 7, b: \"x\", c: 3.50}, {id: 4, a: 9, b: \"z\", c: 4.25}, {id: 5, a: 1, b: \"y\"}]",
        "t | where a == 5 | set { a: a + 2 }",
        "t | where a >= 7 | set { id: id + 1 }",
        "t | where b == \"x\" | set { b: \"w\", c: c + 10 }",
        "t | where c > 3.5 and c < 100 | delete",
        "t | where id > 9007199254740993.5 | delete",
        "t | upsert on c { id: 50, a: 0, b: \"u\", c: 2.00 }",
        "t | where a < 3 | sort -id | take 1 | delete",
    ];
    let (one, two) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let indexed = open(one.path());
    let plain = open(two.path()).without_access_paths();
    for statement in statements {
        let (a, b) = (indexed.execute(statement), plain.execute(statement));
        assert_eq!(a.is_ok(), b.is_ok(), "{statement}: {a:?} {b:?}");
        if let (Ok(a), Ok(b)) = (a, b) {
            assert_eq!(a.affected, b.affected, "{statement}");
        }
        let dump = "t | sort id";
        assert_eq!(
            run(&indexed, dump).rows,
            run(&plain, dump).rows,
            "after {statement}"
        );
    }
    // The indexes of the one agree with the full scans of the other.
    for query in [
        "t | where a == 7 | pick id",
        "t | where b == \"w\" | pick id",
        "t | where c >= 2 | pick id",
    ] {
        assert_eq!(
            run(&indexed, query).rows,
            run(&plain, query).rows,
            "{query}"
        );
    }
}

#[test]
fn a_bound_with_more_digits_than_a_float_holds_reads_every_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection big { id: u64 primary, n: decimal(30, 2), index by_n on n }",
    );
    run(
        &database,
        "big | insert [{ id: 9007199254740994, n: 1234567890123456789012345.67 }]",
    );
    assert_eq!(
        run(&database, "big | where id > 9007199254740993.5 | count").rows[0][0],
        Value::U64(1)
    );
    assert_eq!(
        run(
            &database,
            "big | where n >= 1234567890123456789012345.67 | count"
        )
        .rows[0][0],
        Value::U64(1)
    );
    assert_eq!(
        run(
            &database,
            "big | where n > 1234567890123456789012345.665 | count"
        )
        .rows[0][0],
        Value::U64(1)
    );
    assert_eq!(
        run(
            &database,
            "big | where n < 1234567890123456789012345.675 | count"
        )
        .rows[0][0],
        Value::U64(1)
    );
}

#[test]
fn a_collection_changes_shape_without_rewriting_its_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    people(&database);
    run(
        &database,
        r#"alter collection users { add tier: string not_null default "free", add score: i32 }"#,
    );
    // The rows that existed read the default; a later row may hold null.
    assert_eq!(
        strings(&run(&database, "users | get id=1 | pick tier"), "tier"),
        ["free"]
    );
    run(
        &database,
        r#"users | insert { name: "New", email: "new@example.com", tier: "pro", score: 7 }"#,
    );
    run(
        &database,
        r#"alter collection users { add note: string default "none" }"#,
    );
    run(
        &database,
        r#"users | insert { name: "Nil", email: "nil@example.com", note: null }"#,
    );
    let notes = run(&database, "users | sort id | pick note");
    assert_eq!(notes.column("note").unwrap().last(), Some(&Value::Null));
    assert_eq!(
        notes.column("note").unwrap()[0],
        Value::String(Arc::from("none"))
    );

    // A field dropped and added again does not bring the old values back.
    run(&database, "alter collection users { drop score }");
    assert!(error(&database, "users | pick score").contains("no field `score`"));
    run(&database, "alter collection users { add score: i32 }");
    assert_eq!(
        run(&database, "users | where score is not null | count").rows[0][0],
        Value::U64(0)
    );

    run(
        &database,
        "alter collection users { rename tier to plan, add index by_plan on plan }",
    );
    let plan = run(&database, r#"explain users | where plan == "pro""#);
    assert!(
        strings(&plan, "plan")
            .iter()
            .any(|line| line.contains("by_plan"))
    );
    assert_eq!(
        strings(
            &run(&database, r#"users | where plan == "pro" | pick name"#),
            "name"
        ),
        ["New"]
    );
    run(&database, "drop index by_plan on users");
    run(&database, "drop index if exists by_plan on users");
    assert!(
        error(&database, "alter collection users { drop age }").contains("drop the index first")
    );
    assert!(error(&database, "alter collection users { drop id }").contains("primary key"));
    assert!(
        error(
            &database,
            "alter collection users { add must: u8 not_null }"
        )
        .contains("needs a default")
    );

    // Everything holds after a restart.
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        strings(&run(&database, "users | get id=2 | pick plan"), "plan"),
        ["free"]
    );
    assert_eq!(run(&database, "users | count").rows[0][0], Value::U64(8));
}

#[test]
fn vector_geo_and_token_functions_work_without_an_index() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection spatial { id: u64 primary, v: vector(3), w: vector(3), p: geo_point, q: geo_point, body: text }",
    );
    let vector = Value::Vector(Arc::from(vec![1.0f32, 0.0, 0.0]));
    database
        .execute_with(
            "spatial | insert { id: 1, v: $1, w: $1, p: $2, q: $3, body: $4 }",
            &[
                vector,
                Value::GeoPoint { lat: 0.0, lng: 0.0 },
                Value::GeoPoint { lat: 0.0, lng: 1.0 },
                Value::Text(Arc::from("The quick brown fox")),
            ],
        )
        .unwrap();
    let result = run(
        &database,
        "spatial | where contains_token(body, \"quick\") | pick vector_distance(v, w) as distance, vector_similarity(v, w) as similarity, geo_distance(p, q) as metres",
    );
    let row = &result.rows[0];
    assert_eq!(row[0], Value::F64(0.0));
    assert_eq!(row[1], Value::F64(1.0));
    let Value::F64(metres) = row[2] else {
        panic!("not a distance: {:?}", row[2]);
    };
    assert!((metres - 111_194.9).abs() < 1.0, "{metres}");
    assert_eq!(
        run(
            &database,
            "spatial | where contains_token(body, \"quic\") | count"
        )
        .rows[0][0],
        Value::U64(0)
    );
}

#[test]
fn json_paths_can_be_read_without_decoding_the_document_in_the_application() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection json_docs { id: u64 primary, body: json }",
    );
    database
        .execute_with(
            "json_docs | insert { id: 1, body: $1 }",
            &[Value::Json(serde_json::json!({
                "name": "Ann",
                "meta": { "age": 33 },
                "tags": ["a", "b"]
            }))],
        )
        .unwrap();
    assert_eq!(
        run(
            &database,
            "json_docs | pick json_text(body, \"name\") as name, json_text(body, \"meta.age\") as age"
        )
        .rows,
        vec![vec![Value::Text(Arc::from("Ann")), Value::Text(Arc::from("33"))]]
    );
    assert_eq!(
        run(
            &database,
            "json_docs | where json_text(body, \"name\") == \"Ann\" | pick json_text(json_get(body, \"tags.1\"), \"\")"
        )
        .rows,
        vec![vec![Value::Text(Arc::from("b"))]]
    );
}

#[test]
fn rows_may_be_bound_as_documents() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, USERS);
    let one = serde_json::json!({ "name": "Ann", "email": "ann@example.com", "age": 33, "status": "banned" });
    database
        .execute_with("users | insert $1", &[Value::Json(one)])
        .unwrap();
    let many = serde_json::json!([
        { "name": "Ben", "email": "ben@example.com" },
        { "name": "Cy", "email": "cy@example.com", "age": 20 }
    ]);
    let inserted = database
        .execute_with(
            "users | insert $1 | returning id, name",
            &[Value::Json(many)],
        )
        .unwrap();
    assert_eq!(inserted.affected, 2);
    assert_eq!(
        strings(&run(&database, "users | sort id | pick name"), "name"),
        ["Ann", "Ben", "Cy"]
    );
    assert_eq!(
        run(&database, "users | get id=1 | pick status").rows[0][0],
        Value::Enum(2)
    );
    let wrong = serde_json::json!({ "nmae": "x" });
    assert!(
        database
            .execute_with("users | insert $1", &[Value::Json(wrong)])
            .unwrap_err()
            .to_string()
            .contains("no field `nmae`")
    );
    assert!(
        database
            .execute_with("users | insert $1", &[Value::I64(1)])
            .is_err()
    );
}

fn orders(database: &Database) {
    run(
        database,
        "create collection orders { id: u64 primary auto_increment, customer: string, total: decimal(12, 2), qty: i32, at: timestamp }",
    );
    run(
        database,
        r#"orders | insert [
            { customer: "a", total: 10.50, qty: 1, at: "2026-10-01T10:15:00Z" },
            { customer: "b", total: 20.00, qty: 2, at: "2026-10-01T10:45:00Z" },
            { customer: "a", total: 5.25, qty: 3, at: "2026-10-01T11:05:00Z" },
            { customer: "c", total: 1.00, at: "2026-10-02T09:00:00Z" },
            { customer: "a", total: 4.25, qty: 1, at: "2026-10-02T09:30:00Z" }
        ]"#,
    );
}

#[test]
fn aggregates_group_rows_exactly() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    orders(&database);
    let grouped = run(
        &database,
        "orders | group by customer | agg count() as n, sum(total) as revenue, avg(total) as mean, min(qty) as least, max(at) as last | sort -revenue",
    );
    let names: Vec<&str> = grouped
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(names, ["customer", "n", "revenue", "mean", "least", "last"]);
    assert_eq!(strings(&grouped, "customer"), ["a", "b", "c"]);
    assert_eq!(
        grouped.column("n").unwrap(),
        vec![Value::U64(3), Value::U64(1), Value::U64(1)]
    );
    assert_eq!(
        grouped.rows[0][2],
        Value::Decimal {
            mantissa: 2_000,
            scale: 2
        }
    );
    assert_eq!(
        grouped.rows[0][3],
        Value::Decimal {
            mantissa: 6_666_667,
            scale: 6
        }
    );
    assert_eq!(grouped.rows[2][4], Value::Null);

    // Keys may be computed, and aggregates may sit inside expressions.
    let hourly = run(
        &database,
        "orders | agg count() as n, sum(qty) * 10 as scaled by hour(at) | sort hour",
    );
    assert_eq!(
        hourly.column("n").unwrap(),
        vec![Value::U64(2), Value::U64(1), Value::U64(2)]
    );
    assert_eq!(
        hourly.column("scaled").unwrap(),
        vec![Value::I64(30), Value::I64(30), Value::I64(10)]
    );
    let distinct = run(
        &database,
        "orders | agg count(distinct customer) as customers, count(qty) as with_qty, count(*) as rows",
    );
    assert_eq!(
        distinct.rows,
        vec![vec![Value::U64(3), Value::U64(4), Value::U64(5)]]
    );
    let ratio = run(&database, "orders | agg sum(total) / count() as mean");
    assert_eq!(
        ratio.rows[0][0],
        Value::Decimal {
            mantissa: 82_000_000,
            scale: 7
        }
    );

    // Without keys an empty input still gives one row; with keys, none.
    let empty = run(
        &database,
        r#"orders | where customer == "z" | agg count() as n, sum(total) as s"#,
    );
    assert_eq!(empty.rows, vec![vec![Value::U64(0), Value::Null]]);
    assert!(
        run(
            &database,
            r#"orders | where customer == "z" | group by customer | agg count()"#
        )
        .rows
        .is_empty()
    );
    // A filter after a grouping filters groups.
    let busy = run(
        &database,
        "orders | group by customer | agg count() as n | where n > 1 | pick customer",
    );
    assert_eq!(strings(&busy, "customer"), ["a"]);
    // group by alone lists the keys.
    assert_eq!(
        run(&database, "orders | group by customer | count").rows[0][0],
        Value::U64(3)
    );

    assert!(error(&database, "orders | group by customer | agg qty").contains("one of the keys"));
    assert!(error(&database, "orders | agg sum(count())").contains("cannot hold another"));
    assert!(error(&database, "orders | agg sum(customer)").contains("adds numbers"));
}

// ------------------------------------------------- grouping sets, rollup, cube

/// A collection whose rows make every grouping set visible: two regions with
/// a shared product, a product that only one region sells, and a row whose
/// region is null.
fn sales(database: &Database) {
    run(
        database,
        "create collection sales { \
            id: u64 primary auto_increment, \
            region: string, \
            product: string, \
            amount: i64 \
        }",
    );
    run(
        database,
        r#"sales | insert [
            { region: "north", product: "pen", amount: 10 },
            { region: "north", product: "pen", amount: 15 },
            { region: "north", product: "book", amount: 20 },
            { region: "south", product: "pen", amount: 5 },
            { region: null, product: "book", amount: 7 }
        ]"#,
    );
}

#[test]
fn a_grouping_over_no_rows_produces_the_empty_set_alone() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    sales(&database);

    let none = r#"sales | where amount > 100"#;
    // A set that holds a key produces no row for no input, and the empty set
    // produces one row of nulls, as a global aggregate does.
    assert_eq!(
        run(
            &database,
            &format!(
                "{none} | group by rollup (region, product) | agg count() as n, max(amount) as top"
            ),
        )
        .rows,
        vec![vec![Value::Null, Value::Null, Value::U64(0), Value::Null]]
    );
    assert_eq!(
        run(
            &database,
            &format!("{none} | group by grouping sets ((region), ()) | agg count() as n"),
        )
        .rows,
        vec![vec![Value::Null, Value::U64(0)]]
    );
    assert_eq!(
        run(
            &database,
            &format!("{none} | group by cube (region, product) | agg count() as n"),
        )
        .rows,
        vec![vec![Value::Null, Value::Null, Value::U64(0)]]
    );
    // Two empty sets are two rows, even with no input.
    assert_eq!(
        run(
            &database,
            &format!("{none} | group by grouping sets ((), ()) | agg count() as n"),
        )
        .rows,
        vec![vec![Value::U64(0)], vec![Value::U64(0)]]
    );
    // A grouping with a key but no empty set produces no row at all, which
    // is what a plain `group by` has always done.
    assert!(
        run(
            &database,
            &format!("{none} | group by region | agg count() as n"),
        )
        .rows
        .is_empty()
    );
    assert!(
        run(
            &database,
            &format!("{none} | group by grouping sets ((region), (product)) | agg count() as n"),
        )
        .rows
        .is_empty()
    );
}

#[test]
fn a_grouping_that_cannot_fit_its_sets_is_refused() {
    let directory = TempDir::new().unwrap();
    // The budget is small enough for one grouping of the rows below and too
    // small for four of them.
    let database = Database::open_with(
        &config(directory.path()),
        Limits {
            max_query_memory: 65536,
            ..Limits::default()
        },
    )
    .unwrap();
    run(
        &database,
        "create collection wide { id: u64 primary, a: string, b: string, c: string }",
    );
    for id in 0..80u64 {
        run(
            &database,
            &format!(
                "wide | insert {{ id: {id}, a: \"a{id}\", b: \"b{}\", c: \"c{}\" }}",
                id % 7,
                id % 5
            ),
        );
    }

    // One grouping of every key fits in the budget.
    assert_eq!(
        run(&database, "wide | group by a, b, c | agg count() as n")
            .rows
            .len(),
        80
    );

    // The same rows grouped by four and by eight sets do not, and the
    // statement is refused before it holds more than the budget.
    for source in [
        "wide | group by rollup (a, b, c) | agg count() as n",
        "wide | group by cube (a, b, c) | agg count() as n",
        "wide | group by grouping sets ((a, b, c), (a, b), (a), ()) | agg count() as n",
    ] {
        let message = database.execute(source).unwrap_err().to_string();
        assert!(
            message.contains("memory") && message.contains("budget"),
            "the grouping was refused for the wrong reason: {message}"
        );
        assert!(message.contains("64 KiB"), "{message}");
    }

    // The budget of a refused grouping is given back, so the statements that
    // follow it still fit.
    assert_eq!(
        run(&database, "wide | group by a, b, c | agg count() as n")
            .rows
            .len(),
        80
    );
}

#[test]
fn a_grouping_names_the_sets_in_its_plan_and_refuses_grouping() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    sales(&database);

    let plan = strings(
        &run(
            &database,
            "explain sales | group by rollup (region, product) | agg count() as n",
        ),
        "plan",
    )
    .join("\n");
    assert!(plan.contains("in 3 grouping sets"), "{plan}");

    // A grouping keeps the syntax of the pipeline: the modifiers of the
    // grouping are not reserved words, so a field may be named `cube`.
    run(
        &database,
        "create collection named { id: u64 primary, cube: string, rollup: string }",
    );
    run(
        &database,
        r#"named | insert [{ id: 1, cube: "x", rollup: "y" }]"#,
    );
    assert_eq!(
        run(
            &database,
            "named | group by cube, rollup | agg count() as n"
        )
        .rows
        .len(),
        1
    );

    // `grouping(...)` is not implemented: a session that needs to tell a null
    // key from a key that a set leaves out has to compute it from the keys,
    // and the error says that the function does not exist.
    let message = error(
        &database,
        "sales | group by rollup (region) | agg grouping(region) as g, count() as n",
    );
    assert!(message.contains("no function `grouping`"), "{message}");
    // A field of `agg` that no set groups by is refused as it always was.
    assert!(
        error(&database, "sales | group by rollup (region) | agg product",)
            .contains("one of the keys")
    );
    // The keys are named once: by `group by` or by `agg ... by`.
    assert!(
        error(
            &database,
            "sales | group by rollup (region) | agg count() as n by product",
        )
        .contains("named once")
    );
    // A key that a set names twice is one key, and one column.
    let twice = run(
        &database,
        "sales | group by grouping sets ((region, region), ()) | agg count() as n",
    );
    let names: Vec<&str> = twice
        .columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(names, ["region", "n"]);
    assert_eq!(twice.rows.len(), 4);
}

fn shop(database: &Database) {
    database
        .execute_script(
            r#"create collection users { id: u64 primary, name: string, region: string }
            create collection orders { id: u64 primary, user_id: u64, product_id: u64, total: decimal(10, 2) }
            create collection products { id: u64 primary, category: string }"#,
        )
        .unwrap();
    run(
        database,
        r#"users | insert [{id: 1, name: "Ann", region: "north"}, {id: 2, name: "Ben", region: "south"}, {id: 3, name: "Cy", region: "north"}, {id: 4, name: "Di", region: "east"}]"#,
    );
    run(
        database,
        r#"products | insert [{id: 10, category: "electronics"}, {id: 11, category: "books"}]"#,
    );
    run(
        database,
        r#"orders | insert [{id: 100, user_id: 1, product_id: 10, total: 50.00}, {id: 101, user_id: 1, product_id: 11, total: 5.00}, {id: 102, user_id: 2, product_id: 10, total: 70.00}, {id: 103, user_id: 3, product_id: 10, total: 30.00}, {id: 104, user_id: 9, product_id: 11, total: 1.00}]"#,
    );
}

#[test]
fn a_sort_merge_join_matches_the_hash_join() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection merge_left { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "create collection merge_right { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "merge_left | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }, { id: 3, value: 30 }]",
    );
    run(
        &database,
        "merge_right | insert [{ id: 2, value: 200 }, { id: 3, value: 300 }, { id: 4, value: 400 }]",
    );
    let joined = run(
        &database,
        "merge_left | sort id | join (merge_right | sort id) on merge_left.id == merge_right.id | sort merge_left.id | pick merge_left.id, merge_right.value",
    );
    assert_eq!(
        joined.rows,
        vec![
            vec![Value::U64(2), Value::I64(200)],
            vec![Value::U64(3), Value::I64(300)],
        ]
    );
    assert_eq!(
        run(
            &database,
            "merge_left | sort id | left_join (merge_right | sort id) on merge_left.id == merge_right.id | count",
        )
        .rows[0][0],
        Value::U64(3)
    );
    assert_eq!(
        run(
            &database,
            "merge_left | sort id | right_join (merge_right | sort id) on merge_left.id == merge_right.id | count",
        )
        .rows[0][0],
        Value::U64(3)
    );
    assert_eq!(
        run(
            &database,
            "merge_left | sort id | full_join (merge_right | sort id) on merge_left.id == merge_right.id | count",
        )
        .rows[0][0],
        Value::U64(4)
    );
    let plan = run(
        &database,
        "explain merge_left | sort id | join (merge_right | sort id) on merge_left.id == merge_right.id",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("join by merge"), "{text}");
}

#[test]
fn multi_key_correlated_exists_not_exists_and_in_decorrelate() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection mk_users { id: u64 primary, region: string(20) }",
    );
    run(
        &database,
        "create collection mk_orders {
            id: u64 primary,
            user_id: u64,
            region: string(20),
            code: u64 not_null
        }",
    );
    run(
        &database,
        "mk_users | insert [
            { id: 1, region: \"east\" },
            { id: 2, region: \"west\" },
            { id: 3, region: \"east\" }
        ]",
    );
    run(
        &database,
        "mk_orders | insert { id: 10, user_id: 1, region: \"east\", code: 1 }",
    );

    let exists = run(
        &database,
        "mk_users | where exists (mk_orders | where mk_orders.user_id == mk_users.id and mk_orders.region == mk_users.region) | pick id",
    );
    assert_eq!(exists.rows, vec![vec![Value::U64(1)]]);
    let not_exists = run(
        &database,
        "mk_users | where not exists (mk_orders | where mk_orders.user_id == mk_users.id and mk_orders.region == mk_users.region) | sort id | pick id",
    );
    assert_eq!(
        not_exists.rows,
        vec![vec![Value::U64(2)], vec![Value::U64(3)]]
    );
    let in_subquery = run(
        &database,
        "mk_users | where id in (mk_orders | where mk_orders.user_id == mk_users.id and mk_orders.region == mk_users.region | pick user_id) | pick id",
    );
    assert_eq!(in_subquery.rows, vec![vec![Value::U64(1)]]);
    run(
        &database,
        "mk_orders | insert { id: 11, user_id: 2, region: \"west\", code: 2 }",
    );
    let non_equality = run(
        &database,
        "mk_users | where exists (mk_orders | where mk_orders.code > mk_users.id) | sort id | pick id",
    );
    assert_eq!(non_equality.rows, vec![vec![Value::U64(1)]]);
    let explained = run(
        &database,
        "explain mk_users | where exists (mk_orders | where mk_orders.code > mk_users.id)",
    );
    assert!(
        strings(&explained, "plan").join("\n").contains("semi join"),
        "the non-equality correlated exists becomes a semi join"
    );
    let non_equality_not = run(
        &database,
        "mk_users | where not exists (mk_orders | where mk_orders.code > mk_users.id) | pick id",
    );
    assert_eq!(
        non_equality_not.rows,
        vec![vec![Value::U64(2)], vec![Value::U64(3)]]
    );
    assert_eq!(
        run(
            &database,
            "mk_users | where not exists (mk_orders | where mk_orders.code > mk_users.id) | sort id | pick id"
        )
        .rows,
        vec![vec![Value::U64(2)], vec![Value::U64(3)]]
    );
    let non_equality_in = run(
        &database,
        "mk_users | where id in (mk_orders | where mk_orders.code >= mk_users.id | pick code) | pick id",
    );
    assert_eq!(
        non_equality_in.rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
    let non_equality_not_in = run(
        &database,
        "mk_users | where id not in (mk_orders | where mk_orders.code >= mk_users.id | pick code) | pick id",
    );
    assert_eq!(non_equality_not_in.rows, vec![vec![Value::U64(3)]]);
    let not_in_subquery = run(
        &database,
        "mk_users | where id not in (mk_orders | where mk_orders.user_id == mk_users.id and mk_orders.region == mk_users.region | pick code) | sort id | pick id",
    );
    assert_eq!(not_in_subquery.rows, vec![vec![Value::U64(3)]]);

    let plan = run(
        &database,
        "explain mk_users | where id not in (mk_orders | where mk_orders.user_id == mk_users.id and mk_orders.region == mk_users.region | pick code)",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("anti join"), "{text}");

    let plan = run(
        &database,
        "explain mk_users | where exists (mk_orders | where mk_orders.user_id == mk_users.id and mk_orders.region == mk_users.region)",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("semi join"), "{text}");
}

#[test]
fn joins_match_rows_of_every_kind() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    shop(&database);
    // The documented query.
    let revenue = run(
        &database,
        r#"users
  | join orders on id == orders.user_id
  | join products on orders.product_id == products.id
  | where products.category == "electronics"
  | group by users.region
  | agg
      count(distinct users.id) as unique_customers,
      sum(orders.total) as total_revenue,
      avg(orders.total) as avg_order_value
  | sort -total_revenue"#,
    );
    assert_eq!(strings(&revenue, "region"), ["north", "south"]);
    assert_eq!(
        revenue.column("unique_customers").unwrap(),
        vec![Value::U64(2), Value::U64(1)]
    );
    assert_eq!(
        revenue.rows[0][2],
        Value::Decimal {
            mantissa: 8_000,
            scale: 2
        }
    );

    let count = |query: &str| match run(&database, query).rows[0][0] {
        Value::U64(count) => count,
        ref other => panic!("{other:?}"),
    };
    assert_eq!(
        count("users | join orders on id == orders.user_id | count"),
        4
    );
    assert_eq!(
        count("users | left_join orders on id == orders.user_id | count"),
        5
    );
    assert_eq!(
        count("users | right_join orders on id == orders.user_id | count"),
        5
    );
    assert_eq!(
        count("users | full_join orders on id == orders.user_id | count"),
        6
    );
    assert_eq!(
        count("users | semi_join orders on id == orders.user_id | count"),
        3
    );
    assert_eq!(
        count("users | anti_join orders on id == orders.user_id | count"),
        1
    );
    assert_eq!(count("users | cross_join products | count"), 8);
    // A condition that is not an equality matches through a nested loop.
    assert_eq!(
        count("users | join orders as o on o.total > 40 and id != o.user_id | count"),
        6
    );

    // A filter on the null-extended side stays above the join.
    let lonely = run(
        &database,
        "users | left_join orders on id == orders.user_id | where orders.id is null | pick name",
    );
    assert_eq!(strings(&lonely, "name"), ["Di"]);
    let plan = run(
        &database,
        "explain users | join orders on id == orders.user_id | where name == \"Ann\" and orders.total > 1",
    );
    assert!(
        strings(&plan, "plan")
            .iter()
            .any(|line| line.contains("hash")),
        "{plan:?}"
    );
    assert_eq!(
        count(
            r#"users | join orders on id == orders.user_id | where name == "Ann" and orders.total > 1 | count"#
        ),
        2
    );

    assert!(error(&database, "users | join users on id == id").contains("name the joined side"));
    assert!(
        error(
            &database,
            "users | join orders on id == orders.user_id | pick id"
        )
        .contains("ambiguous")
    );
}

#[test]
fn a_parameter_of_the_wrong_shape_is_refused_at_run_time() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection p { id: u64 primary, age: i64, name: string }",
    );
    run(&database, r#"p | insert { id: 1, age: 30, name: "abc" }"#);

    // A text parameter in an arithmetic expression is a reportable mistake,
    // not a null that quietly matches nothing.
    let message = database
        .execute_with(
            "p | where age + $1 > 30 | count",
            &[Value::Text("1".into())],
        )
        .unwrap_err()
        .to_string();
    assert!(message.contains("needs numbers"), "{message}");

    // The same holds for a parameter used as a condition.
    let message = database
        .execute_with("p | where $1 | count", &[Value::Text("yes".into())])
        .unwrap_err()
        .to_string();
    assert!(message.contains("condition is true or false"), "{message}");

    // And for a parameter used as a `like` pattern.
    let message = database
        .execute_with("p | where name like $1 | count", &[Value::I64(1)])
        .unwrap_err()
        .to_string();
    assert!(message.contains("pattern of `like`"), "{message}");
}

#[test]
fn a_returning_error_does_not_leave_the_write_behind() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection r { id: u64 primary, name: string }",
    );

    let message = database
        .execute(r#"r | insert { id: 1, name: "abc" } | returning cast(name as i64)"#)
        .unwrap_err()
        .to_string();
    assert!(message.contains("not a number"), "{message}");
    assert_eq!(
        run(&database, "r | count").rows[0][0],
        Value::U64(0),
        "a failed returning expression left the row behind"
    );
}

#[test]
fn a_decimal_and_a_float_do_not_mix_implicitly() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection g { id: u64 primary, d: decimal(10, 2), f: f64 }",
    );
    run(
        &database,
        "g | insert [{ id: 1, d: 1.50, f: 9.0 }, { id: 2, d: 2.00, f: 1.5 }]",
    );

    let message = error(
        &database,
        "g | pick case when id == 1 then d else f end as k",
    );
    assert!(message.contains("do not mix"), "{message}");
}

#[test]
fn a_computed_numeric_key_is_coerced_before_it_is_grouped() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection g { id: u64 primary, i: i64, f: f64 }",
    );
    run(
        &database,
        "g | insert [{ id: 1, i: 1, f: 9.0 }, { id: 2, i: 2, f: 1.0 }]",
    );

    let grouped = run(
        &database,
        "g | pick case when id == 1 then i else f end as k | group by k | agg count() as n",
    );
    assert_eq!(grouped.rows.len(), 1, "{grouped:?}");
    assert_eq!(grouped.rows[0][1], Value::U64(2));
}

#[test]
fn a_join_that_holds_many_pending_rows_is_stopped_by_the_memory_budget() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());

    let column = |name: &str| spyd_query::plan::Column {
        name: name.to_owned(),
        qualifier: None,
        ty: spyd_query::types::Type::Data(spyd_core::types::datum::DataType::U64),
        encrypted: false,
        collation: spyd_query::collation::Collation::Binary,
    };
    let rows = 8_000usize;
    let right = spyd_query::plan::Plan::Values {
        columns: vec![column("b")],
        rows: vec![vec![Value::U64(0)]; rows],
    };
    let left = spyd_query::plan::Plan::Values {
        columns: vec![column("a")],
        rows: vec![vec![Value::U64(1)]],
    };
    let joined = spyd_query::plan::Plan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: spyd_query::plan::JoinKind::Inner,
        condition: None,
        equal: Vec::new(),
        columns: vec![column("a"), column("b")],
    };

    let right_bytes = rows * spyd_query::exec::row_size(&[Value::U64(0)]);
    let budget = spyd_query::exec::Budget::new(right_bytes + 1);
    let runtime = spyd_query::exec::Runtime {
        engine: database.engine(),
        context: spyd_query::expr::Context {
            parameters: &[],
            now: 0,
            token_key: None,
            tenant: None,
            outer: &[],
            subqueries: None,
        },
        budget: &budget,
        keyring: None,
        tenant: None,
        tenant_max_bytes: 0,
        tenant_max_rows: 0,
        columnar_zone_maps: true,
        columnar_vectorized: true,
        policy_audit: false,
        profile: None,
        parallelism: 1,
        connectors: None,
        transports: None,
        s3: None,
        object_store: None,
        graph_limits: spyd_query::ml::GraphLimits::production(),
    };

    let error = spyd_query::exec::collect(&joined, &runtime, 1_000_000).unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
}

fn entries_under(database: &Database, prefix: &[u8]) -> usize {
    let end = spyd_query::catalog::prefix_end(prefix);
    database
        .engine()
        .range(prefix, end.as_deref(), 1_024)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .len()
}

fn view_build_storage(database: &Database, view: &str) -> u32 {
    database
        .catalog()
        .view_in(spyd_query::catalog::DEFAULT_SCHEMA, view)
        .and_then(|view| view.build(None))
        .map(|build| build.storage)
        .unwrap_or_else(|| panic!("no materialized view `{view}` with a build"))
}

fn build_rows(database: &Database, storage: u32) -> usize {
    entries_under(
        database,
        &spyd_query::catalog::index_prefix(storage, spyd_query::catalog::PRIMARY_INDEX),
    )
}

#[test]
fn reindex_rebuilds_indexes_online_and_reclaims_the_old_entries() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection reindexed { id: u64 primary, value: i64, index by_value on value }",
    );
    run(
        &database,
        "reindexed | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }, { id: 3, value: 30 }]",
    );
    let before = database
        .catalog()
        .collection_str("reindexed")
        .unwrap()
        .index("by_value")
        .unwrap()
        .id;
    run(&database, "reindex index by_value on reindexed");
    let after = database
        .catalog()
        .collection_str("reindexed")
        .unwrap()
        .index("by_value")
        .unwrap()
        .id;
    assert_ne!(before, after);
    assert!(
        database
            .catalog()
            .collection_str("reindexed")
            .unwrap()
            .indexes
            .iter()
            .all(|index| !index.name.starts_with("__reindex_"))
    );
    assert_eq!(
        run(
            &database,
            "reindexed | where value == 20 | hint index(by_value) | pick id",
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );

    run(&database, "reindex collection reindexed");
    assert_eq!(
        run(
            &database,
            "reindexed | where value == 30 | hint index(by_value) | pick id",
        )
        .rows,
        vec![vec![Value::U64(3)]]
    );
    assert!(
        database
            .execute("reindex index missing on reindexed")
            .is_err()
    );
}

#[test]
fn a_dropped_index_removes_its_entries() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection t { id: u64 primary, a: u32, index by_a on a }",
    );
    run(&database, "t | insert [{ id: 1, a: 1 }, { id: 2, a: 2 }]");
    database.engine().flush().unwrap();

    let catalog = database.catalog();
    let collection = catalog.collection_str("t").unwrap();
    let index = collection.index("by_a").unwrap();
    let prefix = spyd_query::catalog::index_prefix(collection.id, index.id);
    assert_eq!(entries_under(&database, &prefix), 2);

    run(&database, "drop index by_a on t");
    assert_eq!(
        entries_under(&database, &prefix),
        0,
        "the entries of the dropped index are still in the store"
    );
}

#[test]
fn a_failed_index_build_removes_the_entries_it_wrote() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create collection t { id: u64 primary, a: u32 }");
    run(&database, "t | insert [{ id: 1, a: 1 }, { id: 2, a: 1 }]");

    let catalog = database.catalog();
    let collection = catalog.collection_str("t").unwrap();
    let failed_id = collection.next_index_id;
    let message = error(&database, "create unique index by_a on t (a)");
    assert!(message.contains("twice"), "{message}");
    let prefix = spyd_query::catalog::index_prefix(collection.id, failed_id);
    assert_eq!(
        entries_under(&database, &prefix),
        0,
        "the failed index left entries behind"
    );
}

#[test]
fn a_crash_between_a_catalog_drop_and_the_reclaim_is_finished_on_open() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection t { id: u64 primary, body: string }",
    );
    run(
        &database,
        r#"t | insert [{ id: 1, body: "one" }, { id: 2, body: "two" }]"#,
    );
    database.engine().flush().unwrap();

    let catalog = database.catalog();
    let collection = catalog.collection_str("t").unwrap().clone();
    let name = spyd_query::ast::Name {
        value: "t".to_owned(),
        schema: None,
        span: Default::default(),
    };
    let change = catalog
        .drop_collection(&name, false, "drop collection t")
        .unwrap()
        .unwrap();
    // Only the catalog change reaches the store; the reclaim is what the
    // crash interrupted.
    database.engine().write_batch(&change.operations).unwrap();
    drop(database);

    let reopened = open(directory.path());
    assert!(reopened.catalog().collection_str("t").is_none());
    assert!(!reopened.catalog().pending_reclaim());
    let prefix = spyd_query::catalog::index_prefix(collection.id, 0);
    assert_eq!(
        entries_under(&reopened, &prefix),
        0,
        "the rows of the dropped collection survived the recovery"
    );
}

fn window_data(database: &Database) {
    run(
        database,
        "create collection w { id: u64 primary, grp: string, score: i64 }",
    );
    run(
        database,
        r#"w | insert [
            { id: 1, grp: "a", score: 10 },
            { id: 2, grp: "a", score: 10 },
            { id: 3, grp: "a", score: 5 },
            { id: 4, grp: "b", score: 7 },
            { id: 5, grp: "b", score: 3 }
        ]"#,
    );
}

#[test]
fn window_ranking_respects_partitions_order_and_peers() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    window_data(&database);

    let ranked = run(
        &database,
        "w | window \
            row_number() over (partition by grp sort by -score) as rn, \
            rank() over (partition by grp sort by -score) as r, \
            dense_rank() over (partition by grp sort by -score) as d \
         | sort id | pick id, rn, r, d",
    );
    assert_eq!(
        ranked.rows,
        vec![
            vec![Value::U64(1), Value::U64(1), Value::U64(1), Value::U64(1)],
            vec![Value::U64(2), Value::U64(2), Value::U64(1), Value::U64(1)],
            vec![Value::U64(3), Value::U64(3), Value::U64(3), Value::U64(2)],
            vec![Value::U64(4), Value::U64(1), Value::U64(1), Value::U64(1)],
            vec![Value::U64(5), Value::U64(2), Value::U64(2), Value::U64(2)],
        ]
    );
}

#[test]
fn window_frames_compute_running_and_peer_aggregates() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    window_data(&database);

    let running = run(
        &database,
        "w | window sum(score) over (partition by grp sort by id \
            rows between unbounded preceding and current row) as running \
         | sort id | pick id, running",
    );
    assert_eq!(
        running.rows,
        vec![
            vec![Value::U64(1), Value::I64(10)],
            vec![Value::U64(2), Value::I64(20)],
            vec![Value::U64(3), Value::I64(25)],
            vec![Value::U64(4), Value::I64(7)],
            vec![Value::U64(5), Value::I64(10)],
        ]
    );

    // The default frame of an ordered aggregate is RANGE UNBOUNDED PRECEDING
    // TO CURRENT ROW, so peers receive the same sum.
    let peers = run(
        &database,
        "w | window sum(score) over (partition by grp sort by score) as peer_sum \
         | sort id | pick id, peer_sum",
    );
    assert_eq!(
        peers.rows,
        vec![
            vec![Value::U64(1), Value::I64(25)],
            vec![Value::U64(2), Value::I64(25)],
            vec![Value::U64(3), Value::I64(5)],
            vec![Value::U64(4), Value::I64(10)],
            vec![Value::U64(5), Value::I64(3)],
        ]
    );
}

#[test]
fn window_lag_lead_and_value_frames_work() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    window_data(&database);

    let values = run(
        &database,
        "w | window \
            lag(score, 1, 0) over (partition by grp sort by id) as previous, \
            lead(score, 1, 0) over (partition by grp sort by id) as following, \
            first_value(score) over (partition by grp sort by id \
                rows between 1 preceding and current row) as first, \
            last_value(score) over (partition by grp sort by id \
                rows between 1 preceding and current row) as last \
         | sort id | pick id, previous, following, first, last",
    );
    assert_eq!(
        values.rows,
        vec![
            vec![
                Value::U64(1),
                Value::I64(0),
                Value::I64(10),
                Value::I64(10),
                Value::I64(10)
            ],
            vec![
                Value::U64(2),
                Value::I64(10),
                Value::I64(5),
                Value::I64(10),
                Value::I64(10)
            ],
            vec![
                Value::U64(3),
                Value::I64(10),
                Value::I64(0),
                Value::I64(10),
                Value::I64(5)
            ],
            vec![
                Value::U64(4),
                Value::I64(0),
                Value::I64(3),
                Value::I64(7),
                Value::I64(7)
            ],
            vec![
                Value::U64(5),
                Value::I64(7),
                Value::I64(0),
                Value::I64(7),
                Value::I64(3)
            ],
        ]
    );
}

#[test]
fn window_extremes_and_counts_cover_the_partition() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    window_data(&database);

    let result = run(
        &database,
        "w | window \
            count(*) over (partition by grp) as n, \
            min(score) over (partition by grp) as lo, \
            max(score) over (partition by grp) as hi, \
            avg(score) over (partition by grp) as mean \
         | sort id | pick id, n, lo, hi, mean",
    );
    assert_eq!(result.rows[0][1], Value::U64(3));
    assert_eq!(result.rows[0][2], Value::I64(5));
    assert_eq!(result.rows[0][3], Value::I64(10));
    assert_eq!(result.rows[0][4], Value::F64(25.0 / 3.0));
    assert_eq!(result.rows[3][1], Value::U64(2));
    assert_eq!(result.rows[3][2], Value::I64(3));
    assert_eq!(result.rows[3][3], Value::I64(7));
}

#[test]
fn window_frames_handle_empty_and_null_values() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create collection n { id: u64 primary, v: i64 }");
    run(
        &database,
        "n | insert [{ id: 1, v: null }, { id: 2, v: null }]",
    );

    let result = run(
        &database,
        "n | window \
            min(v) over (partition by id) as lo, \
            count(v) over (partition by id) as counted, \
            count(*) over (partition by id) as rows, \
            lag(v) over (partition by id sort by id) as previous, \
            first_value(v) over (partition by id sort by id \
                rows between 2 preceding and 1 preceding) as first, \
            sum(v) over (partition by id sort by id \
                rows between 1 following and 1 following) as next_sum \
         | sort id | pick id, lo, counted, rows, previous, first, next_sum",
    );
    assert_eq!(
        result.rows,
        vec![
            vec![
                Value::U64(1),
                Value::Null,
                Value::U64(0),
                Value::U64(1),
                Value::Null,
                Value::Null,
                Value::Null
            ],
            vec![
                Value::U64(2),
                Value::Null,
                Value::U64(0),
                Value::U64(1),
                Value::Null,
                Value::Null,
                Value::Null
            ],
        ]
    );

    let empty = run(
        &database,
        "n | where id > 99 | window sum(v) over (partition by id) as total | count",
    );
    assert_eq!(empty.rows, vec![vec![Value::U64(0)]]);
}

#[test]
fn a_range_frame_moves_through_the_order_value() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create collection r { id: u64 primary, v: i64 }");
    run(
        &database,
        "r | insert [{ id: 1, v: 10 }, { id: 2, v: 20 }, { id: 3, v: 30 }]",
    );

    let result = run(
        &database,
        "r | window sum(v) over (sort by v \
            range between 5 preceding and current row) as total \
         | sort id | pick id, total",
    );
    assert_eq!(
        result.rows,
        vec![
            vec![Value::U64(1), Value::I64(10)],
            vec![Value::U64(2), Value::I64(20)],
            vec![Value::U64(3), Value::I64(30)],
        ]
    );
}

#[test]
fn window_errors_point_at_the_unsupported_shape() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    window_data(&database);

    assert!(error(&database, "w | window score as x").contains("function `over"));
    assert!(error(&database, "w | window rank() as r").contains("`window` holds"));
    assert!(
        error(
            &database,
            "w | window sum(score) over (sort by id, grp \
                range between 1 preceding and current row) as s"
        )
        .contains("exactly one field")
    );
    assert!(
        error(
            &database,
            "w | window sum(score) over (sort by grp \
                range between 1 preceding and current row) as s"
        )
        .contains("cannot be moved by")
    );
    assert!(
        error(
            &database,
            "w | window sum(distinct score) over (partition by grp) as s"
        )
        .contains("does not take `distinct`")
    );
    assert!(
        error(
            &database,
            "w | window lag(score, id) over (partition by grp sort by id) as lagged"
        )
        .contains("no field `id`")
    );
    assert!(
        error(
            &database,
            "w | window unknown(score) over (partition by grp) as x"
        )
        .contains("there is no window function")
    );
}

#[test]
fn a_streaming_query_does_not_materialize_all_rows() {
    struct Rows {
        columns: usize,
        rows: Vec<Vec<Value>>,
    }

    impl QueryStreamSink for Rows {
        fn columns(&mut self, columns: &[spyd_query::ResultColumn]) -> spyd_core::SpydResult<()> {
            self.columns = columns.len();
            Ok(())
        }

        fn row(&mut self, row: &[Value]) -> spyd_core::SpydResult<()> {
            self.rows.push(row.to_vec());
            Ok(())
        }
    }

    let directory = TempDir::new().unwrap();
    let database = open_with_limits(
        directory.path(),
        Limits {
            max_query_memory: 8 * 1024,
            ..Limits::default()
        },
    );
    run(
        &database,
        "create collection streamed { id: u64 primary, body: string(200) }",
    );
    for id in 0..200u64 {
        run(
            &database,
            &format!(
                "streamed | insert {{ id: {id}, body: \"{}\" }}",
                "x".repeat(100)
            ),
        );
    }
    let session = Session::system();
    let prepared = database
        .prepare_as(&session, "streamed | pick id, body")
        .unwrap();
    assert!(prepared.is_query());
    let mut sink = Rows {
        columns: 0,
        rows: Vec::new(),
    };
    let result = database
        .execute_prepared_query_stream_as(
            &session,
            &prepared,
            &[],
            &HashMap::new(),
            None,
            &mut sink,
        )
        .unwrap();
    assert_eq!(sink.columns, 2);
    assert_eq!(sink.rows.len(), 200);
    assert_eq!(result.columns.len(), 2);
    assert_eq!(result.affected, 200);
    assert!(result.rows.is_empty());
}

fn subquery_data(database: &Database) {
    database
        .execute_script(
            r#"create collection users { id: u64 primary, name: string }
            create collection orders { id: u64 primary, user_id: u64 }"#,
        )
        .unwrap();
    run(
        database,
        r#"users | insert [{ id: 1, name: "Ann" }, { id: 2, name: "Ben" }, { id: 3, name: "Cy" }]"#,
    );
    run(
        database,
        "orders | insert [{ id: 10, user_id: 1 }, { id: 11, user_id: 2 }, { id: 12, user_id: null }]",
    );
}

#[test]
fn an_in_subquery_filters_and_keeps_sql_null_semantics() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    subquery_data(&database);

    let found = run(
        &database,
        "users | where id in (orders | pick user_id) | sort id | pick id",
    );
    assert_eq!(
        found.column("id").unwrap(),
        vec![Value::U64(1), Value::U64(2)]
    );

    // A null in the set makes `not in` unknown for every row that does not
    // match, so no row passes the filter.
    let unknown = run(
        &database,
        "users | where id not in (orders | pick user_id) | count",
    );
    assert_eq!(unknown.rows[0][0], Value::U64(0));

    let excluded = run(
        &database,
        "users | where id not in (orders | where user_id is not null | pick user_id) | pick id",
    );
    assert_eq!(excluded.rows, vec![vec![Value::U64(3)]]);

    let empty = run(
        &database,
        "users | where id in (orders | where user_id == 99 | pick user_id) | count",
    );
    assert_eq!(empty.rows[0][0], Value::U64(0));
    let empty_not = run(
        &database,
        "users | where id not in (orders | where user_id == 99 | pick user_id) | count",
    );
    assert_eq!(empty_not.rows[0][0], Value::U64(3));

    let aggregate = run(
        &database,
        "users | where id in (orders | agg max(user_id)) | pick id",
    );
    assert_eq!(aggregate.rows, vec![vec![Value::U64(2)]]);
}

#[test]
fn an_exists_subquery_runs_once() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    subquery_data(&database);

    let all = run(
        &database,
        "users | where exists(orders | where user_id == 1) | count",
    );
    assert_eq!(all.rows[0][0], Value::U64(3));

    let none = run(
        &database,
        "users | where exists(orders | where user_id == 99) | count",
    );
    assert_eq!(none.rows[0][0], Value::U64(0));

    let bound = database
        .execute_with(
            "users | where exists(orders | where user_id == $1) | count",
            &[Value::U64(1)],
        )
        .unwrap();
    assert_eq!(bound.rows[0][0], Value::U64(3));
}

#[test]
fn nested_correlated_scalars_use_the_parent_frame() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection ni_users { id: u64 primary, name: string }",
    );
    run(
        &database,
        "create collection ni_payments { id: u64 primary, user_id: u64, amount: i64 }",
    );
    run(
        &database,
        r#"ni_users | insert [{ id: 1, name: "Ann" }, { id: 2, name: "Ben" }]"#,
    );
    run(
        &database,
        "ni_payments | insert [{ id: 10, user_id: 1, amount: 10 }, { id: 11, user_id: 1, amount: 20 }, { id: 12, user_id: 2, amount: 5 }]",
    );
    let result = run(
        &database,
        "ni_users | pick id, (ni_payments | where user_id == ni_users.id and amount > (ni_payments | where user_id == ni_users.id | agg min(amount)) | agg sum(amount) as total) as total | sort id",
    );
    assert_eq!(
        result.rows,
        vec![
            vec![Value::U64(1), Value::I64(20)],
            vec![Value::U64(2), Value::Null],
        ]
    );
}

#[test]
fn correlated_scalar_aggregates_decorrelate_to_a_left_join() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection scalar_users { id: u64 primary, name: string }",
    );
    run(
        &database,
        "create collection scalar_payments { id: u64 primary, user_id: u64, amount: i64 }",
    );
    run(
        &database,
        r#"scalar_users | insert [{ id: 1, name: "Ann" }, { id: 2, name: "Ben" }, { id: 3, name: "Cy" }]"#,
    );
    run(
        &database,
        "scalar_payments | insert [{ id: 10, user_id: 1, amount: 10 }, { id: 11, user_id: 1, amount: 20 }, { id: 12, user_id: 2, amount: 5 }]",
    );

    let result = run(
        &database,
        "scalar_users | pick id, (scalar_payments | where user_id == scalar_users.id | agg sum(amount) as total) as total | sort id",
    );
    assert_eq!(
        result.rows,
        vec![
            vec![Value::U64(1), Value::I64(30)],
            vec![Value::U64(2), Value::I64(5)],
            vec![Value::U64(3), Value::Null],
        ]
    );
    let averages = run(
        &database,
        "scalar_users | pick id, (scalar_payments | where user_id == scalar_users.id | agg avg(amount) as mean) as mean | sort id",
    );
    assert_eq!(
        averages.rows,
        vec![
            vec![Value::U64(1), Value::F64(15.0)],
            vec![Value::U64(2), Value::F64(5.0)],
            vec![Value::U64(3), Value::Null],
        ]
    );

    // Count is decorrelated as a left join and coalesced to zero for an empty
    // correlation.
    let counts = run(
        &database,
        "scalar_users | pick id, (scalar_payments | where user_id == scalar_users.id | count) as n | sort id",
    );
    assert_eq!(
        counts.rows,
        vec![
            vec![Value::U64(1), Value::U64(2)],
            vec![Value::U64(2), Value::U64(1)],
            vec![Value::U64(3), Value::U64(0)],
        ]
    );
    let non_equality = run(
        &database,
        "scalar_users | pick id, (scalar_payments | where amount > scalar_users.id * 10 | agg sum(amount) as total) as total | sort id",
    );
    assert_eq!(
        non_equality.rows,
        vec![
            vec![Value::U64(1), Value::I64(20)],
            vec![Value::U64(2), Value::Null],
            vec![Value::U64(3), Value::Null],
        ]
    );
    let distinct_counts = run(
        &database,
        "scalar_users | pick id, (scalar_payments | where user_id == scalar_users.id | agg count(distinct user_id) as n) as n | sort id",
    );
    assert_eq!(
        distinct_counts.rows,
        vec![
            vec![Value::U64(1), Value::U64(1)],
            vec![Value::U64(2), Value::U64(1)],
            vec![Value::U64(3), Value::U64(0)],
        ]
    );
    let count_plan = run(
        &database,
        "explain scalar_users | pick id, (scalar_payments | where user_id == scalar_users.id | count) as n | sort id",
    );
    let count_text = count_plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(count_text.contains("left join"), "{count_text}");

    let both = run(
        &database,
        "scalar_users | pick id, (scalar_payments | where user_id == scalar_users.id | agg sum(amount) as total) as total, (scalar_payments | where user_id == scalar_users.id | agg max(amount) as maximum) as maximum | sort id",
    );
    assert_eq!(
        both.rows,
        vec![
            vec![Value::U64(1), Value::I64(30), Value::I64(20)],
            vec![Value::U64(2), Value::I64(5), Value::I64(5)],
            vec![Value::U64(3), Value::Null, Value::Null],
        ]
    );

    let nested = run(
        &database,
        "scalar_users | pick id, (scalar_payments | where user_id == scalar_users.id | agg sum(amount) as total) + 5 as total | sort id",
    );
    assert_eq!(
        nested.rows,
        vec![
            vec![Value::U64(1), Value::I64(35)],
            vec![Value::U64(2), Value::I64(10)],
            vec![Value::U64(3), Value::Null],
        ]
    );

    let filtered = run(
        &database,
        "scalar_users | where (scalar_payments | where user_id == scalar_users.id | agg sum(amount) as total) >= 20 | pick id | sort id",
    );
    assert_eq!(filtered.rows, vec![vec![Value::U64(1)]]);

    let plan = run(
        &database,
        "explain scalar_users | pick id, (scalar_payments | where user_id == scalar_users.id | agg sum(amount) as total) as total | sort id",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("left join"), "{text}");
}

#[test]
fn a_scalar_subquery_is_a_value_and_must_return_one_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    subquery_data(&database);

    let projected = run(
        &database,
        "users | pick name, (orders | count) as n | sort name | take 1",
    );
    assert_eq!(
        projected.rows,
        vec![vec![Value::String(Arc::from("Ann")), Value::U64(3)]]
    );

    let point = run(
        &database,
        "users | where id == (orders | agg min(user_id)) | pick id",
    );
    assert_eq!(point.rows, vec![vec![Value::U64(1)]]);

    let empty = run(
        &database,
        "users | pick (orders | where user_id == 99 | pick user_id) as missing | take 1",
    );
    assert_eq!(empty.rows, vec![vec![Value::Null]]);

    let message = error(&database, "users | pick (orders | pick user_id) as many");
    assert!(message.contains("more than one row"), "{message}");
}

#[test]
fn subqueries_work_in_inserts_and_returning() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    subquery_data(&database);
    run(&database, "create collection stats { n: u64 }");

    run(&database, "stats | insert { n: (users | count) }");
    assert_eq!(
        run(&database, "stats | pick n").rows,
        vec![vec![Value::U64(3)]]
    );

    let returned = run(
        &database,
        "users | where id == 1 | set { name: name } | returning (orders | count) as n",
    );
    assert_eq!(returned.rows, vec![vec![Value::U64(3)]]);
}

#[test]
fn subquery_errors_are_reported_before_execution() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    subquery_data(&database);

    let message = error(&database, "users | where id in (orders | pick id, user_id)");
    assert!(message.contains("has to have one"), "{message}");
    let message = error(&database, "users | where id in orders");
    assert!(
        message.contains("list of values or a subquery"),
        "{message}"
    );
    let message = error(
        &database,
        "users | where exists(orders | where user_id == missing)",
    );
    assert!(message.contains("no field `missing`"), "{message}");
}

#[test]
fn rbac_and_row_policies_apply_to_reads_and_writes() {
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
            { id: 2, tenant: 1, body: "secret" },
            { id: 3, tenant: 2, body: "other" }
        ]"#,
    );
    run(
        &database,
        "create role reader { grant select on collection(docs) }",
    );
    run(
        &database,
        "create role editor { \
            grant select on collection(docs) \
            grant update on collection(docs) \
        }",
    );
    run(
        &database,
        "policy readable on docs { filter: session.user_id == row.tenant }",
    );
    run(
        &database,
        r#"policy no_secrets on docs { deny where body == "secret" }"#,
    );

    let reader = Session::new("alice", ["reader"]).with_user_id(1);
    let visible = database
        .execute_as(&reader, "docs | sort id | pick id")
        .unwrap();
    assert_eq!(
        visible.column("id").unwrap(),
        vec![Value::U64(1)],
        "the policy must hide both the other tenant and the denied row"
    );

    // A user predicate is evaluated only after the policy predicate. It must
    // not reveal that the hidden rows exist.
    let hidden = database
        .execute_as(&reader, "docs | where tenant == 2 | count")
        .unwrap();
    assert_eq!(hidden.rows, vec![vec![Value::U64(0)]]);
    let point = database
        .execute_as(&reader, "docs | get id=2 | count")
        .unwrap();
    assert_eq!(point.rows, vec![vec![Value::U64(0)]]);
    let subquery = database
        .execute_as(
            &reader,
            "docs | where id in (docs | where tenant == 2 | pick id) | count",
        )
        .unwrap();
    assert_eq!(subquery.rows, vec![vec![Value::U64(0)]]);

    let direct = database.execute("docs | sort id | pick id").unwrap();
    assert_eq!(
        direct.column("id").unwrap(),
        vec![Value::U64(1), Value::U64(2), Value::U64(3)]
    );

    let editor = Session::new("bob", ["editor"]).with_user_id(1);
    let changed_hidden = database
        .execute_as(&editor, "docs | where id == 3 | set { body: \"changed\" }")
        .unwrap();
    assert_eq!(changed_hidden.affected, 0);
    let changed_visible = database
        .execute_as(&editor, "docs | where id == 1 | set { body: \"changed\" }")
        .unwrap();
    assert_eq!(changed_visible.affected, 1);

    let nobody = Session::new("nobody", Vec::<String>::new());
    let message = database
        .execute_as(&nobody, "docs | count")
        .unwrap_err()
        .to_string();
    assert!(message.contains("permission denied"), "{message}");
    let unknown = Session::new("nobody", ["missing"]);
    let message = database
        .execute_as(&unknown, "docs | count")
        .unwrap_err()
        .to_string();
    assert!(message.contains("does not exist"), "{message}");
    let message = database
        .execute_as(&reader, "create role elevated { grant all on database(*) }")
        .unwrap_err()
        .to_string();
    assert!(message.contains("permission denied"), "{message}");

    let audit = std::fs::read_to_string(directory.path().join("audit.log")).unwrap();
    assert!(audit.contains("alice"), "{audit}");
    assert!(audit.contains("query"), "{audit}");
    assert!(audit.contains("ok"), "{audit}");
}

#[test]
fn roles_and_policies_survive_a_reopen() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        run(
            &database,
            "create collection docs { id: u64 primary, tenant: u64 }",
        );
        run(
            &database,
            "docs | insert [{ id: 1, tenant: 1 }, { id: 2, tenant: 2 }]",
        );
        run(
            &database,
            "create role reader { grant read on collections(docs) }",
        );
        run(&database, "policy p on docs { filter: tenant == 1 }");
    }
    let database = open(directory.path());
    let reader = Session::new("alice", ["reader"]);
    let visible = database.execute_as(&reader, "docs | pick id").unwrap();
    assert_eq!(visible.rows, vec![vec![Value::U64(1)]]);
}

#[test]
fn rule_policies_deny_rows_and_survive_a_reopen() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        run(
            &database,
            "create collection rule_docs { id: u64 primary, tenant: u64, body: string }",
        );
        run(
            &database,
            r#"rule_docs | insert [
                { id: 1, tenant: 1, body: "a" },
                { id: 2, tenant: 1, body: "b" },
                { id: 3, tenant: 2, body: "c" }
            ]"#,
        );
        run(
            &database,
            "create collection rule_notes { id: u64 primary, body: string }",
        );
        run(
            &database,
            r#"rule_notes | insert [{ id: 1, body: "one" }, { id: 2, body: "two" }]"#,
        );
        run(
            &database,
            "create role rule_reader { grant read on collections(rule_docs) grant read on collections(rule_notes) }",
        );
        run(
            &database,
            "create policy same_tenant { when session.user_id != row.tenant then deny }",
        );
        run(
            &database,
            "create policy noisy { when audit_only == 1 then deny log: true }",
        );
        let message = database
            .execute("create policy permissive { when id == 1 then allow }")
            .unwrap_err()
            .to_string();
        assert!(message.contains("deny"), "{message}");
    }

    let database = open(directory.path());
    let alice = Session::new("alice", ["rule_reader"]).with_user_id(1);
    assert_eq!(
        database
            .execute_as(&alice, "rule_docs | sort id | pick id")
            .unwrap()
            .column("id")
            .unwrap(),
        vec![Value::U64(1), Value::U64(2)]
    );
    let bob = Session::new("bob", ["rule_reader"]).with_user_id(2);
    assert_eq!(
        database
            .execute_as(&bob, "rule_docs | sort id | pick id")
            .unwrap()
            .column("id")
            .unwrap(),
        vec![Value::U64(3)]
    );
    assert_eq!(
        database
            .execute_as(&alice, "rule_notes | count")
            .unwrap()
            .rows,
        vec![vec![Value::U64(2)]],
        "a rule that names a missing row field leaves the collection alone"
    );
    assert_eq!(
        run(&database, "rule_docs | count").rows,
        vec![vec![Value::U64(3)]],
        "the system session is not filtered by a rule policy"
    );
}

#[test]
fn read_results_are_cached_until_the_next_write() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create collection cached { id: u64 primary }");
    run(&database, "cached | insert { id: 1 }");

    assert_eq!(
        run(&database, "cached | count").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(&database, "cached | count").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(database.query_cache_hits(), 1);

    run(&database, "cached | insert { id: 2 }");
    assert_eq!(
        run(&database, "cached | count").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run(&database, "cached | count").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(database.query_cache_hits(), 2);

    let before = database.query_cache_hits();
    run(&database, "cached | agg now() as at");
    run(&database, "cached | agg now() as at");
    assert_eq!(
        database.query_cache_hits(),
        before,
        "a statement with a volatile function is never cached"
    );

    assert_eq!(
        database
            .execute_with("cached | where id == $1 | count", &[Value::U64(1)])
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        database
            .execute_with("cached | where id == $1 | count", &[Value::U64(1)])
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(database.query_cache_hits(), before + 1);
}

#[test]
fn rule_policy_logging_and_audit_actions_reach_the_audit_log() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection audit_docs { id: u64 primary, tenant: u64, body: string }",
    );
    run(
        &database,
        r#"audit_docs | insert [
            { id: 1, tenant: 1, body: "visible" },
            { id: 2, tenant: 1, body: "hidden" },
            { id: 3, tenant: 2, body: "other" }
        ]"#,
    );
    run(
        &database,
        "create role audit_reader { grant read on collections(audit_docs) }",
    );
    run(
        &database,
        "create policy observe { when session.user_id == row.tenant then audit }",
    );
    run(
        &database,
        "create policy hide { when id == 2 then deny log: true }",
    );
    let reader = Session::new("alice", ["audit_reader"]).with_user_id(1);
    assert_eq!(
        database
            .execute_as(&reader, "audit_docs | sort id | pick id")
            .unwrap()
            .column("id")
            .unwrap(),
        vec![Value::U64(1), Value::U64(3)]
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    let audit = loop {
        let audit = std::fs::read_to_string(directory.path().join("audit.log")).unwrap_or_default();
        if audit.contains("observe") && audit.contains("hide") {
            break audit;
        }
        assert!(
            Instant::now() < deadline,
            "the policy audit records did not reach the log: {audit}"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(audit.contains("audit"), "{audit}");
    assert!(audit.contains("deny"), "{audit}");
    assert!(
        !audit.contains("hidden"),
        "row values must not be logged: {audit}"
    );
}

#[test]
fn old_rows_are_rolled_up_at_read_time() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection down_metrics { \
            ts: timestamp primary, \
            host: string, \
            cpu: f64, \
            memory: f64, \
            downsample { after 1d : avg per 1h } \
        }",
    );
    run(
        &database,
        r#"down_metrics | insert [
            { ts: "2026-10-01T10:00:00Z", host: "a", cpu: 10.0, memory: 100.0 },
            { ts: "2026-10-01T10:10:00Z", host: "a", cpu: 20.0, memory: 120.0 },
            { ts: "2026-10-01T11:00:00Z", host: "b", cpu: 30.0, memory: 130.0 }
        ]"#,
    );
    assert_eq!(
        run(
            &database,
            "down_metrics | sort ts | pick ts, host, cpu, memory",
        )
        .rows,
        vec![
            vec![
                Value::Timestamp(1_790_848_800_000_000),
                Value::String("a".into()),
                Value::F64(15.0),
                Value::F64(110.0),
            ],
            vec![
                Value::Timestamp(1_790_852_400_000_000),
                Value::String("b".into()),
                Value::F64(30.0),
                Value::F64(130.0),
            ],
        ]
    );
    assert_eq!(
        run(&database, "down_metrics | where host == \"a\" | count").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(&database, "down_metrics | count").rows,
        vec![vec![Value::U64(2)]]
    );
}

#[test]
fn downsampling_uses_the_coarsest_due_rule_and_keeps_recent_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection tiered_metrics { \
            ts: timestamp primary, \
            host: string, \
            cpu: f64, \
            downsample { after 1d : avg per 1h, after 30d : max per 1d } \
        }",
    );
    run(
        &database,
        r#"tiered_metrics | insert [
            { ts: "2026-10-01T10:00:00Z", host: "old", cpu: 10.0 },
            { ts: "2026-10-01T10:30:00Z", host: "old", cpu: 30.0 },
            { ts: "2026-11-10T10:00:00Z", host: "middle", cpu: 10.0 },
            { ts: "2026-11-10T10:10:00Z", host: "middle", cpu: 20.0 },
            { ts: now(), host: "fresh", cpu: 99.0 }
        ]"#,
    );
    assert_eq!(
        run(
            &database,
            "tiered_metrics | where host != \"fresh\" | sort ts | pick ts, host, cpu",
        )
        .rows,
        vec![
            vec![
                Value::Timestamp(1_790_812_800_000_000),
                Value::String("old".into()),
                Value::F64(30.0),
            ],
            vec![
                Value::Timestamp(1_794_304_800_000_000),
                Value::String("middle".into()),
                Value::F64(15.0),
            ],
        ]
    );
    assert_eq!(
        run(
            &database,
            "tiered_metrics | where host == \"fresh\" | pick cpu",
        )
        .rows,
        vec![vec![Value::F64(99.0)]]
    );
    assert_eq!(
        run(&database, "tiered_metrics | count").rows,
        vec![vec![Value::U64(3)]]
    );
    let cache_hits = database.query_cache_hits();
    run(&database, "tiered_metrics | count");
    run(&database, "tiered_metrics | count");
    assert_eq!(
        database.query_cache_hits(),
        cache_hits,
        "a read-time rollup must not be reused past its time threshold"
    );
    run(
        &database,
        "create collection columnar_down { \
            ts: timestamp primary, \
            host: string, \
            cpu: f64, \
            store column for (cpu), \
            downsample { after 1d : sum per 1h } \
        }",
    );
    run(
        &database,
        r#"columnar_down | insert [
            { ts: "2026-10-01T10:00:00Z", host: "a", cpu: 10.0 },
            { ts: "2026-10-01T10:30:00Z", host: "a", cpu: 20.0 }
        ]"#,
    );
    assert_eq!(
        run(&database, "columnar_down | pick cpu").rows,
        vec![vec![Value::F64(30.0)]]
    );
    assert_eq!(
        run(&database, "columnar_down | count").rows,
        vec![vec![Value::U64(1)]]
    );
    run(
        &database,
        "create collection count_down { \
            ts: timestamp primary, \
            host: string, \
            cpu: f64, \
            downsample { after 1d : count per 1h } \
        }",
    );
    run(
        &database,
        r#"count_down | insert [
            { ts: "2026-10-01T10:00:00Z", host: "a", cpu: 10.0 },
            { ts: "2026-10-01T10:30:00Z", host: "a" }
        ]"#,
    );
    assert_eq!(
        run(&database, "count_down | pick cpu").rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn columnar_sort_and_window_match_the_row_path() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection cw { id: u64 primary, grp: string, score: i64, \
         store column for (id, grp, score) }",
    );
    run(
        &database,
        "create collection cw_row { id: u64 primary, grp: string, score: i64 }",
    );
    let rows = r#"[            { id: 1, grp: "a", score: 10 },
            { id: 2, grp: "a", score: 10 },
            { id: 3, grp: "a", score: 5 },
            { id: 4, grp: "b", score: 7 },
            { id: 5, grp: "b", score: 3 }
        ]"#;
    run(&database, &format!("cw | insert {rows}"));
    run(&database, &format!("cw_row | insert {rows}"));
    let sorted: Vec<_> = ["cw", "cw_row"]
        .into_iter()
        .map(|collection| {
            run(
                &database,
                &format!("{collection} | where score >= 7 | sort -score, id | pick id, score"),
            )
            .rows
        })
        .collect();
    assert_eq!(
        sorted[0],
        vec![
            vec![Value::U64(1), Value::I64(10)],
            vec![Value::U64(2), Value::I64(10)],
            vec![Value::U64(4), Value::I64(7)],
        ]
    );
    assert_eq!(sorted[0], sorted[1]);
    let windowed: Vec<_> = ["cw", "cw_row"]
        .into_iter()
        .map(|collection| {
            run(
                &database,
                &format!(
                    "{collection} | window \
                        row_number() over (partition by grp sort by id) as rn, \
                        sum(score) over (partition by grp sort by id rows between unbounded \
                            preceding and current row) as running \
                     | sort id | pick id, rn, running"
                ),
            )
            .rows
        })
        .collect();
    assert_eq!(
        windowed[0],
        vec![
            vec![Value::U64(1), Value::U64(1), Value::I64(10)],
            vec![Value::U64(2), Value::U64(2), Value::I64(20)],
            vec![Value::U64(3), Value::U64(3), Value::I64(25)],
            vec![Value::U64(4), Value::U64(1), Value::I64(7)],
            vec![Value::U64(5), Value::U64(2), Value::I64(10)],
        ]
    );
    assert_eq!(windowed[0], windowed[1]);
}

#[test]
fn downsampling_never_rewrites_through_a_write_target() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection written_down { ts: timestamp primary, host: string, cpu: f64, \
         downsample { after 1d : avg per 1h } }",
    );
    run(
        &database,
        r#"written_down | insert [
            { ts: "2026-10-01T10:00:00Z", host: "a", cpu: 10.0 },
            { ts: "2026-10-01T10:30:00Z", host: "a", cpu: 20.0 }
        ]"#,
    );
    let updated = database
        .execute(r#"written_down | where host == "a" | set { cpu: 99.0 }"#)
        .unwrap();
    assert_eq!(updated.affected, 2);
    assert_eq!(
        run(&database, "written_down | pick cpu").rows,
        vec![vec![Value::F64(99.0)]]
    );
    let deleted = database
        .execute(r#"written_down | where host == "a" | delete"#)
        .unwrap();
    assert_eq!(deleted.affected, 2);
    assert_eq!(
        run(&database, "written_down | count").rows,
        vec![vec![Value::U64(0)]]
    );
}

#[test]
fn downsampling_rules_and_rollups_survive_reopen() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        run(
            &database,
            "create collection reopened_down { ts: timestamp primary, host: string, cpu: f64, \
             downsample { after 1d : avg per 1h } }",
        );
        run(
            &database,
            r#"reopened_down | insert [
                { ts: "2026-10-01T10:00:00Z", host: "a", cpu: 10.0 },
                { ts: "2026-10-01T10:30:00Z", host: "a", cpu: 30.0 }
            ]"#,
        );
    }
    let database = open(directory.path());
    assert_eq!(
        run(&database, "reopened_down | pick ts, host, cpu").rows,
        vec![vec![
            Value::Timestamp(1_790_848_800_000_000),
            Value::String("a".into()),
            Value::F64(20.0),
        ]]
    );
}

#[test]
fn computed_fields_without_aliases_get_distinct_names() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection c { id: u64 primary, a: i64, b: i64 }",
    );
    run(&database, "c | insert { id: 1, a: 2, b: 3 }");

    let result = run(&database, "c | pick a + 1, b + 1");
    assert_eq!(
        result
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["column1", "column2"]
    );
    assert_eq!(result.rows, vec![vec![Value::I64(3), Value::I64(4)]]);
}

#[test]
fn a_like_with_a_literal_prefix_reads_an_index_range() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection t { id: u64 primary, name: string, index by_name on name }",
    );
    run(
        &database,
        r#"t | insert [{ id: 1, name: "Alice" }, { id: 2, name: "Alfred" }, { id: 3, name: "Bob" }]"#,
    );

    let plan = run(&database, r#"explain t | where name like "Al%""#);
    assert!(
        strings(&plan, "plan")
            .iter()
            .any(|line| line.contains("index by_name")),
        "{plan:?}"
    );
    let names = run(
        &database,
        r#"t | where name like "Al%" | sort name | pick name"#,
    );
    assert_eq!(strings(&names, "name"), ["Alfred", "Alice"]);
}

#[test]
fn set_operations_combine_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    shop(&database);
    let both = run(
        &database,
        "(users | pick id) | union (orders | pick user_id as id) | sort id",
    );
    assert_eq!(
        both.column("id").unwrap(),
        [1, 2, 3, 4, 9].map(Value::U64).to_vec()
    );
    let all = run(
        &database,
        "(users | pick id) | union all (orders | pick user_id as id) | count",
    );
    assert_eq!(all.rows[0][0], Value::U64(9));
    let shared = run(
        &database,
        "(users | pick id) | intersect (orders | pick user_id) | sort id",
    );
    assert_eq!(
        shared.column("id").unwrap(),
        [1, 2, 3].map(Value::U64).to_vec()
    );
    let missing = run(
        &database,
        "(users | pick id) | except (orders | pick user_id)",
    );
    assert_eq!(missing.column("id").unwrap(), vec![Value::U64(4)]);
    assert!(error(&database, "users | union orders").contains("fields"));
}

#[test]
fn foreign_keys_enforce_parent_existence_and_restrict_parent_delete() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create collection fk_parent { id: u64 primary }");
    run(
        &database,
        "create collection fk_child { id: u64 primary, parent_id: u64, foreign key (parent_id) references fk_parent(id) }",
    );
    run(&database, "fk_parent | insert { id: 1 }");
    run(&database, "fk_child | insert { id: 1, parent_id: 1 }");
    assert!(
        database
            .execute("fk_child | insert { id: 2, parent_id: 99 }")
            .is_err()
    );
    assert!(
        database
            .execute("fk_parent | where id == 1 | delete")
            .is_err()
    );
    run(&database, "fk_child | where id == 1 | delete");
    run(&database, "fk_parent | where id == 1 | delete");
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "fk_parent | count").rows[0][0],
        Value::U64(0)
    );
}

#[test]
fn unsupported_query_hints_fail_closed() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, USERS);
    let error = database
        .execute("users | hint no_cache | count")
        .unwrap_err();
    assert!(error.to_string().contains("not supported"), "{error}");
}

#[test]
fn a_sequence_allocates_atomically_and_survives_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create sequence order_id");
    assert_eq!(run(&database, "nextval order_id").rows[0][0], Value::U64(1));
    assert_eq!(run(&database, "nextval order_id").rows[0][0], Value::U64(2));
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "nextval order_id").rows[0][0], Value::U64(3));
    run(&database, "drop sequence order_id");
    assert!(database.execute("nextval order_id").is_err());
}

#[test]
fn explain_analyze_reports_the_measured_row_count_and_time() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection explain_rows { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "explain_rows | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    let plan = run(&database, "explain analyze explain_rows");
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("returned 2 rows in"), "{text}");
    assert!(text.contains("profile: scan explain_rows rows=2"), "{text}");
    assert!(text.contains("time="), "{text}");
}

#[test]
fn explain_analyze_reports_every_operator_in_a_pipeline() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection profile_left { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "create collection profile_right { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "profile_left | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    run(
        &database,
        "profile_right | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    let plan = run(
        &database,
        "explain analyze profile_left | where value > 10 | join profile_right on id == profile_right.id",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("profile: scan profile_left rows=1"), "{text}");
    assert!(
        text.contains("profile: scan profile_right rows=2"),
        "{text}"
    );
    assert!(text.contains("profile: join rows=1"), "{text}");
}

#[test]
fn an_exclusion_constraint_refuses_equal_values_but_not_nulls() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection exclusive { id: u64 primary, code: text, exclude (code with =) }",
    );
    run(&database, "exclusive | insert { id: 1, code: \"A\" }");
    assert!(
        database
            .execute("exclusive | insert { id: 2, code: \"A\" }")
            .is_err()
    );
    run(&database, "exclusive | insert { id: 3, code: null }");
    run(&database, "exclusive | insert { id: 4, code: null }");
    assert!(
        database
            .execute("exclusive | where id == 3 | set { code: \"A\" }")
            .is_err()
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "exclusive | count").rows[0][0],
        Value::U64(3)
    );
}

#[test]
fn a_check_constraint_is_persistent_and_refuses_bad_inserts_and_updates() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection checked { id: u64 primary, value: i64 check row.value > 0 }",
    );
    run(&database, "checked | insert { id: 1, value: 5 }");
    assert!(
        database
            .execute("checked | insert { id: 2, value: 0 }")
            .is_err()
    );
    assert!(
        database
            .execute("checked | where id == 1 | set { value: -1 }")
            .is_err()
    );
    assert_eq!(
        run(&database, "checked | pick value").rows,
        vec![vec![Value::I64(5)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "checked | count").rows[0][0], Value::U64(1));
    assert!(
        database
            .execute("checked | insert { id: 3, value: -2 }")
            .is_err()
    );
}

#[test]
fn a_partition_key_is_persistent_and_requires_a_non_null_field() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection partitioned { id: u64 primary, region: u64 primary, value: i64, partition by (region), index by_value on value }",
    );
    let catalog = database.catalog();
    let collection = catalog.collection_str("partitioned").unwrap();
    assert_eq!(
        collection.partition_by,
        collection.field("region").map(|field| field.id)
    );
    assert_eq!(collection.partition_format, 1);
    run(
        &database,
        "partitioned | insert [{ id: 1, region: 7, value: 10 }, { id: 2, region: 8, value: 20 }]",
    );
    assert_eq!(
        run(
            &database,
            "partitioned | where region == 7 and id == 1 | count"
        )
        .rows[0][0],
        Value::U64(1)
    );
    assert_eq!(
        run(&database, "partitioned | where value == 20 | pick id").rows,
        vec![vec![Value::U64(2)]]
    );
    let plan = run(
        &database,
        "explain partitioned | where region == 7 and id == 1",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("partitions 1/16"), "{text}");
    let plan = run(&database, "explain partitioned");
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("partitions 16/16"), "{text}");
    run(
        &database,
        "partitioned | where id == 1 and region == 7 | set { value: 11, region: 8 }",
    );
    assert_eq!(
        run(&database, "partitioned | where region == 7 | count").rows[0][0],
        Value::U64(0)
    );
    assert_eq!(
        run(&database, "partitioned | where region == 8 | count").rows[0][0],
        Value::U64(2)
    );
    run(
        &database,
        "partitioned | where id == 2 and region == 8 | delete",
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "partitioned | count").rows[0][0],
        Value::U64(1)
    );
    assert_eq!(
        database
            .catalog()
            .collection_str("partitioned")
            .unwrap()
            .partition_format,
        1
    );
    // A nullable partition field is refused.
    assert!(
        database
            .execute(
                "create collection bad_partition { id: u64 primary, region: u64, partition by (region) }"
            )
            .is_err()
    );
    // A partition field outside the primary key is refused: the partition is
    // read back from the encoded primary key.
    let message = error(
        &database,
        "create collection bad_partition { id: u64 primary, region: u64 not_null, partition by (region) }",
    );
    assert!(message.contains("part of the primary key"), "{message}");
}

#[test]
fn the_partition_catalogue_reports_hash_and_legacy_placement() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection partition_catalog { id: u64 primary, region: u64 primary, value: i64, partition by (region) }",
    );
    run(
        &database,
        "create collection legacy_catalog { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "partition_catalog | insert [{ id: 1, region: 7, value: 10 }, { id: 2, region: 8, value: 20 }, { id: 3, region: 9, value: 30 }]",
    );
    run(&database, "legacy_catalog | insert { id: 1, value: 10 }");

    let assert_catalogue = |database: &Database| {
        let result = run(database, "system | stats partitions");
        let partition = result
            .rows
            .iter()
            .find(|row| row[1] == Value::Text(Arc::from("partition_catalog")))
            .expect("the partitioned collection is listed");
        assert_eq!(partition[0], Value::Text(Arc::from("public")));
        assert_eq!(partition[2], Value::Text(Arc::from("hash")));
        assert_eq!(partition[3], Value::Text(Arc::from("region")));
        assert_eq!(partition[4], Value::U64(16));
        assert!(matches!(partition[5], Value::U64(1..=3)));
        assert_eq!(partition[6], Value::U64(3));

        let legacy = result
            .rows
            .iter()
            .find(|row| row[1] == Value::Text(Arc::from("legacy_catalog")))
            .expect("the legacy collection is listed");
        assert_eq!(legacy[2], Value::Text(Arc::from("legacy")));
        assert_eq!(legacy[3], Value::Text(Arc::from("")));
        assert_eq!(legacy[4], Value::U64(1));
        assert_eq!(legacy[5], Value::U64(1));
        assert_eq!(legacy[6], Value::U64(1));
    };
    assert_catalogue(&database);
    drop(database);
    let database = open(directory.path());
    assert_catalogue(&database);
}

#[test]
fn range_partitions_route_rows_and_report_their_bounds() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection range_parts { id: u64 primary, region: u64 primary, value: i64, partition by range (region) (10, 20) }",
    );
    run(
        &database,
        "range_parts | insert [{ id: 1, region: 5, value: 10 }, { id: 2, region: 10, value: 20 }, { id: 3, region: 19, value: 30 }, { id: 4, region: 20, value: 40 }]",
    );
    assert_eq!(
        run(&database, "range_parts | where region == 10 | pick id").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run(&database, "range_parts | where region >= 20 | count").rows[0][0],
        Value::U64(1)
    );
    let catalogue = run(&database, "system | stats partitions");
    let row = catalogue
        .rows
        .iter()
        .find(|row| row[1] == Value::Text(Arc::from("range_parts")))
        .expect("the range collection is listed");
    assert_eq!(row[2], Value::Text(Arc::from("range")));
    assert_eq!(row[3], Value::Text(Arc::from("region")));
    assert_eq!(row[4], Value::U64(3));
    assert_eq!(row[6], Value::U64(4));
    let plan = run(
        &database,
        "explain range_parts | where id == 2 and region == 10",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("partitions 1/3"), "{text}");
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "range_parts | where region == 5 | pick id").rows,
        vec![vec![Value::U64(1)]]
    );
    assert!(
        database
            .execute(
                "create collection bad_range { id: u64 primary, region: u64 primary, partition by range (region) (20, 10) }"
            )
            .is_err()
    );
}

#[test]
fn list_partitions_route_listed_and_default_values() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection list_parts { id: u64 primary, region: u64 primary, value: i64, partition by list (region) (10, 20) }",
    );
    run(
        &database,
        "list_parts | insert [{ id: 1, region: 10, value: 10 }, { id: 2, region: 15, value: 20 }, { id: 3, region: 20, value: 30 }]",
    );
    assert_eq!(
        run(&database, "list_parts | where region == 15 | pick id").rows,
        vec![vec![Value::U64(2)]]
    );
    let catalogue = run(&database, "system | stats partitions");
    let row = catalogue
        .rows
        .iter()
        .find(|row| row[1] == Value::Text(Arc::from("list_parts")))
        .expect("the list collection is listed");
    assert_eq!(row[2], Value::Text(Arc::from("list")));
    assert_eq!(row[3], Value::Text(Arc::from("region")));
    assert_eq!(row[4], Value::U64(3));
    assert_eq!(row[6], Value::U64(3));
    let plan = run(
        &database,
        "explain list_parts | where id == 1 and region == 10",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("partitions 1/3"), "{text}");
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "list_parts | where region == 20 | pick id").rows,
        vec![vec![Value::U64(3)]]
    );
    assert!(
        database
            .execute(
                "create collection bad_list { id: u64 primary, region: u64 primary, partition by list (region) (10, 10) }"
            )
            .is_err()
    );
}

#[test]
fn a_scalar_function_is_persistent_and_expands_in_the_caller_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection function_input { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "function_input | insert [{ id: 1, value: 2 }, { id: 2, value: 5 }]",
    );
    run(&database, "create function triple as value * 3");
    assert_eq!(
        run(
            &database,
            "function_input | sort id | pick triple() as result"
        )
        .rows,
        vec![vec![Value::I64(6)], vec![Value::I64(15)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(
            &database,
            "function_input | where id == 2 | pick triple() as result"
        )
        .rows,
        vec![vec![Value::I64(15)]]
    );
    run(&database, "drop function triple");
    assert!(
        database
            .execute("function_input | pick triple() as result")
            .is_err()
    );
}

#[test]
fn a_read_only_view_is_persistent_and_expands_its_query() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection view_users { id: u64 primary, name: text, active: bool }",
    );
    run(
        &database,
        "view_users | insert [{ id: 1, name: \"Ann\", active: true }, { id: 2, name: \"Ben\", active: false }]",
    );
    run(
        &database,
        "create view active_users as view_users | where active == true | pick id, name",
    );
    assert_eq!(
        run(&database, "active_users | sort id").rows,
        vec![vec![Value::U64(1), Value::Text(Arc::from("Ann"))]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "active_users | sort id").rows,
        vec![vec![Value::U64(1), Value::Text(Arc::from("Ann"))]]
    );
    run(&database, "drop view active_users");
    assert!(database.execute("active_users | count").is_err());
}

#[test]
fn a_materialized_view_keeps_its_rows_until_it_is_refreshed() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection mv_numbers { id: u64 primary, n: u64 }",
    );
    run(
        &database,
        "mv_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run(
        &database,
        "create materialized view tens as mv_numbers | pick id, n",
    );
    let built = vec![
        vec![Value::U64(1), Value::U64(10)],
        vec![Value::U64(2), Value::U64(20)],
    ];
    assert_eq!(run(&database, "tens | sort id").rows, built);
    run(&database, "mv_numbers | insert { id: 3, n: 30 }");
    assert_eq!(
        run(&database, "tens | sort id").rows,
        built,
        "a change of the source reaches the view only through a refresh"
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "tens | sort id").rows, built);
}

#[test]
fn an_incremental_materialized_view_appends_and_falls_back() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection inc_numbers { id: u64 primary, n: u64 }",
    );
    run(
        &database,
        "inc_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run(
        &database,
        "create materialized view inc_tens incremental on id as \
         inc_numbers | where n >= 10 | pick id, n",
    );
    assert_eq!(
        run(&database, "inc_tens | sort id").rows,
        vec![
            vec![Value::U64(1), Value::U64(10)],
            vec![Value::U64(2), Value::U64(20)],
        ]
    );
    run(&database, "inc_numbers | insert { id: 3, n: 30 }");
    run(&database, "refresh materialized view inc_tens");
    assert_eq!(run(&database, "inc_tens | count").rows[0][0], Value::U64(3));
    // A filtered-out append cannot be proven to match the source counter, so
    // the refresh must rebuild instead of appending the visible subset.
    run(&database, "inc_numbers | insert { id: 4, n: 1 }");
    run(&database, "refresh materialized view inc_tens");
    assert_eq!(run(&database, "inc_tens | count").rows[0][0], Value::U64(3));
    run(&database, "inc_numbers | where id == 2 | set { n: 21 }");
    run(&database, "refresh materialized view inc_tens");
    assert_eq!(
        run(&database, "inc_tens | where id == 2 | pick n").rows,
        vec![vec![Value::U64(21)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "inc_tens | count").rows[0][0], Value::U64(3));
    run(&database, "inc_numbers | insert { id: 5, n: 40 }");
    run(&database, "refresh materialized view inc_tens");
    assert_eq!(run(&database, "inc_tens | count").rows[0][0], Value::U64(4));
}

#[test]
fn a_materialized_view_refreshes_on_its_interval() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection mv_numbers { id: u64 primary, n: u64 }",
    );
    run(
        &database,
        "mv_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run(
        &database,
        "create materialized view tens as mv_numbers | pick id, n",
    );
    let scheduler = database
        .start_materialized_refresh(Duration::from_millis(20))
        .unwrap();
    run(&database, "mv_numbers | insert { id: 3, n: 30 }");

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let count = run(&database, "tens | count").rows[0][0].clone();
        if count == Value::U64(3) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the scheduled refresh did not reach the view: {count:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(scheduler);

    run(&database, "mv_numbers | insert { id: 4, n: 40 }");
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(
        run(&database, "tens | count").rows,
        vec![vec![Value::U64(3)]],
        "the stopped scheduler does not refresh again"
    );
}

#[test]
fn a_continuous_aggregate_refreshes_on_its_own_interval() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection ca_events { id: u64 primary, at: timestamp, amount: i64 }",
    );
    run(
        &database,
        r#"ca_events | insert [
            { id: 1, at: "2026-10-01T10:00:00Z", amount: 10 },
            { id: 2, at: "2026-10-01T10:01:00Z", amount: 20 }
        ]"#,
    );
    run(
        &database,
        "create continuous agg ca_totals from ca_events { \
            | group by at | agg count() as n, sum(amount) as total | refresh every 20ms \
        }",
    );
    assert_eq!(
        run(&database, "ca_totals | count").rows,
        vec![vec![Value::U64(2)]]
    );
    let scheduler = database
        .start_materialized_refresh(Duration::from_millis(10))
        .unwrap();
    run(
        &database,
        r#"ca_events | insert { id: 3, at: "2026-10-01T10:02:00Z", amount: 30 }"#,
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if run(&database, "ca_totals | count").rows == vec![vec![Value::U64(3)]] {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the continuous aggregate did not refresh"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(scheduler);
    run(
        &database,
        r#"ca_events | insert { id: 4, at: "2026-10-01T10:03:00Z", amount: 40 }"#,
    );
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(
        run(&database, "ca_totals | count").rows,
        vec![vec![Value::U64(3)]],
        "a stopped scheduler does not refresh again"
    );
    let message = database
        .execute("create continuous agg bad from ca_events { | group by at | refresh every 0s }")
        .unwrap_err()
        .to_string();
    assert!(message.contains("positive duration"), "{message}");

    drop(database);
    let database = Arc::new(open(directory.path()));
    assert_eq!(
        run(&database, "ca_totals | count").rows,
        vec![vec![Value::U64(3)]],
        "the continuous aggregate survives reopen"
    );
    let scheduler = database
        .start_materialized_refresh(Duration::from_millis(10))
        .unwrap();
    run(
        &database,
        r#"ca_events | insert { id: 5, at: "2026-10-01T10:04:00Z", amount: 50 }"#,
    );
    // The view catches up to the source, whatever the scheduler's timing.
    //
    // The refresh runs on its own thread, so a tick may land before or after
    // the insert of event 5 commits. Either way the view must agree with the
    // source once it has caught up: if the tick came first it reads event 4
    // alone, and the next tick reads event 5. Waiting for a particular
    // intermediate count therefore races the scheduler; waiting for the view
    // to equal the collection does not.
    let source_rows = || match run(&database, "ca_events | count").rows[0][0] {
        Value::U64(rows) => rows,
        ref other => panic!("unexpected {other:?}"),
    };
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let view = match run(&database, "ca_totals | count").rows[0][0] {
            Value::U64(rows) => rows,
            ref other => panic!("unexpected {other:?}"),
        };
        if view == source_rows() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the reopened continuous aggregate did not refresh: the view holds \
             {view} rows and the collection holds {}",
            source_rows()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(scheduler);
}

#[test]
fn a_materialized_view_refresh_replaces_and_reclaims_the_old_build() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection mv_numbers { id: u64 primary, n: u64 }",
    );
    run(
        &database,
        "mv_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run(
        &database,
        "create materialized view tens as mv_numbers | pick id, n",
    );
    let old = view_build_storage(&database, "tens");
    assert_eq!(build_rows(&database, old), 2);
    run(&database, "mv_numbers | insert { id: 3, n: 30 }");
    assert_eq!(
        run(&database, "tens | sort id").rows,
        vec![
            vec![Value::U64(1), Value::U64(10)],
            vec![Value::U64(2), Value::U64(20)],
        ],
        "a source change is invisible before a refresh"
    );
    let refreshed = run(&database, "refresh materialized view tens");
    assert!(
        refreshed
            .message
            .as_deref()
            .is_some_and(|message| message.contains("refreshed")),
        "{refreshed:?}"
    );
    let expected = vec![
        vec![Value::U64(1), Value::U64(10)],
        vec![Value::U64(2), Value::U64(20)],
        vec![Value::U64(3), Value::U64(30)],
    ];
    assert_eq!(run(&database, "tens | sort id").rows, expected);
    assert_eq!(
        build_rows(&database, old),
        0,
        "the rows of the replaced build are still in the store"
    );
    let new = view_build_storage(&database, "tens");
    assert_ne!(new, old);
    assert_eq!(build_rows(&database, new), 3);
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "tens | sort id").rows, expected);
    assert_eq!(build_rows(&database, old), 0);
    assert_eq!(build_rows(&database, new), 3);
    assert_eq!(view_build_storage(&database, "tens"), new);
}

#[test]
fn a_failed_materialized_view_refresh_keeps_the_old_rows_and_frees_the_new_build() {
    let directory = TempDir::new().unwrap();
    let limits = Limits {
        max_write_rows: 2,
        ..Limits::default()
    };
    let database = open_with_limits(directory.path(), limits);
    run(
        &database,
        "create collection mv_numbers { id: u64 primary, n: u64 }",
    );
    run(
        &database,
        "mv_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run(
        &database,
        "create materialized view tens as mv_numbers | pick id, n",
    );
    let old = view_build_storage(&database, "tens");
    assert_eq!(build_rows(&database, old), 2);
    run(&database, "mv_numbers | insert { id: 3, n: 30 }");
    // The refresh allocates `old + 1` for the build it is about to write.
    // Seed an entry there so that a reclaim that does nothing cannot pass.
    let mut orphan = spyd_query::catalog::index_prefix(old + 1, spyd_query::catalog::PRIMARY_INDEX);
    orphan.extend_from_slice(b"orphan");
    database
        .engine()
        .write_batch(&[spyd_storage::BatchOperation::Put {
            key: orphan,
            value: vec![0],
        }])
        .unwrap();
    assert_eq!(build_rows(&database, old + 1), 1);
    let message = error(&database, "refresh materialized view tens");
    assert!(message.contains("more than 2 rows"), "{message}");
    let expected = vec![
        vec![Value::U64(1), Value::U64(10)],
        vec![Value::U64(2), Value::U64(20)],
    ];
    assert_eq!(run(&database, "tens | sort id").rows, expected);
    assert_eq!(build_rows(&database, old), 2);
    assert_eq!(view_build_storage(&database, "tens"), old);
    assert_eq!(
        build_rows(&database, old + 1),
        0,
        "the failed refresh left the new build behind"
    );
}

#[test]
fn a_materialized_view_drop_frees_every_build_and_stays_gone() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection mv_numbers { id: u64 primary, n: u64 }",
    );
    run(
        &database,
        "mv_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run(
        &database,
        "create materialized view tens as mv_numbers | pick id, n",
    );
    let storage = view_build_storage(&database, "tens");
    assert_eq!(build_rows(&database, storage), 2);

    run(&database, "create view plain as mv_numbers | pick id");
    let message = error(&database, "drop materialized view plain");
    assert!(message.contains("keeps no rows"), "{message}");
    assert_eq!(run(&database, "plain | sort id").rows.len(), 2);

    let dropped = run(&database, "drop materialized view tens");
    assert!(
        dropped
            .message
            .as_deref()
            .is_some_and(|message| message.contains("dropped")),
        "{dropped:?}"
    );
    assert!(database.execute("tens | count").is_err());
    assert!(
        database
            .catalog()
            .view_in(spyd_query::catalog::DEFAULT_SCHEMA, "tens")
            .is_none()
    );
    assert_eq!(
        build_rows(&database, storage),
        0,
        "the rows of the dropped view are still in the store"
    );

    let missing = run(&database, "drop materialized view if exists tens");
    assert!(
        missing
            .message
            .as_deref()
            .is_some_and(|message| message.contains("does not exist")),
        "{missing:?}"
    );
    run(&database, "drop materialized view if exists never");
    assert!(database.execute("drop materialized view never").is_err());

    drop(database);
    let database = open(directory.path());
    assert!(database.execute("tens | count").is_err());
    assert_eq!(build_rows(&database, storage), 0);
    run(&database, "drop materialized view if exists tens");
}

#[test]
fn a_crash_before_a_materialized_view_reclaim_is_finished_on_open() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection mv_numbers { id: u64 primary, n: u64 }",
    );
    run(
        &database,
        "mv_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run(
        &database,
        "create materialized view tens as mv_numbers | pick id, n",
    );
    let storage = view_build_storage(&database, "tens");
    assert_eq!(build_rows(&database, storage), 2);

    let catalog = database.catalog();
    let name = spyd_query::ast::Name {
        value: "tens".to_owned(),
        schema: None,
        span: Default::default(),
    };
    let (change, builds) = catalog
        .drop_materialized_view(&name, false, "drop materialized view tens")
        .unwrap()
        .unwrap();
    assert_eq!(builds, vec![(None, storage)]);
    // Only the catalog change reaches the store; the reclaim is what the
    // crash interrupted.
    database.engine().write_batch(&change.operations).unwrap();
    drop(database);

    let reopened = open(directory.path());
    assert!(
        reopened
            .catalog()
            .view_in(spyd_query::catalog::DEFAULT_SCHEMA, "tens")
            .is_none()
    );
    assert!(reopened.catalog().retired_builds().is_empty());
    assert_eq!(build_rows(&reopened, storage), 0);
}

#[test]
fn a_materialized_view_refresh_survives_a_pitr_restore() {
    let source = TempDir::new().unwrap();
    let base = TempDir::new().unwrap();
    let archive = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection pitr_numbers { id: u64 primary, n: u64 }",
    );
    run(
        &database,
        "pitr_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run(
        &database,
        "create materialized view pitr_tens as pitr_numbers | pick id, n",
    );
    let old = view_build_storage(&database, "pitr_tens");
    assert_eq!(build_rows(&database, old), 2);
    database.backup_to(base.path()).unwrap();

    run(&database, "pitr_numbers | insert { id: 3, n: 30 }");
    run(&database, "refresh materialized view pitr_tens");
    let new = view_build_storage(&database, "pitr_tens");
    let expected = vec![
        vec![Value::U64(1), Value::U64(10)],
        vec![Value::U64(2), Value::U64(20)],
        vec![Value::U64(3), Value::U64(30)],
    ];
    assert_eq!(run(&database, "pitr_tens | sort id").rows, expected);
    let target = database.last_lsn();
    let archived = database.archive_wal_to(archive.path()).unwrap();
    assert!(archived >= target);

    let restored = Database::restore_to_lsn(
        base.path(),
        archive.path(),
        restore.path(),
        target,
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(run(&restored, "pitr_tens | sort id").rows, expected);
    assert_eq!(view_build_storage(&restored, "pitr_tens"), new);
    assert_eq!(
        build_rows(&restored, old),
        0,
        "the restored store still holds the build that the refresh replaced"
    );
    assert_eq!(build_rows(&restored, new), 3);
    drop(restored);

    let reopened = open(restore.path());
    assert_eq!(run(&reopened, "pitr_tens | sort id").rows, expected);
    assert_eq!(build_rows(&reopened, old), 0);
    assert_eq!(build_rows(&reopened, new), 3);
}

#[test]
fn intersect_all_and_except_all_keep_multiset_cardinality() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection set_left { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "create collection set_right { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "set_left | insert [{ id: 1, value: 7 }, { id: 2, value: 7 }, { id: 3, value: 8 }]",
    );
    run(
        &database,
        "set_right | insert [{ id: 1, value: 7 }, { id: 2, value: 7 }, { id: 3, value: 9 }]",
    );
    let shared = run(
        &database,
        "(set_left | pick value) | intersect all (set_right | pick value) | sort value",
    );
    assert_eq!(
        shared.column("value").unwrap(),
        vec![Value::U64(7), Value::U64(7)]
    );
    let missing = run(
        &database,
        "(set_left | pick value) | except all (set_right | pick value) | sort value",
    );
    assert_eq!(missing.column("value").unwrap(), vec![Value::U64(8)]);
}

#[test]
fn ctes_and_correlated_exists_work_end_to_end() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection cte_users { uid: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection cte_orders { oid: u64 primary, user_id: u64 }",
    );
    run(
        &database,
        "cte_users | insert [{ uid: 1, name: \"Ann\" }, { uid: 2, name: \"Ben\" }]",
    );
    run(&database, "cte_orders | insert [{ oid: 10, user_id: 1 }]");
    let cte = run(
        &database,
        "with named as (cte_users | pick uid, name) | named | sort uid",
    );
    assert_eq!(cte.rows.len(), 2);
    let chained = run(
        &database,
        "with named as (cte_users | pick uid, name), older as (named | where uid > 1) | older | pick uid",
    );
    assert_eq!(chained.rows, vec![vec![Value::U64(2)]]);
    let correlated = run(
        &database,
        "cte_users | where exists (cte_orders | where user_id == uid) | pick uid",
    );
    assert_eq!(correlated.rows, vec![vec![Value::U64(1)]]);
    let not_exists = run(
        &database,
        "cte_users | where not exists (cte_orders | where user_id == uid) | pick uid",
    );
    assert_eq!(not_exists.rows, vec![vec![Value::U64(2)]]);
    let plan = run(
        &database,
        "explain cte_users | where not exists (cte_orders | where user_id == uid)",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("anti join"), "{text}");
    let plan = run(
        &database,
        "explain cte_users | where exists (cte_orders | where user_id == uid)",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("semi join"), "{text}");
    let membership = run(
        &database,
        "cte_users | where uid in (cte_orders | where user_id == cte_users.uid | pick user_id) | pick uid",
    );
    assert_eq!(membership.rows, vec![vec![Value::U64(1)]]);
    let plan = run(
        &database,
        "explain cte_users | where uid in (cte_orders | where user_id == cte_users.uid | pick user_id)",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("semi join"), "{text}");
    let negated = run(
        &database,
        "cte_users | where uid not in (cte_orders | where user_id == cte_users.uid | pick user_id) | pick uid",
    );
    assert_eq!(negated.rows, vec![vec![Value::U64(2)]]);
    let guarded = run(
        &database,
        "cte_users | where exists (cte_orders | where user_id == uid and oid > 10) | count",
    );
    assert_eq!(guarded.rows[0][0], Value::U64(0));
    let transformed = run(
        &database,
        "cte_users | where uid in (cte_orders | where user_id == cte_users.uid | pick user_id + 1) | count",
    );
    assert_eq!(transformed.rows[0][0], Value::U64(0));
    let scalar = run(
        &database,
        "cte_users | sort uid | pick uid, (cte_orders | where user_id == uid | pick user_id | take 1) as matched",
    );
    assert_eq!(scalar.rows[0][1], Value::U64(1));
    assert_eq!(scalar.rows[1][1], Value::Null);
    assert!(
        database
            .execute("with x as (cte_users | pick uid), x as (cte_orders | pick oid) | x")
            .is_err()
    );
}

/// The seed of the recursive tests: one row, `n = 1`.
fn recursive_seed(database: &Database) {
    run(database, "create collection rec_seed { n: u64 primary }");
    run(database, "rec_seed | insert { n: 1 }");
}

#[test]
fn recursive_ctes_count_to_five() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    recursive_seed(&database);

    let counted = run(
        &database,
        "with recursive counting as (\
            rec_seed | pick n \
            | union all (counting | where n < 5 | pick n + 1)\
        ) | counting | sort n",
    );
    assert_eq!(
        counted.column("n").unwrap(),
        vec![
            Value::U64(1),
            Value::U64(2),
            Value::U64(3),
            Value::U64(4),
            Value::U64(5),
        ]
    );

    // `count` reads no column of the definition, and the rounds still carry
    // the value that the recursive term reads.
    assert_eq!(
        run(
            &database,
            "with recursive counting as (\
                rec_seed | pick n \
                | union all (counting | where n < 5 | pick n + 1)\
            ) | counting | count",
        )
        .rows,
        vec![vec![Value::U64(5)]]
    );

    // The plan names the definition and says how it adds its rows.
    let explained = run(
        &database,
        "explain with recursive counting as (\
            rec_seed | pick n \
            | union all (counting | where n < 5 | pick n + 1)\
        ) | counting | sort n",
    );
    let plan = strings(&explained, "plan").join("\n");
    assert!(plan.contains("recursive `counting` (union all)"), "{plan}");
    assert!(plan.contains("the rows of the previous round"), "{plan}");

    // A definition that is written after a recursive one reads it.
    let chained = run(
        &database,
        "with recursive counting as (\
            rec_seed | pick n \
            | union all (counting | where n < 5 | pick n + 1)\
        ), high as (counting | where n > 3) | high | sort n",
    );
    assert_eq!(
        chained.column("n").unwrap(),
        vec![Value::U64(4), Value::U64(5)]
    );

    // A parameter of the statement reaches the recursive term.
    let stopped = database
        .execute_with(
            "with recursive counting as (\
                rec_seed | pick n \
                | union all (counting | where n < $1 | pick n + 1)\
            ) | counting | sort n",
            &[Value::U64(3)],
        )
        .unwrap();
    assert_eq!(
        stopped.column("n").unwrap(),
        vec![Value::U64(1), Value::U64(2), Value::U64(3)]
    );

    // `union` drops the rows that the definition already has, and `union all`
    // keeps them, so the same cycle ends with one and not with the other.
    let deduplicated = run(
        &database,
        "with recursive pingpong as (\
            rec_seed | pick n \
            | union (pingpong | pick case when n == 1 then n + 1 else n - 1 end as n)\
        ) | pingpong | sort n",
    );
    assert_eq!(
        deduplicated.column("n").unwrap(),
        vec![Value::U64(1), Value::U64(2)]
    );
}

#[test]
fn a_recursive_cte_that_never_ends_is_stopped() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    recursive_seed(&database);

    // Every round produces the row that the previous one produced.
    let message = error(
        &database,
        "with recursive spin as (rec_seed | pick n | union all (spin | pick n)) | spin",
    );
    assert!(message.contains("did not reach a fixed point"), "{message}");
    assert!(message.contains("`spin`"), "{message}");
    assert!(message.contains("1000 rounds"), "{message}");

    // Every round doubles the rows, so the row bound stops the recursion
    // before the rounds do.
    run(&database, "create collection rec_pair { k: u64 primary }");
    run(&database, "rec_pair | insert [{ k: 1 }, { k: 2 }]");
    let message = error(
        &database,
        "with recursive doubling as (\
            rec_seed | pick n \
            | union all (doubling | cross_join rec_pair | pick n)\
        ) | doubling | count",
    );
    assert!(message.contains("more than 100000 rows"), "{message}");
    assert!(message.contains("`doubling`"), "{message}");
}

#[test]
fn recursive_ctes_refuse_the_shapes_they_cannot_run() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    recursive_seed(&database);

    // A definition without a union has no term to repeat.
    let message = error(&database, "with recursive flat as (flat | pick n) | flat");
    assert!(message.contains("has no `union`"), "{message}");

    // The base may not read the name that is being defined.
    let message = error(
        &database,
        "with recursive t as (t | pick n | union all (t | pick n)) | t",
    );
    assert!(message.contains("outside the term"), "{message}");

    // The recursive term reads the work table once.
    let message = error(
        &database,
        "with recursive t as (\
            rec_seed | pick n \
            | union all (t | join t as copy on copy.n == n | pick copy.n)\
        ) | t",
    );
    assert!(message.contains("reads `t` 2 times"), "{message}");

    // A term that reads the name somewhere else does not continue the
    // recursion from the rows of the previous round.
    let message = error(
        &database,
        "with recursive t as (\
            rec_seed | pick n \
            | union all (rec_seed | join t as copy on copy.n == n | pick n)\
        ) | t",
    );
    assert!(message.contains("must read `t` as its source"), "{message}");

    // The union that joins the term ends the definition.
    let message = error(
        &database,
        "with recursive t as (\
            rec_seed | pick n | union all (t | pick n) | where n > 1\
        ) | t",
    );
    assert!(message.contains("must be the last operation"), "{message}");

    // Only union and union all add the rows of a recursion.
    let message = error(
        &database,
        "with recursive t as (rec_seed | pick n | intersect (t | pick n)) | t",
    );
    assert!(message.contains("not `intersect`"), "{message}");

    // A definition that reads itself needs the recursive block.
    let message = error(
        &database,
        "with t as (rec_seed | pick n | union all (t | pick n)) | t",
    );
    assert!(message.contains("`with recursive`"), "{message}");

    // A reference inside a subquery of the term cannot be bound per round.
    let message = error(
        &database,
        "with recursive t as (\
            rec_seed | pick n \
            | union all (t | where exists (t | where n == n) | pick n)\
        ) | t",
    );
    assert!(message.contains("inside a subquery"), "{message}");
}

#[test]
fn recursive_ctes_read_only_the_rows_of_their_session() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection rec_docs { id: u64 primary, tenant: u64 }",
    );
    run(
        &database,
        "rec_docs | insert [\
            { id: 1, tenant: 1 }, { id: 2, tenant: 1 }, \
            { id: 3, tenant: 2 }, { id: 4, tenant: 1 }\
        ]",
    );
    run(
        &database,
        "create role recursive_reader { grant select on collection(rec_docs) }",
    );
    run(
        &database,
        "policy recursive_visible on rec_docs { filter: session.user_id == row.tenant }",
    );
    let alice = Session::new("alice", ["recursive_reader"]).with_user_id(1);
    let bob = Session::new("bob", ["recursive_reader"]).with_user_id(2);
    let walk = "with recursive chain as (\
        rec_docs | where id == $1 | pick id \
        | union all (chain | join rec_docs as next on next.id == id + 1 | pick next.id)\
    ) | chain | sort id";
    // The policy hides row 3 from alice, so the walk stops at 2.
    let alice_rows = database
        .execute_with_as(&alice, walk, &[Value::U64(1)])
        .unwrap();
    assert_eq!(
        alice_rows.column("id").unwrap(),
        vec![Value::U64(1), Value::U64(2)]
    );
    // Bob may see row 3 only, so a walk that starts at 1 sees nothing.
    let bob_rows = database
        .execute_with_as(&bob, walk, &[Value::U64(1)])
        .unwrap();
    assert!(bob_rows.rows.is_empty(), "{bob_rows:?}");
    // Started at his own row, the walk of bob stops before the row of alice.
    let bob_rows = database
        .execute_with_as(&bob, walk, &[Value::U64(3)])
        .unwrap();
    assert_eq!(bob_rows.column("id").unwrap(), vec![Value::U64(3)]);
}

#[test]
fn a_recursive_cte_works_in_a_subquery_a_view_and_a_prepared_statement() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    recursive_seed(&database);

    let definition = "with recursive counting as (\
        rec_seed | pick n \
        | union all (counting | where n < 5 | pick n + 1)\
    )";

    // A subquery is resolved before the outer plan runs, and a recursive
    // definition inside one is resolved with it.
    let subquery = run(
        &database,
        &format!("rec_seed | where exists ({definition} | counting | where n == 3) | pick n"),
    );
    assert_eq!(subquery.rows, vec![vec![Value::U64(1)]]);

    // A view stores the text of the definition and expands it where the view
    // is read.
    run(
        &database,
        &format!("create view counted as {definition} | counting | sort n"),
    );
    assert_eq!(
        run(&database, "counted | count").rows,
        vec![vec![Value::U64(5)]]
    );

    // The plan of a read is analyzed once and may run more than once.
    let prepared = database
        .prepare_as(
            &Session::system(),
            &format!("{definition} | counting | count"),
        )
        .unwrap();
    for _ in 0..2 {
        let result = database
            .execute_prepared_as(&Session::system(), &prepared, &[], &HashMap::new(), None)
            .unwrap();
        assert_eq!(result.rows, vec![vec![Value::U64(5)]]);
    }
}

#[test]
fn a_recursive_cte_stays_inside_its_tenant() {
    let directory = TempDir::new().unwrap();
    let mut config = config(directory.path());
    config.security.multi_tenant_enabled = true;
    let database = Database::open(&config).unwrap();
    database
        .execute("create collection rec_tenant_rows { id: u64 primary }")
        .unwrap();
    let one = Session::system().with_tenant(1);
    let two = Session::system().with_tenant(2);
    database
        .execute_as(&one, "rec_tenant_rows | insert [{ id: 1 }, { id: 2 }]")
        .unwrap();
    database
        .execute_as(
            &two,
            "rec_tenant_rows | insert [{ id: 1 }, { id: 2 }, { id: 3 }]",
        )
        .unwrap();
    let walk = "with recursive chain as (\
        rec_tenant_rows | where id == 1 | pick id \
        | union all (chain | join rec_tenant_rows as next on next.id == id + 1 | pick next.id)\
    ) | chain | sort id";
    assert_eq!(
        database
            .execute_as(&one, walk)
            .unwrap()
            .column("id")
            .unwrap(),
        vec![Value::U64(1), Value::U64(2)]
    );
    assert_eq!(
        database
            .execute_as(&two, walk)
            .unwrap()
            .column("id")
            .unwrap(),
        vec![Value::U64(1), Value::U64(2), Value::U64(3)]
    );
}

#[test]
fn rollup_cube_repeated_sets_and_null_keys_have_correct_cardinality() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection g_sales { id: u64 primary, region: text, amount: i64 }",
    );
    run(
        &database,
        "g_sales | insert [{ id: 1, region: \"north\", amount: 10 }, { id: 2, region: \"south\", amount: 20 }, { id: 3, region: \"north\", amount: 5 }, { id: 4, region: null, amount: 7 }]",
    );
    let rollup = run(
        &database,
        "g_sales | group by rollup(region) | agg sum(amount) as total, count() as n",
    );
    assert_eq!(rollup.rows.len(), 4);
    let mut totals: Vec<i64> = rollup
        .rows
        .iter()
        .map(|row| match row[1] {
            Value::I64(value) => value,
            ref other => panic!("not i64: {other:?}"),
        })
        .collect();
    totals.sort_unstable();
    assert_eq!(totals, vec![7, 15, 20, 42]);
    let cube = run(
        &database,
        "g_sales | group by cube(region, amount) | agg count() as n",
    );
    assert_eq!(cube.rows.len(), 12);
    let repeated = run(
        &database,
        "g_sales | group by grouping sets ((region), (region)) | agg count() as n",
    );
    assert_eq!(repeated.rows.len(), 6);
    let composed = run(
        &database,
        "with grouped as (g_sales | group by rollup(region) | agg sum(amount) as total) | grouped | count",
    );
    assert_eq!(composed.rows[0][0], Value::U64(4));
    assert!(database
        .execute("g_sales | group by cube(region, amount, id, region, amount, id, region) | agg count() as n")
        .is_err());
    assert!(
        database
            .execute("g_sales | group by rollup(region) | agg grouping(region) as g, count() as n")
            .is_err()
    );
}

#[test]
fn schemas_qualify_objects_and_survive_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create schema sales");
    run(
        &database,
        "create collection public.orders { id: u64 primary, value: i64 }",
    );
    run(
        &database,
        "create collection sales.orders { id: u64 primary, value: i64 }",
    );
    run(&database, "public.orders | insert { id: 1, value: 10 }");
    run(&database, "sales.orders | insert { id: 1, value: 20 }");
    assert_eq!(
        run(&database, "orders | pick value").rows,
        vec![vec![Value::I64(10)]]
    );
    assert_eq!(
        run(&database, "sales.orders | pick value").rows,
        vec![vec![Value::I64(20)]]
    );
    assert!(database.execute("drop schema sales").is_err());
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "sales.orders | pick value").rows,
        vec![vec![Value::I64(20)]]
    );
    run(&database, "drop schema sales cascade");
    assert!(database.execute("sales.orders | count").is_err());
    assert!(database.execute("drop schema public").is_err());
}

#[test]
fn nocase_collation_affects_equality_order_grouping_and_uniqueness() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection collated { id: u64 primary, name: text collation nocase }",
    );
    run(
        &database,
        "collated | insert [{ id: 1, name: \"Alice\" }, { id: 2, name: \"bob\" }, { id: 3, name: \"ALICE\" }]",
    );
    assert_eq!(
        run(&database, "collated | where name == \"alice\" | count").rows[0][0],
        Value::U64(2)
    );
    assert_eq!(
        run(&database, "collated | sort name | pick name").rows,
        vec![
            vec![Value::Text(Arc::from("Alice"))],
            vec![Value::Text(Arc::from("ALICE"))],
            vec![Value::Text(Arc::from("bob"))],
        ]
    );
    assert_eq!(
        run(
            &database,
            "collated | group by name | agg count() as n | count"
        )
        .rows[0][0],
        Value::U64(2)
    );
    assert!(
        database
            .execute(
                "create collection collated_unique { id: u64 primary, name: text unique collation nocase }"
            )
            .is_err()
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "collated | where name == \"BOB\" | count").rows[0][0],
        Value::U64(1)
    );
}

#[test]
fn a_collate_expression_overrides_the_field_collation_and_lists_the_catalogue() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection expression_collated { id: u64 primary, name: text }",
    );
    run(
        &database,
        "expression_collated | insert [{ id: 1, name: \"Alice\" }, { id: 2, name: \"bob\" }, { id: 3, name: \"ALICE\" }]",
    );
    run(
        &database,
        "create index by_name on expression_collated (name)",
    );

    assert_eq!(
        run(
            &database,
            "expression_collated | where name == \"alice\" | count",
        )
        .rows[0][0],
        Value::U64(0)
    );
    assert_eq!(
        run(
            &database,
            "expression_collated | where name collate nocase == \"alice\" | count",
        )
        .rows[0][0],
        Value::U64(2)
    );
    assert_eq!(
        run(
            &database,
            "expression_collated | group by name collate nocase | agg count() as n | count",
        )
        .rows[0][0],
        Value::U64(2)
    );
    assert_eq!(
        run(
            &database,
            "expression_collated | distinct name collate nocase | count",
        )
        .rows[0][0],
        Value::U64(2)
    );
    assert_eq!(
        run(
            &database,
            "expression_collated | sort name collate nocase | pick name",
        )
        .rows,
        vec![
            vec![Value::Text(Arc::from("Alice"))],
            vec![Value::Text(Arc::from("ALICE"))],
            vec![Value::Text(Arc::from("bob"))],
        ]
    );
    assert_eq!(
        run(
            &database,
            "expression_collated | where name collate nocase == \"BOB\" | pick id",
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run(
            &database,
            "expression_collated | where name collate nocase in [\"alice\", \"bob\"] | count",
        )
        .rows[0][0],
        Value::U64(3)
    );
    assert_eq!(
        run(
            &database,
            "expression_collated | where name collate nocase between \"a\" and \"c\" | count",
        )
        .rows[0][0],
        Value::U64(3)
    );
    run(
        &database,
        "create collection expression_collated_other { id: u64 primary, name: text }",
    );
    run(
        &database,
        "expression_collated_other | insert { id: 1, name: \"ALICE\" }",
    );
    assert_eq!(
        run(
            &database,
            "expression_collated | join expression_collated_other on expression_collated.name collate nocase == expression_collated_other.name | count",
        )
        .rows[0][0],
        Value::U64(2)
    );

    let non_text = error(
        &database,
        "expression_collated | where id collate nocase == 1",
    );
    assert!(non_text.contains("text"), "{non_text}");
    let unknown = error(
        &database,
        "expression_collated | where name collate missing == \"Alice\"",
    );
    assert!(unknown.contains("no collation"), "{unknown}");

    let catalogue = run(&database, "system | stats collations");
    let names = strings(&catalogue, "name");
    assert_eq!(&names[..2], ["binary", "nocase"]);
    assert!(names.iter().any(|name| name == "de-DE"));
    let key_capable = catalogue
        .column("key_capable")
        .expect("the catalogue reports key support");
    assert_eq!(&key_capable[..2], &[Value::Bool(true), Value::Bool(false)]);
    assert!(
        key_capable[2..]
            .iter()
            .all(|value| value == &Value::Bool(false))
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(
            &database,
            "expression_collated | where name collate nocase == \"alice\" | count",
        )
        .rows[0][0],
        Value::U64(2)
    );
}

#[test]
fn time_series_collections_validate_and_bucket_time() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection ts_metrics { ts: timestamp primary, host: string, cpu: f64, \
         timeseries (ts, bucket 1h) }",
    );
    run(
        &database,
        r#"ts_metrics | insert [
            { ts: "2026-10-01T10:05:00Z", host: "a", cpu: 10.0 },
            { ts: "2026-10-01T10:55:00Z", host: "a", cpu: 20.0 },
            { ts: "2026-10-01T11:05:00Z", host: "b", cpu: 30.0 }
        ]"#,
    );
    assert_eq!(
        run(
            &database,
            "ts_metrics | pick ts, time_bucket(ts, 1h) as bucket | sort ts",
        )
        .rows,
        vec![
            vec![
                Value::Timestamp(1_790_849_100_000_000),
                Value::Timestamp(1_790_848_800_000_000),
            ],
            vec![
                Value::Timestamp(1_790_852_100_000_000),
                Value::Timestamp(1_790_848_800_000_000),
            ],
            vec![
                Value::Timestamp(1_790_852_700_000_000),
                Value::Timestamp(1_790_852_400_000_000),
            ],
        ]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "ts_metrics | where host == \"b\" | pick cpu").rows,
        vec![vec![Value::F64(30.0)]]
    );
    assert!(
        error(
            &database,
            "create collection bad_ts { ts: timestamp primary, timeseries (ts, bucket 0s) }"
        )
        .contains("positive")
    );
    assert!(
        error(
            &database,
            "create collection bad_ts { id: u64 primary, timeseries (id, bucket 1h) }"
        )
        .contains("timestamp")
    );
}

#[test]
fn locale_collation_orders_groups_and_survives_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection locale_names { id: u64 primary, name: string(20) collation \"de-DE\" }",
    );
    run(
        &database,
        r#"locale_names | insert [
            { id: 1, name: "z" },
            { id: 2, name: "ä" },
            { id: 3, name: "a" }
        ]"#,
    );
    assert_eq!(
        run(&database, "locale_names | sort name | pick name").rows,
        vec![
            vec![Value::String("a".into())],
            vec![Value::String("ä".into())],
            vec![Value::String("z".into())],
        ]
    );
    assert_eq!(
        run(
            &database,
            "locale_names | group by name | agg count() as n | sort name",
        )
        .rows,
        vec![
            vec![Value::String("a".into()), Value::U64(1)],
            vec![Value::String("ä".into()), Value::U64(1)],
            vec![Value::String("z".into()), Value::U64(1)],
        ]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "locale_names | sort name | pick name").rows,
        vec![
            vec![Value::String("a".into())],
            vec![Value::String("ä".into())],
            vec![Value::String("z".into())],
        ]
    );
}

#[test]
fn uuid_values_round_trip_query_and_enforce_primary_keys() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection uuid_rows { id: uuid primary, parent: uuid }",
    );
    run(
        &database,
        "uuid_rows | insert [{ id: \"00000000-0000-0000-0000-000000000002\", parent: \"00000000-0000-0000-0000-000000000001\" }, { id: \"00000000-0000-0000-0000-000000000001\", parent: null }]",
    );
    let rows = run(&database, "uuid_rows | sort id | pick id, parent");
    assert_eq!(rows.rows.len(), 2);
    assert!(
        database
            .execute(
                "uuid_rows | insert { id: \"00000000-0000-0000-0000-000000000001\", parent: null }"
            )
            .is_err()
    );
    assert!(
        database
            .execute("uuid_rows | insert { id: \"not-a-uuid\", parent: null }")
            .is_err()
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "uuid_rows | count").rows[0][0],
        Value::U64(2)
    );
}

#[test]
fn fulltext_postings_and_index_scan_agree() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection ft_diag { id: u64 primary, body: text, index ft_body on body using fulltext }",
    );
    run(
        &database,
        "ft_diag | insert { id: 1, body: \"quick brown fox\" }",
    );
    let catalog = database.catalog();
    let collection = catalog.collection_str("ft_diag").unwrap();
    let index = collection.index("ft_body").unwrap();
    let mut prefix = spyd_query::catalog::index_prefix_for(None, collection.id, index.id);
    prefix.push(0x01);
    let postings: Vec<_> = database
        .engine()
        .scan(&prefix, None)
        .unwrap()
        .into_iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .collect();
    let mut corpus_prefix = spyd_query::catalog::index_prefix_for(None, collection.id, index.id);
    corpus_prefix.push(0x00);
    let corpus: Vec<_> = database
        .engine()
        .scan(&corpus_prefix, None)
        .unwrap()
        .into_iter()
        .filter(|(key, _)| key.starts_with(&corpus_prefix))
        .collect();
    assert_eq!(postings.len(), 3);
    assert_eq!(corpus.len(), 1);
    assert_eq!(
        run(
            &database,
            "ft_diag | where match(body, \"quick fox\") | pick id"
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn fulltext_ranking_updates_deletes_and_reopens() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection ft_rank {
            id: u64 primary,
            body: text,
            index ft_body on body using fulltext
        }",
    );
    run(
        &database,
        r#"ft_rank | insert [
            { id: 1, body: "fox fox fox" },
            { id: 2, body: "fox" },
            { id: 3, body: "fox dog cat bird" }
        ]"#,
    );

    let ranked = run(
        &database,
        r#"ft_rank | where match(body, "fox") | sort -score(body, "fox") | pick id"#,
    );
    assert_eq!(ranked.rows[0][0], Value::U64(1));

    run(&database, r#"ft_rank | get id=1 | set { body: "dog" }"#);
    let after_update = run(
        &database,
        r#"ft_rank | where match(body, "fox") | pick id | sort id"#,
    );
    assert_eq!(
        after_update.rows,
        vec![vec![Value::U64(2)], vec![Value::U64(3)]]
    );

    run(&database, "ft_rank | get id=2 | delete");
    let after_delete = run(&database, r#"ft_rank | where match(body, "fox") | pick id"#);
    assert_eq!(after_delete.rows, vec![vec![Value::U64(3)]]);
    drop(database);

    let reopened = open(directory.path());
    let after_reopen = run(&reopened, r#"ft_rank | where match(body, "fox") | pick id"#);
    assert_eq!(after_reopen.rows, vec![vec![Value::U64(3)]]);
}

#[test]
fn hnsw_vector_index_returns_nearest_rows_and_maintains_entries() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection vecs { id: u64 primary, v: vector(3), index vec_idx on v using hnsw }",
    );
    for (id, values) in [
        (1u64, [1.0f32, 0.0, 0.0]),
        (2, [0.9, 0.1, 0.0]),
        (3, [0.0, 1.0, 0.0]),
    ] {
        database
            .execute_with(
                "vecs | insert { id: $1, v: $2 }",
                &[Value::U64(id), Value::Vector(Arc::from(values))],
            )
            .unwrap();
    }
    let query = Value::Vector(Arc::from(vec![1.0f32, 0.0, 0.0]));
    let nearest = database
        .execute_with(
            "vecs | where nearest(v, $1, 2) | pick id",
            std::slice::from_ref(&query),
        )
        .unwrap();
    assert_eq!(nearest.rows, vec![vec![Value::U64(1)], vec![Value::U64(2)]]);
    run(&database, "vecs | where id == 2 | delete");
    let nearest = database
        .execute_with(
            "vecs | where nearest(v, $1, 2) | pick id",
            std::slice::from_ref(&query),
        )
        .unwrap();
    assert_eq!(nearest.rows, vec![vec![Value::U64(1)], vec![Value::U64(3)]]);
    assert!(
        database
            .execute_with(
                "vecs | where nearest(v, $1, 2) | count",
                &[Value::Vector(Arc::from(vec![1.0f32, 0.0]))],
            )
            .is_err()
    );
    drop(database);
    let database = open(directory.path());
    let nearest = database
        .execute_with("vecs | where nearest(v, $1, 1) | pick id", &[query])
        .unwrap();
    assert_eq!(nearest.rows, vec![vec![Value::U64(1)]]);
}

#[test]
fn a_continent_sized_polygon_with_a_lake_is_indexed_queried_and_removed() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection regions { id: u64 primary, area: geo_polygon, \
         index by_area on area using rtree }",
    );
    // About 100 by 70 degrees: millions of grid cells, which the cell format
    // refused and which no single write could hold.
    let continent = serde_json::json!({
        "type": "Polygon",
        "coordinates": [
            [[-20.0, -30.0], [80.0, -30.0], [80.0, 40.0], [-20.0, 40.0], [-20.0, -30.0]],
            [[10.0, 0.0], [30.0, 0.0], [30.0, 20.0], [10.0, 20.0], [10.0, 0.0]]
        ]
    });
    let island = serde_json::json!({
        "type": "Polygon",
        "coordinates": [[[15.0, 5.0], [16.0, 5.0], [16.0, 6.0], [15.0, 6.0], [15.0, 5.0]]]
    });
    for (id, area) in [(1u64, continent), (2, island)] {
        database
            .execute_with(
                "regions | insert { id: $1, area: $2 }",
                &[Value::U64(id), Value::Json(area)],
            )
            .unwrap();
    }
    let ids = |lat: f64, lng: f64| {
        let rows = database
            .execute_with(
                "regions | where geo_contains(area, $1, $2) | sort id | pick id",
                &[Value::F64(lat), Value::F64(lng)],
            )
            .unwrap()
            .rows;
        rows.into_iter()
            .map(|row| match row[0] {
                Value::U64(id) => id,
                ref other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(-25.0, 70.0), vec![1], "inside the continent");
    assert_eq!(ids(10.0, 20.0), Vec::<u64>::new(), "in the lake");
    assert_eq!(ids(5.5, 15.5), vec![2], "on the island in the lake");
    assert_eq!(ids(50.0, 0.0), Vec::<u64>::new(), "outside both");
    // The planner reads the index for it.
    let plan = run(
        &database,
        "explain regions | where geo_contains(area, -25, 70) | pick id",
    );
    assert!(
        strings(&plan, "plan")
            .iter()
            .any(|line| line.contains("by_area")),
        "{:?}",
        strings(&plan, "plan")
    );

    run(&database, "regions | where id == 1 | delete");
    assert_eq!(ids(-25.0, 70.0), Vec::<u64>::new());
    assert_eq!(ids(5.5, 15.5), vec![2]);
}

#[test]
fn polygon_index_answers_contains_queries() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection polygon_places { id: u64 primary, area: geo_polygon, \
         index geo_area on area using rtree }",
    );
    let small = serde_json::json!({
        "type": "Polygon",
        "coordinates": [[[-1.0, -1.0], [1.0, -1.0], [1.0, 1.0], [-1.0, 1.0], [-1.0, -1.0]]]
    });
    let hole = serde_json::json!({
        "type": "Polygon",
        "coordinates": [
            [[-2.0, -2.0], [2.0, -2.0], [2.0, 2.0], [-2.0, 2.0], [-2.0, -2.0]],
            [[-0.5, -0.5], [-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]
        ]
    });
    for (id, polygon) in [(1u64, small), (2, hole)] {
        database
            .execute_with(
                "polygon_places | insert { id: $1, area: $2 }",
                &[Value::U64(id), Value::Json(polygon)],
            )
            .unwrap();
    }
    assert_eq!(
        run(
            &database,
            "polygon_places | where geo_contains(area, 0, 0) | pick id",
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &database,
            "polygon_places | where geo_contains(area, 1.5, 1.5) | pick id",
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run(
            &database,
            "polygon_places | where geo_contains(area, 0.75, 0.75) | count",
        )
        .rows[0][0],
        Value::U64(2)
    );
    run(&database, "polygon_places | where id == 1 | delete");
    assert_eq!(
        run(
            &database,
            "polygon_places | where geo_contains(area, 0, 0) | count",
        )
        .rows[0][0],
        Value::U64(0)
    );
    database
        .execute_with(
            "polygon_places | where id == 2 | set { area: $1 }",
            &[Value::Json(serde_json::json!({
                "type": "Polygon",
                "coordinates": [
                    [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]]
                ]
            }))],
        )
        .unwrap();
    assert_eq!(
        run(
            &database,
            "polygon_places | where geo_contains(area, 0.5, 0.5) | pick id",
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run(
            &database,
            "polygon_places | where geo_contains(area, 1.5, 1.5) | count",
        )
        .rows[0][0],
        Value::U64(0)
    );
    run(
        &database,
        "create collection polygon_scan { id: u64 primary, area: geo_polygon }",
    );
    database
        .execute_with(
            "polygon_scan | insert { id: $1, area: $2 }",
            &[
                Value::U64(2),
                Value::Json(serde_json::json!({
                    "type": "Polygon",
                    "coordinates": [
                        [[-2.0, -2.0], [2.0, -2.0], [2.0, 2.0], [-2.0, 2.0], [-2.0, -2.0]],
                        [[-0.5, -0.5], [-0.5, 0.5], [0.5, 0.5], [0.5, -0.5], [-0.5, -0.5]]
                    ]
                })),
            ],
        )
        .unwrap();
    assert_eq!(
        run(
            &database,
            "polygon_scan | where geo_contains(area, 0, 0) | count",
        )
        .rows[0][0],
        Value::U64(0)
    );
    assert_eq!(
        run(
            &database,
            "polygon_scan | where geo_contains(area, 1.5, 1.5) | count",
        )
        .rows[0][0],
        Value::U64(1)
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(
            &database,
            "polygon_places | where geo_contains(area, 0.5, 0.5) | pick id",
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );
}

#[test]
fn geo_index_answers_box_radius_and_nearest_queries() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection geo_places { id: u64 primary, p: geo_point, index geo_idx on p using rtree }",
    );
    for (id, lat, lng) in [(1u64, 0.0f64, 0.0f64), (2, 0.0, 1.0), (3, 10.0, 10.0)] {
        database
            .execute_with(
                "geo_places | insert { id: $1, p: $2 }",
                &[Value::U64(id), Value::GeoPoint { lat, lng }],
            )
            .unwrap();
    }
    assert_eq!(
        run(
            &database,
            "geo_places | where geo_within(p, -1, -1, 1, 2) | count"
        )
        .rows[0][0],
        Value::U64(2)
    );
    assert_eq!(
        run(
            &database,
            "geo_places | where geo_radius(p, 0, 0, 120000) | count"
        )
        .rows[0][0],
        Value::U64(2)
    );
    assert_eq!(
        run(
            &database,
            "geo_places | where geo_near(p, 0, 0, 2) | pick id"
        )
        .rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
    run(&database, "geo_places | where id == 2 | delete");
    assert_eq!(
        run(
            &database,
            "geo_places | where geo_near(p, 0, 0, 2) | pick id"
        )
        .rows,
        vec![vec![Value::U64(1)], vec![Value::U64(3)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(
            &database,
            "geo_places | where geo_within(p, -1, -1, 1, 1) | count"
        )
        .rows[0][0],
        Value::U64(1)
    );
}

#[test]
fn one_spydql_query_combines_row_fulltext_vector_and_geo() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection omni_docs { id: u64 primary, region: u64, body: text, v: vector(3), p: geo_point, index ft on body using fulltext, index hnsw_v on v using hnsw, index rtree_p on p using rtree }",
    );
    for (id, region, body, vector, lat, lng) in [
        (1u64, 1u64, "quick brown fox", [1.0f32, 0.0, 0.0], 0.0, 0.0),
        (2, 1, "quick dog", [0.9, 0.1, 0.0], 0.0, 1.0),
        (3, 2, "slow fox", [0.0, 1.0, 0.0], 10.0, 10.0),
    ] {
        database
            .execute_with(
                "omni_docs | insert { id: $1, region: $2, body: $3, v: $4, p: $5 }",
                &[
                    Value::U64(id),
                    Value::U64(region),
                    Value::Text(Arc::from(body)),
                    Value::Vector(Arc::from(vector)),
                    Value::GeoPoint { lat, lng },
                ],
            )
            .unwrap();
    }
    let query = Value::Vector(Arc::from(vec![1.0f32, 0.0, 0.0]));
    let result = database
        .execute_with(
            "with nearby as (omni_docs | where nearest(v, $1, 2) | pick id) \
             | omni_docs | where id in (nearby | pick id) and match(body, \"fox\") and geo_within(p, -1, -1, 1, 2) and region == 1 \
             | pick id",
            std::slice::from_ref(&query),
        )
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::U64(1)]]);
    let combined = database
        .execute_with(
            "omni_docs | where nearest(v, $1, 2) and match(body, \"fox\") and geo_within(p, -1, -1, 1, 2) and region == 1 | pick id",
            std::slice::from_ref(&query),
        )
        .unwrap();
    assert_eq!(combined.rows, vec![vec![Value::U64(1)]]);
    let plan = run(
        &database,
        "explain omni_docs | where nearest(v, [1.0, 0.0, 0.0], 2) and match(body, \"fox\") and geo_within(p, -1, -1, 1, 2) and region == 1",
    );
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("intersect"), "{text}");
}

#[test]
fn network_bit_and_xml_types_round_trip_and_query() {
    use spyd_core::types::bits::BitString;
    use spyd_core::types::network::{Cidr, Inet, Macaddr};
    use spyd_core::types::xml::Xml;

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection typed { id: u64 primary, ip: inet, net: cidr, mac: macaddr, flags: bit(8), doc: xml, index by_ip on ip }",
    );
    database
        .execute_with(
            "typed | insert { id: 1, ip: $1, net: $2, mac: $3, flags: $4, doc: $5 }",
            &[
                Value::Inet(Inet::parse("192.0.2.10").unwrap()),
                Value::Cidr(Cidr::parse("192.0.2.0/24").unwrap()),
                Value::Macaddr(Macaddr::parse("08:00:2b:01:02:03").unwrap()),
                Value::Bit(BitString::parse("10101010").unwrap()),
                Value::Xml(Xml::parse("<a>1</a>").unwrap()),
            ],
        )
        .unwrap();
    database
        .execute_with(
            "typed | insert { id: 2, ip: $1, net: $2, mac: $3, flags: $4, doc: $5 }",
            &[
                Value::Inet(Inet::parse("192.0.2.9").unwrap()),
                Value::Cidr(Cidr::parse("192.0.2.0/24").unwrap()),
                Value::Macaddr(Macaddr::parse("08:00:2b:01:02:04").unwrap()),
                Value::Bit(BitString::parse("00000001").unwrap()),
                Value::Xml(Xml::parse("<a>2</a>").unwrap()),
            ],
        )
        .unwrap();
    assert_eq!(
        run(&database, "typed | where ip == \"192.0.2.10\" | pick id").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(&database, "typed | sort ip | pick id").rows,
        vec![vec![Value::U64(2)], vec![Value::U64(1)]]
    );
    assert!(database
        .execute("typed | insert { id: 3, ip: \"not-an-ip\", net: \"192.0.2.0/24\", mac: \"08:00:2b:01:02:05\", flags: null, doc: null }")
        .is_err());
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "typed | count").rows[0][0], Value::U64(2));
}

#[test]
fn typed_arrays_store_literals_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection arrays { id: u64 primary, tags: text[], nums: u64[] }",
    );
    database
        .execute("arrays | insert { id: 1, tags: [\"alpha\", \"beta\"], nums: [1, 2, null] }")
        .unwrap();
    assert!(
        database
            .execute("arrays | insert { id: 2, tags: [1], nums: [] }")
            .is_err()
    );
    let rows = run(&database, "arrays | pick tags, nums").rows;
    assert_eq!(rows.len(), 1);
    match (&rows[0][0], &rows[0][1]) {
        (Value::Array(tags), Value::Array(nums)) => {
            assert_eq!(tags.len(), 2);
            assert_eq!(nums.len(), 3);
            assert!(matches!(nums[2], Value::Null));
        }
        other => panic!("unexpected array row: {other:?}"),
    }
    assert!(
        database
            .execute("arrays | insert { id: 3, tags: [\"x\"], nums: [[1]] }")
            .is_err()
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "arrays | count").rows[0][0], Value::U64(1));
    assert_eq!(
        run(
            &database,
            "arrays | where array_length(tags) == 2 and array_contains(tags, \"alpha\") and tags[1] == \"alpha\" | pick id",
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &database,
            "arrays | where tags[0] is null and tags[99] is null | count"
        )
        .rows[0][0],
        Value::U64(1)
    );
}

#[test]
fn nested_arrays_store_index_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection matrices { id: u64 primary, grid: u64[][], index by_grid on grid }",
    );
    run(
        &database,
        "matrices | insert { id: 1, grid: [[1, 2], [3], null] }",
    );
    run(
        &database,
        "matrices | insert { id: 2, grid: [[4], [5, 6]] }",
    );
    assert!(
        database
            .execute("matrices | insert { id: 3, grid: [[1], [\"bad\"]] }")
            .is_err()
    );
    assert_eq!(
        run(&database, "matrices | where grid[1][2] == 2 | pick id").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &database,
            "matrices | where array_length(grid) == 3 | pick id",
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &database,
            "matrices | where array_length(grid) == 2 | pick id",
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );
    let grid = Value::Array(Arc::from(vec![
        Value::Array(Arc::from(vec![Value::U64(1), Value::U64(2)])),
        Value::Array(Arc::from(vec![Value::U64(3)])),
        Value::Null,
    ]));
    assert_eq!(
        database
            .execute_with(
                "matrices | where grid == $1 | hint index(by_grid) | pick id",
                std::slice::from_ref(&grid),
            )
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    match &run(&database, "matrices | where id == 1 | pick grid").rows[0][0] {
        Value::Array(outer) => {
            assert_eq!(outer.len(), 3);
            assert!(matches!(&outer[0], Value::Array(inner) if inner.len() == 2));
            assert!(matches!(&outer[1], Value::Array(inner) if inner.len() == 1));
            assert!(matches!(&outer[2], Value::Null));
        }
        other => panic!("unexpected nested array: {other:?}"),
    }

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        database
            .execute_with(
                "matrices | where grid == $1 | hint index(by_grid) | pick id",
                std::slice::from_ref(&grid),
            )
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(&database, "matrices | where grid[2][2] == 6 | pick id").rows,
        vec![vec![Value::U64(2)]]
    );
    let deep = error(
        &database,
        "create collection too_deep { id: u64 primary, grid: u64[][][][][][][][][] }",
    );
    assert!(deep.contains("8 levels"), "{deep}");
}

#[test]
fn unnest_expands_arrays_in_order_and_skips_empty() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection unnested { id: u64 primary, tags: text[] }",
    );
    database
        .execute("unnested | insert { id: 1, tags: [\"b\", \"a\"] }")
        .unwrap();
    database
        .execute("unnested | insert { id: 2, tags: [] }")
        .unwrap();
    database
        .execute("unnested | insert { id: 3, tags: null }")
        .unwrap();
    assert_eq!(
        run(&database, "unnested | unnest tags as tag | pick tag").rows,
        vec![
            vec![Value::Text(Arc::from("b"))],
            vec![Value::Text(Arc::from("a"))],
        ]
    );
    assert_eq!(
        run(
            &database,
            "unnested | unnest tags as tag | sort tag | pick tag"
        )
        .rows,
        vec![
            vec![Value::Text(Arc::from("a"))],
            vec![Value::Text(Arc::from("b"))],
        ]
    );
    assert_eq!(
        run(&database, "unnested | unnest tags as tag | count").rows[0][0],
        Value::U64(2)
    );
}

#[test]
fn native_int8range_contains_overlaps_and_reopens() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection ranges { id: u64 primary, span: int8range }",
    );
    database
        .execute("ranges | insert { id: 1, span: int8range(1, 10) }")
        .unwrap();
    database
        .execute("ranges | insert { id: 2, span: int8range(10, 20) }")
        .unwrap();
    assert_eq!(
        run(
            &database,
            "ranges | where range_contains(span, 5) and range_overlaps(span, int8range(8, 12)) | pick id",
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &database,
            "ranges | where span == int8range(1, 10) | extend lower(span) as lo, upper(span) as hi | pick lo, hi",
        )
        .rows,
        vec![vec![Value::I64(1), Value::I64(10)]]
    );
    assert!(
        database
            .execute("ranges | insert { id: 3, span: int8range(10, 1) }")
            .is_err()
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "ranges | count").rows[0][0], Value::U64(2));
}

#[test]
fn enums_validate_order_index_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection moods { id: u64 primary, mood: enum(\"sad\", \"ok\", \"happy\"), index by_mood on mood }",
    );
    database
        .execute("moods | insert { id: 1, mood: \"happy\" }")
        .unwrap();
    database
        .execute("moods | insert { id: 2, mood: \"sad\" }")
        .unwrap();
    assert!(
        database
            .execute("moods | insert { id: 3, mood: \"angry\" }")
            .is_err()
    );
    assert_eq!(
        run(&database, "moods | where mood == \"happy\" | pick id").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(&database, "moods | sort mood | pick id").rows,
        vec![vec![Value::U64(2)], vec![Value::U64(1)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "moods | count").rows[0][0], Value::U64(2));
}

#[test]
fn hstore_values_validate_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection stores { id: u64 primary, attrs: hstore }",
    );
    database
        .execute("stores | insert { id: 1, attrs: { env: \"prod\", team: \"db\" } }")
        .unwrap();
    database
        .execute("stores | insert { id: 2, attrs: { env: \"test\", missing: null } }")
        .unwrap();
    assert!(
        database
            .execute("stores | insert { id: 3, attrs: { count: 3 } }")
            .is_err()
    );
    assert_eq!(run(&database, "stores | count").rows[0][0], Value::U64(2));
    assert_eq!(
        run(
            &database,
            "stores | where hstore_get(attrs, \"env\") == \"prod\" and hstore_has_key(attrs, \"team\") | pick id",
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &database,
            "stores | where hstore_has_key(attrs, \"missing\") | pick id",
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "stores | count").rows[0][0], Value::U64(2));
}

#[test]
fn inline_composites_store_and_expose_fields() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection composites { id: u64 primary, pair: row { a: u64, b: text } }",
    );
    database
        .execute("composites | insert { id: 1, pair: { a: 7, b: \"x\" } }")
        .unwrap();
    database
        .execute("composites | insert { id: 2, pair: { a: 8, b: null } }")
        .unwrap();
    assert!(
        database
            .execute("composites | insert { id: 3, pair: { a: 9, b: \"x\", c: 1 } }")
            .is_err()
    );
    assert!(
        database
            .execute("composites | insert { id: 4, pair: { a: \"bad\", b: \"x\" } }")
            .is_err()
    );
    assert_eq!(
        run(&database, "composites | where pair.a == 7 | pick pair.b").rows,
        vec![vec![Value::Text(Arc::from("x"))]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "composites | count").rows[0][0],
        Value::U64(2)
    );
}

#[test]
fn named_composite_types_resolve_persist_and_drop() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(&database, "create type pair as { a: u64, b: text }");
    let stored = database
        .catalog()
        .composite_type_in(spyd_query::catalog::DEFAULT_SCHEMA, "pair")
        .cloned()
        .expect("the named type was stored");
    assert_eq!(stored.fields.len(), 2);
    assert_eq!(stored.fields[0].name.as_ref(), "a");

    run(
        &database,
        "create collection named_composites { id: u64 primary, pair: pair }",
    );
    run(
        &database,
        "named_composites | insert { id: 1, pair: { a: 7, b: \"x\" } }",
    );
    assert_eq!(
        run(
            &database,
            "named_composites | where pair.a == 7 | pick pair.b"
        )
        .rows,
        vec![vec![Value::Text(Arc::from("x"))]]
    );

    run(&database, "create type outer as { id: u64, pair: pair }");
    run(
        &database,
        "create collection nested_composites { id: u64 primary, value: outer }",
    );
    run(
        &database,
        "nested_composites | insert { id: 1, value: { id: 9, pair: { a: 8, b: \"y\" } } }",
    );
    assert_eq!(
        run(
            &database,
            "nested_composites | where value.pair.a == 8 | pick value.id",
        )
        .rows,
        vec![vec![Value::U64(9)]]
    );

    run(&database, "create type matrix_box as { grid: u64[][] }");
    run(
        &database,
        "create collection matrix_boxes { id: u64 primary, box: matrix_box }",
    );
    run(
        &database,
        "matrix_boxes | insert { id: 1, box: { grid: [[1, 2], [3]] } }",
    );
    assert_eq!(
        run(
            &database,
            "matrix_boxes | where box.grid[2][1] == 3 | pick id",
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );

    let used = error(&database, "drop type pair");
    assert!(used.contains("used by"), "{used}");
    let duplicate = error(&database, "create type pair as { a: u64 }");
    assert!(duplicate.contains("exists already"), "{duplicate}");
    let builtin = error(&database, "create type text as { a: u64 }");
    assert!(builtin.contains("built-in"), "{builtin}");
    let empty = error(&database, "create type empty as {}");
    assert!(empty.contains("at least one"), "{empty}");
    let repeated = error(&database, "create type repeated as { a: u64, a: text }");
    assert!(repeated.contains("appears twice"), "{repeated}");
    let unknown = error(&database, "create type unknown as { a: missing }");
    assert!(unknown.contains("no type"), "{unknown}");

    let session = Session::system();
    let mut transaction = database.begin();
    transaction
        .execute(&session, "create type tx_pair as { a: u64 }")
        .unwrap();
    transaction
        .execute(
            &session,
            "create collection tx_composites { id: u64 primary, pair: tx_pair }",
        )
        .unwrap();
    transaction
        .execute(
            &session,
            "tx_composites | insert { id: 1, pair: { a: 11 } }",
        )
        .unwrap();
    transaction.commit().unwrap();
    assert_eq!(
        run(&database, "tx_composites | pick pair.a").rows,
        vec![vec![Value::U64(11)]]
    );

    let mut transaction = database.begin();
    transaction
        .execute(&session, "create type rolled_back as { a: u64 }")
        .unwrap();
    transaction.rollback();
    assert!(
        database
            .catalog()
            .composite_type_in(spyd_query::catalog::DEFAULT_SCHEMA, "rolled_back")
            .is_none()
    );

    let mut transaction = database.begin();
    transaction
        .execute(&session, "create type tx_drop as { a: u64 }")
        .unwrap();
    transaction.execute(&session, "drop type tx_drop").unwrap();
    transaction.commit().unwrap();
    assert!(
        database
            .catalog()
            .composite_type_in(spyd_query::catalog::DEFAULT_SCHEMA, "tx_drop")
            .is_none()
    );

    drop(database);
    let database = open(directory.path());
    assert!(
        database
            .catalog()
            .composite_type_in(spyd_query::catalog::DEFAULT_SCHEMA, "pair")
            .is_some()
    );
    assert_eq!(
        run(
            &database,
            "nested_composites | where value.pair.a == 8 | pick value.id",
        )
        .rows,
        vec![vec![Value::U64(9)]]
    );

    run(&database, "create schema sales");
    run(&database, "create type sales.pair as { a: u64, b: text }");
    run(
        &database,
        "create collection sales.named_items { id: u64 primary, pair: sales.pair }",
    );
    run(
        &database,
        "sales.named_items | insert { id: 1, pair: { a: 3, b: \"z\" } }",
    );
    assert_eq!(
        run(&database, "sales.named_items | pick pair.a").rows,
        vec![vec![Value::U64(3)]]
    );

    run(&database, "drop collection named_composites");
    run(&database, "drop collection nested_composites");
    let used = error(&database, "drop type pair");
    assert!(used.contains("used by the type"), "{used}");
    run(&database, "drop type outer");
    run(&database, "drop type pair");
    assert!(
        database
            .catalog()
            .composite_type_in(spyd_query::catalog::DEFAULT_SCHEMA, "pair")
            .is_none()
    );
    assert!(
        run(&database, "drop type if exists pair")
            .message
            .as_deref()
            .is_some_and(|message| message.contains("does not exist"))
    );
}

#[test]
fn index_hints_require_the_chosen_index() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection hinted { id: u64 primary, age: u64, index by_age on age }",
    );
    database
        .execute("hinted | insert { id: 1, age: 30 }")
        .unwrap();
    assert_eq!(
        run(
            &database,
            "hinted | where age == 30 | hint index(by_age) | count",
        )
        .rows[0][0],
        Value::U64(1)
    );
    assert!(
        database
            .execute("hinted | where age == 30 | hint index(missing) | count")
            .is_err()
    );
    assert!(
        database
            .execute("hinted | where id == 1 | hint index(by_age) | count")
            .is_err()
    );
}

#[test]
fn model_indexes_resolve_partitioned_rows_and_survive_delete() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection model_parts {
            id: u64 primary,
            region: u64 primary,
            body: text,
            v: vector(3),
            p: geo_point,
            partition by (region),
            index ft on body using fulltext,
            index hv on v using hnsw,
            index gp on p using rtree
        }",
    );
    for (id, region, body, vector, lat, lng) in [
        (1u64, 7u64, "quick fox", [1.0f32, 0.0, 0.0], 0.0, 0.0),
        (2, 8, "slow dog", [0.0, 1.0, 0.0], 10.0, 10.0),
    ] {
        database
            .execute_with(
                "model_parts | insert { id: $1, region: $2, body: $3, v: $4, p: $5 }",
                &[
                    Value::U64(id),
                    Value::U64(region),
                    Value::Text(Arc::from(body)),
                    Value::Vector(Arc::from(vector)),
                    Value::GeoPoint { lat, lng },
                ],
            )
            .unwrap();
    }
    assert_eq!(
        run(
            &database,
            "model_parts | where match(body, \"fox\") | pick id"
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    let query = Value::Vector(Arc::from(vec![1.0f32, 0.0, 0.0]));
    assert_eq!(
        database
            .execute_with(
                "model_parts | where nearest(v, $1, 1) | pick id",
                std::slice::from_ref(&query),
            )
            .unwrap()
            .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &database,
            "model_parts | where geo_within(p, -1, -1, 1, 1) | pick id",
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    run(
        &database,
        "model_parts | where id == 1 and region == 7 | delete",
    );
    assert_eq!(
        run(
            &database,
            "model_parts | where match(body, \"fox\") | count"
        )
        .rows[0][0],
        Value::U64(0)
    );
    assert_eq!(
        database
            .execute_with(
                "model_parts | where nearest(v, $1, 2) | pick id",
                std::slice::from_ref(&query),
            )
            .unwrap()
            .rows,
        vec![vec![Value::U64(2)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(
            &database,
            "model_parts | where geo_within(p, -1, -1, 1, 1) | count"
        )
        .rows[0][0],
        Value::U64(0)
    );
    assert_eq!(
        run(&database, "model_parts | count").rows[0][0],
        Value::U64(1)
    );
}

#[test]
fn a_schemaless_collection_keeps_the_fields_it_does_not_declare() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection docs { id: u64 primary, title: text, schemaless }",
    );
    // The declared fields are typed columns; the ones the declaration never
    // names go into the document rather than being refused, which is the whole
    // difference between a schemaless collection and a typed one.
    run(
        &database,
        r#"docs | insert [
            { id: 1, title: "one", author: "ada", year: 1843 },
            { id: 2, title: "two" }
        ]"#,
    );
    let rows = run(&database, "docs | sort id | pick id, title").rows;
    assert_eq!(
        rows,
        vec![
            vec![Value::U64(1), text("one")],
            vec![Value::U64(2), text("two")],
        ]
    );

    // The undeclared values are readable through the document, with the same
    // `json_get` a JSON column uses.
    let authors = run(
        &database,
        r#"docs | sort id | pick json_text(document, "author") as author"#,
    )
    .rows;
    assert_eq!(authors[0], vec![text("ada")]);
    assert_eq!(authors[1], vec![Value::Null], "a row without one is null");
    let year = run(
        &database,
        r#"docs | where id == 1 | pick json_get(document, "year")"#,
    )
    .rows;
    assert_eq!(year, vec![vec![Value::Json(serde_json::json!(1843))]]);

    // A typed collection still refuses a field it does not declare: there is
    // nowhere to put it, and silently dropping it would be worse than saying so.
    run(
        &database,
        "create collection typed_docs { id: u64 primary, title: text }",
    );
    let refused = database.execute(r#"typed_docs | insert { id: 1, author: "ada" }"#);
    assert!(
        refused.is_err(),
        "a typed collection refuses an unknown field"
    );
    assert!(
        refused.unwrap_err().to_string().contains("author"),
        "the refusal names the field"
    );

    // A bound document takes the same path, so the wire protocol's row insert
    // is schemaless too.
    run(
        &database,
        "create collection bound_docs { id: u64 primary, title: text, schemaless }",
    );
    let document = Value::Json(serde_json::json!([
        { "id": 1, "title": "one", "author": "ada" },
        { "id": 2, "title": "two", "author": "grace" }
    ]));
    run_with_parameters(&database, "bound_docs | insert $1", &[document]);
    let authors = run(
        &database,
        r#"bound_docs | sort id | pick json_text(document, "author") as author"#,
    )
    .rows;
    assert_eq!(
        authors,
        vec![vec![text("ada")], vec![text("grace")]],
        "a bound row keeps its undeclared fields too"
    );
}
