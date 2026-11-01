//! SonicQL end to end: statements against a real store.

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
    let target = sonic_query::lexer::MAX_QUERY_BYTES - 1_000;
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
        source.len() < sonic_query::lexer::MAX_QUERY_BYTES,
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
    sonic_query::types::group_key(
        &mut first,
        &Value::Json(serde_json::json!({"a": 1, "b": 2})),
    );
    sonic_query::types::group_key(
        &mut second,
        &Value::Json(serde_json::json!({"b": 2, "a": 1})),
    );
    assert_eq!(
        first, second,
        "two equal documents landed in different groups"
    );

    let mut first = Vec::new();
    let mut second = Vec::new();
    sonic_query::types::group_key(
        &mut first,
        &Value::Decimal {
            mantissa: 10,
            scale: 1,
        },
    );
    sonic_query::types::group_key(
        &mut second,
        &Value::Decimal {
            mantissa: 100,
            scale: 2,
        },
    );
    assert_eq!(first, second, "1.0 and 1.00 landed in different groups");

    let mut first = Vec::new();
    let mut second = Vec::new();
    sonic_query::types::group_key(&mut first, &Value::Timestamp(0));
    sonic_query::types::group_key(&mut second, &Value::Date(0));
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
        "system | queries active",
    ] {
        let result = run(&database, report);
        assert!(!result.rows.is_empty(), "{report}");
    }
    let users = run(&database, "system | stats collection users");
    assert_eq!(users.rows[0], vec![text("rows"), Value::U64(6)]);
}

#[test]
fn every_documented_example_runs_or_names_its_phase() {
    let text = include_str!("../../../docs/SONICDB_ARCHITECTURE.md");
    let mut blocks = Vec::new();
    let mut current: Option<String> = None;
    for line in text.lines() {
        match &mut current {
            None if line.trim_start().starts_with("```sonicql") => current = Some(String::new()),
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
            create collection sales { id: u64 primary auto_increment, region: string, revenue: f64 }"#;
    let script_of = |block: &str| sonic_query::parse(block).unwrap();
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
            if let sonic_query::ast::StatementKind::CreateCollection(definition) = &statement.kind {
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
        "runs",    // update
        "runs",    // upsert
        "runs",    // delete
        "phase 3", // create collection with encrypted columns and full-text index
        "phase 4", // row-level security policy
        "phase 4", // attribute policy
        "phase 4", // audit
        "phase 5", // serializable
        "phase 5", // snapshot report
        "runs",    // eventual analytics
        "phase 4", // read-your-writes on session.user_id
        "phase 7", // time-series retention and downsampling
        "phase 7", // continuous aggregate
        "runs",    // role
        "phase 4", // rule policy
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
    let users = catalog.collection("users").unwrap();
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

    let column = |name: &str| sonic_query::plan::Column {
        name: name.to_owned(),
        qualifier: None,
        ty: sonic_query::types::Type::Data(sonic_core::types::datum::DataType::U64),
        encrypted: false,
    };
    let rows = 8_000usize;
    let right = sonic_query::plan::Plan::Values {
        columns: vec![column("b")],
        rows: vec![vec![Value::U64(0)]; rows],
    };
    let left = sonic_query::plan::Plan::Values {
        columns: vec![column("a")],
        rows: vec![vec![Value::U64(1)]],
    };
    let joined = sonic_query::plan::Plan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: sonic_query::plan::JoinKind::Inner,
        condition: None,
        equal: Vec::new(),
        columns: vec![column("a"), column("b")],
    };

    let right_bytes = rows * sonic_query::exec::row_size(&[Value::U64(0)]);
    let budget = sonic_query::exec::Budget::new(right_bytes + 1);
    let runtime = sonic_query::exec::Runtime {
        engine: database.engine(),
        context: sonic_query::expr::Context {
            parameters: &[],
            now: 0,
        },
        budget: &budget,
        keyring: None,
        tenant: None,
        tenant_max_bytes: 0,
        tenant_max_rows: 0,
    };

    let error = sonic_query::exec::collect(&joined, &runtime, 1_000_000).unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
}

fn entries_under(database: &Database, prefix: &[u8]) -> usize {
    let end = sonic_query::catalog::prefix_end(prefix);
    database
        .engine()
        .range(prefix, end.as_deref(), 1_024)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .len()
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
    let collection = catalog.collection("t").unwrap();
    let index = collection.index("by_a").unwrap();
    let prefix = sonic_query::catalog::index_prefix(collection.id, index.id);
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
    let collection = catalog.collection("t").unwrap();
    let failed_id = collection.next_index_id;
    let message = error(&database, "create unique index by_a on t (a)");
    assert!(message.contains("twice"), "{message}");
    let prefix = sonic_query::catalog::index_prefix(collection.id, failed_id);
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
    let collection = catalog.collection("t").unwrap().clone();
    let name = sonic_query::ast::Name {
        value: "t".to_owned(),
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
    assert!(reopened.catalog().collection("t").is_none());
    assert!(!reopened.catalog().pending_reclaim());
    let prefix = sonic_query::catalog::index_prefix(collection.id, 0);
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
        "users | where exists(orders | where user_id == name)",
    );
    assert!(message.contains("no field `name`"), "{message}");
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
