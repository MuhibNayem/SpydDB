//! SonicQL end to end: statements against a real store.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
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
    assert!(error(&database, "users | window rank() over (sort by id) as r").contains("phase 3"));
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
        "phase 3", // window functions
        "runs",    // insert
        "runs",    // bulk insert
        "runs",    // update
        "runs",    // upsert
        "runs",    // delete
        "phase 4", // create collection with encrypted columns
        "phase 4", // row-level security policy
        "phase 4", // attribute policy
        "phase 4", // audit
        "phase 5", // serializable
        "phase 5", // snapshot report
        "runs",    // eventual analytics
        "phase 4", // read-your-writes on session.user_id
        "phase 7", // time-series retention and downsampling
        "phase 7", // continuous aggregate
        "phase 4", // role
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
