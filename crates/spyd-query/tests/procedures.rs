//! Stored procedures: definitions, calls, security, variables, counted,
//! for-each, and while loops, persistence, and tenant isolation.

use std::collections::HashMap;
use std::path::Path;

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::types::datum::Value;
use spyd_query::catalog::{DEFAULT_SCHEMA, ProcedureSecurity};
use spyd_query::security::Session;
use spyd_query::{Database, QueryResult};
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

fn open_tenant(directory: &Path) -> Database {
    let mut config = config(directory);
    config.security.multi_tenant_enabled = true;
    Database::open(&config).unwrap()
}

fn tenant(tenant: u64) -> Session {
    Session::system().with_tenant(tenant)
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn run_as(database: &Database, session: &Session, source: &str) -> QueryResult {
    database
        .execute_as(session, source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn error(database: &Database, source: &str) -> String {
    database
        .execute(source)
        .err()
        .unwrap_or_else(|| panic!("expected an error from: {source}"))
        .to_string()
}

fn error_as(database: &Database, session: &Session, source: &str) -> String {
    database
        .execute_as(session, source)
        .err()
        .unwrap_or_else(|| panic!("expected an error from: {source}"))
        .to_string()
}

#[test]
fn a_procedure_runs_with_zero_and_multiple_arguments() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection procedure_users { id: u64 primary, name: text, age: u16 }",
    );
    run(
        &database,
        "procedure_users | insert [\
         { id: 1, name: \"Ann\", age: 30 }, \
         { id: 2, name: \"Ben\", age: 20 }, \
         { id: 3, name: \"Cara\", age: 40 }]",
    );
    run(
        &database,
        "create procedure all_users() as procedure_users | pick id, name, age | sort id",
    );
    let all = run(&database, "call all_users()");
    assert_eq!(
        all.columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "name", "age"]
    );
    assert_eq!(
        all.rows,
        vec![
            vec![Value::U64(1), Value::Text("Ann".into()), Value::U16(30)],
            vec![Value::U64(2), Value::Text("Ben".into()), Value::U16(20)],
            vec![Value::U64(3), Value::Text("Cara".into()), Value::U16(40)],
        ]
    );

    run(
        &database,
        "create procedure older_than(min_age: u16) as \
         procedure_users | where age >= $min_age | pick id, name | sort id",
    );
    assert_eq!(
        run(&database, "call older_than(25)").rows,
        vec![
            vec![Value::U64(1), Value::Text("Ann".into())],
            vec![Value::U64(3), Value::Text("Cara".into())],
        ]
    );
    run(
        &database,
        "create procedure between_ages(low: u16, high: u16) as \
         procedure_users | where age >= $low and age <= $high | pick id | sort id",
    );
    assert_eq!(
        run(&database, "call between_ages(25, 35)").rows,
        vec![vec![Value::U64(1)]]
    );
    run(
        &database,
        "create procedure positioned(low: u16, high: u16) as \
         procedure_users | where age >= $1 and age <= $2 | pick id | sort id",
    );
    assert_eq!(
        run(&database, "call positioned(25, 35)").rows,
        vec![vec![Value::U64(1)]]
    );

    let stored = database
        .catalog()
        .procedure_in(DEFAULT_SCHEMA, "between_ages")
        .cloned()
        .expect("the procedure was stored");
    assert_eq!(stored.owner, "system");
    assert_eq!(stored.security, ProcedureSecurity::Invoker);
    assert_eq!(stored.parameters.len(), 2);
    assert_eq!(stored.columns.len(), 1);

    assert!(
        error(&database, "create procedure all_users() as procedure_users")
            .contains("exists already")
    );
    let message = error(
        &database,
        "create procedure deletes() as procedure_users | delete",
    );
    assert!(message.contains("only reads"), "{message}");
    assert!(error(&database, "call older_than()").contains("takes 1 argument"));
    assert!(error(&database, "call older_than(25, 30)").contains("takes 1 argument"));
    let mismatch = error(&database, "call older_than(\"old\")");
    assert!(mismatch.contains("argument 1"), "{mismatch}");
    assert!(mismatch.contains("u16"), "{mismatch}");
    assert!(
        error(
            &database,
            "create procedure inserts() as procedure_users | insert { id: 4, name: \"Dan\", age: 50 }",
        )
        .contains("only reads")
    );

    run(&database, "drop procedure older_than");
    assert!(database.execute("call older_than(25)").is_err());
    assert!(
        run(&database, "drop procedure if exists older_than")
            .message
            .as_deref()
            .is_some_and(|message| message.contains("does not exist"))
    );
    run(&database, "drop procedure if exists never_defined");
    assert!(error(&database, "drop procedure never_defined").contains("no procedure"));

    drop(database);
    let database = open(directory.path());
    assert_eq!(run(&database, "call all_users()").rows.len(), 3);
    assert_eq!(
        run(&database, "call between_ages(25, 35)").rows,
        vec![vec![Value::U64(1)]]
    );
    assert!(database.execute("call older_than(25)").is_err());
    run(&database, "drop procedure all_users");
    assert!(database.execute("call all_users()").is_err());
    drop(database);
    let database = open(directory.path());
    assert!(database.execute("call all_users()").is_err());
}

#[test]
fn procedures_are_tenant_isolated_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open_tenant(directory.path());
    database
        .execute("create collection procedure_numbers { id: u64 primary, n: u64 }")
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        "procedure_numbers | insert [{ id: 1, n: 10 }, { id: 2, n: 20 }]",
    );
    run_as(
        &database,
        &two,
        "procedure_numbers | insert [{ id: 1, n: 100 }, { id: 2, n: 200 }, { id: 3, n: 300 }]",
    );
    run_as(
        &database,
        &one,
        "create procedure numbers(limit: u64) as \
         procedure_numbers | pick id, n | sort id | take $limit",
    );
    let first = vec![
        vec![Value::U64(1), Value::U64(10)],
        vec![Value::U64(2), Value::U64(20)],
    ];
    let second = vec![
        vec![Value::U64(1), Value::U64(100)],
        vec![Value::U64(2), Value::U64(200)],
        vec![Value::U64(3), Value::U64(300)],
    ];
    assert_eq!(run_as(&database, &one, "call numbers(10)").rows, first);
    assert_eq!(run_as(&database, &two, "call numbers(10)").rows, second);
    assert_eq!(
        run_as(&database, &one, "call numbers(1)").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );
    assert_eq!(
        run_as(&database, &two, "call numbers(2)").rows,
        vec![
            vec![Value::U64(1), Value::U64(100)],
            vec![Value::U64(2), Value::U64(200)],
        ]
    );
    let mismatch = error_as(&database, &one, "call numbers(\"many\")");
    assert!(mismatch.contains("argument 1"), "{mismatch}");
    assert!(mismatch.contains("u64"), "{mismatch}");

    drop(database);
    let database = open_tenant(directory.path());
    assert_eq!(run_as(&database, &one, "call numbers(10)").rows, first);
    assert_eq!(run_as(&database, &two, "call numbers(10)").rows, second);

    run_as(&database, &one, "drop procedure numbers");
    assert!(database.execute_as(&one, "call numbers(10)").is_err());
    assert!(database.execute_as(&two, "call numbers(10)").is_err());
    drop(database);
    let database = open_tenant(directory.path());
    assert!(database.execute_as(&one, "call numbers(10)").is_err());
    assert!(database.execute_as(&two, "call numbers(10)").is_err());
}

#[test]
fn a_definer_procedure_runs_with_the_defining_context() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection definer_classified { id: u64 primary, tier: u64 }",
    );
    run(
        &database,
        "create collection definer_public { id: u64 primary }",
    );
    run(
        &database,
        "definer_classified | insert [{ id: 1, tier: 1 }, { id: 2, tier: 3 }]",
    );
    run(
        &database,
        "create role definer_owner { grant all on database(*) }",
    );
    run(
        &database,
        "create role definer_reader { grant select on collection(definer_classified) }",
    );
    run(
        &database,
        "create role definer_outsider { grant select on collection(definer_public) }",
    );
    run(
        &database,
        "policy clearance on definer_classified { filter: session.clearance >= row.tier }",
    );
    let owner = Session::new("owner", ["definer_owner"])
        .with_user_id(7)
        .with_attribute("clearance", Value::U64(3));
    run_as(
        &database,
        &owner,
        "create procedure definer_rows() security definer as \
         definer_classified | pick id | sort id",
    );
    run_as(
        &database,
        &owner,
        "create procedure invoker_rows() security invoker as \
         definer_classified | pick id | sort id",
    );

    let reader =
        Session::new("reader", ["definer_reader"]).with_attribute("clearance", Value::U64(1));
    assert_eq!(
        run_as(&database, &reader, "definer_classified | pick id | sort id").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(&database, &reader, "call invoker_rows()").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(&database, &reader, "call definer_rows()").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );

    let outsider =
        Session::new("outsider", ["definer_outsider"]).with_attribute("clearance", Value::U64(1));
    let denied = error_as(&database, &outsider, "definer_classified | count");
    assert!(denied.contains("select"), "{denied}");
    let denied = error_as(&database, &outsider, "call invoker_rows()");
    assert!(denied.contains("select"), "{denied}");
    assert_eq!(
        run_as(&database, &outsider, "call definer_rows()").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );

    let stored = database
        .catalog()
        .procedure_in(DEFAULT_SCHEMA, "definer_rows")
        .cloned()
        .expect("the definer procedure was stored");
    assert_eq!(stored.security, ProcedureSecurity::Definer);
    assert_eq!(stored.owner, "owner");
    let definer = stored.definer.as_ref().expect("the definer context");
    assert_eq!(definer.user_id, Some(7));
    assert_eq!(definer.roles, vec!["definer_owner".to_owned()]);
    assert_eq!(definer.attributes.get("clearance"), Some(&Value::U64(3)));
    assert!(!definer.system);
    let invoker = database
        .catalog()
        .procedure_in(DEFAULT_SCHEMA, "invoker_rows")
        .cloned()
        .expect("the invoker procedure was stored");
    assert_eq!(invoker.security, ProcedureSecurity::Invoker);
    assert!(invoker.definer.is_none());

    let malformed = error(
        &database,
        "create procedure bad_security() security owner as definer_classified | pick id",
    );
    assert!(malformed.contains("definer"), "{malformed}");

    run(
        &database,
        "create procedure system_rows() security definer as \
         definer_classified | pick id | sort id",
    );
    let system = database
        .catalog()
        .procedure_in(DEFAULT_SCHEMA, "system_rows")
        .cloned()
        .expect("the system definer procedure was stored");
    assert_eq!(system.owner, "system");
    assert!(
        system
            .definer
            .as_ref()
            .expect("the system definer context")
            .system
    );
    assert_eq!(
        run_as(&database, &outsider, "call system_rows()").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run_as(&database, &outsider, "call definer_rows()").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
    assert!(error_as(&database, &outsider, "call invoker_rows()").contains("select"));
    assert_eq!(
        run_as(&database, &outsider, "call system_rows()").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
}

#[test]
fn a_definer_procedure_keeps_the_callers_tenant() {
    let directory = TempDir::new().unwrap();
    let database = open_tenant(directory.path());
    database
        .execute("create collection definer_tenant_docs { id: u64 primary, body: text }")
        .unwrap();
    database
        .execute("create role definer_tenant_owner { grant all on database(*) }")
        .unwrap();
    database
        .execute(
            "create role definer_tenant_reader { grant select on collection(definer_tenant_docs) }",
        )
        .unwrap();
    let one = Session::system().with_tenant(1);
    let two = Session::system().with_tenant(2);
    run_as(
        &database,
        &one,
        "definer_tenant_docs | insert { id: 1, body: \"one\" }",
    );
    run_as(
        &database,
        &two,
        "definer_tenant_docs | insert { id: 2, body: \"two\" }",
    );
    let owner = Session::new("owner", ["definer_tenant_owner"]).with_tenant(1);
    run_as(
        &database,
        &owner,
        "create procedure definer_tenant_rows() security definer as \
         definer_tenant_docs | pick id | sort id",
    );
    let reader_one = Session::new("reader-one", ["definer_tenant_reader"]).with_tenant(1);
    let reader_two = Session::new("reader-two", ["definer_tenant_reader"]).with_tenant(2);
    assert_eq!(
        run_as(&database, &reader_one, "call definer_tenant_rows()").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(&database, &reader_two, "call definer_tenant_rows()").rows,
        vec![vec![Value::U64(2)]]
    );

    drop(database);
    let database = open_tenant(directory.path());
    assert_eq!(
        run_as(&database, &reader_one, "call definer_tenant_rows()").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(&database, &reader_two, "call definer_tenant_rows()").rows,
        vec![vec![Value::U64(2)]]
    );
}

#[test]
fn procedure_variables_are_evaluated_in_order_for_each_call() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection variable_users { id: u64 primary, name: text, age: u16 }",
    );
    run(
        &database,
        "variable_users | insert [\
         { id: 1, name: \"Ann\", age: 30 }, \
         { id: 2, name: \"Ben\", age: 20 }, \
         { id: 3, name: \"Cara\", age: 40 }]",
    );
    run(
        &database,
        "create procedure variable_range(min_age: u16) as \
         let floor = $min_age + 5; \
         let ceiling = $floor * 2; \
         let label = \"adult\"; \
         variable_users | where age >= $floor and age <= $ceiling | \
         extend $label as tag | pick id, tag | sort id",
    );
    assert_eq!(
        run(&database, "call variable_range(10)").rows,
        vec![
            vec![Value::U64(1), Value::Text("adult".into())],
            vec![Value::U64(2), Value::Text("adult".into())],
        ]
    );
    assert_eq!(
        run(&database, "call variable_range(20)").rows,
        vec![
            vec![Value::U64(1), Value::Text("adult".into())],
            vec![Value::U64(3), Value::Text("adult".into())],
        ]
    );
    assert_eq!(
        run(&database, "call variable_range(30)").rows,
        vec![vec![Value::U64(3), Value::Text("adult".into())]]
    );
    let stored = database
        .catalog()
        .procedure_in(DEFAULT_SCHEMA, "variable_range")
        .cloned()
        .expect("the procedure was stored");
    assert_eq!(stored.parameters.len(), 1);
    assert_eq!(
        stored
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "tag"]
    );

    run(
        &database,
        "create procedure constant_tag() as \
         let label = \"constant\"; \
         variable_users | extend $label as tag | pick id, tag | sort id",
    );
    assert_eq!(
        run(&database, "call constant_tag()").rows,
        vec![
            vec![Value::U64(1), Value::Text("constant".into())],
            vec![Value::U64(2), Value::Text("constant".into())],
            vec![Value::U64(3), Value::Text("constant".into())],
        ]
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "call variable_range(10)").rows,
        vec![
            vec![Value::U64(1), Value::Text("adult".into())],
            vec![Value::U64(2), Value::Text("adult".into())],
        ]
    );
}

#[test]
fn procedure_variables_can_be_reached_by_position() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection positional_users { id: u64 primary, age: u16 }",
    );
    run(
        &database,
        "positional_users | insert [\
         { id: 1, age: 30 }, { id: 2, age: 20 }, { id: 3, age: 40 }]",
    );
    run(
        &database,
        "create procedure positional_range(min_age: u16) as \
         let floor = $1 + 5; \
         let ceiling = $2 * 2; \
         positional_users | where age >= $2 and age <= $3 | pick id | sort id",
    );
    assert_eq!(
        run(&database, "call positional_range(10)").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
    assert_eq!(
        run(&database, "call positional_range(30)").rows,
        vec![vec![Value::U64(3)]]
    );
}

#[test]
fn procedure_variable_definitions_are_checked() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection variable_errors { id: u64 primary, age: u16 }",
    );
    let duplicate_parameter = error(
        &database,
        "create procedure duplicate_parameter(age: u16) as \
         let age = 1; variable_errors | count",
    );
    assert!(
        duplicate_parameter.contains("already a parameter or a variable"),
        "{duplicate_parameter}"
    );
    let duplicate_variable = error(
        &database,
        "create procedure duplicate_variable() as \
         let x = 1; let x = 2; variable_errors | count",
    );
    assert!(
        duplicate_variable.contains("already a parameter or a variable"),
        "{duplicate_variable}"
    );
    let subquery = error(
        &database,
        "create procedure variable_subquery() as \
         let x = (variable_errors | count); variable_errors | count",
    );
    assert!(subquery.contains("cannot use a subquery"), "{subquery}");
    let column = error(
        &database,
        "create procedure variable_column() as \
         let x = age; variable_errors | count",
    );
    assert!(
        column.contains("unknown field") || column.contains("no field"),
        "{column}"
    );
    let later = error(
        &database,
        "create procedure variable_later() as \
         let first = $second; let second = 1; variable_errors | count",
    );
    assert!(later.contains("second"), "{later}");
    let own = error(
        &database,
        "create procedure variable_self() as \
         let first = $first; variable_errors | count",
    );
    assert!(own.contains("first"), "{own}");
    let null = error(
        &database,
        "create procedure variable_null() as \
         let first = null; variable_errors | count",
    );
    assert!(null.contains("has no type"), "{null}");
    let missing_semicolon = error(
        &database,
        "create procedure variable_semicolon() as \
         let first = 1 variable_errors | count",
    );
    assert!(missing_semicolon.contains(";"), "{missing_semicolon}");
    let write = error(
        &database,
        "create procedure variable_write() as \
         let first = 1; variable_errors | delete",
    );
    assert!(write.contains("only reads"), "{write}");
}

#[test]
fn repeat_loops_concatenate_rows_and_expose_the_iteration() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection loop_users { id: u64 primary, name: text }",
    );
    run(
        &database,
        "loop_users | insert [\
         { id: 1, name: \"Ann\" }, \
         { id: 2, name: \"Ben\" }, \
         { id: 3, name: \"Cara\" }]",
    );
    run(
        &database,
        "create procedure loop_rows(times: u64) as \
         let label = \"loop\"; \
         let count = $times; \
         repeat $count { \
           loop_users | where id == $iteration | \
           extend $label as tag, $iteration as seen | pick id, tag, seen \
         }",
    );
    let rows = vec![
        vec![Value::U64(1), Value::Text("loop".into()), Value::U64(1)],
        vec![Value::U64(2), Value::Text("loop".into()), Value::U64(2)],
        vec![Value::U64(3), Value::Text("loop".into()), Value::U64(3)],
    ];
    assert_eq!(run(&database, "call loop_rows(3)").rows, rows);
    assert_eq!(
        run(&database, "call loop_rows(5)").rows,
        rows,
        "iterations with no matching row add no rows"
    );
    let empty = run(&database, "call loop_rows(0)");
    assert!(empty.rows.is_empty());
    assert_eq!(
        empty
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "tag", "seen"]
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "call loop_rows(2)").rows,
        vec![
            vec![Value::U64(1), Value::Text("loop".into()), Value::U64(1),],
            vec![Value::U64(2), Value::Text("loop".into()), Value::U64(2),],
        ]
    );
}

#[test]
fn repeat_loops_support_positional_parameters_and_iteration() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection positional_loop_users { id: u64 primary }",
    );
    run(
        &database,
        "positional_loop_users | insert [{ id: 1 }, { id: 2 }, { id: 3 }]",
    );
    run(
        &database,
        "create procedure positional_loop(times: u64) as \
         let offset = 1; \
         repeat $1 { \
           positional_loop_users | where id == $3 + $2 - 1 | pick id | sort id \
         }",
    );
    assert_eq!(
        run(&database, "call positional_loop(3)").rows,
        vec![
            vec![Value::U64(1)],
            vec![Value::U64(2)],
            vec![Value::U64(3)],
        ]
    );
    assert_eq!(
        run(&database, "call positional_loop(1)").rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn repeat_loop_definitions_and_counts_are_checked() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection loop_errors { id: u64 primary }",
    );
    let wrong_type = error(
        &database,
        "create procedure loop_wrong_type() as \
         repeat \"three\" { loop_errors | count }",
    );
    assert!(wrong_type.contains("whole number"), "{wrong_type}");
    let subquery = error(
        &database,
        "create procedure loop_subquery() as \
         repeat (loop_errors | count) { loop_errors | count }",
    );
    assert!(subquery.contains("cannot use a subquery"), "{subquery}");
    let collision = error(
        &database,
        "create procedure loop_collision(iteration: u64) as \
         repeat 2 { loop_errors | count }",
    );
    assert!(collision.contains("loop variable"), "{collision}");
    let count_iteration = error(
        &database,
        "create procedure loop_count_iteration() as \
         repeat $iteration { loop_errors | count }",
    );
    assert!(count_iteration.contains("iteration"), "{count_iteration}");
    let variable_iteration = error(
        &database,
        "create procedure loop_variable_iteration() as \
         let first = $iteration; repeat 2 { loop_errors | count }",
    );
    assert!(
        variable_iteration.contains("iteration"),
        "{variable_iteration}"
    );
    let variable_collision = error(
        &database,
        "create procedure loop_variable_collision() as \
         let iteration = 1; repeat 2 { loop_errors | count }",
    );
    assert!(
        variable_collision.contains("loop variable"),
        "{variable_collision}"
    );
    let missing_brace = error(
        &database,
        "create procedure loop_missing_brace() as \
         repeat 2 loop_errors | count",
    );
    assert!(missing_brace.contains("{"), "{missing_brace}");
    let write = error(
        &database,
        "create procedure loop_write() as \
         repeat 2 { loop_errors | delete }",
    );
    assert!(write.contains("only reads"), "{write}");

    run(
        &database,
        "create procedure loop_negative() as \
         repeat -1 { loop_errors | count }",
    );
    let negative = error_as(&database, &Session::system(), "call loop_negative()");
    assert!(negative.contains("negative"), "{negative}");
    run(
        &database,
        "create procedure loop_too_many() as \
         repeat 10001 { loop_errors | count }",
    );
    let too_many = error_as(&database, &Session::system(), "call loop_too_many()");
    assert!(too_many.contains("10000"), "{too_many}");
}

#[test]
fn for_loops_iterate_a_single_column_in_source_order() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection for_users { id: u64 primary, name: text }",
    );
    run(
        &database,
        "for_users | insert [\
         { id: 1, name: \"Ann\" }, \
         { id: 2, name: \"Ben\" }, \
         { id: 3, name: \"Cara\" }]",
    );
    run(
        &database,
        "create procedure for_rows(min_id: u64) as \
         let tag = \"for\"; \
         for id in (for_users | where id > $min_id | pick id | sort id) { \
           for_users | where id == $id | extend $tag as tag | pick id, name, tag \
         }",
    );
    assert_eq!(
        run(&database, "call for_rows(0)").rows,
        vec![
            vec![
                Value::U64(1),
                Value::Text("Ann".into()),
                Value::Text("for".into()),
            ],
            vec![
                Value::U64(2),
                Value::Text("Ben".into()),
                Value::Text("for".into()),
            ],
            vec![
                Value::U64(3),
                Value::Text("Cara".into()),
                Value::Text("for".into()),
            ],
        ]
    );
    assert_eq!(
        run(&database, "call for_rows(1)").rows,
        vec![
            vec![
                Value::U64(2),
                Value::Text("Ben".into()),
                Value::Text("for".into()),
            ],
            vec![
                Value::U64(3),
                Value::Text("Cara".into()),
                Value::Text("for".into()),
            ],
        ]
    );
    let empty = run(&database, "call for_rows(99)");
    assert!(empty.rows.is_empty());
    assert_eq!(
        empty
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "name", "tag"]
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "call for_rows(2)").rows,
        vec![vec![
            Value::U64(3),
            Value::Text("Cara".into()),
            Value::Text("for".into()),
        ]]
    );
}

#[test]
fn for_loops_support_positional_parameters_and_loop_variables() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection positional_for_users { id: u64 primary }",
    );
    run(
        &database,
        "positional_for_users | insert [{ id: 1 }, { id: 2 }, { id: 3 }]",
    );
    run(
        &database,
        "create procedure positional_for(min_id: u64) as \
         let tag = \"p\"; \
         for id in (positional_for_users | where id > $1 | pick id | sort id) { \
           positional_for_users | where id == $3 | pick id, $2 as tag \
         }",
    );
    assert_eq!(
        run(&database, "call positional_for(0)").rows,
        vec![
            vec![Value::U64(1), Value::Text("p".into())],
            vec![Value::U64(2), Value::Text("p".into())],
            vec![Value::U64(3), Value::Text("p".into())],
        ]
    );
    assert_eq!(
        run(&database, "call positional_for(2)").rows,
        vec![vec![Value::U64(3), Value::Text("p".into())]]
    );
}

#[test]
fn for_loop_definitions_and_sources_are_checked() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection for_errors { id: u64 primary, name: text }",
    );
    let two_columns = error(
        &database,
        "create procedure for_two_columns() as \
         for id in (for_errors | pick id, name) { for_errors | count }",
    );
    assert!(two_columns.contains("one column"), "{two_columns}");
    let source_write = error(
        &database,
        "create procedure for_source_write() as \
         for id in (for_errors | delete) { for_errors | count }",
    );
    assert!(source_write.contains("only reads"), "{source_write}");
    let body_write = error(
        &database,
        "create procedure for_body_write() as \
         for id in (for_errors | pick id) { for_errors | delete }",
    );
    assert!(body_write.contains("only reads"), "{body_write}");
    let collision = error(
        &database,
        "create procedure for_collision(id: u64) as \
         for id in (for_errors | pick id) { for_errors | count }",
    );
    assert!(
        collision.contains("already a parameter or a variable"),
        "{collision}"
    );
    let source_uses_variable = error(
        &database,
        "create procedure for_source_variable() as \
         for id in (for_errors | where id == $id | pick id) { for_errors | count }",
    );
    assert!(
        source_uses_variable.contains("id"),
        "{source_uses_variable}"
    );
    let missing_in = error(
        &database,
        "create procedure for_missing_in() as \
         for id (for_errors | pick id) { for_errors | count }",
    );
    assert!(missing_in.contains("in"), "{missing_in}");
    let missing_brace = error(
        &database,
        "create procedure for_missing_brace() as \
         for id in (for_errors | pick id) for_errors | count",
    );
    assert!(missing_brace.contains("{"), "{missing_brace}");
}

#[test]
fn for_loop_sources_are_authorized_with_the_body() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection for_source_auth { id: u64 primary }",
    );
    run(
        &database,
        "create collection for_body_auth { id: u64 primary }",
    );
    run(&database, "for_source_auth | insert [{ id: 1 }, { id: 2 }]");
    run(&database, "for_body_auth | insert [{ id: 1 }, { id: 2 }]");
    run(
        &database,
        "create role for_body_reader { grant select on collection(for_body_auth) }",
    );
    run(
        &database,
        "create role for_both_reader { \
            grant select on collection(for_body_auth) \
            grant select on collection(for_source_auth) \
        }",
    );
    run(
        &database,
        "create role for_creator { \
            grant manage on database(security) \
            grant select on collection(for_body_auth) \
        }",
    );
    run(
        &database,
        "create role for_owner { grant all on database(*) }",
    );
    run(
        &database,
        "create procedure for_auth() as \
         for id in (for_source_auth | pick id | sort id) { \
           for_body_auth | where id == $id | pick id \
         }",
    );
    let body_reader = Session::new("body-reader", ["for_body_reader"]);
    let denied = error_as(&database, &body_reader, "call for_auth()");
    assert!(
        denied.contains("select") && denied.contains("for_source_auth"),
        "{denied}"
    );
    let both_reader = Session::new("both-reader", ["for_both_reader"]);
    assert_eq!(
        run_as(&database, &both_reader, "call for_auth()").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );

    let creator = Session::new("creator", ["for_creator"]);
    let denied = error_as(
        &database,
        &creator,
        "create procedure for_auth_create() as \
         for id in (for_source_auth | pick id) { \
           for_body_auth | where id == $id | pick id \
         }",
    );
    assert!(
        denied.contains("select") && denied.contains("for_source_auth"),
        "{denied}"
    );

    let owner = Session::new("owner", ["for_owner"]);
    run_as(
        &database,
        &owner,
        "create procedure for_auth_definer() security definer as \
         for id in (for_source_auth | pick id | sort id) { \
           for_body_auth | where id == $id | pick id \
         }",
    );
    assert_eq!(
        run_as(&database, &body_reader, "call for_auth_definer()").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
}

#[test]
fn while_loops_update_variables_and_concatenate_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection while_users { id: u64 primary, name: text }",
    );
    run(
        &database,
        "while_users | insert [\
         { id: 1, name: \"Ann\" }, \
         { id: 2, name: \"Ben\" }, \
         { id: 3, name: \"Cara\" }]",
    );
    run(
        &database,
        "create procedure while_rows(limit: u64) as \
         let n = cast(0 as u64); \
         let total = cast(0 as u64); \
         let tag = \"w\"; \
         while $n < $limit { \
           set n = $n + cast(1 as u64); \
           set total = $total + $n; \
           while_users | where id == $n | \
           extend $tag as tag, $n as seen, $total as total | \
           pick id, tag, seen, total \
         }",
    );
    assert_eq!(
        run(&database, "call while_rows(3)").rows,
        vec![
            vec![
                Value::U64(1),
                Value::Text("w".into()),
                Value::U64(1),
                Value::U64(1),
            ],
            vec![
                Value::U64(2),
                Value::Text("w".into()),
                Value::U64(2),
                Value::U64(3),
            ],
            vec![
                Value::U64(3),
                Value::Text("w".into()),
                Value::U64(3),
                Value::U64(6),
            ],
        ]
    );
    let empty = run(&database, "call while_rows(0)");
    assert!(empty.rows.is_empty());
    assert_eq!(
        empty
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "tag", "seen", "total"]
    );
    assert_eq!(
        run(&database, "call while_rows(5)").rows.len(),
        3,
        "iterations without a matching row add no rows"
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "call while_rows(2)").rows,
        vec![
            vec![
                Value::U64(1),
                Value::Text("w".into()),
                Value::U64(1),
                Value::U64(1),
            ],
            vec![
                Value::U64(2),
                Value::Text("w".into()),
                Value::U64(2),
                Value::U64(3),
            ],
        ]
    );
}

#[test]
fn while_loops_support_positional_parameters_and_assignments() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection positional_while_users { id: u64 primary }",
    );
    run(
        &database,
        "positional_while_users | insert [{ id: 1 }, { id: 2 }, { id: 3 }]",
    );
    run(
        &database,
        "create procedure positional_while(limit: u64) as \
         let n = cast(0 as u64); \
         let total = cast(0 as u64); \
         while $2 < $1 { \
           set n = $2 + cast(1 as u64); \
           set total = $3 + $2; \
           positional_while_users | where id == $2 | pick id, $3 as total \
         }",
    );
    assert_eq!(
        run(&database, "call positional_while(3)").rows,
        vec![
            vec![Value::U64(1), Value::U64(1)],
            vec![Value::U64(2), Value::U64(3)],
            vec![Value::U64(3), Value::U64(6)],
        ]
    );
    assert!(run(&database, "call positional_while(0)").rows.is_empty());
}

#[test]
fn while_loop_definitions_and_assignments_are_checked() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection while_errors { id: u64 primary }",
    );
    let parameter_target = error(
        &database,
        "create procedure while_parameter(limit: u64) as \
         while $limit > 0 { \
           set limit = $limit - cast(1 as u64); \
           while_errors | pick id \
         }",
    );
    assert!(parameter_target.contains("parameter"), "{parameter_target}");
    let unknown_target = error(
        &database,
        "create procedure while_unknown() as \
         let n = cast(0 as u64); \
         while $n < 2 { set missing = cast(1 as u64); while_errors | pick id }",
    );
    assert!(unknown_target.contains("no variable"), "{unknown_target}");
    let wrong_assignment = error(
        &database,
        "create procedure while_wrong_assignment() as \
         let n = cast(0 as u64); \
         while $n < 2 { set n = \"text\"; while_errors | pick id }",
    );
    assert!(
        wrong_assignment.contains("cannot be stored") || wrong_assignment.contains("type"),
        "{wrong_assignment}"
    );
    let wrong_condition = error(
        &database,
        "create procedure while_wrong_condition() as \
         let n = cast(0 as u64); \
         while $n { while_errors | pick id }",
    );
    assert!(
        wrong_condition.contains("true or false"),
        "{wrong_condition}"
    );
    let condition_subquery = error(
        &database,
        "create procedure while_condition_subquery() as \
         while (while_errors | count) > 0 { while_errors | pick id }",
    );
    assert!(
        condition_subquery.contains("subquery"),
        "{condition_subquery}"
    );
    let assignment_subquery = error(
        &database,
        "create procedure while_assignment_subquery() as \
         let n = cast(0 as u64); \
         while $n < 2 { set n = (while_errors | count); while_errors | pick id }",
    );
    assert!(
        assignment_subquery.contains("subquery"),
        "{assignment_subquery}"
    );
    let missing_semicolon = error(
        &database,
        "create procedure while_semicolon() as \
         let n = cast(0 as u64); \
         while $n < 2 { set n = $n + cast(1 as u64) while_errors | pick id }",
    );
    assert!(missing_semicolon.contains(";"), "{missing_semicolon}");

    run(
        &database,
        "create procedure while_endless() as \
         let n = cast(0 as u64); \
         while true { \
           set n = $n + cast(1 as u64); \
           while_errors | where id > 100 | pick id \
         }",
    );
    let endless = error_as(&database, &Session::system(), "call while_endless()");
    assert!(endless.contains("10000"), "{endless}");
}

#[test]
fn a_procedure_transaction_writes_and_returns_the_final_read() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection write_items { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "write_items | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    run(
        &database,
        "create procedure move_item(item: u64, value: u64) as \
         transaction { \
           write_items | where id == $item | set { value: $value }; \
           write_items | where id == $item | pick id, value; \
         }",
    );
    let stored = database
        .catalog()
        .procedure_in(DEFAULT_SCHEMA, "move_item")
        .cloned()
        .expect("the write procedure was stored");
    assert_eq!(stored.columns.len(), 2);

    assert_eq!(
        run(&database, "call move_item(1, 99)").rows,
        vec![vec![Value::U64(1), Value::U64(99)]]
    );
    assert_eq!(
        run(&database, "write_items | pick id, value | sort id").rows,
        vec![
            vec![Value::U64(1), Value::U64(99)],
            vec![Value::U64(2), Value::U64(20)],
        ]
    );

    run(
        &database,
        "create procedure move_item_with_variable(item: u64, value: u64) as \
         let replacement = $value; \
         transaction { \
           write_items | where id == $item | set { value: $replacement }; \
           write_items | where id == $item | pick id, value; \
         }",
    );
    assert_eq!(
        run(&database, "call move_item_with_variable(2, 66)").rows,
        vec![vec![Value::U64(2), Value::U64(66)]]
    );

    let session = Session::system();
    let mut transaction = database.begin();
    assert_eq!(
        transaction
            .execute(&session, "call move_item(2, 44)")
            .unwrap()
            .rows,
        vec![vec![Value::U64(2), Value::U64(44)]]
    );
    transaction.commit().unwrap();
    assert_eq!(
        run(&database, "write_items | where id == 2 | pick value").rows,
        vec![vec![Value::U64(44)]]
    );

    run(
        &database,
        "create procedure move_item_positional(item: u64, value: u64) as \
         transaction { \
           write_items | where id == $1 | set { value: $2 }; \
           write_items | where id == $1 | pick id, value; \
         }",
    );
    assert_eq!(
        run(&database, "call move_item_positional(2, 77)").rows,
        vec![vec![Value::U64(2), Value::U64(77)]]
    );

    run(
        &database,
        "create procedure final_write() as \
         transaction { write_items | where id == 1 | delete; }",
    );
    run(&database, "call final_write()");
    assert_eq!(
        run(&database, "write_items | pick id, value | sort id").rows,
        vec![vec![Value::U64(2), Value::U64(77)]]
    );
    run(&database, "write_items | insert [{ id: 1, value: 99 }]");
    let empty = error(
        &database,
        "create procedure empty_transaction() as transaction {}",
    );
    assert!(empty.contains("at least one"), "{empty}");

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "call move_item(1, 55)").rows,
        vec![vec![Value::U64(1), Value::U64(55)]]
    );
    assert_eq!(
        run(&database, "write_items | where id == 1 | pick value").rows,
        vec![vec![Value::U64(55)]]
    );
}

#[test]
fn a_procedure_transaction_rolls_back_every_statement_on_failure() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection write_left { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "create collection write_right { id: u64 primary, value: u64 }",
    );
    run(&database, "write_left | insert { id: 1, value: 10 }");
    run(&database, "write_right | insert { id: 1, value: 10 }");
    run(
        &database,
        "create procedure broken_write() as \
         transaction { \
           write_left | insert { id: 2, value: 20 }; \
           write_right | insert { id: 2, value: 20 }; \
           write_left | insert { id: 1, value: 99 }; \
           write_left | count; \
         }",
    );

    let message = error(&database, "call broken_write()");
    assert!(!message.is_empty());
    assert_eq!(
        run(&database, "write_left | pick id, value | sort id").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );
    assert_eq!(
        run(&database, "write_right | pick id, value | sort id").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );

    let session = Session::system();
    let mut transaction = database.begin();
    transaction
        .execute(&session, "write_left | insert { id: 10, value: 100 }")
        .unwrap();
    assert!(
        transaction
            .execute(&session, "call broken_write()")
            .is_err()
    );
    transaction
        .execute(&session, "write_left | insert { id: 11, value: 110 }")
        .unwrap();
    transaction.commit().unwrap();

    assert_eq!(
        run(&database, "write_left | pick id, value | sort id").rows,
        vec![
            vec![Value::U64(1), Value::U64(10)],
            vec![Value::U64(10), Value::U64(100)],
            vec![Value::U64(11), Value::U64(110)],
        ]
    );
    assert_eq!(
        run(&database, "write_right | pick id, value | sort id").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );
}

#[test]
fn a_definer_procedure_writes_with_the_defining_context() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection definer_write_items { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "create role definer_write_owner { grant all on database(*) }",
    );
    run(
        &database,
        "create role definer_write_reader { grant select on collection(definer_write_items) }",
    );
    run(
        &database,
        "create role definer_write_creator { \
            grant manage on database(security) \
            grant select on collection(definer_write_items) \
        }",
    );
    let owner = Session::new("owner", ["definer_write_owner"]);
    let reader = Session::new("reader", ["definer_write_reader"]);
    let creator = Session::new("creator", ["definer_write_creator"]);
    let denied_create = error_as(
        &database,
        &creator,
        "create procedure creator_write() as \
         transaction { \
           definer_write_items | insert { id: 9, value: 90 }; \
           definer_write_items | count; \
         }",
    );
    assert!(denied_create.contains("insert"), "{denied_create}");

    run_as(
        &database,
        &owner,
        "create procedure definer_write(item: u64, value: u64) security definer as \
         transaction { \
           definer_write_items | insert { id: $item, value: $value }; \
           definer_write_items | where id == $item | pick id, value; \
         }",
    );
    run_as(
        &database,
        &owner,
        "create procedure invoker_write(item: u64, value: u64) security invoker as \
         transaction { \
           definer_write_items | insert { id: $item, value: $value }; \
           definer_write_items | where id == $item | pick id, value; \
         }",
    );

    assert!(
        error_as(
            &database,
            &reader,
            "definer_write_items | insert { id: 9, value: 90 }"
        )
        .contains("insert")
    );
    assert_eq!(
        run_as(&database, &reader, "call definer_write(1, 10)").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );
    assert_eq!(
        run_as(&database, &reader, "definer_write_items | pick id, value").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );

    let denied = error_as(&database, &reader, "call invoker_write(2, 20)");
    assert!(denied.contains("insert"), "{denied}");
    assert_eq!(
        run(&database, "definer_write_items | count").rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn a_write_procedure_is_prepared_as_a_write() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection prepared_write { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "create procedure prepared_add(item: u64, value: u64) as \
         transaction { \
           prepared_write | insert { id: $item, value: $value }; \
           prepared_write | where id == $item | pick id, value; \
         }",
    );

    let prepared = database
        .prepare_as(&Session::system(), "call prepared_add(1, 10)")
        .unwrap();
    assert!(!prepared.read_only());
    let result = database
        .execute_prepared_as(&Session::system(), &prepared, &[], &HashMap::new(), None)
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::U64(1), Value::U64(10)]]);
    assert_eq!(
        run(&database, "prepared_write | pick id, value").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );

    run(
        &database,
        "create procedure prepared_read() as prepared_write | pick id, value",
    );
    let read = database
        .prepare_as(&Session::system(), "call prepared_read()")
        .unwrap();
    assert!(read.read_only());
}

#[test]
fn a_procedure_transaction_writes_in_the_callers_tenant() {
    let directory = TempDir::new().unwrap();
    let database = open_tenant(directory.path());
    database
        .execute("create collection tenant_writes { id: u64 primary, value: u64 }")
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        "create procedure tenant_write(item: u64, value: u64) as \
         transaction { \
           tenant_writes | insert { id: $item, value: $value }; \
           tenant_writes | where id == $item | pick id, value; \
         }",
    );
    assert_eq!(
        run_as(&database, &one, "call tenant_write(1, 10)").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );
    assert_eq!(
        run_as(&database, &two, "call tenant_write(1, 100)").rows,
        vec![vec![Value::U64(1), Value::U64(100)]]
    );
    assert_eq!(
        run_as(&database, &one, "tenant_writes | pick id, value").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );
    assert_eq!(
        run_as(&database, &two, "tenant_writes | pick id, value").rows,
        vec![vec![Value::U64(1), Value::U64(100)]]
    );

    drop(database);
    let database = open_tenant(directory.path());
    assert_eq!(
        run_as(&database, &one, "tenant_writes | pick id, value").rows,
        vec![vec![Value::U64(1), Value::U64(10)]]
    );
    assert_eq!(
        run_as(&database, &two, "tenant_writes | pick id, value").rows,
        vec![vec![Value::U64(1), Value::U64(100)]]
    );
}
