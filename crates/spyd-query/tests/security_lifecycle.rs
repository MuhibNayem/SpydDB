//! Security objects can be changed and removed, not only created: `drop role`,
//! `drop policy`, and `create or replace` for roles, row policies, and rule
//! policies. The last role that can manage security is protected, so a
//! database can always be administered.

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, QueryResult};
use tempfile::TempDir;

fn open(directory: &std::path::Path) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn run_as(database: &Database, session: &Session, source: &str) -> QueryResult {
    database
        .execute_as(session, source)
        .unwrap_or_else(|error| panic!("{} in {source}: {error}", session.user()))
}

fn fails_as(database: &Database, session: &Session, source: &str) -> String {
    match database.execute_as(session, source) {
        Ok(_) => panic!("{source} succeeded for {}", session.user()),
        Err(error) => error.to_string(),
    }
}

/// The text of a string value, whichever string variant carries it.
fn text(value: &Value) -> &str {
    match value {
        Value::String(text) | Value::Text(text) => text,
        other => panic!("expected text, found {other:?}"),
    }
}

fn count(result: &QueryResult) -> u64 {
    match result.rows.first().and_then(|row| row.first()) {
        Some(Value::U64(value)) => *value,
        other => panic!("the count returned {other:?}"),
    }
}

fn setup(directory: &std::path::Path) -> Database {
    let database = open(directory);
    run(
        &database,
        "create collection docs { id: u64 primary, tenant: u64, email: string(80) }",
    );
    run(
        &database,
        r#"docs | insert [
            { id: 1, tenant: 1, email: "a@one.test" },
            { id: 2, tenant: 2, email: "b@two.test" }
        ]"#,
    );
    run(
        &database,
        "create role admin { grant all on database(*) grant all on system(*) }",
    );
    run(
        &database,
        "create role reader { grant select on collection(docs) }",
    );
    database
}

#[test]
fn a_row_policy_that_locks_out_an_administrator_can_be_dropped() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let admin = Session::new("admin", ["admin"]);

    run_as(
        &database,
        &admin,
        "policy tenant_rows on docs { filter: session.tenant == row.tenant }",
    );
    // The administrator has no tenant, so the filter hides every row.
    assert_eq!(count(&run_as(&database, &admin, "docs | count")), 0);

    run_as(&database, &admin, "drop policy tenant_rows");
    assert_eq!(count(&run_as(&database, &admin, "docs | count")), 2);

    let missing = fails_as(&database, &admin, "drop policy tenant_rows");
    assert!(missing.contains("does not exist"), "{missing}");
    run_as(&database, &admin, "drop policy if exists tenant_rows");
}

#[test]
fn a_row_policy_can_be_replaced_and_survives_a_restart() {
    let directory = TempDir::new().unwrap();
    {
        let database = setup(directory.path());
        let admin = Session::new("admin", ["admin"]);
        run_as(
            &database,
            &admin,
            r#"policy hide_email on docs { mask email: "***" }"#,
        );
        let duplicate = fails_as(
            &database,
            &admin,
            r#"policy hide_email on docs { mask email: "x" }"#,
        );
        assert!(duplicate.contains("create or replace"), "{duplicate}");

        // The replacement masks only for readers, so administrators see the
        // real value again.
        run_as(
            &database,
            &admin,
            r#"create or replace policy hide_email on docs { mask email: "***" for role("reader") }"#,
        );
    }
    let database = open(directory.path());
    let admin = Session::new("admin", ["admin"]);
    let reader = Session::new("reader", ["reader"]);
    let as_admin = run_as(&database, &admin, "docs | sort id | pick email");
    assert_eq!(text(&as_admin.rows[0][0]), "a@one.test");
    let as_reader = run_as(&database, &reader, "docs | sort id | pick email");
    assert_eq!(text(&as_reader.rows[0][0]), "***");
}

#[test]
fn create_policy_on_a_collection_is_a_row_policy() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let admin = Session::new("admin", ["admin"]);
    let reader = Session::new("reader", ["reader"]).with_tenant(1);
    run_as(
        &database,
        &admin,
        "create policy own_rows on docs { filter: session.tenant == row.tenant }",
    );
    assert_eq!(count(&run_as(&database, &reader, "docs | count")), 1);
}

#[test]
fn a_rule_policy_can_be_replaced_and_dropped_but_not_confused_with_a_row_policy() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let admin = Session::new("admin", ["admin"]);
    let reader = Session::new("reader", ["reader"]);

    run_as(
        &database,
        &admin,
        "create policy hide_two { when row.tenant == 2 then deny }",
    );
    assert_eq!(count(&run_as(&database, &reader, "docs | count")), 1);

    run_as(
        &database,
        &admin,
        "create or replace policy hide_two { when row.tenant == 3 then deny }",
    );
    assert_eq!(count(&run_as(&database, &reader, "docs | count")), 2);

    let clash = fails_as(
        &database,
        &admin,
        "create or replace policy hide_two on docs { filter: true }",
    );
    assert!(clash.contains("access rule"), "{clash}");

    run_as(&database, &admin, "drop policy hide_two");
    assert!(database.catalog().security().rule_policies.is_empty());
}

#[test]
fn a_role_can_be_replaced_and_dropped() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let admin = Session::new("admin", ["admin"]);
    let reader = Session::new("reader", ["reader"]);

    run_as(
        &database,
        &admin,
        "create or replace role reader { deny select on collection(docs) }",
    );
    let denied = fails_as(&database, &reader, "docs | count");
    assert!(denied.contains("permission denied"), "{denied}");

    run_as(&database, &admin, "drop role reader");
    let gone = fails_as(&database, &reader, "docs | count");
    assert!(gone.contains("does not exist"), "{gone}");
    run_as(&database, &admin, "drop role if exists reader");
}

#[test]
fn the_last_role_that_manages_security_is_protected() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let admin = Session::new("admin", ["admin"]);

    let drop = fails_as(&database, &admin, "drop role admin");
    assert!(
        drop.contains("only role that can manage security"),
        "{drop}"
    );

    let weaken = fails_as(
        &database,
        &admin,
        "create or replace role admin { grant select on collection(docs) }",
    );
    assert!(
        weaken.contains("only role that can manage security"),
        "{weaken}"
    );

    // With a second manager in place, the first may go.
    run_as(
        &database,
        &admin,
        "create role security_admin { grant manage on database(*) }",
    );
    run_as(&database, &admin, "drop role admin");
    assert!(
        database
            .catalog()
            .security()
            .roles
            .contains_key("security_admin")
    );
}

#[test]
fn only_a_manager_may_drop_or_replace_security_objects() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let admin = Session::new("admin", ["admin"]);
    let reader = Session::new("reader", ["reader"]);
    run_as(
        &database,
        &admin,
        r#"policy hide_email on docs { mask email: "***" }"#,
    );
    for statement in [
        "drop policy hide_email",
        "drop role admin",
        "create or replace role reader { grant all on database(*) }",
        r#"create or replace policy hide_email on docs { mask email: "a" for role("x") }"#,
    ] {
        let error = fails_as(&database, &reader, statement);
        assert!(error.contains("manage"), "{statement}: {error}");
    }
}
