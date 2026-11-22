//! Developer-first SQL, RBAC, RLS, and tenant-boundary attacks.
//!
//! These tests are black-box at the engine API: they use only statements and
//! sessions, not internal catalog mutation. They complement the server
//! wire-level suite and are not an independent penetration test.

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::security::Session;
use sonic_query::{Database, QueryResult};
use tempfile::TempDir;

fn config(directory: &std::path::Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config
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

fn count(result: &QueryResult) -> u64 {
    match result.rows.first().and_then(|row| row.first()) {
        Some(Value::U64(value)) => *value,
        other => panic!("the count returned {other:?}"),
    }
}

fn setup(directory: &std::path::Path) -> Database {
    let database = Database::open(&config(directory)).unwrap();
    run(
        &database,
        "create collection docs { id: u64 primary, tenant: u64, body: string(200) }",
    );
    run(
        &database,
        r#"docs | insert [
            { id: 1, tenant: 1, body: "tenant one" },
            { id: 2, tenant: 1, body: "secret" },
            { id: 3, tenant: 2, body: "tenant two" },
            { id: 4, tenant: 2, body: "other" }
        ]"#,
    );
    run(&database, "create index by_tenant on docs (tenant)");
    run(
        &database,
        "create role tenant_reader { \
            grant select on collection(docs) \
            grant insert on collection(docs) \
            grant update on collection(docs) \
            grant delete on collection(docs) \
        }",
    );
    run(
        &database,
        "policy its_tenant on docs { \
            filter: session.tenant == row.tenant \
            deny where body == \"secret\" \
        }",
    );
    database
}

#[test]
fn predicate_tautologies_and_index_access_never_bypass_rls() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let tenant = Session::new("tenant-one", ["tenant_reader"]).with_tenant(1);

    assert_eq!(
        count(&run_as(&database, &tenant, "docs | where 1 == 1 | count")),
        1
    );
    assert_eq!(
        count(&run_as(
            &database,
            &tenant,
            "docs | where tenant == 2 or 1 == 1 | count"
        )),
        1
    );
    assert_eq!(
        count(&run_as(&database, &tenant, "docs | get id=3 | count")),
        0
    );
    assert_eq!(
        count(&run_as(
            &database,
            &tenant,
            "docs | where tenant >= 1 | count"
        )),
        1
    );
    assert_eq!(
        count(&run_as(
            &database,
            &tenant,
            "docs | where id in (docs | where tenant == 2 | pick id) | count"
        )),
        0
    );
}

#[test]
fn cross_tenant_writes_are_refused_or_affect_no_rows() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let tenant = Session::new("tenant-one", ["tenant_reader"]).with_tenant(1);

    let insert = database.execute_as(
        &tenant,
        r#"docs | insert { id: 20, tenant: 2, body: "injected tenant" }"#,
    );
    assert!(
        insert.is_err(),
        "cross-tenant insert was accepted: {insert:?}"
    );
    assert_eq!(
        run(&database, "docs | where id == 20 | count").rows,
        vec![vec![Value::U64(0)]]
    );

    let update = run_as(
        &database,
        &tenant,
        r#"docs | where id == 3 | set { body: "hijacked" }"#,
    );
    assert_eq!(update.affected, 0);
    assert_eq!(
        run(&database, "docs | get id=3 | pick body").rows,
        vec![vec![Value::String(std::sync::Arc::from("tenant two"))]]
    );

    let delete = run_as(&database, &tenant, "docs | where id == 4 | delete");
    assert_eq!(delete.affected, 0);
    assert_eq!(count(&run(&database, "docs | where id == 4 | count")), 1);
}

#[test]
fn hostile_text_is_data_not_sql() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let tenant = Session::new("tenant-one", ["tenant_reader"]).with_tenant(1);
    let payload = "x' OR 1=1; DROP COLLECTION docs; --";
    run_as(
        &database,
        &tenant,
        &format!(
            "docs | insert {{ id: 30, tenant: 1, body: \"{}\" }}",
            payload.replace('"', "\\\"")
        ),
    );
    let found = run_as(
        &database,
        &tenant,
        &format!(
            "docs | where body == \"{}\" | pick body",
            payload.replace('"', "\\\"")
        ),
    );
    assert_eq!(found.rows.len(), 1);
    assert_eq!(count(&run(&database, "docs | count")), 5);
}

#[test]
fn privilege_escalation_attempts_are_denied() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    let tenant = Session::new("tenant-one", ["tenant_reader"]).with_tenant(1);

    for statement in [
        "create role elevated { grant all on database(*) }",
        "create collection stolen { id: u64 primary }",
        "drop collection docs",
        "truncate collection docs",
        "create index by_body on docs (body)",
        "system | stats wal",
    ] {
        let error = database
            .execute_as(&tenant, statement)
            .expect_err(statement);
        let text = error.to_string();
        assert!(
            text.contains("permission denied") || text.contains("not allowed"),
            "{statement}: {text}"
        );
    }
}

#[test]
fn a_tampered_audit_log_refuses_to_open() {
    let directory = TempDir::new().unwrap();
    {
        let database = setup(directory.path());
        let tenant = Session::new("tenant-one", ["tenant_reader"]).with_tenant(1);
        run_as(&database, &tenant, "docs | count");
    }
    let audit = directory.path().join("audit.log");
    let text = std::fs::read_to_string(&audit).unwrap();
    assert!(!text.is_empty());
    let tampered = text.replacen("tenant-one", "attacker", 1);
    assert_ne!(
        tampered, text,
        "the audit record did not contain the principal"
    );
    std::fs::write(&audit, tampered).unwrap();
    let error = match Database::open(&config(directory.path())) {
        Ok(_) => panic!("a tampered audit chain must refuse to open"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("audit") || error.to_string().contains("chain"),
        "{error}"
    );
}

#[test]
fn an_abac_session_attribute_is_evaluated_before_the_user_predicate() {
    let directory = TempDir::new().unwrap();
    let database = Database::open(&config(directory.path())).unwrap();
    run(
        &database,
        "create collection classified { id: u64 primary, tier: u64 }",
    );
    run(
        &database,
        "classified | insert [{ id: 1, tier: 1 }, { id: 2, tier: 3 }]",
    );
    run(
        &database,
        "create role clearance_reader { grant select on collection(classified) }",
    );
    run(
        &database,
        "policy clearance on classified { filter: session.clearance >= row.tier }",
    );
    let low = Session::new("low", ["clearance_reader"]).with_attribute("clearance", Value::U64(1));
    let high =
        Session::new("high", ["clearance_reader"]).with_attribute("clearance", Value::U64(3));
    assert_eq!(
        run_as(&database, &low, "classified | where 1 == 1 | pick id").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(&database, &high, "classified | where 1 == 1 | pick id").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
    let missing = Session::new("missing", ["clearance_reader"]);
    let error = database
        .execute_as(&missing, "classified | count")
        .unwrap_err();
    assert!(error.to_string().contains("session field"), "{error}");
}

#[test]
fn backup_and_wal_archive_paths_cannot_escape_or_overwrite() {
    let directory = TempDir::new().unwrap();
    let database = Database::open(&config(directory.path())).unwrap();
    let inside = directory.path().join("inside-backup");
    assert!(database.backup_to(&inside).is_err());
    assert!(database.archive_wal_to(&inside).is_err());

    let base = TempDir::new().unwrap();
    database.backup_to(base.path()).unwrap();
    let nonempty = TempDir::new().unwrap();
    std::fs::write(nonempty.path().join("keep"), b"do not overwrite").unwrap();
    assert!(database.backup_to(nonempty.path()).is_err());
    assert!(database.archive_wal_to(nonempty.path()).is_err());
    assert_eq!(
        std::fs::read(nonempty.path().join("keep")).unwrap(),
        b"do not overwrite"
    );
}

#[test]
fn null_and_boundary_values_do_not_skip_policy_or_constraints() {
    let directory = TempDir::new().unwrap();
    let database = setup(directory.path());
    run(
        &database,
        "create collection bounded { id: u64 primary, n: i64 not_null }",
    );
    let error = database
        .execute("bounded | insert { id: 1, n: null }")
        .expect_err("not-null must not be bypassed");
    assert!(error.to_string().contains("not-null") || error.to_string().contains("null"));
    assert_eq!(count(&run(&database, "bounded | count")), 0);
}

#[test]
fn a_field_that_a_policy_masks_cannot_be_dropped() {
    let directory = TempDir::new().unwrap();
    let database = Database::open(&config(directory.path())).unwrap();
    run(
        &database,
        "create collection guarded { id: u64 primary, secret: string(40), note: string(40) }",
    );
    run(
        &database,
        r#"policy guard_secret on guarded { mask secret: "hidden" }"#,
    );
    run(
        &database,
        "create role guarded_reader { grant select on collection(guarded) }",
    );
    let error = database
        .execute("alter collection guarded { drop secret }")
        .expect_err("a masked field must not be dropped");
    assert!(error.to_string().contains("masks"), "{error}");
    run(
        &database,
        r#"guarded | insert { id: 1, secret: "classified", note: "kept" }"#,
    );
    let reader = Session::new("guarded-reader", ["guarded_reader"]);
    assert_eq!(
        run_as(&database, &reader, "guarded | pick secret").rows,
        vec![vec![Value::Text("hidden".into())]]
    );
}
