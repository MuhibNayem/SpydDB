//! Statement-level and row-level BEFORE and AFTER triggers for inserts,
//! updates, and deletes, including `new | set` row transforms.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::catalog::{DEFAULT_SCHEMA, TriggerEvent, TriggerLevel, TriggerTiming};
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

fn count(database: &Database, source: &str) -> u64 {
    match &run(database, source).rows[0][0] {
        Value::U64(value) => *value,
        value => panic!("not a count: {value:?}"),
    }
}

#[test]
fn a_trigger_fires_once_per_insert_statement_and_writes_an_audit_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection trigger_accounts { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection trigger_audit { id: u64 primary auto_increment, kind: text }",
    );
    run(
        &database,
        "create trigger audit_accounts after insert on trigger_accounts as \
         trigger_audit | insert { kind: \"insert\" }",
    );
    let stored = database
        .catalog()
        .trigger_in(DEFAULT_SCHEMA, "audit_accounts")
        .cloned()
        .expect("the trigger was stored");
    assert_eq!(stored.event, TriggerEvent::Insert);
    assert_eq!(stored.timing, TriggerTiming::After);
    assert_eq!(stored.collection, "trigger_accounts");
    assert_eq!(stored.owner, "system");
    assert_eq!(stored.tenant, None);

    run(
        &database,
        "trigger_accounts | insert { id: 1, name: \"one\" }",
    );
    assert_eq!(count(&database, "trigger_audit | count"), 1);
    run(
        &database,
        "trigger_accounts | insert [\
         { id: 2, name: \"two\" }, \
         { id: 3, name: \"three\" }, \
         { id: 4, name: \"four\" }]",
    );
    assert_eq!(
        count(&database, "trigger_audit | count"),
        2,
        "a multi-row insert fires the trigger once"
    );
    run(
        &database,
        "trigger_accounts | insert { id: 5, name: \"five\" }",
    );
    assert_eq!(count(&database, "trigger_audit | count"), 3);

    drop(database);
    let database = open(directory.path());
    assert_eq!(count(&database, "trigger_audit | count"), 3);
    run(
        &database,
        "trigger_accounts | insert { id: 6, name: \"six\" }",
    );
    assert_eq!(count(&database, "trigger_audit | count"), 4);

    run(&database, "drop trigger audit_accounts");
    run(
        &database,
        "trigger_accounts | insert { id: 7, name: \"seven\" }",
    );
    assert_eq!(count(&database, "trigger_audit | count"), 4);
    assert!(
        run(&database, "drop trigger if exists audit_accounts")
            .message
            .as_deref()
            .is_some_and(|message| message.contains("does not exist"))
    );
    run(&database, "drop trigger if exists never_defined");
    assert!(error(&database, "drop trigger never_defined").contains("no trigger"));
    drop(database);
    let database = open(directory.path());
    assert!(
        database
            .execute("trigger_accounts | insert { id: 8, name: \"eight\" }")
            .is_ok()
    );
    assert_eq!(count(&database, "trigger_audit | count"), 4);
}

#[test]
fn a_failing_trigger_rolls_the_insert_back() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection trigger_failure { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection trigger_failure_audit { id: u64 primary, required: text not_null }",
    );
    run(
        &database,
        "create trigger failing_audit after insert on trigger_failure as \
         trigger_failure_audit | insert { id: 1 }",
    );
    let message = error(
        &database,
        "trigger_failure | insert { id: 1, name: \"lost\" }",
    );
    assert!(message.contains("required"), "{message}");
    assert_eq!(count(&database, "trigger_failure | count"), 0);
    assert_eq!(count(&database, "trigger_failure_audit | count"), 0);
}

#[test]
fn a_trigger_cannot_target_its_own_collection_and_a_cycle_is_bounded() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection trigger_cycle_a { id: u64 primary auto_increment }",
    );
    run(
        &database,
        "create collection trigger_cycle_b { id: u64 primary auto_increment }",
    );
    let self_target = error(
        &database,
        "create trigger self_cycle after insert on trigger_cycle_a as \
         trigger_cycle_a | insert {}",
    );
    assert!(
        self_target.contains("cannot write to the collection"),
        "{self_target}"
    );
    run(
        &database,
        "create trigger cycle_a after insert on trigger_cycle_a as \
         trigger_cycle_b | insert {}",
    );
    run(
        &database,
        "create trigger cycle_b after insert on trigger_cycle_b as \
         trigger_cycle_a | insert {}",
    );
    let message = error(&database, "trigger_cycle_a | insert {}");
    assert!(message.contains("trigger recursion"), "{message}");
    assert_eq!(count(&database, "trigger_cycle_a | count"), 0);
    assert_eq!(count(&database, "trigger_cycle_b | count"), 0);
}

#[test]
fn duplicate_missing_and_non_write_trigger_definitions_are_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection trigger_target { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection trigger_log { id: u64 primary auto_increment, kind: text }",
    );
    run(
        &database,
        "create trigger duplicate after insert on trigger_target as \
         trigger_log | insert { kind: \"insert\" }",
    );
    assert!(
        error(
            &database,
            "create trigger duplicate after insert on trigger_target as \
             trigger_log | insert { kind: \"insert\" }",
        )
        .contains("exists already")
    );
    assert!(
        error(
            &database,
            "create trigger missing after insert on no_such_collection as \
             trigger_log | insert { kind: \"insert\" }",
        )
        .contains("no collection")
    );
    assert!(
        error(
            &database,
            "create trigger reads_only after insert on trigger_target as \
             trigger_target | pick id",
        )
        .contains("must write")
    );
    run(&database, "drop collection trigger_target");
    assert!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "duplicate")
            .is_none(),
        "dropping the target collection must drop its triggers"
    );
    drop(database);
    let database = open(directory.path());
    assert!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "duplicate")
            .is_none(),
        "the dropped target must keep its triggers gone after reopen"
    );
}

#[test]
fn a_row_trigger_fires_per_row_and_sees_new_values() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection row_accounts { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection row_audit { id: u64 primary auto_increment, account_id: u64, account_name: text }",
    );
    run(
        &database,
        "create trigger audit_each after insert on row_accounts for each row as \
         row_audit | insert { account_id: new.id, account_name: new.name }",
    );
    let stored = database
        .catalog()
        .trigger_in(DEFAULT_SCHEMA, "audit_each")
        .cloned()
        .expect("the row trigger was stored");
    assert_eq!(stored.level, TriggerLevel::Row);

    run(
        &database,
        "row_accounts | insert [\
         { id: 1, name: \"Ann\" }, \
         { id: 2, name: \"Ben\" }, \
         { id: 3, name: \"Cara\" }]",
    );
    assert_eq!(count(&database, "row_audit | count"), 3);
    assert_eq!(
        run(
            &database,
            "row_audit | pick account_id, account_name | sort account_id",
        )
        .rows,
        vec![
            vec![Value::U64(1), Value::Text("Ann".into())],
            vec![Value::U64(2), Value::Text("Ben".into())],
            vec![Value::U64(3), Value::Text("Cara".into())],
        ]
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "audit_each")
            .expect("the row trigger survives reopen")
            .level,
        TriggerLevel::Row
    );
    run(&database, "row_accounts | insert { id: 4, name: \"Dave\" }");
    assert_eq!(count(&database, "row_audit | count"), 4);
}

#[test]
fn a_failing_row_trigger_rolls_back_every_inserted_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection row_failure { id: u64 primary }",
    );
    run(
        &database,
        "create collection row_failure_audit { id: u64 primary }",
    );
    run(&database, "row_failure_audit | insert { id: 2 }");
    run(
        &database,
        "create trigger fail_second after insert on row_failure for each row as \
         row_failure_audit | insert { id: new.id }",
    );
    let message = error(&database, "row_failure | insert [{ id: 1 }, { id: 2 }]");
    assert!(!message.is_empty());
    assert_eq!(count(&database, "row_failure | count"), 0);
    assert_eq!(count(&database, "row_failure_audit | count"), 1);
    assert_eq!(
        run(&database, "row_failure_audit | get id=2 | count").rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn statement_and_row_triggers_coexist() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection mixed_accounts { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection mixed_audit { id: u64 primary auto_increment, kind: text, account_id: u64 }",
    );
    run(
        &database,
        "create trigger mixed_statement after insert on mixed_accounts as \
         mixed_audit | insert { kind: \"statement\", account_id: 0 }",
    );
    run(
        &database,
        "create trigger mixed_rows after insert on mixed_accounts for each row as \
         mixed_audit | insert { kind: \"row\", account_id: new.id }",
    );
    run(
        &database,
        "mixed_accounts | insert [{ id: 1, name: \"Ann\" }, { id: 2, name: \"Ben\" }]",
    );
    assert_eq!(count(&database, "mixed_audit | count"), 3);
    assert_eq!(
        count(
            &database,
            "mixed_audit | where kind == \"statement\" | count"
        ),
        1
    );
    assert_eq!(
        count(&database, "mixed_audit | where kind == \"row\" | count"),
        2
    );
    assert_eq!(
        run(
            &database,
            "mixed_audit | where kind == \"row\" | pick account_id | sort account_id",
        )
        .rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
}

#[test]
fn row_triggers_are_isolated_by_tenant_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open_tenant(directory.path());
    database
        .execute("create collection row_tenant_rows { id: u64 primary, body: text }")
        .unwrap();
    database
        .execute(
            "create collection row_tenant_audit { id: u64 primary auto_increment, kind: text, source_id: u64 }",
        )
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        "create trigger row_one after insert on row_tenant_rows for each row as \
         row_tenant_audit | insert { kind: \"one\", source_id: new.id }",
    );
    run_as(
        &database,
        &two,
        "create trigger row_two after insert on row_tenant_rows for each row as \
         row_tenant_audit | insert { kind: \"two\", source_id: new.id }",
    );
    run_as(
        &database,
        &one,
        "row_tenant_rows | insert [{ id: 1, body: \"one\" }, { id: 2, body: \"two\" }]",
    );
    run_as(
        &database,
        &two,
        "row_tenant_rows | insert { id: 1, body: \"two\" }",
    );
    assert_eq!(
        run_as(&database, &one, "row_tenant_audit | count").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run_as(&database, &two, "row_tenant_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );

    drop(database);
    let database = open_tenant(directory.path());
    assert_eq!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "row_one")
            .expect("the tenant row trigger survives reopen")
            .level,
        TriggerLevel::Row
    );
    run_as(
        &database,
        &one,
        "row_tenant_rows | insert { id: 3, body: \"more\" }",
    );
    assert_eq!(
        run_as(&database, &one, "row_tenant_audit | count").rows,
        vec![vec![Value::U64(3)]]
    );
    assert_eq!(
        run_as(&database, &two, "row_tenant_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );

    run_as(&database, &one, "drop trigger row_one");
    run_as(
        &database,
        &one,
        "row_tenant_rows | insert { id: 4, body: \"after drop\" }",
    );
    assert_eq!(
        run_as(&database, &one, "row_tenant_audit | count").rows,
        vec![vec![Value::U64(3)]]
    );
    run_as(
        &database,
        &two,
        "row_tenant_rows | insert { id: 2, body: \"still\" }",
    );
    assert_eq!(
        run_as(&database, &two, "row_tenant_audit | count").rows,
        vec![vec![Value::U64(2)]]
    );
    drop(database);
    let database = open_tenant(directory.path());
    assert!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "row_one")
            .is_none()
    );
    assert_eq!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "row_two")
            .expect("the other tenant trigger survives")
            .level,
        TriggerLevel::Row
    );
}

#[test]
fn row_binding_rejects_unknown_fields_and_statement_level_new() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection row_binding { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection row_binding_audit { id: u64 primary }",
    );
    let unknown = error(
        &database,
        "create trigger bad_new after insert on row_binding for each row as \
         row_binding_audit | insert { id: new.missing }",
    );
    assert!(unknown.contains("no field"), "{unknown}");
    assert!(unknown.contains("missing"), "{unknown}");
    let bare = error(
        &database,
        "create trigger bare_new after insert on row_binding for each row as \
         row_binding_audit | insert { id: new }",
    );
    assert!(bare.contains("name one of its fields"), "{bare}");
    let statement_new = error(
        &database,
        "create trigger statement_new after insert on row_binding as \
         row_binding_audit | insert { id: new.id }",
    );
    assert!(
        statement_new.contains("row-level trigger"),
        "{statement_new}"
    );
}

#[test]
fn triggers_are_isolated_by_tenant_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open_tenant(directory.path());
    database
        .execute("create collection trigger_tenant_rows { id: u64 primary, body: text }")
        .unwrap();
    database
        .execute(
            "create collection trigger_tenant_audit { id: u64 primary auto_increment, kind: text }",
        )
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        "create trigger audit_one after insert on trigger_tenant_rows as \
         trigger_tenant_audit | insert { kind: \"one\" }",
    );
    run_as(
        &database,
        &two,
        "create trigger audit_two after insert on trigger_tenant_rows as \
         trigger_tenant_audit | insert { kind: \"two\" }",
    );
    run_as(
        &database,
        &one,
        "trigger_tenant_rows | insert { id: 1, body: \"one\" }",
    );
    run_as(
        &database,
        &two,
        "trigger_tenant_rows | insert { id: 1, body: \"two\" }",
    );
    assert_eq!(
        run_as(&database, &one, "trigger_tenant_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(&database, &two, "trigger_tenant_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );

    drop(database);
    let database = open_tenant(directory.path());
    run_as(
        &database,
        &one,
        "trigger_tenant_rows | insert { id: 2, body: \"again\" }",
    );
    assert_eq!(
        run_as(&database, &one, "trigger_tenant_audit | count").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run_as(&database, &two, "trigger_tenant_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );

    run_as(&database, &one, "drop trigger audit_one");
    run_as(
        &database,
        &one,
        "trigger_tenant_rows | insert { id: 3, body: \"after drop\" }",
    );
    assert_eq!(
        run_as(&database, &one, "trigger_tenant_audit | count").rows,
        vec![vec![Value::U64(2)]]
    );
    run_as(
        &database,
        &two,
        "trigger_tenant_rows | insert { id: 2, body: \"still\" }",
    );
    assert_eq!(
        run_as(&database, &two, "trigger_tenant_audit | count").rows,
        vec![vec![Value::U64(2)]]
    );
}

#[test]
fn update_triggers_fire_per_row_with_old_and_new_values() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection update_accounts { id: u64 primary, name: text, score: u64 }",
    );
    run(
        &database,
        "create collection update_audit { id: u64 primary auto_increment, old_name: text, new_name: text, old_score: u64, new_score: u64 }",
    );
    run(
        &database,
        "create trigger update_statement after update on update_accounts as \
         update_audit | insert { old_name: \"statement\", new_name: \"statement\", \
         old_score: 0, new_score: 0 }",
    );
    run(
        &database,
        "create trigger update_rows after update on update_accounts for each row as \
         update_audit | insert { old_name: old.name, new_name: new.name, \
         old_score: old.score, new_score: new.score }",
    );
    let stored = database
        .catalog()
        .trigger_in(DEFAULT_SCHEMA, "update_rows")
        .cloned()
        .expect("the update trigger was stored");
    assert_eq!(stored.event, TriggerEvent::Update);
    assert_eq!(stored.level, TriggerLevel::Row);

    run(
        &database,
        "update_accounts | insert [{ id: 1, name: \"Ann\", score: 10 }, \
         { id: 2, name: \"Ben\", score: 20 }]",
    );
    run(
        &database,
        "update_accounts | where id == 1 | set { name: \"Annie\", score: 11 }",
    );
    assert_eq!(count(&database, "update_audit | count"), 2);
    assert_eq!(
        run(
            &database,
            "update_audit | where new_name == \"Annie\" | \
             pick old_name, new_name, old_score, new_score",
        )
        .rows,
        vec![vec![
            Value::Text("Ann".into()),
            Value::Text("Annie".into()),
            Value::U64(10),
            Value::U64(11),
        ]]
    );

    run(&database, "update_accounts | set { score: score + 1 }");
    assert_eq!(count(&database, "update_audit | count"), 5);
    assert_eq!(
        count(
            &database,
            "update_audit | where new_name == \"statement\" | count",
        ),
        2
    );
    assert_eq!(
        count(
            &database,
            "update_audit | where new_name != \"statement\" | count",
        ),
        3
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "update_rows")
            .expect("the update trigger survives reopen")
            .event,
        TriggerEvent::Update
    );
    run(
        &database,
        "update_accounts | where id == 2 | set { score: 99 }",
    );
    assert_eq!(count(&database, "update_audit | count"), 7);
}

#[test]
fn delete_triggers_fire_per_row_with_old_values() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection delete_accounts { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection delete_audit { id: u64 primary auto_increment, deleted_id: u64, deleted_name: text }",
    );
    run(
        &database,
        "create trigger delete_statement after delete on delete_accounts as \
         delete_audit | insert { deleted_id: 0, deleted_name: \"statement\" }",
    );
    run(
        &database,
        "create trigger delete_rows after delete on delete_accounts for each row as \
         delete_audit | insert { deleted_id: old.id, deleted_name: old.name }",
    );
    let stored = database
        .catalog()
        .trigger_in(DEFAULT_SCHEMA, "delete_rows")
        .cloned()
        .expect("the delete trigger was stored");
    assert_eq!(stored.event, TriggerEvent::Delete);
    assert_eq!(stored.level, TriggerLevel::Row);

    run(
        &database,
        "delete_accounts | insert [\
         { id: 1, name: \"Ann\" }, \
         { id: 2, name: \"Ben\" }, \
         { id: 3, name: \"Cara\" }]",
    );
    run(&database, "delete_accounts | where id == 1 | delete");
    assert_eq!(count(&database, "delete_audit | count"), 2);
    assert_eq!(
        run(
            &database,
            "delete_audit | where deleted_id != 0 | pick deleted_id, deleted_name",
        )
        .rows,
        vec![vec![Value::U64(1), Value::Text("Ann".into())]]
    );
    run(&database, "delete_accounts | where id > 1 | delete");
    assert_eq!(count(&database, "delete_audit | count"), 5);
    assert_eq!(
        run(
            &database,
            "delete_audit | where deleted_id != 0 | pick deleted_id | sort deleted_id",
        )
        .rows,
        vec![
            vec![Value::U64(1)],
            vec![Value::U64(2)],
            vec![Value::U64(3)]
        ]
    );
}

#[test]
fn a_failing_update_trigger_rolls_back_the_update() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection update_failure { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "create collection update_failure_audit { id: u64 primary }",
    );
    run(
        &database,
        "update_failure | insert [{ id: 1, value: 0 }, { id: 2, value: 0 }]",
    );
    run(&database, "update_failure_audit | insert { id: 2 }");
    run(
        &database,
        "create trigger fail_update after update on update_failure for each row as \
         update_failure_audit | insert { id: new.id }",
    );
    let message = error(&database, "update_failure | set { value: value + 1 }");
    assert!(!message.is_empty());
    assert_eq!(
        run(&database, "update_failure | pick value | sort value").rows,
        vec![vec![Value::U64(0)], vec![Value::U64(0)]]
    );
    assert_eq!(count(&database, "update_failure_audit | count"), 1);
}

#[test]
fn update_and_delete_triggers_are_isolated_by_tenant_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open_tenant(directory.path());
    database
        .execute("create collection tenant_change_rows { id: u64 primary, value: u64 }")
        .unwrap();
    database
        .execute(
            "create collection tenant_change_audit { id: u64 primary auto_increment, kind: text, old_value: u64, new_value: u64 }",
        )
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        "create trigger one_update after update on tenant_change_rows for each row as \
         tenant_change_audit | insert { kind: \"one-update\", old_value: old.value, \
         new_value: new.value }",
    );
    run_as(
        &database,
        &two,
        "create trigger two_delete after delete on tenant_change_rows for each row as \
         tenant_change_audit | insert { kind: \"two-delete\", old_value: old.value, \
         new_value: 0 }",
    );
    run_as(
        &database,
        &one,
        "tenant_change_rows | insert { id: 1, value: 1 }",
    );
    run_as(
        &database,
        &two,
        "tenant_change_rows | insert { id: 1, value: 100 }",
    );
    run_as(
        &database,
        &one,
        "tenant_change_rows | where id == 1 | set { value: 2 }",
    );
    run_as(
        &database,
        &two,
        "tenant_change_rows | where id == 1 | delete",
    );
    assert_eq!(
        run_as(&database, &one, "tenant_change_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(&database, &two, "tenant_change_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run_as(
            &database,
            &one,
            "tenant_change_audit | pick kind, old_value, new_value",
        )
        .rows,
        vec![vec![
            Value::Text("one-update".into()),
            Value::U64(1),
            Value::U64(2),
        ]]
    );

    drop(database);
    let database = open_tenant(directory.path());
    assert_eq!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "one_update")
            .expect("the update trigger survives reopen")
            .event,
        TriggerEvent::Update
    );
    assert_eq!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "two_delete")
            .expect("the delete trigger survives reopen")
            .event,
        TriggerEvent::Delete
    );
    run_as(
        &database,
        &one,
        "tenant_change_rows | insert { id: 2, value: 10 }",
    );
    run_as(
        &database,
        &one,
        "tenant_change_rows | where id == 2 | set { value: 11 }",
    );
    assert_eq!(
        run_as(&database, &one, "tenant_change_audit | count").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run_as(&database, &two, "tenant_change_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn event_bindings_reject_the_wrong_row_or_a_statement_level_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection binding_events { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection binding_event_audit { id: u64 primary }",
    );
    let old_on_insert = error(
        &database,
        "create trigger bad_old_insert after insert on binding_events for each row as \
         binding_event_audit | insert { id: old.id }",
    );
    assert!(
        old_on_insert.contains("not available in an insert trigger"),
        "{old_on_insert}"
    );
    let new_on_delete = error(
        &database,
        "create trigger bad_new_delete after delete on binding_events for each row as \
         binding_event_audit | insert { id: new.id }",
    );
    assert!(
        new_on_delete.contains("not available in a delete trigger"),
        "{new_on_delete}"
    );
    let statement_old = error(
        &database,
        "create trigger statement_old after delete on binding_events as \
         binding_event_audit | insert { id: old.id }",
    );
    assert!(
        statement_old.contains("row-level trigger"),
        "{statement_old}"
    );
}

#[test]
fn before_insert_triggers_fire_before_the_rows_and_see_pending_values() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection before_accounts { id: u64 primary, name: text }",
    );
    run(
        &database,
        "create collection before_audit { id: u64 primary auto_increment, kind: text, target_count: u64, new_name: text }",
    );
    run(
        &database,
        "create trigger before_statement before insert on before_accounts as \
         before_audit | insert { kind: \"before-statement\", \
         target_count: (before_accounts | count), new_name: \"\" }",
    );
    run(
        &database,
        "create trigger before_rows before insert on before_accounts for each row as \
         before_audit | insert { kind: \"before-row\", \
         target_count: (before_accounts | count), new_name: new.name }",
    );
    run(
        &database,
        "create trigger after_rows after insert on before_accounts for each row as \
         before_audit | insert { kind: \"after-row\", \
         target_count: (before_accounts | count), new_name: new.name }",
    );
    let stored = database
        .catalog()
        .trigger_in(DEFAULT_SCHEMA, "before_rows")
        .cloned()
        .expect("the before trigger was stored");
    assert_eq!(stored.event, TriggerEvent::Insert);
    assert_eq!(stored.timing, TriggerTiming::Before);
    assert_eq!(stored.level, TriggerLevel::Row);

    run(
        &database,
        "before_accounts | insert [{ id: 1, name: \"one\" }, { id: 2, name: \"two\" }]",
    );
    assert_eq!(
        run(
            &database,
            "before_audit | sort id | pick kind, target_count, new_name",
        )
        .rows,
        vec![
            vec![
                Value::Text("before-statement".into()),
                Value::U64(0),
                Value::Text("".into())
            ],
            vec![
                Value::Text("before-row".into()),
                Value::U64(0),
                Value::Text("one".into())
            ],
            vec![
                Value::Text("before-row".into()),
                Value::U64(0),
                Value::Text("two".into())
            ],
            vec![
                Value::Text("after-row".into()),
                Value::U64(2),
                Value::Text("one".into())
            ],
            vec![
                Value::Text("after-row".into()),
                Value::U64(2),
                Value::Text("two".into())
            ],
        ]
    );

    drop(database);
    let database = open(directory.path());
    assert_eq!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "before_rows")
            .expect("the before trigger survives reopen")
            .timing,
        TriggerTiming::Before
    );
    run(
        &database,
        "before_accounts | insert { id: 3, name: \"three\" }",
    );
    assert_eq!(count(&database, "before_audit | count"), 8);
}

#[test]
fn before_update_and_delete_triggers_see_the_old_rows_and_refuse_atomically() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection before_change { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "create collection before_change_audit { id: u64 primary auto_increment, kind: text, seen: u64, old_value: u64, new_value: u64 }",
    );
    run(
        &database,
        "create trigger before_update before update on before_change for each row as \
         before_change_audit | insert { kind: \"update\", \
         seen: (before_change | where value == 1 | count), \
         old_value: old.value, new_value: new.value }",
    );
    run(
        &database,
        "create trigger before_delete before delete on before_change for each row as \
         before_change_audit | insert { kind: \"delete\", \
         seen: (before_change | count), old_value: old.value, new_value: 0 }",
    );
    run(&database, "before_change | insert { id: 1, value: 1 }");
    run(
        &database,
        "before_change | where id == 1 | set { value: 2 }",
    );
    run(&database, "before_change | where id == 1 | delete");
    assert_eq!(
        run(
            &database,
            "before_change_audit | sort id | pick kind, seen, old_value, new_value",
        )
        .rows,
        vec![
            vec![
                Value::Text("update".into()),
                Value::U64(1),
                Value::U64(1),
                Value::U64(2)
            ],
            vec![
                Value::Text("delete".into()),
                Value::U64(1),
                Value::U64(2),
                Value::U64(0)
            ],
        ]
    );
    assert_eq!(count(&database, "before_change | count"), 0);

    run(
        &database,
        "create collection before_refuse { id: u64 primary }",
    );
    run(
        &database,
        "create collection before_refuse_audit { id: u64 primary }",
    );
    run(&database, "before_refuse_audit | insert { id: 2 }");
    run(
        &database,
        "create trigger refuse_before before insert on before_refuse for each row as \
         before_refuse_audit | insert { id: new.id }",
    );
    let message = error(&database, "before_refuse | insert [{ id: 1 }, { id: 2 }]");
    assert!(!message.is_empty());
    assert_eq!(count(&database, "before_refuse | count"), 0);
    assert_eq!(count(&database, "before_refuse_audit | count"), 1);
    assert_eq!(
        run(&database, "before_refuse_audit | get id=2 | count").rows,
        vec![vec![Value::U64(1)]]
    );
}

#[test]
fn before_triggers_are_tenant_scoped_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open_tenant(directory.path());
    database
        .execute("create collection tenant_before_rows { id: u64 primary, name: text }")
        .unwrap();
    database
        .execute(
            "create collection tenant_before_audit { id: u64 primary auto_increment, name: text }",
        )
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        "create trigger one_before before insert on tenant_before_rows for each row as \
         tenant_before_audit | insert { name: new.name }",
    );
    run_as(
        &database,
        &two,
        "tenant_before_rows | insert { id: 1, name: \"two\" }",
    );
    assert_eq!(
        run_as(&database, &two, "tenant_before_audit | count").rows,
        vec![vec![Value::U64(0)]]
    );
    run_as(
        &database,
        &one,
        "tenant_before_rows | insert { id: 1, name: \"one\" }",
    );
    assert_eq!(
        run_as(&database, &one, "tenant_before_audit | count").rows,
        vec![vec![Value::U64(1)]]
    );
    drop(database);
    let database = open_tenant(directory.path());
    assert_eq!(
        database
            .catalog()
            .trigger_in(DEFAULT_SCHEMA, "one_before")
            .expect("the before trigger survives reopen")
            .timing,
        TriggerTiming::Before
    );
    run_as(
        &database,
        &one,
        "tenant_before_rows | insert { id: 2, name: \"again\" }",
    );
    assert_eq!(
        run_as(&database, &one, "tenant_before_audit | count").rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run_as(&database, &two, "tenant_before_audit | count").rows,
        vec![vec![Value::U64(0)]]
    );
}

#[test]
fn before_row_transforms_change_the_pending_row_for_insert_and_update() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection transform_accounts { id: u64 primary, name: text, tag: text, version: u64 }",
    );
    run(
        &database,
        "create collection transform_audit { id: u64 primary auto_increment, kind: text, name: text, tag: text, version: u64 }",
    );
    run(
        &database,
        "create trigger a_normalize before insert on transform_accounts for each row as \
         new | set { name: lower(name), tag: \"normalized\" }",
    );
    run(
        &database,
        "create trigger b_before_audit before insert on transform_accounts for each row as \
         transform_audit | insert { kind: \"before\", name: new.name, tag: new.tag, \
         version: new.version }",
    );
    run(
        &database,
        "create trigger c_after_audit after insert on transform_accounts for each row as \
         transform_audit | insert { kind: \"after\", name: new.name, tag: new.tag, \
         version: new.version }",
    );
    run(
        &database,
        "create trigger d_touch before update on transform_accounts for each row as \
         new | set { name: upper(name), version: old.version + 1 }",
    );
    run(
        &database,
        "create trigger e_after_update after update on transform_accounts for each row as \
         transform_audit | insert { kind: \"after-update\", name: new.name, tag: new.tag, \
         version: new.version }",
    );

    let inserted = run(
        &database,
        "transform_accounts | insert { id: 1, name: \"Ann\", tag: \"raw\", version: 1 } | \
         returning name, tag, version",
    );
    assert_eq!(
        inserted.rows,
        vec![vec![
            Value::Text("ann".into()),
            Value::Text("normalized".into()),
            Value::U64(1)
        ]]
    );
    assert_eq!(
        run(&database, "transform_accounts | pick name, tag, version",).rows,
        vec![vec![
            Value::Text("ann".into()),
            Value::Text("normalized".into()),
            Value::U64(1)
        ]]
    );
    assert_eq!(
        run(
            &database,
            "transform_audit | where kind == \"before\" | pick name, tag, version",
        )
        .rows,
        vec![vec![
            Value::Text("ann".into()),
            Value::Text("normalized".into()),
            Value::U64(1)
        ]]
    );
    assert_eq!(
        run(
            &database,
            "transform_audit | where kind == \"after\" | pick name, tag, version",
        )
        .rows,
        vec![vec![
            Value::Text("ann".into()),
            Value::Text("normalized".into()),
            Value::U64(1)
        ]]
    );

    let updated = run(
        &database,
        "transform_accounts | where id == 1 | set { name: \"Bob\" } | \
         returning name, tag, version",
    );
    assert_eq!(
        updated.rows,
        vec![vec![
            Value::Text("BOB".into()),
            Value::Text("normalized".into()),
            Value::U64(2)
        ]]
    );
    assert_eq!(
        run(&database, "transform_accounts | pick name, tag, version",).rows,
        vec![vec![
            Value::Text("BOB".into()),
            Value::Text("normalized".into()),
            Value::U64(2)
        ]]
    );
    assert_eq!(
        run(
            &database,
            "transform_audit | where kind == \"after-update\" | pick name, tag, version",
        )
        .rows,
        vec![vec![
            Value::Text("BOB".into()),
            Value::Text("normalized".into()),
            Value::U64(2)
        ]]
    );

    run(
        &database,
        "transform_accounts | insert [\
         { id: 3, name: \"Dee\", tag: \"raw\", version: 1 }, \
         { id: 4, name: \"Eve\", tag: \"raw\", version: 1 }]",
    );
    assert_eq!(
        run(
            &database,
            "transform_accounts | where id > 2 | pick name, tag | sort name",
        )
        .rows,
        vec![
            vec![Value::Text("dee".into()), Value::Text("normalized".into())],
            vec![Value::Text("eve".into()), Value::Text("normalized".into())],
        ]
    );

    drop(database);
    let database = open(directory.path());
    run(
        &database,
        "transform_accounts | insert { id: 2, name: \"Cara\", tag: \"raw\", version: 5 }",
    );
    assert_eq!(
        run(
            &database,
            "transform_accounts | where id == 2 | pick name, tag, version",
        )
        .rows,
        vec![vec![
            Value::Text("cara".into()),
            Value::Text("normalized".into()),
            Value::U64(5)
        ]]
    );
}

#[test]
fn a_transform_body_is_only_allowed_before_insert_or_update_row_triggers() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection transform_rules { id: u64 primary, name: text }",
    );
    let after = error(
        &database,
        "create trigger t_after after insert on transform_rules for each row as \
         new | set { name: \"x\" }",
    );
    assert!(after.contains("before insert"), "{after}");
    let statement = error(
        &database,
        "create trigger t_statement before insert on transform_rules as \
         new | set { name: \"x\" }",
    );
    assert!(statement.contains("row-level"), "{statement}");
    let delete = error(
        &database,
        "create trigger t_delete before delete on transform_rules for each row as \
         new | set { name: \"x\" }",
    );
    assert!(delete.contains("no `new`"), "{delete}");
    let wrong_operation = error(
        &database,
        "create trigger t_write before insert on transform_rules for each row as \
         new | insert { id: 1, name: \"x\" }",
    );
    assert!(wrong_operation.contains("new | set"), "{wrong_operation}");
    let filtered = error(
        &database,
        "create trigger t_where before insert on transform_rules for each row as \
         new | where id == 1 | set { name: \"x\" }",
    );
    assert!(filtered.contains("new | set"), "{filtered}");
    let subquery = error(
        &database,
        "create trigger t_subquery before insert on transform_rules for each row as \
         new | set { name: (transform_rules | count) }",
    );
    assert!(subquery.contains("subquery"), "{subquery}");
    let parameter = error(
        &database,
        "create trigger t_parameter before insert on transform_rules for each row as \
         new | set { name: $1 }",
    );
    assert!(parameter.contains("parameters"), "{parameter}");
}

#[test]
fn a_transform_that_breaks_a_constraint_rolls_back_the_statement() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection transform_conflict { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "create collection transform_conflict_audit { id: u64 primary }",
    );
    run(&database, "transform_conflict | insert { id: 1, value: 1 }");
    run(
        &database,
        "create trigger a_audit before insert on transform_conflict for each row as \
         transform_conflict_audit | insert { id: new.id }",
    );
    run(
        &database,
        "create trigger b_force_one before insert on transform_conflict for each row as \
         new | set { id: 1 }",
    );
    let message = error(&database, "transform_conflict | insert { id: 2, value: 2 }");
    assert!(!message.is_empty());
    assert_eq!(count(&database, "transform_conflict | count"), 1);
    assert_eq!(count(&database, "transform_conflict_audit | count"), 0);
}

#[test]
fn before_row_transforms_are_tenant_scoped_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open_tenant(directory.path());
    database
        .execute("create collection tenant_transform_rows { id: u64 primary, name: text }")
        .unwrap();
    let one = tenant(1);
    let two = tenant(2);
    run_as(
        &database,
        &one,
        "create trigger lower_name before insert on tenant_transform_rows for each row as \
         new | set { name: lower(name) }",
    );
    run_as(
        &database,
        &one,
        "tenant_transform_rows | insert { id: 1, name: \"ANN\" }",
    );
    run_as(
        &database,
        &two,
        "tenant_transform_rows | insert { id: 1, name: \"BOB\" }",
    );
    assert_eq!(
        run_as(
            &database,
            &one,
            "tenant_transform_rows | where id == 1 | pick name",
        )
        .rows,
        vec![vec![Value::Text("ann".into())]]
    );
    assert_eq!(
        run_as(
            &database,
            &two,
            "tenant_transform_rows | where id == 1 | pick name",
        )
        .rows,
        vec![vec![Value::Text("BOB".into())]]
    );

    drop(database);
    let database = open_tenant(directory.path());
    run_as(
        &database,
        &one,
        "tenant_transform_rows | insert { id: 2, name: \"CARA\" }",
    );
    run_as(
        &database,
        &two,
        "tenant_transform_rows | insert { id: 2, name: \"DAN\" }",
    );
    assert_eq!(
        run_as(
            &database,
            &one,
            "tenant_transform_rows | where id == 2 | pick name",
        )
        .rows,
        vec![vec![Value::Text("cara".into())]]
    );
    assert_eq!(
        run_as(
            &database,
            &two,
            "tenant_transform_rows | where id == 2 | pick name",
        )
        .rows,
        vec![vec![Value::Text("DAN".into())]]
    );
}
