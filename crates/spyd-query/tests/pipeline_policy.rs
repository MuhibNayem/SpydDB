//! The pipeline error policies, without a broker.
//!
//! The policy is what decides whether a batch that could not be processed is
//! retried, stopped on, or moved past. The branches differ in whether the
//! checkpoint advances, and that is testable by driving a real database and a
//! source that always fails — which is what these tests do, so a checkout
//! without Kafka still covers the decision.

use std::path::Path;

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use tempfile::TempDir;

fn open(directory: &Path) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn run(database: &Database, source: &str) -> spyd_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn rows(database: &Database, source: &str) -> Vec<Vec<Value>> {
    run(database, source).rows
}

/// A pipeline whose source always fails, because no broker is installed.
///
/// This is the case the policy exists for: the read fails before any record is
/// seen, and the question is whether the cursor moves and where the failure
/// goes.
fn failing_pipeline(database: &Database, name: &str, on_error: &str) {
    if database.catalog().collection_str("sink").is_none() {
        run(
            database,
            "create collection sink { id: u64 primary, label: text }",
        );
    }
    run(
        database,
        &format!(
            "create pipeline {name} from kafka \"absent-topic\" \
             options (topic = \"absent-topic\") into sink key id on error {on_error} every 1s"
        ),
    );
}

#[test]
fn a_read_that_fails_leaves_the_cursor_where_it_was_under_every_policy() {
    // The source failing is not the same as a record failing: nothing was read,
    // so no policy has a record to dead-letter and the cursor cannot move.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    for (name, policy) in [("stopping", "stop"), ("retrying", "retry")] {
        failing_pipeline(&database, name, policy);
    }
    let outcome = database.run_pipelines(1_700_000_000_000_000).unwrap();
    assert_eq!(outcome.len(), 2, "{outcome:?}");
    for (name, poll) in &outcome {
        assert!(
            poll.failure.is_some(),
            "{name} reports the failure: {poll:?}"
        );
        assert!(!poll.committed, "{name} does not commit: {poll:?}");
        assert_eq!(
            poll.checkpoint,
            Default::default(),
            "{name} leaves the cursor: {poll:?}"
        );
        assert_eq!(poll.dead_lettered, 0, "{name} has nothing to dead-letter");
    }
    // And the failure is recorded on the pipeline, not thrown away.
    let report = rows(&database, "system | stats pipelines");
    assert_eq!(report.len(), 2, "{report:?}");
    for row in &report {
        assert!(
            !matches!(row[8], Value::Null),
            "the failure is recorded: {row:?}"
        );
    }
}

#[test]
fn the_policy_a_pipeline_carries_is_the_one_the_declaration_named() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    failing_pipeline(&database, "a_stop", "stop");
    failing_pipeline(&database, "b_retry", "retry");
    run(
        &database,
        "create collection rejected { offset: u64 primary, body: text }",
    );
    run(
        &database,
        "create pipeline c_dead from kafka \"absent-topic\" \
         options (topic = \"absent-topic\") into sink key id \
         on error dead letter rejected every 1s",
    );
    let report = rows(&database, "system | stats pipelines");
    let policy_of = |name: &str| -> String {
        let row = report
            .iter()
            .find(|row| row[0] == Value::Text(format!("public.{name}").into()))
            .unwrap_or_else(|| panic!("no report for `{name}`: {report:?}"));
        match &row[3] {
            Value::Text(text) | Value::String(text) => text.to_string(),
            other => other.to_string(),
        }
    };
    assert_eq!(policy_of("a_stop"), "stop");
    assert_eq!(policy_of("b_retry"), "retry");
    assert_eq!(policy_of("c_dead"), "dead letter");
}

#[test]
fn a_policy_that_is_not_one_of_the_three_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection sink { id: u64 primary, label: text }",
    );
    let error = database
        .execute(
            "create pipeline bad from kafka \"t\" options (topic = \"t\") \
             into sink key id on error ignore every 1s",
        )
        .unwrap_err();
    assert!(error.to_string().contains("not an error policy"), "{error}");
}
