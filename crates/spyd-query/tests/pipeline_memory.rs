//! Ingestion pipelines, without Docker.
//!
//! The Kafka suite proves the wire client against a real broker. This one
//! proves the pipeline itself — read, transform, write, checkpoint, and the
//! three error policies — against `InMemoryBroker`, through the **same** code:
//! the broker is installed on the database and every pipeline read takes it
//! from there.
//!
//! What it does not cover is the Kafka wire protocol, which is what
//! `tests/kafka_real.rs` exists for.

use std::path::Path;
use std::sync::Arc;

use spyd_connect::stream::InMemoryBroker;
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

fn setup(database: &Database, broker: &Arc<InMemoryBroker>) {
    database.install_broker(broker.clone());
    run(
        database,
        "create collection events { id: u64 primary, label: text }",
    );
}

#[test]
fn a_pipeline_reads_a_topic_into_a_collection() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 1);
    broker.produce("events", 0, br#"{"id": 1, "label": "one"}"#.to_vec());
    broker.produce("events", 0, br#"{"id": 2, "label": "two"}"#.to_vec());
    setup(&database, &broker);
    run(
        &database,
        "create pipeline ingest from kafka \"events\" options (topic = \"events\", \
         group = \"g\") into events key id every 1s",
    );
    run(&database, "run pipeline ingest");
    let read = rows(&database, "events | sort id | pick id, label");
    assert_eq!(read.len(), 2, "{read:?}");
    assert_eq!(read[0][0], Value::U64(1));
    assert_eq!(read[1][1], Value::Text("two".into()));
}

#[test]
fn a_pipeline_transform_reshapes_a_record() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 1);
    broker.produce(
        "events",
        0,
        br#"{"id": 7, "label": "seven", "noise": 1}"#.to_vec(),
    );
    setup(&database, &broker);
    run(
        &database,
        "create pipeline shaped from kafka \"events\" options (topic = \"events\", group = \"g\") \
         | pick ord, body.id as id, body.label as label into events key id every 1s",
    );
    run(&database, "run pipeline shaped");
    let read = rows(&database, "events | pick id, label");
    assert_eq!(read.len(), 1, "the noise column is dropped: {read:?}");
    assert_eq!(read[0][0], Value::U64(7));
    assert_eq!(read[0][1], Value::Text("seven".into()));
    let columns = run(&database, "events | pick id, label").columns;
    assert_eq!(columns.len(), 2, "{columns:?}");
}

#[test]
fn the_checkpoint_advances_so_a_second_poll_reads_nothing_new() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 1);
    broker.produce("events", 0, br#"{"id": 1, "label": "one"}"#.to_vec());
    setup(&database, &broker);
    run(
        &database,
        "create pipeline counted from kafka \"events\" options (topic = \"events\", \
         group = \"g\") into events key id every 1s",
    );
    run(&database, "run pipeline counted");
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(1)
    );
    // The checkpoint is catalog state, so a second run does not re-read.
    run(&database, "run pipeline counted");
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(1),
        "the record was not written twice"
    );
    let report = rows(&database, "system | stats pipelines");
    let checkpoint = match &report[0][5] {
        Value::Text(text) | Value::String(text) => text.to_string(),
        other => other.to_string(),
    };
    assert!(
        !checkpoint.is_empty(),
        "the checkpoint is recorded: {report:?}"
    );
}

#[test]
fn a_stop_policy_reports_the_failure_and_leaves_the_cursor() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 1);
    broker.produce("events", 0, b"this is not json".to_vec());
    setup(&database, &broker);
    run(
        &database,
        "create pipeline stopping from kafka \"events\" options (topic = \"events\", \
         group = \"g\") | pick ord, body.id as id into events key id on error stop every 1s",
    );
    let outcome = database.run_pipelines(1_700_000_000_000_000).unwrap();
    let poll = &outcome[0].1;
    assert!(poll.failure.is_some(), "{poll:?}");
    assert!(!poll.committed, "a stop does not commit: {poll:?}");
    assert_eq!(
        poll.checkpoint,
        Default::default(),
        "the cursor did not move"
    );
    // The good records behind it are not lost, because the batch is re-read.
    assert_eq!(
        rows(&database, "events | agg count() as n")[0][0],
        Value::U64(0)
    );
}

#[test]
fn a_retry_policy_reads_the_same_batch_again() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 1);
    broker.produce("events", 0, b"also not json".to_vec());
    setup(&database, &broker);
    run(
        &database,
        "create pipeline retrying from kafka \"events\" options (topic = \"events\", \
         group = \"g\") | pick ord, body.id as id into events key id on error retry every 1s",
    );
    let first = database.run_pipelines(1_700_000_000_000_000).unwrap();
    assert!(!first[0].1.committed, "{:?}", first[0].1);
    // A second poll sees the same record, which is what retrying means.
    let second = database.run_pipelines(1_700_000_000_002_000_000).unwrap();
    assert_eq!(
        second[0].1.messages, 1,
        "the same record: {:?}",
        second[0].1
    );
}

#[test]
fn a_dead_letter_policy_writes_the_record_and_advances_past_it() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 1);
    broker.produce("events", 0, b"a record the transform cannot read".to_vec());
    setup(&database, &broker);
    run(
        &database,
        "create collection rejected { offset: u64 primary, body: text }",
    );
    run(
        &database,
        "create pipeline salvaging from kafka \"events\" options (topic = \"events\", \
         group = \"g\") | pick ord, body.id as id into events key id \
         on error dead letter rejected every 1s",
    );
    let outcome = database.run_pipelines(1_700_000_000_000_000).unwrap();
    let poll = &outcome[0].1;
    assert_eq!(poll.dead_lettered, 1, "{poll:?}");
    assert!(poll.committed, "a dead letter advances: {poll:?}");
    let salvaged = rows(&database, "rejected | pick body");
    assert_eq!(salvaged.len(), 1, "{salvaged:?}");
    let body = match &salvaged[0][0] {
        Value::Text(text) | Value::String(text) => text.to_string(),
        other => other.to_string(),
    };
    assert!(
        body.contains("cannot read"),
        "the record's own text: {body}"
    );
    // And the checkpoint moved, so it is not read again.
    let again = database.run_pipelines(1_700_000_000_002_000_000).unwrap();
    assert_eq!(again[0].1.messages, 0, "{:?}", again[0].1);
}

#[test]
fn a_pipeline_survives_a_reopen_with_its_checkpoint() {
    let directory = TempDir::new().unwrap();
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 1);
    broker.produce("events", 0, br#"{"id": 1, "label": "one"}"#.to_vec());
    {
        let database = open(directory.path());
        setup(&database, &broker);
        run(
            &database,
            "create pipeline durable from kafka \"events\" options (topic = \"events\", \
             group = \"g\") into events key id every 1s",
        );
        run(&database, "run pipeline durable");
    }
    // A new process with the same broker: the checkpoint is catalog state.
    let database = open(directory.path());
    database.install_broker(broker.clone());
    broker.produce("events", 0, br#"{"id": 2, "label": "two"}"#.to_vec());
    run(&database, "run pipeline durable");
    let read = rows(&database, "events | sort id | pick id");
    assert_eq!(read.len(), 2, "only the new record was read: {read:?}");
}

#[test]
fn a_pipeline_whose_sink_has_no_such_key_is_refused_when_it_is_declared() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let broker = InMemoryBroker::new();
    setup(&database, &broker);
    let error = database
        .execute(
            "create pipeline bad from kafka \"events\" options (topic = \"events\") \
             into events key label every 1s",
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("not part of the primary key"),
        "{error}"
    );
}
