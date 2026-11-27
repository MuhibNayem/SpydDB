//! Ingestion pipelines against a real broker.
//!
//! A pipeline reads a topic, transforms the records, and writes a collection,
//! advancing its checkpoint only after the rows are committed. These tests need
//! Kafka and skip, saying so, when it is not configured.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use tempfile::TempDir;

fn open(directory: &Path) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn configured(test: &str) -> bool {
    if std::env::var("SPYDDB_KAFKA_BOOTSTRAP").is_ok() {
        return true;
    }
    println!("SKIP `{test}`: SPYDDB_KAFKA_BOOTSTRAP is not set");
    false
}

fn container() -> String {
    std::env::var("SPYDDB_KAFKA_CONTAINER").unwrap_or_else(|_| "stack-kafka-1".to_owned())
}

fn unique(prefix: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "pipe-{prefix}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn create_topic(topic: &str, partitions: i32) -> bool {
    Command::new("docker")
        .args([
            "exec",
            &container(),
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "127.0.0.1:9092",
            "--create",
            "--topic",
            topic,
            "--partitions",
            &partitions.to_string(),
            "--replication-factor",
            "1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn produce(topic: &str, bodies: &[&str]) -> bool {
    let mut child = match Command::new("docker")
        .args([
            "exec",
            "-i",
            &container(),
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "127.0.0.1:9092",
            "--topic",
            topic,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            println!("SKIP: cannot run the container producer: {error}");
            return false;
        }
    };
    {
        let stdin = child.stdin.as_mut().expect("a producer stdin");
        for body in bodies {
            writeln!(stdin, "{body}").unwrap();
        }
    }
    child.wait().map(|status| status.success()).unwrap_or(false)
}

fn run(database: &Database, source: &str) -> spyd_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn rows(database: &Database, source: &str) -> Vec<Vec<Value>> {
    run(database, source).rows
}

/// Poll until the collection holds `want` rows or the attempts run out.
fn settle(database: &Database, pipeline: &str, want: usize) -> Vec<Vec<Value>> {
    let mut last = Vec::new();
    for _ in 0..100 {
        let _ = database.execute(&format!("run pipeline {pipeline}"));
        last = rows(database, "orders_raw | sort id | pick id, label");
        if last.len() >= want {
            return last;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    last
}

/// Run a pipeline until it answers an outcome that mentions a failure, so a
/// policy's own record can be inspected.
fn settle_outcome(
    database: &Database,
    pipeline: &str,
) -> (String, spyd_query::pipeline::PollOutcome) {
    for _ in 0..100 {
        let outcome = database.run_pipelines(1_700_000_000_000_000).unwrap();
        if let Some(entry) = outcome
            .into_iter()
            .find(|(name, _)| name.contains(pipeline))
            && (entry.1.failure.is_some() || entry.1.committed)
        {
            return entry;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    panic!("the pipeline `{pipeline}` never answered");
}

fn install(database: &Database) {
    database
        .install_kafka(spyd_connect::kafka_client::KafkaConfig::from_env().unwrap())
        .unwrap();
    run(
        database,
        "create collection orders_raw { id: u64 primary, label: text }",
    );
}

#[test]
fn a_pipeline_reads_a_topic_into_a_collection() {
    if !configured("a_pipeline_reads_a_topic_into_a_collection") {
        return;
    }
    let topic = unique("plain");
    assert!(create_topic(&topic, 1));
    assert!(produce(
        &topic,
        &[
            r#"{"id": 1, "label": "one"}"#,
            r#"{"id": 2, "label": "two"}"#,
        ]
    ));
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    run(
        &database,
        &format!(
            "create pipeline ingest from kafka \"{topic}\" \
             options (topic = \"{topic}\", group = \"{}\") \
             into orders_raw key id every 1s",
            unique("g")
        ),
    );
    let read = settle(&database, "ingest", 2);
    assert_eq!(read.len(), 2, "the records arrived: {read:?}");
    assert_eq!(read[0][0], Value::U64(1));
    assert_eq!(read[0][1], Value::Text("one".into()));
}

#[test]
fn a_pipeline_transform_reshapes_a_record() {
    if !configured("a_pipeline_transform_reshapes_a_record") {
        return;
    }
    let topic = unique("transform");
    assert!(create_topic(&topic, 1));
    assert!(produce(
        &topic,
        &[r#"{"id": 7, "label": "seven", "noise": 1}"#]
    ));
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    run(
        &database,
        &format!(
            "create pipeline shaped from kafka \"{topic}\" \
             options (topic = \"{topic}\", group = \"{}\") \
             | pick ord, body.id as id, body.label as label \
             into orders_raw key id every 1s",
            unique("g")
        ),
    );
    let read = settle(&database, "shaped", 1);
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(read[0][0], Value::U64(7));
    assert_eq!(read[0][1], Value::Text("seven".into()));
    // The column the transform dropped is not in the sink: only the two the
    // transform kept are there.
    let columns = run(&database, "orders_raw | pick id, label").columns;
    assert_eq!(columns.len(), 2, "{columns:?}");
}

#[test]
fn the_checkpoint_advances_so_a_second_poll_reads_nothing_new() {
    if !configured("the_checkpoint_advances_so_a_second_poll_reads_nothing_new") {
        return;
    }
    let topic = unique("checkpoint");
    assert!(create_topic(&topic, 1));
    assert!(produce(&topic, &[r#"{"id": 1, "label": "one"}"#]));
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    run(
        &database,
        &format!(
            "create pipeline counted from kafka \"{topic}\" \
             options (topic = \"{topic}\", group = \"{}\") \
             into orders_raw key id every 1s",
            unique("g")
        ),
    );
    assert_eq!(settle(&database, "counted", 1).len(), 1);
    // The report shows the checkpoint the pipeline wrote through.
    let report = rows(&database, "system | stats pipelines");
    assert_eq!(report.len(), 1, "{report:?}");
    let checkpoint = match &report[0][5] {
        Value::Text(text) | Value::String(text) => text.to_string(),
        other => other.to_string(),
    };
    assert!(
        !checkpoint.is_empty(),
        "the checkpoint is recorded: {report:?}"
    );
    // And a rerun writes the same row rather than a second copy.
    run(&database, "run pipeline counted");
    assert_eq!(
        rows(&database, "orders_raw | agg count() as n")[0][0],
        Value::U64(1)
    );
}

#[test]
fn a_pipeline_over_a_topic_that_does_not_exist_reports_its_failure() {
    if !configured("a_pipeline_over_a_topic_that_does_not_exist_reports_its_failure") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    let absent = unique("absent");
    run(
        &database,
        &format!(
            "create pipeline broken from kafka \"{absent}\" \
             options (topic = \"{absent}\", group = \"{}\") \
             into orders_raw key id every 1s",
            unique("g")
        ),
    );
    // The poll fails, and the failure is recorded rather than thrown: a bad
    // topic is an operational state, not a crash.
    let outcome = database.run_pipelines(1_700_000_000_000_000).unwrap();
    assert_eq!(outcome.len(), 1);
    assert!(outcome[0].1.failure.is_some(), "{outcome:?}");
    let report = rows(&database, "system | stats pipelines");
    assert!(
        !matches!(report[0][8], Value::Null),
        "the failure is recorded"
    );
}

#[test]
fn a_pipeline_keyed_outside_the_primary_key_is_refused() {
    if !configured("a_pipeline_keyed_outside_the_primary_key_is_refused") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    let topic = unique("key");
    let error = database
        .execute(&format!(
            "create pipeline bad from kafka \"{topic}\" \
             options (topic = \"{topic}\") into orders_raw key label every 1s"
        ))
        .unwrap_err();
    assert!(
        error.to_string().contains("not part of the primary key"),
        "{error}"
    );
}

#[test]
fn a_pipeline_whose_sink_does_not_exist_is_refused() {
    if !configured("a_pipeline_whose_sink_does_not_exist_is_refused") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    let topic = unique("sink");
    let error = database
        .execute(&format!(
            "create pipeline bad from kafka \"{topic}\" \
             options (topic = \"{topic}\") into absent key id every 1s"
        ))
        .unwrap_err();
    assert!(error.to_string().contains("does not exist"), "{error}");
}

#[test]
fn a_pipeline_survives_a_reopen_with_its_checkpoint() {
    if !configured("a_pipeline_survives_a_reopen_with_its_checkpoint") {
        return;
    }
    let topic = unique("durable");
    assert!(create_topic(&topic, 1));
    assert!(produce(&topic, &[r#"{"id": 1, "label": "one"}"#]));
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        install(&database);
        run(
            &database,
            &format!(
                "create pipeline durable from kafka \"{topic}\" \
                 options (topic = \"{topic}\", group = \"{}\") \
                 into orders_raw key id every 1s",
                unique("g")
            ),
        );
        assert_eq!(settle(&database, "durable", 1).len(), 1);
    }
    let database = open(directory.path());
    database
        .install_kafka(spyd_connect::kafka_client::KafkaConfig::from_env().unwrap())
        .unwrap();
    let report = rows(&database, "system | stats pipelines");
    assert_eq!(report.len(), 1, "the pipeline survived: {report:?}");
    // And the sink still holds what it wrote.
    assert_eq!(
        rows(&database, "orders_raw | agg count() as n")[0][0],
        Value::U64(1)
    );
}

#[test]
fn a_pipeline_schedule_is_honoured() {
    if !configured("a_pipeline_schedule_is_honoured") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    let topic = unique("schedule");
    run(
        &database,
        &format!(
            "create pipeline scheduled from kafka \"{topic}\" \
             options (topic = \"{topic}\", group = \"{}\") \
             into orders_raw key id every 1h",
            unique("g")
        ),
    );
    let now = 1_700_000_000_000_000i64;
    // The first pass runs it because it has never run; the second, a second
    // later, is not due.
    let first = database.run_pipelines(now).unwrap();
    assert_eq!(first.len(), 1, "{first:?}");
    let second = database.run_pipelines(now + 1_000_000).unwrap();
    assert!(second.is_empty(), "not due yet: {second:?}");
}

#[test]
fn dropping_a_pipeline_leaves_the_sink_and_its_rows() {
    if !configured("dropping_a_pipeline_leaves_the_sink_and_its_rows") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    let topic = unique("dropped");
    run(
        &database,
        &format!(
            "create pipeline gone from kafka \"{topic}\" \
             options (topic = \"{topic}\") into orders_raw key id every 1s"
        ),
    );
    run(&database, "drop pipeline gone");
    let again = run(&database, "drop pipeline if exists gone");
    assert!(again.message.unwrap_or_default().contains("does not exist"));
    assert!(
        database
            .run_pipelines(1_700_000_000_000_000)
            .unwrap()
            .is_empty(),
        "a dropped pipeline does not run"
    );
}

#[test]
fn a_stop_policy_reports_the_failure_and_leaves_the_checkpoint_alone() {
    // The default. A record that cannot be processed is not skipped: the
    // checkpoint stays, so the same batch is read again once somebody fixes
    // whatever is wrong.
    if !configured("a_stop_policy_reports_the_failure_and_leaves_the_checkpoint_alone") {
        return;
    }
    let topic = unique("stop");
    assert!(create_topic(&topic, 1));
    // Not JSON, so the transform cannot read it.
    assert!(produce(&topic, &["this is not json"]));
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    // A transform forces the body to be parsed, which is what fails.
    run(
        &database,
        &format!(
            "create pipeline stopping from kafka \"{topic}\" \
             options (topic = \"{topic}\", group = \"{}\") \
             | pick ord, body.id as id, body.label as label \
             into orders_raw key id on error stop every 1s",
            unique("g")
        ),
    );
    let outcome = settle_outcome(&database, "stopping");
    let poll = &outcome.1;
    assert!(poll.failure.is_some(), "the failure is reported: {poll:?}");
    assert!(!poll.committed, "a stop does not commit: {poll:?}");
    assert_eq!(poll.rows, 0);
    assert_eq!(
        poll.checkpoint,
        Default::default(),
        "the cursor did not move"
    );
    // The row never reached the sink.
    assert_eq!(
        rows(&database, "orders_raw | agg count() as n")[0][0],
        Value::U64(0)
    );
}

#[test]
fn a_retry_policy_also_leaves_the_checkpoint_so_the_batch_is_read_again() {
    // `retry` and `stop` move the cursor the same way — not at all — and differ
    // in what they mean. What the test proves is that neither skips the record:
    // a policy that advanced past a record it could not read would have lost
    // it, and the whole point of having policies is that one of them does not.
    if !configured("a_retry_policy_also_leaves_the_checkpoint_so_the_batch_is_read_again") {
        return;
    }
    let topic = unique("retry");
    assert!(create_topic(&topic, 1));
    assert!(produce(&topic, &["still not json"]));
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    run(
        &database,
        &format!(
            "create pipeline retrying from kafka \"{topic}\" \
             options (topic = \"{topic}\", group = \"{}\") \
             | pick ord, body.id as id, body.label as label \
             into orders_raw key id on error retry every 1s",
            unique("g")
        ),
    );
    let outcome = settle_outcome(&database, "retrying");
    let poll = &outcome.1;
    assert!(poll.failure.is_some(), "{poll:?}");
    assert!(!poll.committed, "a retry does not commit: {poll:?}");
    assert_eq!(
        poll.checkpoint,
        Default::default(),
        "the cursor did not move"
    );
    // A second poll reads the same batch, which is what retrying means.
    let again = database
        .run_pipelines(1_700_000_000_000_000 + 2_000_000)
        .unwrap();
    assert_eq!(again.len(), 1, "the pipeline is still due: {again:?}");
    assert_eq!(
        again[0].1.messages, 1,
        "the same record was read again: {again:?}"
    );
}

#[test]
fn a_dead_letter_policy_writes_the_record_and_advances_past_it() {
    // The one policy that moves on. The record is somewhere a person can read
    // it, so the checkpoint may advance and the good records behind it are not
    // held up by the bad one.
    if !configured("a_dead_letter_policy_writes_the_record_and_advances_past_it") {
        return;
    }
    let topic = unique("dead");
    assert!(create_topic(&topic, 1));
    assert!(produce(&topic, &["a record the transform cannot read"]));
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    run(
        &database,
        "create collection rejected { offset: u64 primary, body: text }",
    );
    run(
        &database,
        &format!(
            "create pipeline salvaging from kafka \"{topic}\" \
             options (topic = \"{topic}\", group = \"{}\") \
             | pick ord, body.id as id, body.label as label \
             into orders_raw key id on error dead letter rejected every 1s",
            unique("g")
        ),
    );
    let outcome = settle_outcome(&database, "salvaging");
    let poll = &outcome.1;
    assert_eq!(
        poll.dead_lettered, 1,
        "the record was dead-lettered: {poll:?}"
    );
    assert!(poll.committed, "a dead letter advances: {poll:?}");
    // The record's text is in the collection, where a person can read it.
    let salvaged = rows(&database, "rejected | pick body");
    assert_eq!(salvaged.len(), 1, "{salvaged:?}");
    let body = match &salvaged[0][0] {
        Value::Text(text) | Value::String(text) => text.to_string(),
        other => other.to_string(),
    };
    assert!(
        body.contains("the transform cannot read"),
        "the record's own text: {body}"
    );
    // And the checkpoint moved, so the next poll does not read it again.
    let again = database
        .run_pipelines(1_700_000_000_000_000 + 2_000_000)
        .unwrap();
    let read_again: u64 = again.iter().map(|(_, poll)| poll.messages).sum();
    assert_eq!(read_again, 0, "the record is not read twice: {again:?}");
}

#[test]
fn a_dead_letter_collection_with_nowhere_to_put_the_record_is_refused() {
    // A dead letter that loses the record is worse than no policy: it looks
    // like the record was kept.
    if !configured("a_dead_letter_collection_with_nowhere_to_put_the_record_is_refused") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    run(
        &database,
        "create collection nowhere { id: u64 primary, count: u64 }",
    );
    let topic = unique("nowhere");
    let error = database
        .execute(&format!(
            "create pipeline bad from kafka \"{topic}\" \
             options (topic = \"{topic}\") into orders_raw key id \
             on error dead letter nowhere every 1s"
        ))
        .unwrap_err();
    assert!(
        error.to_string().contains("no `text` or `json` field"),
        "{error}"
    );
}

#[test]
fn a_dead_letter_to_a_collection_that_does_not_exist_is_refused() {
    if !configured("a_dead_letter_to_a_collection_that_does_not_exist_is_refused") {
        return;
    }
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    install(&database);
    let topic = unique("absent-dl");
    let error = database
        .execute(&format!(
            "create pipeline bad from kafka \"{topic}\" \
             options (topic = \"{topic}\") into orders_raw key id \
             on error dead letter absent every 1s"
        ))
        .unwrap_err();
    assert!(error.to_string().contains("does not exist"), "{error}");
}
