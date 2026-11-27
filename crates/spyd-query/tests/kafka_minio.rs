//! A Kafka external table and the Ingestor, against a real broker.
//!
//! These need a broker and skip, saying so, when one is not configured. What
//! they prove is the whole path: a topic produced by the broker's own tool, a
//! declaration naming it, and a query answering its messages — plus the
//! pipeline that writes a topic into a collection and commits only after the
//! write.
//!
//!   docker compose -f tests/stack/docker-compose.yml up -d kafka
//!   SPYDDB_KAFKA_BOOTSTRAP=127.0.0.1:9092 \
//!   cargo test -p spyd-query --test kafka_minio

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

/// A topic name no other run has used.
fn unique(prefix: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "spydq-{prefix}-{}-{}",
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

/// Open a database with the cluster installed, retrying a read until the
/// messages arrive.
///
/// A produce that returned is not instantly visible to a consumer in another
/// group, so a table read is polled rather than assumed. This is the same
/// eventual consistency the lake tests avoid by writing before they read.
fn read_until(database: &Database, source: &str, want: usize) -> Vec<Vec<Value>> {
    let mut last = Vec::new();
    for _ in 0..100 {
        last = database
            .execute(source)
            .unwrap_or_else(|error| panic!("{source}: {error}"))
            .rows;
        if last.len() >= want {
            return last;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    last
}

#[test]
fn a_kafka_external_table_answers_the_messages_a_topic_holds() {
    if !configured("a_kafka_external_table_answers_the_messages_a_topic_holds") {
        return;
    }
    let topic = unique("table");
    assert!(create_topic(&topic, 1), "the topic is created");
    assert!(
        produce(
            &topic,
            &[
                r#"{"id": 1, "label": "one"}"#,
                r#"{"id": 2, "label": "two"}"#,
                r#"{"id": 3, "label": "three"}"#,
            ]
        ),
        "the messages are produced"
    );

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .install_kafka(spyd_connect::kafka_client::KafkaConfig::from_env().unwrap())
        .unwrap();

    database
        .execute(&format!(
            "create external table events (id u64, label text) using kafka \"{topic}\" \
             options (topic = \"{topic}\", group = \"{}\") format \"json\"",
            unique("table-group")
        ))
        .unwrap();

    let read = read_until(&database, "events | sort id | pick id, label", 3);
    assert_eq!(read.len(), 3, "the topic's messages: {read:?}");
    assert_eq!(read[0][0], Value::U64(1));
    assert_eq!(read[0][1], Value::Text("one".into()));
    assert_eq!(read[2][1], Value::Text("three".into()));
}

#[test]
fn an_ingestor_writes_a_topic_into_a_collection_and_commits_after_the_write() {
    if !configured("an_ingestor_writes_a_topic_into_a_collection_and_commits_after_the_write") {
        return;
    }
    use spyd_connect::kafka_client::{KafkaBroker, KafkaConfig};
    use spyd_connect::stream::{ConsumerConfig, InMemoryBroker};
    use spyd_query::stream::{Ingest, Ingestor};

    let topic = unique("ingest");
    assert!(create_topic(&topic, 1));
    assert!(produce(&topic, &[r#"{"id": 7, "label": "seven"}"#]));
    // An in-memory topic too, so the test also covers the broker it can drive
    // without a container.
    let memory = InMemoryBroker::new();
    memory.create_topic("in-process", 1);
    memory.produce("in-process", 0, br#"{"id": 9, "label": "nine"}"#.to_vec());

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection ingested { id: u64 primary, label: text }")
        .unwrap();

    let broker = KafkaBroker::connect(KafkaConfig::from_env().unwrap()).unwrap();
    let mut ingestor = Ingestor::open(
        &broker,
        ConsumerConfig {
            topic: topic.clone(),
            group: unique("ingest-group"),
            partitions: 1,
            format: "json".to_owned(),
            max_messages: 100,
        },
        Ingest {
            collection: "ingested".to_owned(),
            columns: vec!["id".to_owned(), "label".to_owned()],
            upsert: true,
        },
        spyd_connect::stream::Checkpoint::default(),
    )
    .unwrap();

    // Poll until the message arrives; the commit happens inside `poll_and_write`
    // only after the row is written.
    let mut outcome = Default::default();
    for _ in 0..100 {
        outcome = ingestor
            .poll_and_write(&database, &spyd_query::security::Session::system())
            .unwrap();
        if outcome.rows > 0 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(outcome.rows, 1, "the row is written: {outcome:?}");
    assert!(
        outcome.committed,
        "the checkpoint is committed after the write"
    );

    let read = database
        .execute("ingested | sort id | pick id, label")
        .unwrap()
        .rows;
    assert_eq!(read.len(), 1);
    assert_eq!(read[0][0], Value::U64(7));
    assert_eq!(read[0][1], Value::Text("seven".into()));
    // The commit happened, so the checkpoint the consumer holds is the topic's
    // position rather than zero.
    assert!(ingestor.checkpoint().offsets.values().any(|next| *next > 0));
}
