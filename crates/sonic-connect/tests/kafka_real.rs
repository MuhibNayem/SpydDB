//! The Kafka client against a real broker.
//!
//! These need a broker and skip, saying so, when one is not configured. What
//! they cover is what only a broker can: the wire protocol, the record batch,
//! the CRC, and the group offsets.
//!
//!   docker compose -f tests/stack/docker-compose.yml up -d kafka
//!   SONICDB_KAFKA_BOOTSTRAP=127.0.0.1:9092 cargo test -p sonic-connect --test kafka_real

use sonic_connect::kafka_client::{KafkaBroker, KafkaConfig};
use sonic_connect::stream::{Broker, Checkpoint, Consumer, ConsumerConfig};

fn broker() -> Option<KafkaBroker> {
    let config = KafkaConfig::from_env().ok()?;
    Some(KafkaBroker::connect(config).expect("a broker that answers ApiVersions"))
}

fn configured(test: &str) -> bool {
    if std::env::var("SONICDB_KAFKA_BOOTSTRAP").is_ok() {
        return true;
    }
    println!("SKIP `{test}`: SONICDB_KAFKA_BOOTSTRAP is not set");
    false
}

/// Produce messages through the broker's own tool, so the test does not use
/// the client it is testing to create its own input.
///
/// The broker runs in a container named by `SONICDB_KAFKA_CONTAINER`, which is
/// how the test reaches the producer script without a second client.
fn produce(topic: &str, bodies: &[&str]) -> bool {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let container = std::env::var("SONICDB_KAFKA_CONTAINER")
        .unwrap_or_else(|_| "stack-kafka-1".to_owned());
    let mut child = match Command::new("docker")
        .args([
            "exec",
            "-i",
            &container,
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

fn create_topic(topic: &str, partitions: i32) -> bool {
    let container = std::env::var("SONICDB_KAFKA_CONTAINER")
        .unwrap_or_else(|_| "stack-kafka-1".to_owned());
    std::process::Command::new("docker")
        .args([
            "exec",
            &container,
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
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

/// A topic name no other run has used, so a rerun never reads a previous run.
fn unique(prefix: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "sonicdb-{prefix}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

#[test]
fn a_connect_proves_the_broker_speaks_the_versions_this_client_uses() {
    if !configured("a_connect_proves_the_broker_speaks_the_versions_this_client_uses") {
        return;
    }
    // `broker()` fails the test if ApiVersions is missing or too old, which is
    // the whole contract of connecting.
    let broker = broker().expect("a broker");
    assert_eq!(broker.config().bootstrap.len(), 1);
}

#[test]
fn the_partitions_of_a_topic_are_what_the_topic_was_created_with() {
    if !configured("the_partitions_of_a_topic_are_what_the_topic_was_created_with") {
        return;
    }
    let topic = unique("partitions");
    assert!(create_topic(&topic, 3), "the topic is created");
    let broker = broker().unwrap();
    // A topic that was just created is not instantly in the metadata: the
    // controller has to have propagated it to the broker serving the request.
    // Polling is what a client does; failing on the first read measures the
    // propagation delay rather than the client.
    let mut partitions = Vec::new();
    for _ in 0..100 {
        match broker.partitions(&topic) {
            Ok(found) if found.len() == 3 => {
                partitions = found;
                break;
            }
            Ok(found) => partitions = found,
            Err(_) => {}
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(partitions, vec![0, 1, 2], "the partitions of `{topic}`");
}

#[test]
fn a_message_produced_by_the_broker_is_read_back_by_the_client() {
    if !configured("a_message_produced_by_the_broker_is_read_back_by_the_client") {
        return;
    }
    let topic = unique("read");
    assert!(create_topic(&topic, 1));
    let bodies = [
        r#"{"id": 1, "label": "one"}"#,
        r#"{"id": 2, "label": "two"}"#,
        r#"{"id": 3, "label": "three"}"#,
    ];
    assert!(produce(&topic, &bodies), "the messages are produced");

    let broker = broker().unwrap();
    let mut consumer = Consumer::open(
        &broker,
        ConsumerConfig {
            topic: topic.clone(),
            group: unique("read-group"),
            // Every partition the topic has: the console producer spreads its
            // messages round-robin, and a consumer that owned one of them would
            // read a third of the topic.
            partitions: broker.partitions(&topic).unwrap().len(),
            format: "json".to_owned(),
            max_messages: 100,
        },
        Checkpoint::default(),
    )
    .unwrap();

    // A fetch is not instantly consistent with a produce that just returned,
    // so poll until every message arrives, with a bound.
    let mut rows = Vec::new();
    for _ in 0..100 {
        let batch = consumer.poll().unwrap();
        for (_message, message_rows) in &batch {
            rows.extend(message_rows.clone());
        }
        if rows.len() >= bodies.len() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(rows.len(), bodies.len(), "the messages: {rows:?}");
    assert_eq!(rows[0][0].to_string(), "1");
    assert_eq!(rows[2][1].to_string(), "three");
    assert_eq!(consumer.delivered(), bodies.len() as u64);
}

#[test]
fn a_committed_offset_is_where_a_new_group_member_starts() {
    if !configured("a_committed_offset_is_where_a_new_group_member_starts") {
        return;
    }
    let topic = unique("commit");
    assert!(create_topic(&topic, 1));
    assert!(produce(&topic, &[r#"{"id": 1}"#, r#"{"id": 2}"#]));

    let broker = broker().unwrap();
    let group = unique("commit-group");
    let config = ConsumerConfig {
        topic: topic.clone(),
        group: group.clone(),
        partitions: broker.partitions(&topic).unwrap().len(),
        format: "json".to_owned(),
        max_messages: 100,
    };
    let mut first = Consumer::open(&broker, config.clone(), Checkpoint::default()).unwrap();
    let mut read = 0usize;
    for _ in 0..100 {
        read += first
            .poll()
            .unwrap()
            .iter()
            .map(|(_message, rows)| rows.len())
            .sum::<usize>();
        if read >= 2 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(read, 2);
    // The commit is what makes the second member start where this one stopped.
    first.commit().unwrap();

    let mut second = Consumer::open(&broker, config, Checkpoint::default()).unwrap();
    let batch = second.poll().unwrap();
    let leftover: usize = batch.iter().map(|(_message, rows)| rows.len()).sum();
    assert_eq!(
        leftover, 0,
        "a committed group must not re-read what it already committed"
    );
}

#[test]
fn a_gzip_and_a_zstd_batch_are_both_decompressed() {
    if !configured("a_gzip_and_a_zstd_batch_are_both_decompressed") {
        return;
    }
    // The producer's compression is what decides the codec the batch carries;
    // the client must read either. Both carry the same records.
    for compression in ["gzip", "zstd"] {
        let topic = unique(&format!("codec-{compression}"));
        assert!(create_topic(&topic, 1));
        let container = std::env::var("SONICDB_KAFKA_CONTAINER")
            .unwrap_or_else(|_| "stack-kafka-1".to_owned());
        // A console producer with a compression codec set through the property.
        let script = format!(
            "printf '%s\\n' '{{\"id\": 7, \"label\": \"{compression}\"}}' | \
             /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 \
             --topic {topic} --producer-property compression.type={compression}"
        );
        let produced = std::process::Command::new("docker")
            .args(["exec", &container, "sh", "-c", &script])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        assert!(produced, "the {compression} message is produced");

        let broker = broker().unwrap();
        let mut consumer = Consumer::open(
            &broker,
            ConsumerConfig {
                topic: topic.clone(),
                group: unique(&format!("codec-{compression}-group")),
                partitions: 1,
                format: "json".to_owned(),
                max_messages: 100,
            },
            Checkpoint::default(),
        )
        .unwrap();
        let mut rows = Vec::new();
        for _ in 0..100 {
            for (_message, message_rows) in consumer.poll().unwrap() {
                rows.extend(message_rows);
            }
            if !rows.is_empty() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert_eq!(rows.len(), 1, "the {compression} batch: {rows:?}");
        assert_eq!(rows[0][0].to_string(), "7");
    }
}

#[test]
fn a_topic_that_does_not_exist_is_reported_not_answered_empty() {
    if !configured("a_topic_that_does_not_exist_is_reported_not_answered_empty") {
        return;
    }
    let broker = broker().unwrap();
    let error = broker.partitions(&unique("absent")).unwrap_err();
    assert!(!error.to_string().is_empty(), "{error}");
}
