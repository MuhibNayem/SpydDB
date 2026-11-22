//! A stream ingested into a collection, and a changefeed published out.
//!
//! The tests that matter here are the crash ones: a consumer commits **after**
//! it writes, so a crash between the two replays the batch rather than losing
//! it, and the collection's key makes the replay harmless.

use std::sync::{Arc, Mutex};

use sonic_connect::kafka::ChangeSink;
use sonic_connect::stream::{Checkpoint, ConsumerConfig, InMemoryBroker};
use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::stream::{drain, Feed, Ingest, Ingestor};
use sonic_query::Database;
use tempfile::TempDir;

fn open(directory: &std::path::Path) -> Database {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn system() -> sonic_query::security::Session {
    sonic_query::security::Session::system()
}

fn config(topic: &str) -> ConsumerConfig {
    ConsumerConfig {
        topic: topic.to_owned(),
        group: "ingest".to_owned(),
        max_messages: 100,
        ..ConsumerConfig::default()
    }
}

fn ingest() -> Ingest {
    Ingest {
        collection: "events".to_owned(),
        columns: vec!["id".to_owned(), "label".to_owned()],
        upsert: true,
    }
}

fn collect(database: &Database, statement: &str) -> Vec<Vec<Value>> {
    database.execute(statement).unwrap().rows
}

#[test]
fn a_topic_is_ingested_and_the_offset_advances_only_after_the_write() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute(
            "create collection events { id: u64 primary, label: text }",
        )
        .unwrap();
    let broker = InMemoryBroker::new();
    broker.create_topic("in", 1);
    for id in 1..=3 {
        broker.produce(
            "in",
            0,
            format!("{{\"id\":{id},\"label\":\"e{id}\"}}").into_bytes(),
        );
    }

    let mut ingestor = Ingestor::open(
        broker.as_ref(),
        config("in"),
        ingest(),
        Checkpoint::beginning(1),
    )
    .unwrap();
    let outcome = ingestor
        .poll_and_write(&database, &system())
        .unwrap();
    assert_eq!(outcome.messages, 3);
    assert_eq!(outcome.rows, 3);
    assert!(outcome.committed, "the batch was committed");
    assert_eq!(outcome.offset, 3, "the checkpoint is the end of the batch");

    // The rows are in the collection, with their own values.
    let rows = collect(&database, "events | sort id | pick id, label");
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0], Value::U64(1));
    assert_eq!(rows[2][1], Value::Text("e3".into()));
    // A second poll has nothing: the offset advanced.
    let again = ingestor.poll_and_write(&database, &system()).unwrap();
    assert_eq!(again.messages, 0);
    assert!(!again.committed, "a quiet topic commits nothing");
}

#[test]
fn a_crash_before_the_commit_replays_the_batch_and_upsert_makes_it_harmless() {
    // The guarantee: the write happens, then the commit. A crash between them
    // means the batch is read again on restart. With a primary key and an
    // upsert the replay changes nothing, which is what makes at-least-once
    // safe rather than duplicating.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    let broker = InMemoryBroker::new();
    broker.create_topic("in", 1);
    for id in 1..=3 {
        broker.produce(
            "in",
            0,
            format!("{{\"id\":{id},\"label\":\"e{id}\"}}").into_bytes(),
        );
    }

    // First consumer: poll and write, then "crash" before committing. The
    // write is done by polling the consumer's own batches, which is what the
    // ingestor does before its commit, so the test simulates the crash by
    // opening a consumer at the same checkpoint after the rows are written.
    let mut first = Ingestor::open(
        broker.as_ref(),
        config("in"),
        ingest(),
        Checkpoint::beginning(1),
    )
    .unwrap();
    first.poll_and_write(&database, &system()).unwrap();
    assert_eq!(collect(&database, "events | count")[0][0], Value::U64(3));

    // A restart from the same checkpoint — as if the commit had never happened.
    let mut restarted = Ingestor::open(
        broker.as_ref(),
        config("in"),
        ingest(),
        Checkpoint::beginning(1),
    )
    .unwrap();
    let replay = restarted.poll_and_write(&database, &system()).unwrap();
    assert_eq!(replay.messages, 3, "the batch is read again");
    // The row count is unchanged, which is the whole point of the upsert.
    assert_eq!(
        collect(&database, "events | count")[0][0],
        Value::U64(3),
        "a replay duplicated rows"
    );
    // And the values are still the message's own.
    let rows = collect(&database, "events | sort id | pick id, label");
    assert_eq!(rows[2][1], Value::Text("e3".into()));
}

#[test]
fn an_insert_only_ingest_says_plainly_that_a_replay_duplicates() {
    // The opposite case, stated rather than hidden: an ingest that only inserts
    // cannot be idempotent, and a replay fails on the duplicate key instead of
    // silently doubling the row.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    let broker = InMemoryBroker::new();
    broker.create_topic("in", 1);
    broker.produce("in", 0, b"{\"id\":1,\"label\":\"a\"}".to_vec());
    let mut only_insert = ingest();
    only_insert.upsert = false;
    let mut ingestor = Ingestor::open(
        broker.as_ref(),
        config("in"),
        only_insert,
        Checkpoint::beginning(1),
    )
    .unwrap();
    ingestor.poll_and_write(&database, &system()).unwrap();

    let mut restarted = Ingestor::open(
        broker.as_ref(),
        config("in"),
        {
            let mut again = ingest();
            again.upsert = false;
            again
        },
        Checkpoint::beginning(1),
    )
    .unwrap();
    let error = restarted.poll_and_write(&database, &system()).unwrap_err();
    assert!(
        !error.to_string().is_empty(),
        "an insert-only replay did not fail on its duplicate"
    );
}

#[test]
fn a_poison_message_stops_the_ingest_and_names_the_offset() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    let broker = InMemoryBroker::new();
    broker.create_topic("in", 1);
    broker.produce("in", 0, b"{\"id\":1,\"label\":\"a\"}".to_vec());
    broker.produce("in", 0, b"this is not json".to_vec());
    let mut ingestor = Ingestor::open(
        broker.as_ref(),
        config("in"),
        ingest(),
        Checkpoint::beginning(1),
    )
    .unwrap();
    let error = ingestor.poll_and_write(&database, &system()).unwrap_err();
    let text = error.to_string();
    assert!(
        text.contains("JSON") || text.contains("json") || text.contains("record"),
        "a poison message was not reported: {text}"
    );
    // Nothing was written and nothing committed, so the good message before it
    // is still ahead of the checkpoint and will be replayed.
    assert_eq!(collect(&database, "events | count")[0][0], Value::U64(0));
}

#[test]
fn drain_commits_every_batch_and_stops_on_a_quiet_topic() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    let broker = InMemoryBroker::new();
    broker.create_topic("in", 1);
    for id in 1..=5 {
        broker.produce(
            "in",
            0,
            format!("{{\"id\":{id},\"label\":\"e{id}\"}}").into_bytes(),
        );
    }
    let mut ingestor = Ingestor::open(
        broker.as_ref(),
        {
            let mut config = config("in");
            config.max_messages = 2;
            config
        },
        ingest(),
        Checkpoint::beginning(1),
    )
    .unwrap();
    let outcomes = drain(&mut ingestor, &database, &system(), 10).unwrap();
    // Three batches of at most two, then a quiet poll stops the loop.
    assert_eq!(outcomes.len(), 3, "three batches: 2, 2, 1");
    assert!(outcomes.iter().all(|outcome| outcome.committed));
    assert_eq!(collect(&database, "events | count")[0][0], Value::U64(5));
    assert_eq!(ingestor.committed(), 3);
}

#[test]
fn a_message_of_the_wrong_width_is_refused_rather_than_shifted() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    let broker = InMemoryBroker::new();
    broker.create_topic("in", 1);
    // Three values for a two-column ingest.
    broker.produce("in", 0, b"{\"id\":1,\"label\":\"a\",\"extra\":9}".to_vec());
    let mut ingestor = Ingestor::open(
        broker.as_ref(),
        config("in"),
        ingest(),
        Checkpoint::beginning(1),
    )
    .unwrap();
    let error = ingestor.poll_and_write(&database, &system()).unwrap_err();
    assert!(
        error.to_string().contains("3") || error.to_string().contains("column"),
        "a wide message was not refused: {error}"
    );
}

#[test]
fn a_changefeed_publishes_only_the_committed_writes_of_its_collection() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    database
        .execute("create collection other { id: u64 primary }")
        .unwrap();
    // The logical log must be opened before the writes, because a database no
    // consumer reads records nothing.
    database.start_logical_replication().unwrap();

    let sink = Arc::new(Mutex::new(ChangeSink::new("events")));
    let mut feed = Feed::new(
        "events",
        vec!["id".to_owned(), "label".to_owned()],
        Arc::clone(&sink),
    );
    // A write to another collection is not published by this feed.
    database.execute("other | insert { id: 99 }").unwrap();
    let published = feed.pump(&database, &system(), 100).unwrap();
    assert_eq!(published, 0, "another collection's write was published");

    database
        .execute("events | insert { id: 1, label: \"a\" }")
        .unwrap();
    let published = feed.pump(&database, &system(), 100).unwrap();
    assert_eq!(published, 1, "the write was not published");
    let messages = feed.published();
    assert_eq!(messages.len(), 1);
    let body = String::from_utf8(messages[0].1.clone()).unwrap();
    assert!(body.contains("\"insert\""), "{body}");
    assert!(body.contains("\"events\""), "{body}");

    // Pumping again publishes nothing, because the position advanced.
    assert_eq!(feed.pump(&database, &system(), 100).unwrap(), 0);
    assert_eq!(feed.published().len(), 1);
}

#[test]
fn a_changefeed_publishes_an_update_and_a_delete_with_their_sequence() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    database.start_logical_replication().unwrap();
    let sink = Arc::new(Mutex::new(ChangeSink::new("events")));
    let mut feed = Feed::new("events", vec!["id".to_owned()], Arc::clone(&sink));

    database
        .execute("events | insert { id: 1, label: \"a\" }")
        .unwrap();
    database
        .execute("events | where id == 1 | set { label: \"b\" }")
        .unwrap();
    database.execute("events | where id == 1 | delete").unwrap();

    let published = feed.pump(&database, &system(), 100).unwrap();
    assert_eq!(published, 3, "insert, update and delete");
    let bodies: Vec<String> = feed
        .published()
        .iter()
        .map(|(_, body)| String::from_utf8(body.clone()).unwrap())
        .collect();
    assert!(bodies[0].contains("\"insert\""), "{}", bodies[0]);
    assert!(bodies[1].contains("\"update\""), "{}", bodies[1]);
    assert!(bodies[2].contains("\"delete\""), "{}", bodies[2]);
    // Every change carries the sequence it committed at, which is what a
    // consumer deduplicates by.
    for body in &bodies {
        assert!(body.contains("\"sequence\""), "{body}");
    }
    // The sequences are increasing.
    let sequences: Vec<u64> = feed
        .published()
        .iter()
        .map(|(_, body)| {
            let value: serde_json::Value = serde_json::from_slice(body).unwrap();
            value["sequence"].as_u64().unwrap()
        })
        .collect();
    assert!(
        sequences.windows(2).all(|pair| pair[0] < pair[1]),
        "the sequences are not increasing: {sequences:?}"
    );
}

#[test]
fn a_scheduler_ingests_in_the_background_and_stops_on_request() {
    // A pipeline outlives the statement that started it, so it runs on its own
    // thread and is stopped deliberately. The test writes a topic into a shared
    // database and waits for the rows to arrive.
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    database
        .execute("create collection events { id: u64 primary, label: text }")
        .unwrap();
    let broker = InMemoryBroker::new();
    broker.create_topic("in", 1);
    for id in 1..=4 {
        broker.produce(
            "in",
            0,
            format!("{{\"id\":{id},\"label\":\"e{id}\"}}").into_bytes(),
        );
    }
    let ingestor = Ingestor::open(
        broker.as_ref(),
        config("in"),
        ingest(),
        Checkpoint::beginning(1),
    )
    .unwrap();
    let mut scheduler =
        sonic_query::stream::Scheduler::start(Arc::clone(&database), system(), ingestor, 5);

    // Wait for the batch to land, so the test does not depend on a sleep long
    // enough to be flaky in either direction.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        let rows = database.execute("events | count").unwrap().rows;
        if rows[0][0] == Value::U64(4) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(
        database.execute("events | count").unwrap().rows[0][0],
        Value::U64(4),
        "the background ingest did not write the rows"
    );
    assert!(scheduler.committed() >= 1, "no batch was committed");

    // Stopping waits for the batch it is on rather than abandoning it.
    let committed = scheduler.stop().unwrap();
    assert_eq!(committed, scheduler.committed());
    // Once stopped it writes nothing more.
    let before = database.execute("events | count").unwrap().rows;
    broker.produce("in", 0, b"{\"id\":9,\"label\":\"late\"}".to_vec());
    std::thread::sleep(std::time::Duration::from_millis(40));
    assert_eq!(
        database.execute("events | count").unwrap().rows,
        before,
        "a stopped scheduler kept writing"
    );
}
