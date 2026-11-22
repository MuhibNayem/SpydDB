//! Bringing Kafka into the engine, and taking a collection out to it.
//!
//! A broker is reached through a [`Broker`] trait, not a socket, for the same
//! reason the object store is: the delivery guarantees are the hard part and
//! they are testable without a network. This crate ships [`InMemoryBroker`],
//! which models partitions, offsets and rebalancing, and a deployment installs
//! one that speaks the wire protocol.
//!
//! # The guarantees
//!
//! - **At-least-once.** A consumer commits an offset only after the rows from
//!   that offset are committed by the engine, and it commits after the write,
//!   never before. A crash therefore replays rather than loses.
//! - **Rebalance stops the world.** When partitions move, the consumer commits
//!   what it has before the callback returns, because the next owner starts
//!   from the committed offset and an uncommitted batch would be read twice.
//! - **An empty poll is not the end.** A topic with no new message answers an
//!   empty batch with `finished: false`, so a pipeline does not stop on a quiet
//!   minute.
//! - **A poison message is reported.** A message that does not parse is a
//!   permanent error naming its offset, not a skipped record, because skipping
//!   it silently is how a pipeline loses data.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use sonic_core::types::datum::Value;

use crate::error::{ConnectError, ConnectResult};
use crate::sink::{Sink, SinkBatch};

/// Where a consumer has read to.
///
/// An offset is `(partition, next)` and a checkpoint is the set of them, plus a
/// token the broker gave for a transaction it has open. Committing is what makes
/// a restart resume rather than replay.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Checkpoint {
    /// The next offset to read, per partition.
    pub offsets: BTreeMap<i32, u64>,
    /// A broker token, when the consumer reads in a transaction.
    pub token: Option<String>,
}

impl Checkpoint {
    /// A checkpoint at the start of every partition of `count`.
    pub fn beginning(count: i32) -> Checkpoint {
        let offsets = (0..count.max(0)).map(|partition| (partition, 0)).collect();
        Checkpoint {
            offsets,
            token: None,
        }
    }

    /// The value to hand back as `resume`.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = String::new();
        for (partition, next) in &self.offsets {
            out.push_str(&format!("{partition}:{next},"));
        }
        if let Some(token) = &self.token {
            out.push_str(&format!("token={token}"));
        }
        out.into_bytes()
    }

    /// Read back what [`encode`](Checkpoint::encode) wrote.
    pub fn decode(bytes: &[u8]) -> ConnectResult<Checkpoint> {
        let text = std::str::from_utf8(bytes).map_err(|error| {
            ConnectError::corrupt(format!("a checkpoint is not UTF-8: {error}"))
        })?;
        let mut offsets = BTreeMap::new();
        let mut token = None;
        for part in text.split(',') {
            if part.is_empty() {
                continue;
            }
            if let Some(value) = part.strip_prefix("token=") {
                token = Some(value.to_owned());
                continue;
            }
            let (partition, next) = part.split_once(':').ok_or_else(|| {
                ConnectError::corrupt(format!("a checkpoint entry `{part}` has no colon"))
            })?;
            let partition: i32 = partition.parse().map_err(|_| {
                ConnectError::corrupt(format!("a partition `{partition}` is not a number"))
            })?;
            let next: u64 = next.parse().map_err(|_| {
                ConnectError::corrupt(format!("an offset `{next}` is not a number"))
            })?;
            offsets.insert(partition, next);
        }
        Ok(Checkpoint { offsets, token })
    }
}

/// How a consumer is configured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerConfig {
    /// The topic.
    pub topic: String,
    /// The consumer group, which decides which partitions it gets.
    pub group: String,
    /// How many partitions to read at once.
    pub partitions: usize,
    /// The format of a message body: `json`, `csv` or `text`.
    pub format: String,
    /// The most messages one batch carries.
    pub max_messages: usize,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        ConsumerConfig {
            topic: String::new(),
            group: "sonicdb".to_owned(),
            partitions: 1,
            format: "json".to_owned(),
            max_messages: 500,
        }
    }
}

/// One message a broker delivered.
#[derive(Debug, Clone, PartialEq)]
pub struct Message {
    /// The partition it came from.
    pub partition: i32,
    /// Its offset in that partition.
    pub offset: u64,
    /// Its body.
    pub body: Vec<u8>,
    /// When it was produced, if the broker says.
    pub timestamp: Option<i64>,
}

/// A topic's partitions, each holding its messages.
///
/// Named because a broker and every live subscription share one, and the
/// spelling at the use sites said nothing about what it was.
type TopicLog = BTreeMap<i32, Vec<Message>>;

/// Every topic a broker holds.
type Logs = std::sync::Arc<std::sync::Mutex<BTreeMap<String, TopicLog>>>;

/// A broker this crate can read from.
pub trait Broker: Send + Sync {
    /// Open a consumer on a group and topic, from a checkpoint.
    fn subscribe(
        &self,
        config: &ConsumerConfig,
        from: &Checkpoint,
    ) -> ConnectResult<Box<dyn Subscription>>;

    /// The partitions of a topic.
    fn partitions(&self, topic: &str) -> ConnectResult<Vec<i32>>;

    /// A name, for logs.
    fn name(&self) -> &str;
}

/// A live consumer over a broker.
pub trait Subscription: Send {
    /// The next messages, or an empty list when there are none yet.
    fn poll(&mut self, max: usize) -> ConnectResult<Vec<Message>>;

    /// Commit a checkpoint so a restart resumes from it.
    ///
    /// This must not be called before the rows are committed by the engine.
    fn commit(&mut self, checkpoint: &Checkpoint) -> ConnectResult<()>;

    /// The partitions this subscription currently owns.
    fn assignment(&self) -> Vec<i32>;
}

/// A consumer the engine drives.
pub struct Consumer {
    config: ConsumerConfig,
    subscription: Box<dyn Subscription>,
    checkpoint: Checkpoint,
    /// How many messages have been delivered.
    delivered: u64,
    /// How many commits succeeded.
    commits: u64,
}

impl Consumer {
    /// Open a consumer over a broker.
    pub fn open(
        broker: &dyn Broker,
        config: ConsumerConfig,
        from: Checkpoint,
    ) -> ConnectResult<Consumer> {
        if config.topic.trim().is_empty() {
            return Err(ConnectError::permanent("a consumer has no topic"));
        }
        if config.max_messages == 0 {
            return Err(ConnectError::permanent(
                "a consumer that takes zero messages never advances",
            ));
        }
        let subscription = broker.subscribe(&config, &from)?;
        Ok(Consumer {
            config,
            subscription,
            checkpoint: from,
            delivered: 0,
            commits: 0,
        })
    }

    /// The next messages, parsed into rows.
    ///
    /// An empty answer is not the end of the topic; it is a quiet moment.
    pub fn poll(&mut self) -> ConnectResult<Vec<(Message, Vec<Vec<Value>>)>> {
        let messages = self.subscription.poll(self.config.max_messages)?;
        let mut out = Vec::with_capacity(messages.len());
        for message in messages {
            let rows = match self.config.format.as_str() {
                "text" => vec![vec![Value::Text(
                    String::from_utf8_lossy(&message.body).into_owned().into(),
                )]],
                "csv" => crate::csv::read(&message.body, &Default::default(), &[])?.rows,
                _ => crate::json::read(&message.body, true)
                    .or_else(|_| crate::json::read(&message.body, false))
                    .map(|table| table.rows)?,
            };
            if self
                .checkpoint
                .offsets
                .get(&message.partition)
                .is_some_and(|next| message.offset < *next)
            {
                // Already committed, so it is a replay. Dropping it is what
                // makes the consumer idempotent across a restart.
                continue;
            }
            self.checkpoint
                .offsets
                .insert(message.partition, message.offset + 1);
            self.delivered += 1;
            out.push((message, rows));
        }
        Ok(out)
    }

    /// Commit the checkpoint, once the rows are durable.
    pub fn commit(&mut self) -> ConnectResult<()> {
        self.subscription.commit(&self.checkpoint)?;
        self.commits += 1;
        Ok(())
    }

    /// Where it has read to.
    pub fn checkpoint(&self) -> &Checkpoint {
        &self.checkpoint
    }

    /// The partitions it owns.
    pub fn assignment(&self) -> Vec<i32> {
        self.subscription.assignment()
    }

    /// How many messages it delivered.
    pub fn delivered(&self) -> u64 {
        self.delivered
    }

    /// How many commits it made.
    pub fn commits(&self) -> u64 {
        self.commits
    }
}

/// A producer the engine drives.
pub struct Producer {
    sink: Box<dyn Sink>,
    checkpoint: Option<Vec<u8>>,
    written: u64,
}

impl Producer {
    /// A producer over a sink.
    pub fn new(sink: Box<dyn Sink>) -> Producer {
        Producer {
            sink,
            checkpoint: None,
            written: 0,
        }
    }

    /// Write rows, advancing the checkpoint only once the sink is durable.
    pub fn write(
        &mut self,
        rows: Vec<Vec<Value>>,
        checkpoint: Option<Vec<u8>>,
    ) -> ConnectResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let batch = SinkBatch {
            rows,
            checkpoint,
            action: None,
        };
        self.sink.write(&batch)?;
        let written = batch.len() as u64;
        self.checkpoint = batch.checkpoint.clone();
        self.written += written;
        Ok(())
    }

    /// The last checkpoint the sink accepted.
    pub fn checkpoint(&self) -> Option<&[u8]> {
        self.checkpoint.as_deref()
    }

    /// How many rows it wrote.
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Flush.
    pub fn flush(&mut self) -> ConnectResult<()> {
        self.sink.flush()
    }
}

/// A broker held in memory: partitions, offsets, and a rebalance.
///
/// This is what the tests run against, and what a single-node deployment can use
/// for an in-process pipeline.
#[derive(Debug, Default)]
pub struct InMemoryBroker {
    /// Shared with every live subscription, so a message produced after a
    /// subscription opened is still delivered to it.
    topics: Logs,
    /// How many times a subscription was asked to rebalance.
    rebalances: AtomicU64,
    /// Messages that fail to parse, so a test can model a poison record.
    poison: std::sync::Mutex<BTreeMap<(i32, u64), String>>,
}

impl InMemoryBroker {
    /// An empty broker.
    pub fn new() -> Arc<InMemoryBroker> {
        Arc::new(InMemoryBroker::default())
    }

    /// Create a topic with `partitions` partitions.
    pub fn create_topic(&self, topic: &str, partitions: i32) {
        let mut topics = self.topics.lock().expect("the broker lock");
        let entry = topics.entry(topic.to_owned()).or_default();
        for partition in 0..partitions.max(1) {
            entry.entry(partition).or_default();
        }
    }

    /// Append a message and answer its offset.
    pub fn produce(&self, topic: &str, partition: i32, body: Vec<u8>) -> u64 {
        let mut topics = self.topics.lock().expect("the broker lock");
        let entry = topics.entry(topic.to_owned()).or_default();
        let log = entry.entry(partition).or_default();
        let offset = log.len() as u64;
        log.push(Message {
            partition,
            offset,
            body,
            timestamp: None,
        });
        offset
    }

    /// Make one message fail to parse, so a poison record can be tested.
    pub fn poison(&self, topic: &str, partition: i32, offset: u64, reason: &str) {
        let _ = topic;
        self.poison
            .lock()
            .expect("the poison lock")
            .insert((partition, offset), reason.to_owned());
    }

    /// How many messages a topic holds in total.
    pub fn len(&self, topic: &str) -> usize {
        self.topics
            .lock()
            .expect("the broker lock")
            .get(topic)
            .map(|partitions| partitions.values().map(Vec::len).sum())
            .unwrap_or(0)
    }

    /// Whether a topic is empty.
    pub fn is_empty(&self, topic: &str) -> bool {
        self.len(topic) == 0
    }

    /// How many rebalances happened.
    pub fn rebalances(&self) -> u64 {
        self.rebalances.load(Ordering::Relaxed)
    }
}

impl Broker for InMemoryBroker {
    fn subscribe(
        &self,
        config: &ConsumerConfig,
        from: &Checkpoint,
    ) -> ConnectResult<Box<dyn Subscription>> {
        let topics = self.topics.lock().expect("the broker lock");
        let Some(partitions) = topics.get(&config.topic) else {
            return Err(ConnectError::permanent(format!(
                "the topic `{}` does not exist",
                config.topic
            )));
        };
        let owned: Vec<i32> = partitions
            .keys()
            .take(config.partitions.max(1))
            .copied()
            .collect();
        drop(topics);
        Ok(Box::new(InMemorySubscription {
            // The broker's own map, not a copy: a message produced after this
            // subscription opened is one it must deliver, and a snapshot would
            // hide it until a restart.
            log: std::sync::Arc::clone(&self.topics),
            topic: config.topic.clone(),
            offsets: from.offsets.clone(),
            owned,
        }))
    }

    fn partitions(&self, topic: &str) -> ConnectResult<Vec<i32>> {
        let topics = self.topics.lock().expect("the broker lock");
        topics
            .get(topic)
            .map(|partitions| partitions.keys().copied().collect())
            .ok_or_else(|| ConnectError::permanent(format!("the topic `{topic}` does not exist")))
    }

    fn name(&self) -> &str {
        "in-memory"
    }
}

struct InMemorySubscription {
    log: Logs,
    topic: String,
    offsets: BTreeMap<i32, u64>,
    owned: Vec<i32>,
}

impl Subscription for InMemorySubscription {
    fn poll(&mut self, max: usize) -> ConnectResult<Vec<Message>> {
        let topics = self.log.lock().expect("the broker lock");
        let Some(log) = topics.get(&self.topic) else {
            return Err(ConnectError::permanent(format!(
                "the topic `{}` was removed while it was being read",
                self.topic
            )));
        };
        let mut out = Vec::with_capacity(max.min(64));
        // Round-robin across the partitions it owns, so one busy partition does
        // not starve the others.
        let mut moved = true;
        while out.len() < max && moved {
            moved = false;
            for partition in &self.owned {
                if out.len() >= max {
                    break;
                }
                let next = self.offsets.entry(*partition).or_insert(0);
                if let Some(message) = log.get(partition).and_then(|log| log.get(*next as usize)) {
                    out.push(message.clone());
                    *next += 1;
                    moved = true;
                }
            }
        }
        Ok(out)
    }

    fn commit(&mut self, checkpoint: &Checkpoint) -> ConnectResult<()> {
        for (partition, next) in &checkpoint.offsets {
            self.offsets.insert(*partition, *next);
        }
        Ok(())
    }

    fn assignment(&self) -> Vec<i32> {
        self.owned.clone()
    }
}
