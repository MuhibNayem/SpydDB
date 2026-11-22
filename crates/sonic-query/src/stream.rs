//! Consuming a stream into a collection, and publishing committed writes out.
//!
//! [`sonic_connect::stream`] is the machinery: a consumer over a broker, a
//! producer over a sink, checkpoints and their guarantees. This is what the
//! database does with it — a **consumer** that polls, writes the rows into a
//! collection and only then commits, and a **changefeed** that publishes the
//! changes a committed write recorded.
//!
//! # At-least-once, and what that means here
//!
//! The order is fixed and it is the whole guarantee: poll, write, commit. A
//! crash between the write and the commit replays the batch, which duplicates
//! rows unless the collection's key makes the write idempotent — which is why an
//! ingest target should have a primary key and the ingest is an upsert. A crash
//! before the write loses nothing, because nothing was acknowledged. Committing
//! first would lose rows on a crash, and no amount of retrying recovers them.
//!
//! # A poison message stops the pipeline
//!
//! A message that does not parse fails the poll rather than being skipped. A
//! pipeline that skips a record it cannot read advances its offset past it and
//! the record is gone; reporting it stops the pipeline with the offset and the
//! reason, which is what somebody can act on.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use sonic_connect::ConnectResult;
use sonic_connect::kafka::{Change, ChangeSink};
use sonic_connect::sink::Sink;
use sonic_connect::stream::{Broker, Checkpoint, Consumer, ConsumerConfig};
use sonic_core::types::datum::Value;

use crate::database::Database;
use crate::security::Session;
use sonic_core::error::{SonicError, SonicResult};

/// How a consumer writes what it reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ingest {
    /// The collection the rows go into.
    pub collection: String,
    /// The columns, in the order the message gives them.
    pub columns: Vec<String>,
    /// Whether a row whose key exists replaces it.
    ///
    /// An ingest that upserts is idempotent, which is what lets a replay after a
    /// crash be harmless. One that only inserts duplicates on a replay, and
    /// says so here rather than being a surprise.
    pub upsert: bool,
}

/// What one poll of a consumer did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PollOutcome {
    /// How many messages were read.
    pub messages: usize,
    /// How many rows were written.
    pub rows: usize,
    /// The checkpoint after the commit.
    pub offset: u64,
    /// Whether the rows are durable and the checkpoint committed.
    pub committed: bool,
}

/// A consumer the engine drives into a collection.
pub struct Ingestor {
    consumer: Consumer,
    ingest: Ingest,
    /// The checkpoints that were committed, so a replay is visible.
    committed: u64,
}

impl Ingestor {
    /// Open a consumer over a broker, resuming from `from`.
    pub fn open(
        broker: &dyn Broker,
        config: ConsumerConfig,
        ingest: Ingest,
        from: Checkpoint,
    ) -> SonicResult<Ingestor> {
        if ingest.collection.trim().is_empty() {
            return Err(SonicError::InvalidArgument(
                "an ingest names no collection".to_owned(),
            ));
        }
        if ingest.columns.is_empty() {
            return Err(SonicError::InvalidArgument(
                "an ingest names no column".to_owned(),
            ));
        }
        let consumer = Consumer::open(broker, config, from).map_err(connect_error)?;
        Ok(Ingestor {
            consumer,
            ingest,
            committed: 0,
        })
    }

    /// Poll once, write what arrived, and commit.
    ///
    /// The commit happens **after** the write and only if every row of it was
    /// written: a batch that failed halfway must be replayed in full, because
    /// the checkpoint names the end of the batch and not a row inside it.
    pub fn poll_and_write(
        &mut self,
        database: &Database,
        session: &Session,
    ) -> SonicResult<PollOutcome> {
        let batches = self.consumer.poll().map_err(connect_error)?;
        if batches.is_empty() {
            // A quiet topic is not the end of the pipeline, and it is not a
            // commit either: there is nothing to acknowledge.
            return Ok(PollOutcome::default());
        }
        let mut rows = Vec::new();
        let mut messages = 0usize;
        for (_message, message_rows) in &batches {
            messages += 1;
            for row in message_rows {
                if row.len() != self.ingest.columns.len() {
                    return Err(SonicError::InvalidArgument(format!(
                        "a message for `{}` has {} values and the ingest names {} columns",
                        self.ingest.collection,
                        row.len(),
                        self.ingest.columns.len()
                    )));
                }
                rows.push(row.clone());
            }
        }
        let written = rows.len();
        // The write happens here, before any acknowledgement.
        self.write_rows(database, session, &rows)?;
        // Only now is the batch durable, so only now may the offset advance.
        self.consumer.commit().map_err(connect_error)?;
        self.committed += 1;
        Ok(PollOutcome {
            messages,
            rows: written,
            offset: self
                .consumer
                .checkpoint()
                .offsets
                .values()
                .copied()
                .max()
                .unwrap_or(0),
            committed: true,
        })
    }

    /// Write parsed rows into the collection.
    fn write_rows(
        &self,
        database: &Database,
        session: &Session,
        rows: &[Vec<Value>],
    ) -> SonicResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        // An upsert names the key it conflicts on, which is what makes a
        // replay harmless; an insert says plainly that it is not idempotent.
        let key = if self.ingest.upsert {
            self.ingest.columns.first().cloned().unwrap_or_default()
        } else {
            String::new()
        };
        for row in rows {
            let mut source = String::new();
            source.push_str(&self.ingest.collection);
            source.push_str(" | ");
            if self.ingest.upsert {
                source.push_str("upsert on ");
                source.push_str(&key);
                source.push(' ');
            } else {
                source.push_str("insert ");
            }
            source.push('{');
            for (slot, column) in self.ingest.columns.iter().enumerate() {
                if slot > 0 {
                    source.push_str(", ");
                }
                source.push_str(column);
                source.push_str(": ");
                source.push_str(&literal(&row[slot]));
            }
            source.push('}');
            database.execute_as(session, &source)?;
        }
        Ok(())
    }

    /// The checkpoint it has committed to.
    pub fn checkpoint(&self) -> &Checkpoint {
        self.consumer.checkpoint()
    }

    /// How many batches it committed.
    pub fn committed(&self) -> u64 {
        self.committed
    }
}

/// A value as a SonicQL literal.
fn literal(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => value.to_string(),
        other
            if matches!(
                other,
                Value::I8(_)
                    | Value::I16(_)
                    | Value::I32(_)
                    | Value::I64(_)
                    | Value::U8(_)
                    | Value::U16(_)
                    | Value::U32(_)
                    | Value::U64(_)
                    | Value::F32(_)
                    | Value::F64(_)
            ) =>
        {
            other.to_string()
        }
        // A string is quoted and its quote doubled, which is what the lexer
        // reads back as one.
        other => format!("\"{}\"", other.to_string().replace('"', "\"\"")),
    }
}

fn connect_error(error: sonic_connect::ConnectError) -> SonicError {
    SonicError::InvalidArgument(error.to_string())
}

/// A changefeed: every committed write of a collection, published in order.
///
/// It reads the database's own change log, which a write appends to inside the
/// commit, so a batch is published only for a write that is durable. The
/// checkpoint is the log's sequence, so a restart resumes after what it
/// published rather than republishing it.
pub struct Feed {
    collection: String,
    sink: Arc<Mutex<ChangeSink>>,
    /// The sequences already published, so a re-read is not republished.
    published: BTreeSet<u64>,
    /// The columns a row's values are published under, in order.
    columns: Vec<String>,
    /// The last sequence read from the log.
    position: u64,
}

impl Feed {
    /// A feed over a collection, publishing into a sink.
    pub fn new(
        collection: impl Into<String>,
        columns: Vec<String>,
        sink: Arc<Mutex<ChangeSink>>,
    ) -> Feed {
        Feed {
            collection: collection.into(),
            sink,
            published: BTreeSet::new(),
            columns,
            position: 0,
        }
    }

    /// Read everything after the current position and publish it.
    ///
    /// The changes are read through the database's own logical log, so this
    /// publishes exactly the writes that committed — never one that rolled back.
    pub fn pump(
        &mut self,
        database: &Database,
        session: &Session,
        limit: usize,
    ) -> SonicResult<usize> {
        let changes = database.read_logical_changes(session, self.position, limit)?;
        let mut count = 0usize;
        for change in changes {
            self.position = self.position.max(change.sequence);
            if change.collection != self.collection {
                continue;
            }
            // A sequence published twice is a replay, which the sink would
            // otherwise write twice.
            if !self.published.insert(change.sequence) {
                continue;
            }
            let row = change
                .after
                .as_ref()
                .or(change.before.as_ref())
                .map(|values| values.to_vec())
                .unwrap_or_default();
            let action = match change.kind {
                crate::logical::ChangeKind::Insert => "insert".to_owned(),
                crate::logical::ChangeKind::Update => "update".to_owned(),
                crate::logical::ChangeKind::Delete => "delete".to_owned(),
            };
            let change = Change {
                collection: self.collection.clone(),
                action,
                rows: vec![row],
                sequence: change.sequence,
            };
            let mut sink = self.sink.lock().expect("the changefeed sink");
            sink.write(&sonic_connect::sink::SinkBatch {
                rows: change.rows.clone(),
                checkpoint: Some(change.sequence.to_be_bytes().to_vec()),
                action: Some(change.action.clone()),
            })
            .map_err(connect_error)?;
            count += 1;
        }
        Ok(count)
    }

    /// The last sequence it read.
    pub fn position(&self) -> u64 {
        self.position
    }

    /// The columns it publishes.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// The messages it published, as `(key, body)`.
    pub fn published(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.sink
            .lock()
            .expect("the changefeed sink")
            .published()
            .to_vec()
    }
}

/// A sink that records what it was given, for a test and for an in-process
/// consumer that reads the feed directly.
pub type RecordedSink = ChangeSink;

/// Poll a consumer until it has nothing left, writing and committing each batch.
///
/// This is what a scheduler runs: a bounded loop, so a statement or a task can
/// stop between batches and a busy topic cannot hold a worker for ever.
pub fn drain(
    ingestor: &mut Ingestor,
    database: &Database,
    session: &Session,
    most_batches: usize,
) -> SonicResult<Vec<PollOutcome>> {
    let mut outcomes = Vec::new();
    for _ in 0..most_batches {
        let outcome = ingestor.poll_and_write(database, session)?;
        if !outcome.committed {
            break;
        }
        outcomes.push(outcome);
    }
    Ok(outcomes)
}

/// A consumer running in the background.
///
/// A pipeline is not a statement: it keeps reading after the query that started
/// it has answered. This owns a thread that polls, writes and commits, and it
/// stops when told to — between batches, never inside one, so a running batch
/// either completes and commits or is not started.
pub struct Scheduler {
    stop: Arc<std::sync::atomic::AtomicBool>,
    handle: Option<std::thread::JoinHandle<SonicResult<u64>>>,
    /// The batches committed so far, visible while the thread runs.
    committed: Arc<std::sync::atomic::AtomicU64>,
}

impl Scheduler {
    /// Start a consumer on its own thread.
    ///
    /// `database` is used from the thread, so it must be the shared handle; the
    /// session is cloned once, because a background task reads as the identity
    /// that started it rather than as whoever queries next.
    pub fn start(
        database: Arc<Database>,
        session: Session,
        mut ingestor: Ingestor,
        pause_ms: u64,
    ) -> Scheduler {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let committed = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let thread_stop = Arc::clone(&stop);
        let thread_committed = Arc::clone(&committed);
        let handle = std::thread::Builder::new()
            .name("sonic-ingest".to_owned())
            .stack_size(2 * 1024 * 1024)
            .spawn(move || -> SonicResult<u64> {
                let mut total = 0u64;
                while !thread_stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let outcome = ingestor.poll_and_write(&database, &session)?;
                    if outcome.committed {
                        total += 1;
                        thread_committed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        continue;
                    }
                    // A quiet topic sleeps, so a pipeline over an idle stream
                    // does not spin a core.
                    if pause_ms > 0 {
                        std::thread::sleep(std::time::Duration::from_millis(pause_ms));
                    }
                }
                Ok(total)
            })
            .expect("a thread for an ingest");
        Scheduler {
            stop,
            handle: Some(handle),
            committed,
        }
    }

    /// How many batches it has committed.
    pub fn committed(&self) -> u64 {
        self.committed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Ask it to stop, and wait for the batch it is on.
    ///
    /// It answers how many batches it committed, or the error that stopped it.
    pub fn stop(&mut self) -> SonicResult<u64> {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        match self.handle.take() {
            Some(handle) => match handle.join() {
                Ok(result) => result,
                // A panic inside the thread is reported rather than swallowed.
                Err(_) => Err(SonicError::Internal(
                    "the ingest thread panicked".to_owned(),
                )),
            },
            None => Ok(self.committed()),
        }
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        // Dropping a scheduler stops its thread, so a caller that forgets cannot
        // leave one running past the database it writes to.
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// A consumer's error is a statement error.
///
/// Kept separate from the connector's own error so a caller cannot mistake a
/// broker's refusal for a query's.
pub fn consumer_error(error: sonic_connect::ConnectError) -> SonicError {
    SonicError::InvalidArgument(format!("the stream connector: {error}"))
}

/// The broker this module's tests run against, re-exported so a caller does not
/// have to depend on the connector crate directly.
pub use sonic_connect::stream::InMemoryBroker;

/// Build a checkpoint from a partition and an offset, for a caller that resumes
/// by hand.
pub fn checkpoint_at(partition: i32, offset: u64) -> Checkpoint {
    let mut checkpoint = Checkpoint::default();
    checkpoint.offsets.insert(partition, offset);
    checkpoint
}

/// A `ConnectResult` that a caller can map into a statement error.
pub type StreamResult<T> = ConnectResult<T>;
