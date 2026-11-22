//! Where rows go.

use crate::error::ConnectResult;

/// A batch of rows handed to a sink.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct SinkBatch {
    /// The rows, each in the order of the sink's columns.
    pub rows: Vec<Vec<sonic_core::types::datum::Value>>,
    /// Where the rows came from, so the sink can be idempotent.
    ///
    /// A changefeed sets this to the commit sequence the rows were written at,
    /// and a producer to the collection and segment. A sink that retries must
    /// use it to drop a row it already wrote, because an at-least-once
    /// delivery that is not idempotent at the sink is a duplicate.
    pub checkpoint: Option<Vec<u8>>,
    /// What happened to the rows, when the sink publishes a change stream.
    ///
    /// A changefeed needs it: a consumer that reads a published row has to know
    /// whether it was inserted, updated or deleted, and a sink that guessed
    /// `insert` for all three would publish a wrong history.
    pub action: Option<String>,
}

impl SinkBatch {
    /// A batch of rows with no checkpoint.
    pub fn new(rows: Vec<Vec<sonic_core::types::datum::Value>>) -> SinkBatch {
        SinkBatch {
            rows,
            checkpoint: None,
            action: None,
        }
    }

    /// How many rows it holds.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether it holds no row.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

/// Something rows can be written to.
///
/// A sink answers whether the batch it was given **durably** arrived. That
/// answer is what lets a producer advance its checkpoint: a sink that buffered
/// the batch and answered `Ok` before the broker acknowledged it would lose the
/// batch on a crash, and the checkpoint would hide it.
pub trait Sink: Send {
    /// The columns it takes.
    fn columns(&self) -> &[String];

    /// Write a batch.
    ///
    /// Returns once the batch is durable, or reports a retryable error so the
    /// caller can try the same batch again with the same checkpoint.
    fn write(&mut self, batch: &SinkBatch) -> ConnectResult<()>;

    /// Flush anything held.
    fn flush(&mut self) -> ConnectResult<()> {
        Ok(())
    }

    /// A name for logs.
    fn describe(&self) -> String;
}
