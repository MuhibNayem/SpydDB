//! Reading from, and writing to, systems outside this database.
//!
//! Three of this crate's jobs look different and are the same shape: an
//! **external table** reads rows from somewhere else, a **streaming consumer**
//! reads messages from somewhere else, and an **object store** reads bytes from
//! somewhere else. Each is a source that answers rows; a **sink** is the mirror
//! image, and covers a changefeed and a producer.
//!
//! The traits are deliberately small. A source says what columns it has and
//! answers a batch of rows; it does not know about plans, operators, or the
//! catalog. That keeps a connector testable without a database, and keeps the
//! engine's scheduling out of every connector.
//!
//! # Where the data actually comes from
//!
//! Nothing here opens a socket. A source is given a [`Location`] naming a URL
//! and a [`Transport`] that resolves it, and this crate ships transports for a
//! local path, an in-memory body and an HTTP(S) endpoint. A deployment that
//! needs SigV4, mTLS or a Kafka broker supplies a [`Transport`] of its own; the
//! readers, the formats we parse and the guarantees we test are the same either
//! way.
//!
//! # Reliability
//!
//! Every source reports what it delivered and whether it delivered it all
//! ([`Batch`]). A consumer that cannot reach its broker says so rather than
//! answering an empty batch, because "no rows" and "I do not know" are different
//! answers and a pipeline that confuses them loses data quietly. Errors carry
//! the reason the caller needs to decide between retrying and failing the
//! statement ([`ConnectError::Retryable`]).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod csv;
pub mod error;
pub mod format;
pub mod http;
pub mod http_client;
pub mod json;
pub mod kafka;
pub mod kafka_client;
pub mod kafka_connector;
pub mod kms;
pub mod lake;
pub mod parquet;
pub mod registry;
pub mod s3;
pub mod sigv4;
pub mod sink;
pub mod source;
pub mod store;
pub mod stream;
pub mod transport;

pub use error::{ConnectError, ConnectResult};
pub use format::{Compression, Format};
pub use registry::{Connector, Connectors, Declaration, Registry};
pub use sink::{Sink, SinkBatch};
pub use source::{Batch, Column, Source, SourceSchema};
pub use store::{ObjectMeta, ObjectStore};
pub use stream::{Checkpoint, Consumer, ConsumerConfig, Producer};
pub use transport::{Location, Transport};

/// How many rows one batch of an external read carries.
///
/// A batch is the unit of memory the engine charges and the unit a consumer
/// commits, so it is large enough that per-batch overhead is irrelevant and
/// small enough that a statement's budget can stop it between batches.
pub const BATCH_ROWS: usize = 4_096;
