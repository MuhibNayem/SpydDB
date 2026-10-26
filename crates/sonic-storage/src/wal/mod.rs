//! Write-ahead log subsystem.
//!
//! The log is a sequence of segment files that record every mutation before it
//! is applied to the memtable. A dedicated flusher thread performs group
//! commit so that concurrent writers share a single `fsync`, and recovery
//! replays the log using point-in-time semantics: a record is either applied
//! in full or discarded entirely.

pub mod reader;
pub mod record;
pub mod segment;
pub mod writer;

pub use reader::{ReplaySummary, WalReader};
pub use record::{RECORD_HEADER_SIZE, Record, RecordFrame, RecordType, decode_frame, framed_size};
pub use segment::{SEGMENT_HEADER_SIZE, SegmentHeader, SegmentInfo, SegmentRead};
pub use writer::WalWriter;
