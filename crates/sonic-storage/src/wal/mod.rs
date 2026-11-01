//! Write-ahead log subsystem.
//!
//! The log is a sequence of segment files that record every mutation before it
//! is applied to the memtable. A dedicated flusher thread performs group
//! commit so that concurrent writers share a single `fsync`, and recovery
//! replays the log using point-in-time semantics: a record is either applied
//! in full or discarded entirely.
//!
//! Every record carries a checksum over its header and its payload, and every
//! segment header carries a checksum over its own fields. The checksum of a
//! record is what tells a reader that the record was written in full, and the
//! checksum of a segment header is what tells a reader that the sequence
//! number of the segment can be believed. A segment whose header does not
//! verify is recovered from the name of its file and from the records inside
//! it, so that the damage to a header costs the records that it holds
//! nothing.

pub mod reader;
pub mod record;
pub mod segment;
pub mod writer;

pub use reader::{ReplaySummary, WalReader};
pub use record::{
    BatchOperation, MAX_FRAME_PAYLOAD_SIZE, MAX_PAYLOAD_SIZE, RECORD_HEADER_SIZE, Record,
    RecordFrame, RecordType, decode_frame, framed_size,
};
pub use segment::{
    HeaderTrust, SEGMENT_FORMAT_VERSION, SEGMENT_HEADER_SIZE, SegmentHeader, SegmentInfo,
    SegmentRead,
};
pub use writer::{LogRepair, WalWriter};
