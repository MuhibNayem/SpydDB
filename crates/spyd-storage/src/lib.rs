//! Durable storage engine for SpydDB.
//!
//! The engine persists data through a write-ahead log, buffers recent writes
//! in a lock-free memtable, and materialises them into a B+ tree row store.
//! Pages are cached in a clock-sweep buffer pool and read through a
//! memory-mapped region that avoids a syscall per page access.

pub mod access;
pub mod buffer_pool;
pub mod double_write;
pub mod encryption;
pub mod engine;
pub mod memtable;
pub mod meta;
pub mod mmap;
pub mod page;
pub mod replication;
pub mod row_store;
pub mod security;
pub mod wal;

pub use access::{AccessTracker, HOT_ACCESS_THRESHOLD, MAX_TRACKED_PAGES, PageAccess};
pub use buffer_pool::{Arena, BufferPool, PageGuard};
pub use double_write::{DoubleWriteBuffer, StagedCheckpoint};
pub use engine::WriteCompletion;
pub use engine::{
    EngineStats, MAX_BATCH_PAYLOAD, MAX_TUPLE_SIZE, RangeIter, RecoveryReport, ScanBatch,
    ScanKeysBatch, StorageEngine, WalReplayOutcome, WalStreamBatch, WalStreamFrame,
    available_filesystem_bytes,
};
pub use memtable::{MemTable, MemTables};
pub use meta::{FILE_MAGIC, FORMAT_VERSION, META_PAGE_ID, MetaPage};
pub use mmap::MmapRegion;
pub use page::{
    MAX_TUPLE_LEN, MAX_TUPLE_PAYLOAD, PAGE_CAPACITY, PAGE_HEADER_SIZE, PAGE_SIZE, Page, PageType,
    SlotEntry, SlotPosition,
};
pub use row_store::{BTree, Cursor, FreeList, MAX_ENTRY_PAYLOAD, MAX_KEY_SIZE};
pub use wal::{BatchOperation, Record, RecordType, WalReader, WalWriter};

pub use replication::{ReplicaApply, ReplicationTermScope, StorageReplication};
