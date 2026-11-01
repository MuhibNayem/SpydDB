//! The storage operations that a query and a writer need.
//!
//! An ordinary statement reads the storage engine directly. A transaction
//! wraps the same interface with an overlay, so the planner, executor, and
//! writer do not have to know whether they are running inside a transaction.
//! Keeping the interface this small is deliberate: every new storage
//! operation has to say how it behaves under an uncommitted overlay.

use sonic_core::SonicResult;
use sonic_storage::{BatchOperation, ScanBatch, StorageEngine};

/// The subset of the store used by query execution and the write path.
pub trait Store: Send + Sync {
    fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>>;
    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SonicResult<ScanBatch>;
    fn write_batch(&self, operations: &[BatchOperation]) -> SonicResult<()>;
}

impl Store for StorageEngine {
    fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>> {
        StorageEngine::get(self, key)
    }

    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SonicResult<ScanBatch> {
        StorageEngine::scan_batch(self, start, end, limit)
    }

    fn write_batch(&self, operations: &[BatchOperation]) -> SonicResult<()> {
        StorageEngine::write_batch(self, operations)
    }
}
