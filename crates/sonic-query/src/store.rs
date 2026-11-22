//! The storage operations that a query and a writer need.
//!
//! An ordinary statement reads the storage engine directly. A transaction
//! wraps the same interface with an overlay, so the planner, executor, and
//! writer do not have to know whether they are running inside a transaction.
//! Keeping the interface this small is deliberate: every new storage
//! operation has to say how it behaves under an uncommitted overlay.

use sonic_core::SonicResult;
use sonic_storage::{BatchOperation, ScanBatch, ScanKeysBatch, StorageEngine};

/// The subset of the store used by query execution and the write path.
pub trait Store: Send + Sync {
    fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>>;

    /// Read the values under `keys`, in the order they are given.
    ///
    /// The default asks for each key in turn, which is correct for any store.
    /// A store that can answer a run of keys together overrides it: an index
    /// scan resolves thousands of entries at once, and one lookup per entry is
    /// what that scan costs.
    fn get_many(&self, keys: &[Vec<u8>]) -> SonicResult<Vec<Option<Vec<u8>>>> {
        keys.iter().map(|key| self.get(key)).collect()
    }
    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SonicResult<ScanBatch>;
    /// Enumerate keys without forcing the caller to materialise values. The
    /// default is correct for any store; the engine overrides it to avoid
    /// copying tree payloads.
    fn scan_keys_batch(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SonicResult<ScanKeysBatch> {
        let batch = self.scan_batch(start, end, limit)?;
        Ok(ScanKeysBatch {
            keys: batch.entries.into_iter().map(|(key, _)| key).collect(),
            resume: batch.resume,
        })
    }
    fn write_batch(&self, operations: &[BatchOperation]) -> SonicResult<()>;
}

impl Store for StorageEngine {
    fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>> {
        StorageEngine::get(self, key)
    }

    fn get_many(&self, keys: &[Vec<u8>]) -> SonicResult<Vec<Option<Vec<u8>>>> {
        StorageEngine::get_many(self, keys)
    }

    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SonicResult<ScanBatch> {
        StorageEngine::scan_batch(self, start, end, limit)
    }

    fn scan_keys_batch(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SonicResult<ScanKeysBatch> {
        StorageEngine::scan_keys_batch(self, start, end, limit)
    }

    fn write_batch(&self, operations: &[BatchOperation]) -> SonicResult<()> {
        StorageEngine::write_batch(self, operations)
    }
}
