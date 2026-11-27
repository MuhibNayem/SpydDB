//! The storage operations that a query and a writer need.
//!
//! An ordinary statement reads the storage engine directly. A transaction
//! wraps the same interface with an overlay, so the planner, executor, and
//! writer do not have to know whether they are running inside a transaction.
//! Keeping the interface this small is deliberate: every new storage
//! operation has to say how it behaves under an uncommitted overlay.

use spyd_core::SpydResult;
use spyd_storage::{BatchOperation, ScanBatch, ScanKeysBatch, StorageEngine};

/// The subset of the store used by query execution and the write path.
pub trait Store: Send + Sync {
    fn get(&self, key: &[u8]) -> SpydResult<Option<Vec<u8>>>;

    /// Read the values under `keys`, in the order they are given.
    ///
    /// The default asks for each key in turn, which is correct for any store.
    /// A store that can answer a run of keys together overrides it: an index
    /// scan resolves thousands of entries at once, and one lookup per entry is
    /// what that scan costs.
    fn get_many(&self, keys: &[Vec<u8>]) -> SpydResult<Vec<Option<Vec<u8>>>> {
        keys.iter().map(|key| self.get(key)).collect()
    }
    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SpydResult<ScanBatch>;
    /// Enumerate keys without forcing the caller to materialise values. The
    /// default is correct for any store; the engine overrides it to avoid
    /// copying tree payloads.
    fn scan_keys_batch(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SpydResult<ScanKeysBatch> {
        let batch = self.scan_batch(start, end, limit)?;
        Ok(ScanKeysBatch {
            keys: batch.entries.into_iter().map(|(key, _)| key).collect(),
            resume: batch.resume,
        })
    }
    fn write_batch(&self, operations: &[BatchOperation]) -> SpydResult<()>;

    /// Publish under validation locks, then wait after releasing those locks.
    /// Stores without a split durability API keep the synchronous behavior.
    fn write_batch_deferred(
        &self,
        operations: &[BatchOperation],
    ) -> SpydResult<spyd_storage::WriteCompletion> {
        self.write_batch(operations)?;
        Ok(spyd_storage::WriteCompletion::ready())
    }

    /// Acquire a row lock on a transaction overlay.
    fn lock_row(
        &self,
        _key: &[u8],
        _mode: crate::LockMode,
        _policy: crate::LockPolicy,
        _check: &dyn Fn() -> SpydResult<()>,
    ) -> SpydResult<bool> {
        Err(spyd_core::error::QueryError::Execution(
            "row locking requires a transaction overlay".into(),
        )
        .into())
    }

    /// Current transaction lock grant stack marker, used to roll back partial
    /// multi-table locks when a joined candidate row is skipped or fails.
    fn lock_marker(&self) -> usize {
        0
    }

    /// Release row locks acquired since `marker`.
    fn release_locks_after(&self, _marker: usize) {}

    /// Push a named savepoint onto the uncommitted write overlay, if this store
    /// supports nested overlay savepoints. Non-overlay stores return `Ok(false)`.
    fn overlay_savepoint(&self, _name: &str) -> SpydResult<bool> {
        Ok(false)
    }

    /// Roll back overlay writes to a previously pushed savepoint name.
    fn overlay_rollback_to(&self, _name: &str) -> SpydResult<()> {
        Err(spyd_core::error::QueryError::Execution(
            "savepoints require a transactional store overlay".to_owned(),
        )
        .into())
    }

    /// Release a previously pushed overlay savepoint and any savepoints created after it.
    fn overlay_release_savepoint(&self, _name: &str) -> SpydResult<()> {
        Ok(())
    }
}

impl Store for StorageEngine {
    fn get(&self, key: &[u8]) -> SpydResult<Option<Vec<u8>>> {
        StorageEngine::get(self, key)
    }

    fn get_many(&self, keys: &[Vec<u8>]) -> SpydResult<Vec<Option<Vec<u8>>>> {
        StorageEngine::get_many(self, keys)
    }

    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SpydResult<ScanBatch> {
        StorageEngine::scan_batch(self, start, end, limit)
    }

    fn scan_keys_batch(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SpydResult<ScanKeysBatch> {
        StorageEngine::scan_keys_batch(self, start, end, limit)
    }

    fn write_batch(&self, operations: &[BatchOperation]) -> SpydResult<()> {
        StorageEngine::write_batch(self, operations)
    }

    fn write_batch_deferred(
        &self,
        operations: &[BatchOperation],
    ) -> SpydResult<spyd_storage::WriteCompletion> {
        StorageEngine::write_batch_deferred(self, operations)
    }
}
