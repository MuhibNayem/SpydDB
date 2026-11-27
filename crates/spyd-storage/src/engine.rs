//! Durable storage engine facade.
//!
//! The engine ties the write-ahead log, the memtable, the B+ tree row store,
//! the buffer pool, and the memory-mapped region into one component that
//! survives a crash without losing a committed write.
//!
//! # Write path
//!
//! A write is first staged in the write-ahead log and then published to the
//! memtable. Both steps happen while the engine holds its write lock, so the
//! order of records in the log is exactly the order in which they become
//! visible to readers. The engine waits for the log to become durable only
//! after the lock is released, which keeps the group commit of the log
//! effective: concurrent writers share a single `fsync`.
//!
//! # Flush path
//!
//! The background flusher freezes the memtable while holding the write lock.
//! A writer that has already staged a record therefore always publishes it
//! into the memtable that is being frozen, never into a later one. Every
//! record that reached the log before the freeze is present in the frozen
//! memtable, which is what makes the flush boundary exact: the highest
//! sequence number of the frozen memtable is also the highest sequence number
//! that is safely applied to the row store.
//!
//! The frozen memtable is applied to the row store in the order of its keys.
//! The skip list that holds the memtable is already ordered that way, which
//! keeps the writes of nearby keys in the same page and lets the buffer pool
//! reuse that page. The order does not change the outcome: a memtable holds
//! one entry per key, and a page raises its sequence number to the newest
//! change that it receives, whatever order the changes arrive in.
//!
//! A recovery that replays the log produces exactly the state that the row
//! store had before the crash, because every acknowledged record is in the
//! frozen memtable that the checkpoint covers.
//!
//! # Durability rules
//!
//! Every page that is about to be written is copied into a staging area, and
//! the staging area is made durable before the page reaches the store. A page
//! that a power loss tears while it is written is therefore still available in
//! its complete form, and the next start of the engine restores it before the
//! log is replayed. This is the double write buffer of InnoDB.
//!
//! The row store pages are written and flushed before the metadata page that
//! claims they exist, and the metadata page is written before the log
//! segments that it covers are released. A crash at any point leaves the
//! store recoverable, and a write is only acknowledged after the log record
//! that describes it is durable.

use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, RwLock};
use spyd_core::config::{Environment, SpydConfig};
use spyd_core::{LogSequenceNumber, PageId, SpydError, SpydResult};

use crate::buffer_pool::BufferPool;
use crate::double_write::{
    DOUBLE_WRITE_FILE_NAME, DoubleWriteBuffer, StagedCheckpoint, StagingRecovery,
};
use crate::encryption::StorageCipher;
use crate::memtable::skiplist::lsn_of;
use crate::memtable::{MemTables, payload_of};
use crate::meta::{META_PAGE_ID, MetaPage};
use crate::mmap::MmapRegion;
use crate::page::{PAGE_SIZE, Page, PageType};
use crate::row_store::btree::validate_entry;
use crate::row_store::{BTree, FreeList, MAX_ENTRY_PAYLOAD};
use crate::security;
use crate::wal::{BatchOperation, LogRepair, MAX_PAYLOAD_SIZE, Record, WalReader, WalWriter};

/// Name of the row store file inside the data directory.
const DATA_FILE_NAME: &str = "data.db";

/// How long a measurement of the free space of the filesystem is reused.
const FREE_SPACE_REFRESH: Duration = Duration::from_secs(1);

/// Name of the write-ahead log directory inside the data directory.
const WAL_DIRECTORY_NAME: &str = "wal";

/// Interval at which the background flusher re-checks the memtable budget.
const FLUSH_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Interval at which a writer that waits for the flusher re-checks whether the
/// engine is still in service.
const STALL_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Largest key-plus-value payload that the store accepts.
///
/// An entry may take at most half of a page, so that every page that
/// overflows can be split in two. See [`MAX_ENTRY_PAYLOAD`].
pub const MAX_TUPLE_SIZE: usize = MAX_ENTRY_PAYLOAD;

/// Largest payload of the log record of a batch, in bytes: the four-byte
/// count, and for every operation a tag, the lengths, the key, and the value.
pub const MAX_BATCH_PAYLOAD: usize = MAX_PAYLOAD_SIZE as usize;

/// Outcome of the recovery pass that runs when a store is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Whether the store was created from scratch instead of being reopened.
    pub initialized: bool,

    /// Number of write-ahead log mutations replayed into the row store.
    ///
    /// Checkpoint and transaction records are not counted because they do not
    /// change the contents of the store.
    pub mutations_replayed: u64,

    /// Sequence number of the last record that was replayed.
    pub last_replayed_lsn: LogSequenceNumber,

    /// Whether the log ended with a record that failed validation.
    ///
    /// A truncated tail is the expected outcome of a crash during an append
    /// and is not an error.
    pub truncated_tail: bool,

    /// Number of log records that verify but lay behind the damage at the end
    /// of the log, and that were not replayed.
    ///
    /// They belong to the last batch that the log was writing, which was never
    /// acknowledged: a power loss can keep a later record of a batch and lose
    /// an earlier one. Damage anywhere else in the log refuses the open
    /// instead, because it would lose records that were acknowledged.
    pub log_records_after_damage: u64,

    /// What had to be repaired in the log when the store was opened.
    ///
    /// The repair is reported because it discarded bytes of the log. The
    /// bytes that were discarded were the remains of a record that no reader
    /// could reach, so nothing that the store could still recover was lost,
    /// but the operator has to be able to see that the log was shortened.
    pub log_repair: LogRepair,

    /// What had to be done with the staging area when the store was opened.
    ///
    /// Restored pages belong to a checkpoint that committed before a crash
    /// and was not fully copied into the store. Discarded pages were never
    /// part of the store, so discarding them loses nothing that the log does
    /// not hold.
    pub staging: StagingRecovery,
}

/// Counters describing the state of the engine.
#[derive(Debug, Clone, Copy, Default)]
pub struct EngineStats {
    /// Number of page lookups served from a resident buffer pool frame.
    pub pool_hits: u64,

    /// Number of page lookups that had to be loaded from the store file.
    pub pool_misses: u64,

    /// Number of pages currently resident in the buffer pool.
    pub resident_pages: u64,

    /// Number of pages written back to the store file.
    pub flushed_pages: u64,

    /// Number of pages allocated in the store file.
    pub allocated_pages: u64,

    /// Number of allocated pages that the tree released and reuses before it
    /// grows the file.
    pub free_pages: u64,

    /// Number of bytes buffered across every memtable.
    pub memtable_bytes: usize,

    /// Number of immutable memtables waiting to be flushed.
    pub immutable_memtables: usize,

    /// Highest sequence number written to the log.
    pub last_lsn: LogSequenceNumber,

    /// Number of log segment files retained on disk.
    pub wal_segments: usize,

    /// The bytes of the pages that the store holds.
    ///
    /// This is the size of the data, and it is what
    /// [`spyd_core::config::StorageConfig::max_bytes`] bounds. The file that
    /// holds it is larger, because the engine reserves
    /// room in it for the pages that the store adds later.
    pub store_bytes: u64,

    /// Size of the store file on disk, in bytes.
    ///
    /// The file holds the pages of the store and the room that the engine
    /// reserves for the pages that it adds later.
    pub store_file_bytes: u64,

    /// Size of the log on disk, in bytes.
    pub wal_bytes: u64,

    /// Size of the staging area on disk, in bytes.
    ///
    /// The staging area holds the copy of the pages that the next checkpoint
    /// writes, so it grows with every checkpoint and falls back to nothing
    /// when the checkpoint commits.
    pub staging_bytes: u64,

    /// Free space of the filesystem that holds the store, in bytes.
    ///
    /// Zero means that the filesystem cannot be measured.
    pub free_bytes: u64,
}

/// The shared state of an open engine.
pub(crate) struct EngineInner {
    pool: Arc<BufferPool>,
    tree: Arc<BTree>,

    /// The log of the store.
    ///
    /// A store that is opened for reading holds no log: it never writes to
    /// one, and it never replays one, because the records that a log holds and
    /// that the tree has not received are not applied to it. The store that a
    /// reader sees is the store as of its last checkpoint.
    wal: Option<Arc<WalWriter>>,
    memtables: Arc<MemTables>,
    meta: Mutex<MetaPage>,

    /// The largest the store file may grow to, in bytes. Zero means no limit.
    max_bytes: u64,

    /// The free space the engine keeps on the filesystem, in bytes. Zero means
    /// no reserve.
    reserve_bytes: u64,

    /// The directory that holds the store, where the free space is measured.
    data_directory: PathBuf,

    /// The staging area that the checkpoints of the store are written into.
    ///
    /// A store that is opened for reading holds no staging area of its own: it
    /// reads the checkpoint of a crash instead of writing one.
    staging: Option<Arc<DoubleWriteBuffer>>,

    /// Storage key set shared by the page store, staging area, and log.
    ///
    /// Rotation changes the active key in this set in place, so every writer
    /// that already holds a clone starts using the new key.
    cipher: Option<Arc<StorageCipher>>,

    /// Serialises the position in the log with the publication of a write.
    ///
    /// Holding this lock across the log append and the memtable insert is
    /// what makes the log order and the visible order of writes agree.
    write_lock: Mutex<()>,
    replica_apply_lock: Mutex<()>,

    /// Serialises a flush against any other flush.
    flush_lock: Mutex<()>,

    /// Signals the background flusher that a memtable waits to be flushed.
    flush_signal: Condvar,

    /// Guards the wait of the background flusher.
    flush_gate: Mutex<()>,

    /// Number of frozen memtables that may wait for the flusher before a
    /// writer has to wait as well.
    ///
    /// The bound is what keeps the memory of the engine, and the length of the
    /// log that a recovery has to replay, from growing without limit when the
    /// writers are faster than the flusher.
    max_immutable: usize,

    /// Number of log segments after which the flusher checkpoints, so that the
    /// segments that the checkpoint covers can be released.
    max_segments: usize,

    /// Signals the writers that wait for the flusher that a memtable was
    /// released.
    stall_signal: Condvar,

    /// Guards the wait of a writer for the flusher.
    stall_gate: Mutex<()>,

    /// Set when the engine must stop accepting new work.
    shutdown: AtomicBool,

    /// Set when a background flush failed and the engine can no longer promise
    /// that the log and the row store agree.
    failed: AtomicBool,

    /// Whether the background flusher is still running.
    ///
    /// A flusher that stops without reporting a failure would leave the engine
    /// accepting writes that the row store never receives, and every writer
    /// would wait for a flusher that is gone. The flag is set when the thread
    /// starts and cleared when it ends, however it ends, and a writer that
    /// finds it cleared is told that the engine is out of service.
    flusher_alive: AtomicBool,

    /// The free space of the filesystem, and when it was measured.
    ///
    /// The reserve is checked on every write, and the filesystem does not
    /// change fast enough for the check to be worth a system call on every
    /// write. The measurement is reused for a moment. A cache that holds
    /// nothing means that the filesystem has not been measured yet, which is
    /// not the same as a filesystem whose space cannot be measured.
    free_space: Mutex<Option<(Instant, Option<u64>)>>,

    /// Description of the failure that took the engine out of service.
    failure: Mutex<Option<String>>,
}

/// A published write whose configured durability point has not yet been awaited.
/// Publication is visible to raw storage readers; MVCC callers must retain a
/// separate durable visibility frontier until `wait` succeeds.
#[must_use = "wait for durability before acknowledging the write"]
pub struct WriteCompletion {
    pending: Option<(Arc<EngineInner>, LogSequenceNumber)>,
}
impl WriteCompletion {
    /// A synchronous store has already completed its durability obligation.
    pub fn ready() -> Self {
        Self { pending: None }
    }
    pub fn wait(self) -> SpydResult<()> {
        if let Some((inner, lsn)) = self.pending {
            inner
                .wal()?
                .wait_until_durable(lsn)
                .inspect_err(|error| inner.record_failure(error))?;
        }
        Ok(())
    }
}

impl EngineInner {
    pub(crate) fn apply_batch(&self, operations: &[BatchOperation]) -> SpydResult<()> {
        self.ensure_serviceable()?;
        let mut payload = 4usize;
        for operation in operations {
            validate_entry(operation.key(), operation.value().unwrap_or(&[]))?;
            payload = payload.saturating_add(operation.encoded_len());
        }
        if payload > MAX_BATCH_PAYLOAD {
            return Err(SpydError::InvalidArgument(
                "the local batch exceeds the WAL payload limit".to_owned(),
            ));
        }
        if operations.is_empty() {
            return Ok(());
        }
        let lsn = self.stage_batch(operations)?;
        self.wal()?
            .wait_until_durable(lsn)
            .inspect_err(|error| self.record_failure(error))
    }

    fn stage_batch(&self, operations: &[BatchOperation]) -> SpydResult<LogSequenceNumber> {
        let record = Record::Batch {
            operations: operations.to_vec(),
        };
        self.publish_pending(&record, |lsn| {
            for operation in operations {
                match operation {
                    BatchOperation::Put { key, value } => self.memtables.put(key, value, lsn)?,
                    BatchOperation::Delete { key } => self.memtables.delete(key, lsn)?,
                }
            }
            Ok(())
        })
    }

    /// One bounded batch of application keys from `start`, merged with the
    /// memtables that have not been flushed, for a snapshot to walk.
    fn replica_scan_batch(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SpydResult<crate::ScanBatch> {
        self.ensure_readable()?;
        let limit = limit.max(1);
        let (base, more) = self.tree.scan_limited(start, end, limit)?;
        let mut merged: std::collections::BTreeMap<Vec<u8>, Option<Vec<u8>>> = base
            .into_iter()
            .map(|(key, value)| (key, Some(value)))
            .collect();
        // The memtables are newer than the tree, so a key they hold replaces
        // the tree's value, and a key they tombstone is dropped: the snapshot
        // has to be the same image a reader sees.
        let (buffered, _) = self.memtables.range_limited(start, end, limit);
        for (key, value) in buffered {
            merged.insert(key, value);
        }
        // Only the first `limit` merged keys are complete: each source has
        // answered at least that far. Tombstones count toward the limit, so a
        // run of deleted keys still moves the resume point forward.
        let examined = merged.len().min(limit);
        let last_examined = merged.keys().nth(examined.saturating_sub(1)).cloned();
        let entries: Vec<(Vec<u8>, Vec<u8>)> = merged
            .into_iter()
            .take(examined)
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .collect();
        // Continue after the greatest key examined, returned or tombstoned.
        let resume = if more || examined == limit {
            last_examined.as_deref().map(successor)
        } else {
            None
        };
        Ok(crate::ScanBatch { entries, resume })
    }

    /// Every application key and value, in key order.
    ///
    /// The consensus metadata is left out: a snapshot is the application state,
    /// not this node's log, applied index or identity.
    pub(crate) fn replica_image(&self) -> SpydResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.ensure_readable()?;
        let mut out = Vec::new();
        let mut start: Option<Vec<u8>> = None;
        loop {
            let batch = match &start {
                Some(start) => self.replica_scan_batch(start, None, 256)?,
                None => self.replica_scan_batch(&[], None, 256)?,
            };
            for (key, value) in &batch.entries {
                if key.first() == Some(&crate::replication::LOCAL_NAMESPACE) {
                    continue;
                }
                out.push((key.clone(), value.clone()));
            }
            match batch.resume {
                Some(resume) => start = Some(resume),
                None => break,
            }
        }
        Ok(out)
    }

    /// Install a snapshot's image: every application key replaced, at `index`.
    pub(crate) fn replica_install(
        &self,
        index: u64,
        image: &[(Vec<u8>, Vec<u8>)],
    ) -> SpydResult<()> {
        let _apply = self.replica_apply_lock.lock();
        let existing = self.replica_image()?;
        let mut operations: Vec<BatchOperation> = existing
            .into_iter()
            .map(|(key, _)| BatchOperation::Delete { key })
            .collect();
        operations.extend(image.iter().map(|(key, value)| BatchOperation::Put {
            key: key.clone(),
            value: value.clone(),
        }));
        for chunk in operations.chunks(64) {
            self.apply_batch(chunk)?;
        }
        self.apply_batch(&[BatchOperation::Put {
            key: crate::replication::APPLIED_KEY.to_vec(),
            value: index.to_le_bytes().to_vec(),
        }])
    }

    pub(crate) fn replica_get(&self, key: &[u8]) -> SpydResult<Option<Vec<u8>>> {
        self.ensure_readable()?;
        if let Some(value) = self.memtables.get(key) {
            return Ok(payload_of(&value).map(|payload| payload.to_vec()));
        }
        self.tree.get(key)
    }

    pub(crate) fn replica_apply(
        &self,
        index: u64,
        operations: &[BatchOperation],
    ) -> SpydResult<()> {
        let _apply = self.replica_apply_lock.lock();
        let previous =
            crate::replication::decode_index(self.replica_get(crate::replication::APPLIED_KEY)?)?;
        if index <= previous {
            return Ok(());
        }
        if index != previous.saturating_add(1) {
            return Err(SpydError::Corruption(
                "committed consensus entries must apply consecutively".to_owned(),
            ));
        }
        if operations
            .iter()
            .any(|op| op.key().first() == Some(&crate::replication::LOCAL_NAMESPACE))
        {
            return Err(SpydError::InvalidArgument(
                "a state-machine batch cannot modify consensus metadata".to_owned(),
            ));
        }
        let mut all = operations.to_vec();
        all.push(BatchOperation::Put {
            key: crate::replication::APPLIED_KEY.to_vec(),
            value: index.to_le_bytes().to_vec(),
        });
        self.apply_batch(&all)
    }

    /// The log of the store.
    ///
    /// A store that is opened for reading holds no log, and every write on it
    /// is refused before it reaches one.
    fn wal(&self) -> SpydResult<&Arc<WalWriter>> {
        self.wal.as_ref().ok_or(SpydError::Storage(
            spyd_core::error::StorageError::StoreIsReadOnly,
        ))
    }

    /// Move the frozen memtables into the row store, and with `everything` the
    /// mutable memtable as well.
    fn flush_once(&self, everything: bool) -> SpydResult<()> {
        let _flush_guard = self.flush_lock.lock();

        if everything {
            // Freezing under the write lock guarantees that every record that
            // reached the log before the freeze is inside the memtable that is
            // about to be drained.
            let _write_guard = self.write_lock.lock();
            self.memtables.freeze();
        }

        while let Some(memtable) = self.memtables.oldest() {
            // A memtable that holds nothing changes nothing, so it is released
            // without a checkpoint and without the synchronisations that a
            // checkpoint costs.
            if memtable.is_empty() {
                self.release_oldest();
                let checkpointed = self.meta.lock().last_lsn;
                self.wal()?.prune_flushed(checkpointed)?;
                continue;
            }

            let applied_lsn = memtable.max_lsn();

            // A write may only reach the store once the log holds it durably.
            // A writer whose record the log failed to make durable has been
            // told that its write failed, and a checkpoint that applied the
            // write anyway would make it durable behind its back. The
            // asynchronous mode acknowledges writes before they are durable by
            // definition, and its store may run ahead of its log.
            self.wal()?.wait_until_durable(applied_lsn)?;

            // The row store is updated in the order of the keys, which is the
            // order of the skip list. Consecutive entries then land in the
            // same leaf, which the pool holds already, instead of a random
            // leaf for every entry. The order does not change the outcome: a
            // memtable holds one entry for every key, and a page raises its
            // log sequence number to the newest change that it receives, in
            // whatever order the changes arrive. The checkpoint that follows
            // commits the memtable as a whole.
            //
            // Deletes do not merge as they go: a leaf that a run of deletes
            // empties is merged once, after the memtable is applied, rather
            // than once per key under the exclusive structure guard.
            //
            // Consecutive deletes are applied as one run, so a leaf they share
            // is rewritten once rather than once per key. A put ends the run,
            // because it may change the slots of a leaf the run is in.
            let mut underfull: Vec<(PageId, Vec<u8>)> = Vec::new();
            let mut run: Vec<Vec<u8>> = Vec::new();
            let mut run_lsn = LogSequenceNumber::default();
            for (key, value) in memtable.iter() {
                let lsn = lsn_of(&value);
                match payload_of(&value) {
                    Some(payload) => {
                        if !run.is_empty() {
                            underfull.extend(self.tree.delete_sorted(&run, run_lsn)?.1);
                            run.clear();
                            run_lsn = LogSequenceNumber::default();
                        }
                        self.tree.put(&key, payload, lsn)?;
                    }
                    None => {
                        run_lsn = run_lsn.max(lsn);
                        run.push(key.to_vec());
                    }
                }
            }
            if !run.is_empty() {
                underfull.extend(self.tree.delete_sorted(&run, run_lsn)?.1);
            }
            underfull.dedup_by_key(|(leaf, _)| *leaf);
            if !underfull.is_empty() {
                self.tree.merge_underfull(&underfull, applied_lsn)?;
            }

            let meta_page = {
                let mut meta = self.meta.lock();
                meta.last_lsn = meta.last_lsn.max(applied_lsn);
                meta.root_page_id = self.tree.root_page_id();
                meta.page_count = self.pool.allocated_pages().max(meta.page_count);
                let free_list = self.tree.free_list();
                meta.free_head = free_list.head;
                meta.free_count = free_list.count;
                meta.version = meta.version.saturating_add(1);
                meta.encode()
            };

            // The pages and the metadata reach the store as one atomic
            // checkpoint, and the store is durable when it returns. The log
            // segments that the checkpoint covers may only be released after
            // that point, because until then the log is the only record of the
            // writes that the memtable carries.
            self.pool.checkpoint(std::slice::from_ref(&meta_page))?;

            // The flush is the only writer of the tree, so the shape of the
            // tree is settled until the next flush, and reads route straight
            // to their leaves from here on. A snapshot that cannot be built is
            // left empty, and reads descend through the tree instead.
            let _ = self.tree.refresh_routing();

            self.wal()?.append(&Record::Checkpoint {
                checkpoint_lsn: applied_lsn,
            })?;
            self.wal()?.prune_flushed(applied_lsn)?;

            // The memtable is released only after the whole flush succeeded.
            // A flush that failed keeps the memtable, so that the entries that
            // it still holds are applied by a later flush instead of being
            // dropped. Releasing it earlier would also hide a key from the
            // readers for as long as the row store does not hold it.
            self.release_oldest();
        }

        Ok(())
    }

    /// Release the oldest frozen memtable and wake the writers that wait for
    /// room.
    fn release_oldest(&self) {
        self.memtables.release_oldest();
        self.wake_stalled_writers();
    }

    fn wake_stalled_writers(&self) {
        // The signal is sent while the gate is held, so a writer that checked
        // the queue under the gate and is about to wait cannot miss it.
        let _gate = self.stall_gate.lock();
        self.stall_signal.notify_all();
    }

    /// Take the write lock for a new write, waiting while the flusher is
    /// behind.
    ///
    /// A writer that finds the mutable memtable full freezes it and hands it
    /// to the flusher. When as many frozen memtables as the configuration
    /// allows are already waiting, the writer waits for the flusher to release
    /// one, without holding the write lock, so that reads, the flusher, and
    /// the writers that are already publishing are not held up.
    fn admit_write(&self) -> SpydResult<parking_lot::MutexGuard<'_, ()>> {
        loop {
            self.ensure_serviceable()?;

            let guard = self.write_lock.lock();
            if !self.memtables.should_freeze() {
                return Ok(guard);
            }
            if self.memtables.immutable_count() < self.max_immutable {
                self.memtables.freeze();
                self.flush_signal.notify_one();
                return Ok(guard);
            }
            drop(guard);

            let mut gate = self.stall_gate.lock();
            if self.memtables.immutable_count() >= self.max_immutable
                && !self.shutdown.load(Ordering::Acquire)
            {
                self.stall_signal.wait_for(&mut gate, STALL_POLL_INTERVAL);
            }
        }
    }

    /// Record a background failure and take the engine out of service.
    fn record_failure(&self, error: &SpydError) {
        log::error!("the storage engine is out of service: {error}");
        if self.failed.swap(true, Ordering::AcqRel) {
            return;
        }
        *self.failure.lock() = Some(error.to_string());
        self.shutdown.store(true, Ordering::Release);
        self.flush_signal.notify_all();
        self.wake_stalled_writers();
    }

    /// Reject a read when the engine failed.
    ///
    /// An engine that failed may hold writes in its memtable that the log
    /// never made durable, and whose writers were told that they failed. A
    /// read must not report such a write, so the engine stops answering at all
    /// and the next start recovers the state that is durable. A closed engine
    /// still answers reads.
    fn ensure_readable(&self) -> SpydResult<()> {
        if self.failed.load(Ordering::Acquire) {
            let reason = self.failure.lock().clone().unwrap_or_default();
            return Err(SpydError::Internal(format!(
                "the storage engine failed and must be restarted: {reason}"
            )));
        }
        Ok(())
    }

    /// Stage a record in the log and publish it to the memtable, and wait
    /// until the log holds it at the configured durability point.
    ///
    /// A failure of the log takes the engine out of service. The record may
    /// already be visible in the memtable, and the log can no longer promise
    /// to make anything durable: the operating system may have dropped pages
    /// that it failed to write, and retrying the synchronisation would report
    /// success for data that is gone.
    fn publish(
        &self,
        record: &Record,
        apply: impl FnOnce(LogSequenceNumber) -> SpydResult<()>,
    ) -> SpydResult<()> {
        let lsn = self.publish_pending(record, apply)?;
        self.wal()?
            .wait_until_durable(lsn)
            .inspect_err(|error| self.record_failure(error))
    }

    fn publish_pending(
        &self,
        record: &Record,
        apply: impl FnOnce(LogSequenceNumber) -> SpydResult<()>,
    ) -> SpydResult<LogSequenceNumber> {
        // The quota is checked before the record reaches the log, so that a
        // write that is refused never leaves a record behind that the store
        // will not apply. A write that is refused after it reached the log
        // would either be applied behind the caller's back or be lost
        // without the caller knowing.
        self.check_quota(writes_of(record))?;

        let lsn = {
            let _guard = self.admit_write()?;
            let lsn = self
                .wal()?
                .stage(record)
                .inspect_err(|error| self.record_failure(error))?;
            apply(lsn).inspect_err(|error| self.record_failure(error))?;
            lsn
        };

        Ok(lsn)
    }

    /// Refuse a write that would grow the store past its limit.
    ///
    /// The engine makes room before it gives up: the memtable may hold
    /// deletions that release pages, and the free list only names the pages
    /// that the tree has released so far. A checkpoint moves the deletions of
    /// the memtable into the tree, and the pages they release join the free
    /// list.
    fn check_quota(&self, writes: u64) -> SpydResult<()> {
        if self.max_bytes == 0 && self.reserve_bytes == 0 {
            return Ok(());
        }

        if let Err(error) = self.quota_headroom(writes) {
            // The memtable may hold deletions that release pages, and the free
            // list only names the pages that the tree has released so far. A
            // checkpoint moves the deletions of the memtable into the tree. A
            // memtable that holds nothing cannot release a page, so the
            // checkpoint is skipped rather than repeated for every write that
            // the limit refuses.
            if self.memtables.arena_bytes() > 0
                && let Err(reclaim) = self.reclaim_space()
            {
                log::warn!(
                    "the store could not make room for a write that its limit refuses: {reclaim}"
                );
                return Err(error);
            }
            return self.quota_headroom(writes);
        }

        Ok(())
    }

    /// The room that the store has for `writes` more writes.
    ///
    /// Every write may need a page of its own, because every write may land
    /// in a leaf that is full and has to be split. The pages that the tree
    /// released are used before the store grows, so they come off the count
    /// first.
    fn quota_headroom(&self, writes: u64) -> SpydResult<()> {
        let pages = self.pool.allocated_pages();
        let free = self.tree.free_list().count;
        let needed = writes.saturating_sub(free);
        let projected = pages
            .saturating_add(needed)
            .saturating_mul(PAGE_SIZE as u64);

        if self.max_bytes > 0 && projected > self.max_bytes {
            return Err(SpydError::Storage(
                spyd_core::error::StorageError::OutOfDiskSpace {
                    message: format!(
                        "the write would grow the store to {projected} bytes, which is past the \
                         limit of {} bytes; delete data or raise the limit",
                        self.max_bytes
                    ),
                },
            ));
        }

        if self.reserve_bytes > 0 {
            let Some(available) = self.filesystem_free_space()? else {
                log::warn!(
                    "the free space of {} cannot be measured, so the reserve of {} bytes is not \
                     enforced",
                    self.data_directory.display(),
                    self.reserve_bytes
                );
                return Ok(());
            };

            let wanted = self
                .reserve_bytes
                .saturating_add(needed.saturating_mul(PAGE_SIZE as u64));
            if available < wanted {
                return Err(SpydError::Storage(
                    spyd_core::error::StorageError::OutOfDiskSpace {
                        message: format!(
                            "the filesystem of {} has {available} bytes left, and the engine \
                             keeps a reserve of {} bytes for its own write path",
                            self.data_directory.display(),
                            self.reserve_bytes
                        ),
                    },
                ));
            }
        }

        Ok(())
    }

    /// Make room for a write that the limit of the store refuses.
    ///
    /// The memtable is frozen and applied to the tree, so that the deletions
    /// it holds release their pages and the free list names them. A failure
    /// leaves the memtable where it was, so that a later flush still applies
    /// it.
    fn reclaim_space(&self) -> SpydResult<()> {
        self.flush_once(true)
    }

    /// Size of the staging area on disk, in bytes.
    fn staging_bytes(&self) -> u64 {
        self.staging
            .as_ref()
            .and_then(|staging| staging.len().ok())
            .unwrap_or(0)
    }

    /// The free space of the filesystem that holds the store.
    ///
    /// The measurement is reused for a moment, because the reserve is checked
    /// on every write and the filesystem does not change fast enough for the
    /// check to be worth a system call on every write.
    fn filesystem_free_space(&self) -> SpydResult<Option<u64>> {
        let mut cache = self.free_space.lock();
        if let Some((measured_at, space)) = *cache
            && measured_at.elapsed() < FREE_SPACE_REFRESH
        {
            return Ok(space);
        }

        let measured = filesystem_free_bytes(&self.data_directory)?;
        *cache = Some((Instant::now(), measured));
        Ok(measured)
    }

    /// Reject a write when the engine is no longer able to serve it.
    fn ensure_serviceable(&self) -> SpydResult<()> {
        if self.wal.is_none() {
            return Err(SpydError::Storage(
                spyd_core::error::StorageError::StoreIsReadOnly,
            ));
        }
        if self.shutdown.load(Ordering::Acquire) {
            let reason = self
                .failure
                .lock()
                .clone()
                .unwrap_or_else(|| "the engine is shutting down".to_owned());
            return Err(SpydError::Internal(format!(
                "the storage engine is not accepting writes: {reason}"
            )));
        }
        if !self.flusher_alive.load(Ordering::Acquire) {
            let reason = self
                .failure
                .lock()
                .clone()
                .unwrap_or_else(|| "the background flusher is gone".to_owned());
            return Err(SpydError::Internal(format!(
                "the storage engine is not accepting writes: {reason}"
            )));
        }
        Ok(())
    }
}

/// A durable key/value store backed by a write-ahead log and a B+ tree.
pub struct StorageEngine {
    inner: Arc<EngineInner>,
    flusher: Option<JoinHandle<()>>,
    recovery: RecoveryReport,

    /// Whether the engine has already been closed.
    ///
    /// Closing an engine twice has to be harmless: the drop of the engine
    /// closes it again, and a second flush would try to append to a log that
    /// is closed already. Such a flush would fail in the middle and leave the
    /// staging area populated with a copy of the metadata page, which a later
    /// recovery would then restore over the store.
    closed: bool,

    /// Whether the store was opened for reading only.
    ///
    /// A store that is opened for reading serves the reads of the row store
    /// and refuses every write. The flag lets the refusal name the reason,
    /// instead of reporting a failure of the log that the store does not have.
    read_only: bool,
    replication_required: AtomicBool,
    replication_fault_epoch: AtomicU64,
    replication_write_epoch: AtomicU64,
    replication_probe_error: Option<String>,
    replication: RwLock<Option<Arc<dyn crate::replication::StorageReplication>>>,

    /// The exclusive lock of the store, released when the engine is dropped.
    ///
    /// The field is declared last so that it is dropped last, after the drop
    /// of the engine has closed the log and flushed the store.
    _lock: std::fs::File,
}

impl StorageEngine {
    /// Open the store described by `config`, running recovery when the store
    /// already holds data.
    ///
    /// A configuration that asks for a store that is read only opens the store
    /// for reading: the store holds a shared lock, so that readers may share
    /// it and a writer is kept out, it never writes to the log, and it never
    /// checkpoints. The reads it answers are the store as of its last
    /// checkpoint.
    pub fn open(config: &SpydConfig) -> SpydResult<Self> {
        Self::open_inner(config, None)
    }

    /// Open the store and replay the archived log only through `target_lsn`.
    ///
    /// This is the recovery primitive used by a point-in-time restore. It
    /// still validates the store, repairs a torn tail, and checkpoints the
    /// records that were applied; records after the target stay unapplied.
    pub fn open_until(config: &SpydConfig, target_lsn: LogSequenceNumber) -> SpydResult<Self> {
        Self::open_inner(config, Some(target_lsn))
    }

    fn open_inner(
        config: &SpydConfig,
        replay_limit: Option<LogSequenceNumber>,
    ) -> SpydResult<Self> {
        config.validate()?;
        let cipher = load_cipher(config)?;
        security::disable_core_dumps()?;
        if config.storage.lock_memory {
            security::lock_process_memory()?;
        }

        if config.storage.read_only {
            return Self::open_read_only(config);
        }

        let data_directory = config.storage.data_dir.clone();
        security::create_private_directory(&data_directory)?;

        let wal_directory = config
            .wal
            .wal_dir
            .clone()
            .unwrap_or_else(|| data_directory.join(WAL_DIRECTORY_NAME));
        security::create_private_directory(&wal_directory)?;

        let data_file = data_directory.join(DATA_FILE_NAME);
        let staging_file = data_directory.join(DOUBLE_WRITE_FILE_NAME);
        let lock_file = data_directory.join(security::LOCK_FILE_NAME);

        // A production store refuses every file that the group or other users
        // can reach before it reads or writes any of them. A file that the
        // engine creates is private from the start, so the files that exist
        // already are the only ones that have to be checked.
        if config.environment == Environment::Production {
            security::ensure_private_directory(&data_directory)?;
            security::ensure_private_directory(&wal_directory)?;
            for path in [&data_file, &staging_file, &lock_file] {
                if path.exists() {
                    security::ensure_private_file(path)?;
                }
            }
            for entry in std::fs::read_dir(&wal_directory)? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    security::ensure_private_file(&entry.path())?;
                }
            }
        }

        // The lock is taken before any file of the store is opened, and it is
        // held for as long as the engine lives.
        let lock = security::lock_store(&data_directory)?;

        let region = Arc::new(MmapRegion::open_with_cipher(&data_file, cipher.clone())?);
        let pool = Arc::new(BufferPool::new(
            Arc::clone(&region),
            config.buffer_pool.pool_size_pages,
        ));

        // A checkpoint that committed before a crash is copied into the store
        // again, which also restores a page that the power loss tore while the
        // checkpoint was being copied, and pages that no checkpoint committed
        // are discarded. That happens before the metadata is read, because
        // the metadata is part of every checkpoint.
        let double_write = Arc::new(DoubleWriteBuffer::open_with_cipher(
            &staging_file,
            cipher.clone(),
        )?);
        let staging = double_write.repair(&region)?;

        // The pool never writes a page to the store on its own. The pages it
        // evicts go into the staging area until the next checkpoint commits
        // them.
        pool.set_staging(Arc::clone(&double_write))?;

        let reader = WalReader::open_with_cipher(&wal_directory, cipher.clone())?;
        let (mut meta, initialized) = load_or_create_meta(&region, &pool, reader.has_records())?;
        let pages_in_the_store = pool.allocated_pages();
        let tree = Arc::new(BTree::open_with_free_list(
            Arc::clone(&pool),
            meta.root_page_id,
            FreeList {
                head: meta.free_head,
                count: meta.free_count,
            },
        ));
        // The free list is read from the file, and a damaged file can chain it
        // back to itself. It is verified before anything is allocated from it,
        // so that a store that cannot be trusted is refused at the open rather
        // than when a page is handed out.
        tree.validate_free_list()?;

        let replay_from = meta.last_lsn.saturating_add(1);
        let mut mutations_replayed = 0u64;
        let summary = reader.replay_until(replay_from, replay_limit, |frame| {
            match &frame.record {
                Record::Put { key, value }
                | Record::Insert { key, value }
                | Record::Update { key, value } => {
                    tree.put(key, value, frame.lsn)?;
                    mutations_replayed += 1;
                }
                Record::Delete { key } => {
                    tree.delete(key, frame.lsn)?;
                    mutations_replayed += 1;
                }
                Record::Batch { operations } => {
                    for operation in operations {
                        match operation {
                            BatchOperation::Put { key, value } => {
                                tree.put(key, value, frame.lsn)?
                            }
                            BatchOperation::Delete { key } => {
                                tree.delete(key, frame.lsn)?;
                            }
                        }
                        mutations_replayed += 1;
                    }
                }
                Record::Checkpoint { .. }
                | Record::TransactionBegin { .. }
                | Record::TransactionCommit { .. }
                | Record::TransactionAbort { .. }
                | Record::SchemaChange { .. } => {}
            }

            Ok(())
        })?;

        if summary.records_replayed > 0 {
            meta.last_lsn = meta.last_lsn.max(summary.last_lsn);
            meta.root_page_id = tree.root_page_id();
            meta.page_count = pool.allocated_pages().max(meta.page_count);
            let free_list = tree.free_list();
            meta.free_head = free_list.head;
            meta.free_count = free_list.count;
            meta.version = meta.version.saturating_add(1);

            pool.checkpoint(&[meta.encode()])?;
        }

        // A store whose interior pages cannot be read still opens: the reads
        // that cross a damaged page report it, and the others answer.
        let _ = tree.refresh_routing();

        let wal = Arc::new(WalWriter::open_with_minimum_lsn_and_cipher(
            &wal_directory,
            &config.wal,
            meta.last_lsn,
            cipher.clone(),
        )?);
        let log_repair = wal.repair();

        if summary.records_replayed > 0 {
            wal.prune_flushed(meta.last_lsn)?;
        }

        let memtables = Arc::new(MemTables::new(config.memtable.max_size_bytes));

        let inner = Arc::new(EngineInner {
            pool,
            tree,
            wal: Some(wal),
            memtables,
            meta: Mutex::new(meta),
            staging: Some(Arc::clone(&double_write)),
            cipher,
            max_bytes: config.storage.max_bytes,
            reserve_bytes: config.storage.reserve_bytes,
            data_directory: data_directory.clone(),
            write_lock: Mutex::new(()),
            replica_apply_lock: Mutex::new(()),
            flush_lock: Mutex::new(()),
            flush_signal: Condvar::new(),
            flush_gate: Mutex::new(()),
            max_immutable: config.memtable.max_immutable_count.max(1),
            max_segments: config.wal.max_segments,
            stall_signal: Condvar::new(),
            stall_gate: Mutex::new(()),
            shutdown: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            flusher_alive: AtomicBool::new(true),
            free_space: Mutex::new(None),
            failure: Mutex::new(None),
        });

        let flusher = thread::Builder::new().name("spyd-flusher".into()).spawn({
            let inner = Arc::clone(&inner);
            move || flusher_loop(inner)
        })?;

        log::info!(
            "opened the store at {}: {} records replayed, {} pages, the log reached sequence {}",
            data_directory.display(),
            mutations_replayed,
            pages_in_the_store,
            summary.last_lsn,
        );

        let mut engine = Self {
            inner,
            flusher: Some(flusher),
            recovery: RecoveryReport {
                initialized,
                mutations_replayed,
                last_replayed_lsn: summary.last_lsn,
                truncated_tail: summary.truncated_tail,
                log_records_after_damage: summary.records_after_damage,
                log_repair,
                staging,
            },
            closed: false,
            read_only: false,
            replication_required: AtomicBool::new(false),
            replication_fault_epoch: AtomicU64::new(0),
            replication_write_epoch: AtomicU64::new(0),
            replication_probe_error: None,
            replication: RwLock::new(None),
            _lock: lock,
        };
        let required = match engine.get(crate::replication::BINDING_KEY) {
            Ok(binding) => binding.is_some(),
            Err(SpydError::Corruption(reason)) => {
                // Page payload corruption has historically been reported on
                // the read that reaches it. Preserve that contract, but fence
                // all writes when the cluster binding cannot be verified.
                engine.replication_probe_error = Some(reason);
                true
            }
            Err(error) => return Err(error),
        };
        engine
            .replication_required
            .store(required, Ordering::Release);
        Ok(engine)
    }

    /// Open the store for reading.
    ///
    /// The store holds a shared lock, so that readers may share it and a
    /// writer is kept out: a writer changes the shape of the tree while it
    /// runs, and a reader that walked the tree at the same time could reach a
    /// page that the writer has already released and given to another part of
    /// the tree.
    ///
    /// The reader never writes: it holds no log, it never checkpoints, and it
    /// never repairs the store. What it answers is the store as of its last
    /// checkpoint, because the records that the log holds and that the tree
    /// has not received are not applied to it.
    ///
    /// A checkpoint that committed before a crash and that the store has not
    /// received yet IS applied: the reader serves its pages instead of the
    /// store's own, so that it never shows a store that is older than the
    /// newest complete image of it.
    fn open_read_only(config: &SpydConfig) -> SpydResult<Self> {
        let cipher = load_cipher(config)?;
        let data_directory = config.storage.data_dir.clone();
        if !data_directory.exists() {
            return Err(SpydError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "the store at {} does not exist, so it cannot be opened for reading",
                    data_directory.display()
                ),
            )));
        }

        let data_file = data_directory.join(DATA_FILE_NAME);
        let staging_file = data_directory.join(DOUBLE_WRITE_FILE_NAME);
        let lock_file = data_directory.join(security::LOCK_FILE_NAME);

        // A store that is read in production still has to be private: the
        // reader would otherwise show the data of the store to everyone that
        // can reach it.
        if config.environment == Environment::Production {
            security::ensure_private_directory(&data_directory)?;
            for path in [&data_file, &staging_file, &lock_file] {
                if path.exists() {
                    security::ensure_private_file(path)?;
                }
            }
        }

        let lock = security::lock_store_shared(&data_directory)?;

        let region = Arc::new(MmapRegion::open_read_only_with_cipher(
            &data_file,
            cipher.clone(),
        )?);
        let pool = Arc::new(BufferPool::new(
            Arc::clone(&region),
            config.buffer_pool.pool_size_pages,
        ));

        // The staging area may hold a checkpoint that committed before a crash
        // and that the store has not received. It is the newest complete image
        // of the store, so its pages are served instead of the store's own.
        let overlay =
            StagedCheckpoint::open_with_cipher(&staging_file, cipher.clone())?.map(Arc::new);
        if let Some(overlay) = &overlay {
            log::info!(
                "the store at {} is behind by a checkpoint of {} pages that the staging area holds",
                data_directory.display(),
                overlay.len()
            );
            pool.set_overlay(Arc::clone(overlay))?;
        }

        let meta = read_meta_page(&region, overlay.as_deref())?;
        let meta = MetaPage::decode(&meta)?;
        let allocated = region.page_count() as u64;
        let extra = overlay
            .as_ref()
            .map(|overlay| overlay.pages_beyond(allocated))
            .unwrap_or(0);
        meta.validate(region.size_bytes() as u64 + extra * PAGE_SIZE as u64)?;
        // The capacity is the one that the image describes, not the one that
        // the file has received: a committed checkpoint that the store has
        // not received yet is the newest complete image, and it names pages
        // that the file does not hold.
        pool.restore_page_id_counter_with_capacity(
            meta.page_count,
            allocated.saturating_add(extra),
        )?;

        let tree = Arc::new(BTree::open_with_free_list(
            Arc::clone(&pool),
            meta.root_page_id,
            FreeList {
                head: meta.free_head,
                count: meta.free_count,
            },
        ));
        tree.validate_free_list()?;

        // A store whose interior pages cannot be read still opens: the reads
        // that cross a damaged page report it, and the others answer.
        let _ = tree.refresh_routing();

        let memtables = Arc::new(MemTables::new(config.memtable.max_size_bytes));
        let last_lsn = meta.last_lsn;

        let inner = Arc::new(EngineInner {
            pool,
            tree,
            wal: None,
            memtables,
            meta: Mutex::new(meta),
            staging: None,
            cipher,
            max_bytes: config.storage.max_bytes,
            reserve_bytes: config.storage.reserve_bytes,
            data_directory: data_directory.clone(),
            write_lock: Mutex::new(()),
            replica_apply_lock: Mutex::new(()),
            flush_lock: Mutex::new(()),
            flush_signal: Condvar::new(),
            flush_gate: Mutex::new(()),
            max_immutable: config.memtable.max_immutable_count.max(1),
            max_segments: config.wal.max_segments,
            stall_signal: Condvar::new(),
            stall_gate: Mutex::new(()),
            shutdown: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            flusher_alive: AtomicBool::new(true),
            free_space: Mutex::new(None),
            failure: Mutex::new(None),
        });

        log::info!(
            "opened the store at {} for reading: {} pages, the log reached sequence {}",
            data_directory.display(),
            meta.page_count,
            meta.last_lsn,
        );

        let mut engine = Self {
            inner,
            flusher: None,
            recovery: RecoveryReport {
                initialized: false,
                mutations_replayed: 0,
                last_replayed_lsn: last_lsn,
                truncated_tail: false,
                log_records_after_damage: 0,
                log_repair: LogRepair::default(),
                staging: StagingRecovery::default(),
            },
            closed: false,
            read_only: true,
            replication_required: AtomicBool::new(false),
            replication_fault_epoch: AtomicU64::new(0),
            replication_write_epoch: AtomicU64::new(0),
            replication_probe_error: None,
            replication: RwLock::new(None),
            _lock: lock,
        };
        let required = match engine.get(crate::replication::BINDING_KEY) {
            Ok(binding) => binding.is_some(),
            Err(SpydError::Corruption(reason)) => {
                // Page payload corruption has historically been reported on
                // the read that reaches it. Preserve that contract, but fence
                // all writes when the cluster binding cannot be verified.
                engine.replication_probe_error = Some(reason);
                true
            }
            Err(error) => return Err(error),
        };
        engine
            .replication_required
            .store(required, Ordering::Release);
        Ok(engine)
    }

    /// Store `value` under `key`, replacing any previous value.
    ///
    /// The write is acknowledged only after the log record that describes it
    /// is durable.
    pub fn put(&self, key: &[u8], value: &[u8]) -> SpydResult<()> {
        if self.replication_required.load(Ordering::Acquire) {
            return self.write_batch(&[BatchOperation::Put {
                key: key.to_vec(),
                value: value.to_vec(),
            }]);
        }
        self.inner.ensure_serviceable()?;
        validate_entry(key, value)?;

        let record = Record::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        };

        self.inner
            .publish(&record, |lsn| self.inner.memtables.put(key, value, lsn))?;

        Ok(())
    }

    /// Remove `key` without reporting whether it was present.
    ///
    /// This is the delete to use when the answer is not needed: it is one log
    /// record and one memtable entry, with no read of the key. [`delete`]
    /// pays a full point read first to answer its question.
    ///
    /// [`delete`]: StorageEngine::delete
    pub fn remove(&self, key: &[u8]) -> SpydResult<()> {
        if self.replication_required.load(Ordering::Acquire) {
            return self.write_batch(&[BatchOperation::Delete { key: key.to_vec() }]);
        }
        self.inner.ensure_serviceable()?;
        validate_entry(key, &[])?;
        let record = Record::Delete { key: key.to_vec() };
        self.inner
            .publish(&record, |lsn| self.inner.memtables.delete(key, lsn))?;
        Ok(())
    }

    /// Remove `key`, returning whether it was present.
    ///
    /// The answer reflects the state observed before the delete was applied
    /// and is advisory under concurrent writes. It costs a point read; use
    /// [`remove`](StorageEngine::remove) when the answer is not needed.
    pub fn delete(&self, key: &[u8]) -> SpydResult<bool> {
        if self.replication_required.load(Ordering::Acquire) {
            let existed = self.get(key)?.is_some();
            self.write_batch(&[BatchOperation::Delete { key: key.to_vec() }])?;
            return Ok(existed);
        }
        self.inner.ensure_serviceable()?;
        validate_entry(key, &[])?;

        let existed = self.get(key)?.is_some();

        let record = Record::Delete { key: key.to_vec() };

        self.inner
            .publish(&record, |lsn| self.inner.memtables.delete(key, lsn))?;

        Ok(existed)
    }

    /// Apply every operation of `operations` as one write.
    ///
    /// The operations share one log record, so a crash keeps either all of
    /// them or none, and the write is acknowledged once that record is
    /// durable. Readers see the operations take effect one at a time, in the
    /// order given, and never out of it; a caller that keeps several keys in
    /// step, such as a row and its index entries, orders the operations so
    /// that every state between them is one that its readers accept.
    ///
    /// An operation on a key that an earlier operation of the batch wrote
    /// replaces it. A batch whose log record would exceed
    /// [`MAX_BATCH_PAYLOAD`] bytes is refused whole, and so is one that holds
    /// an invalid entry. An empty batch does nothing.
    pub fn write_batch(&self, operations: &[BatchOperation]) -> SpydResult<()> {
        self.write_batch_deferred(operations)?.wait()
    }

    /// Publish a local WAL batch without waiting under a caller's validation
    /// lock. Replicated writes retain their synchronous consensus contract.
    pub fn write_batch_deferred(
        &self,
        operations: &[BatchOperation],
    ) -> SpydResult<WriteCompletion> {
        if let Some(reason) = &self.replication_probe_error {
            return Err(SpydError::Corruption(format!(
                "cannot verify the cluster binding: {reason}"
            )));
        }
        self.inner.ensure_serviceable()?;
        if operations.is_empty() {
            return Ok(WriteCompletion::ready());
        }
        let mut payload = 4usize;
        for operation in operations {
            validate_entry(operation.key(), operation.value().unwrap_or(&[]))?;
            payload = payload.saturating_add(operation.encoded_len());
        }
        if payload > MAX_BATCH_PAYLOAD {
            return Err(SpydError::InvalidArgument(format!(
                "a batch of {} operations takes {payload} bytes, which exceeds the \
                 {MAX_BATCH_PAYLOAD} byte limit of a batch; split it into smaller batches",
                operations.len()
            )));
        }

        if let Some(replication) = self.replication.read().clone() {
            if operations
                .iter()
                .any(|op| op.key().first() == Some(&crate::replication::LOCAL_NAMESPACE))
            {
                return Err(SpydError::InvalidArgument(
                    "replicated writes cannot change node-local consensus metadata".to_owned(),
                ));
            }
            return replication
                .commit(operations, crate::replication::expected_term(&self.inner))
                .inspect(|_| {
                    self.replication_write_epoch.fetch_add(1, Ordering::AcqRel);
                })
                .inspect_err(|_| {
                    self.replication_fault_epoch.fetch_add(1, Ordering::AcqRel);
                })
                .map(|()| WriteCompletion::ready());
        }
        if self.replication_required.load(Ordering::Acquire) {
            return Err(SpydError::InvalidArgument(
                "this store requires its configured consensus node before accepting writes"
                    .to_owned(),
            ));
        }
        let lsn = self.inner.stage_batch(operations)?;
        Ok(WriteCompletion {
            pending: Some((self.inner.clone(), lsn)),
        })
    }

    /// Install a consensus writer for a permanently cluster-bound store.
    /// The binding is node-local and survives restart; opening the store
    /// without its consensus service never falls back to standalone writes.
    pub fn attach_replication(
        &self,
        binding: &[u8],
        replication: Arc<dyn crate::replication::StorageReplication>,
    ) -> SpydResult<()> {
        if binding.is_empty() || binding.len() > 128 {
            return Err(SpydError::InvalidArgument(
                "a cluster binding must contain 1..=128 bytes".to_owned(),
            ));
        }
        let _apply = self.inner.replica_apply_lock.lock();
        let mut installed = self.replication.write();
        if installed.is_some() {
            return Err(SpydError::InvalidArgument(
                "a consensus writer is already attached".to_owned(),
            ));
        }
        if !self.inner.wal()?.synchronous_durability() {
            return Err(SpydError::InvalidArgument(
                "consensus requires synchronous or group-commit WAL durability".to_owned(),
            ));
        }
        if let Some(stored) = self.get(crate::replication::BINDING_KEY)? {
            if stored != binding {
                return Err(SpydError::InvalidArgument(
                    "the cluster binding does not match this store".to_owned(),
                ));
            }
        } else {
            self.replication_required.store(true, Ordering::Release);
            self.inner.apply_batch(&[BatchOperation::Put {
                key: crate::replication::BINDING_KEY.to_vec(),
                value: binding.to_vec(),
            }])?;
        }
        self.replication_required.store(true, Ordering::Release);
        *installed = Some(replication);
        Ok(())
    }

    /// Copy the application state of this replicated store into a new
    /// standalone store opened with `destination`, and return it with the
    /// consensus index the copy is consistent at.
    ///
    /// Committed entries are not applied while the copy runs, so it is the
    /// state at exactly one applied index. The node-local consensus namespace
    /// (log, hard state, applied index, cluster binding) is left out, so the
    /// copy opens without a consensus service, as a backup must. Keys are
    /// streamed in bounded batches; the image is never held in memory whole.
    pub fn export_application(&self, destination: &SpydConfig) -> SpydResult<(StorageEngine, u64)> {
        let _apply = self.inner.replica_apply_lock.lock();
        let applied = crate::replication::decode_index(
            self.inner.replica_get(crate::replication::APPLIED_KEY)?,
        )?;
        let target = StorageEngine::open(destination)?;
        if target.replication_required() || target.get(crate::replication::APPLIED_KEY)?.is_some() {
            return Err(SpydError::InvalidArgument(
                "an export needs a new, empty destination store".to_owned(),
            ));
        }
        let budget = MAX_BATCH_PAYLOAD / 2;
        let mut operations = Vec::new();
        let mut bytes = 4usize;
        let mut start = Vec::new();
        loop {
            let batch = self.inner.replica_scan_batch(&start, None, 256)?;
            for (key, value) in batch.entries {
                if key.first() == Some(&crate::replication::LOCAL_NAMESPACE) {
                    continue;
                }
                let operation = BatchOperation::Put { key, value };
                let size = operation.encoded_len();
                if bytes + size > budget && !operations.is_empty() {
                    target.write_batch(&operations)?;
                    operations.clear();
                    bytes = 4;
                }
                bytes += size;
                operations.push(operation);
            }
            match batch.resume {
                Some(resume) => start = resume,
                None => break,
            }
        }
        if !operations.is_empty() {
            target.write_batch(&operations)?;
        }
        target.flush()?;
        target.sync()?;
        Ok((target, applied))
    }

    /// Trusted state-machine/persistence capability. It bypasses proposal
    /// submission, but applies only committed entries with an atomic index.
    pub fn replica_apply_handle(&self) -> SpydResult<crate::replication::ReplicaApply> {
        if !self.inner.wal()?.synchronous_durability() {
            return Err(SpydError::InvalidArgument(
                "consensus requires a durable WAL".to_owned(),
            ));
        }
        Ok(crate::replication::ReplicaApply {
            inner: Arc::clone(&self.inner),
        })
    }

    /// Incrementally apply archived WAL records in `(from_lsn_exclusive, target_lsn]`
    /// to this live engine without rebuilding the store from a base backup.
    ///
    /// Returns [`WalReplayOutcome::GapExceeded`] without mutating the store if
    /// the archive no longer retains `from_lsn_exclusive + 1`.
    pub fn apply_wal_archive_range(
        &self,
        wal_archive: &Path,
        from_lsn_exclusive: LogSequenceNumber,
        target_lsn: LogSequenceNumber,
    ) -> SpydResult<WalReplayOutcome> {
        self.inner.ensure_serviceable()?;
        // Ensure this engine is writable before inspecting the archive.
        let _ = self.inner.wal()?;
        if target_lsn <= from_lsn_exclusive {
            return Ok(WalReplayOutcome::Applied {
                records_applied: 0,
                last_lsn: from_lsn_exclusive,
            });
        }
        let expected_start = from_lsn_exclusive.saturating_add(1);
        let reader = WalReader::open_with_cipher(wal_archive, self.inner.cipher.clone())?;
        let earliest = reader.first_lsn()?;
        match earliest {
            None => {
                return Ok(WalReplayOutcome::GapExceeded {
                    expected_lsn: expected_start,
                    earliest_available_lsn: None,
                });
            }
            Some(first) if first > expected_start => {
                return Ok(WalReplayOutcome::GapExceeded {
                    expected_lsn: expected_start,
                    earliest_available_lsn: Some(first),
                });
            }
            Some(_) => {}
        }

        // Pass 1: validate the entire requested range in O(delta segments)
        // before mutating the live store, so a torn tail or incomplete archive
        // never leaves partially applied mutations behind.
        let validation = reader.replay_range(expected_start, Some(target_lsn), |_| Ok(()))?;
        if validation.truncated_tail || validation.last_lsn < target_lsn {
            return Err(SpydError::Internal(format!(
                "the WAL archive ended at LSN {} before the requested target {target_lsn}",
                validation.last_lsn
            )));
        }
        if validation.records_replayed == 0 {
            return Ok(WalReplayOutcome::Applied {
                records_applied: 0,
                last_lsn: from_lsn_exclusive,
            });
        }

        // Pass 2: apply the verified delta in bounded batches under
        // `replica_apply_lock` so normal catch-ups commit in a single atomic
        // `apply_batch` rather than one WAL sync per record.
        const APPLY_CHUNK_OPS: usize = 4_096;
        let _apply = self.inner.replica_apply_lock.lock();
        let mut pending: Vec<BatchOperation> = Vec::new();
        let summary = reader.replay_range(expected_start, Some(target_lsn), |frame| {
            record_to_batch_ops(&frame.record, &mut pending);
            if pending.len() >= APPLY_CHUNK_OPS {
                self.inner.apply_batch(&pending)?;
                pending.clear();
            }
            Ok(())
        })?;
        if !pending.is_empty() {
            self.inner.apply_batch(&pending)?;
        }
        if summary.truncated_tail || summary.last_lsn < target_lsn {
            return Err(SpydError::Internal(format!(
                "the WAL archive ended at LSN {} before the requested target {target_lsn}",
                summary.last_lsn
            )));
        }
        Ok(WalReplayOutcome::Applied {
            records_applied: summary.records_replayed,
            last_lsn: summary.last_lsn,
        })
    }

    /// Read serialized, CRC32C-tagged WAL frames strictly above
    /// `from_lsn_exclusive`, bounded by `max_frames` and `max_bytes`.
    pub fn read_wal_frames(
        &self,
        wal_dir: &Path,
        from_lsn_exclusive: LogSequenceNumber,
        max_frames: usize,
        max_bytes: usize,
    ) -> SpydResult<WalStreamBatch> {
        let _ = self.sync();
        let primary_head_lsn = self.stats().last_lsn;
        let cap_frames = max_frames.clamp(1, 4_096);
        let cap_bytes = max_bytes.clamp(4_096, 16 * 1024 * 1024);
        let reader = WalReader::open_with_cipher(wal_dir, self.inner.cipher.clone())?;
        let expected_start = from_lsn_exclusive.saturating_add(1);
        match reader.first_lsn()? {
            None => {
                return Ok(WalStreamBatch {
                    primary_head_lsn,
                    first_lsn: 0,
                    last_lsn: from_lsn_exclusive,
                    gap_exceeded: false,
                    frames: Vec::new(),
                });
            }
            Some(first) if first > expected_start => {
                return Ok(WalStreamBatch {
                    primary_head_lsn,
                    first_lsn: first,
                    last_lsn: from_lsn_exclusive,
                    gap_exceeded: true,
                    frames: Vec::new(),
                });
            }
            Some(_) => {}
        }
        if primary_head_lsn > 0 && from_lsn_exclusive >= primary_head_lsn {
            return Ok(WalStreamBatch {
                primary_head_lsn,
                first_lsn: 0,
                last_lsn: from_lsn_exclusive,
                gap_exceeded: false,
                frames: Vec::new(),
            });
        }
        let target_limit = from_lsn_exclusive.saturating_add(cap_frames as u64);
        let mut frames = Vec::new();
        let mut total_bytes = 0usize;
        let mut byte_capped = false;
        let _ = reader.replay_range(expected_start, Some(target_limit), |frame| {
            if byte_capped || frames.len() >= cap_frames {
                return Ok(());
            }
            let record_bytes = frame.record.encode(frame.lsn)?;
            if !frames.is_empty() && total_bytes.saturating_add(record_bytes.len()) > cap_bytes {
                byte_capped = true;
                return Ok(());
            }
            total_bytes = total_bytes.saturating_add(record_bytes.len());
            let crc32c = crc32c::crc32c(&record_bytes);
            frames.push(WalStreamFrame {
                lsn: frame.lsn,
                crc32c,
                record_bytes,
            });
            Ok(())
        })?;
        let first_lsn = frames.first().map_or(0, |f| f.lsn);
        let last_lsn = frames.last().map_or(from_lsn_exclusive, |f| f.lsn);
        Ok(WalStreamBatch {
            primary_head_lsn: primary_head_lsn.max(last_lsn),
            first_lsn,
            last_lsn,
            gap_exceeded: false,
            frames,
        })
    }

    /// Verify and atomically apply a contiguous batch of streamed WAL frames
    /// starting at `from_lsn_exclusive + 1`.
    pub fn apply_wal_frames(
        &self,
        from_lsn_exclusive: LogSequenceNumber,
        frames: &[WalStreamFrame],
    ) -> SpydResult<WalReplayOutcome> {
        self.inner.ensure_serviceable()?;
        let _ = self.inner.wal()?;
        if frames.is_empty() {
            return Ok(WalReplayOutcome::Applied {
                records_applied: 0,
                last_lsn: from_lsn_exclusive,
            });
        }
        let mut expected = from_lsn_exclusive.saturating_add(1);
        let mut decoded_records = Vec::with_capacity(frames.len());
        for frame in frames {
            let actual_crc = crc32c::crc32c(&frame.record_bytes);
            if actual_crc != frame.crc32c {
                return Err(SpydError::Corruption(format!(
                    "streamed WAL frame {} CRC mismatch: expected 0x{:08x}, got 0x{:08x}",
                    frame.lsn, frame.crc32c, actual_crc
                )));
            }
            let decoded = crate::wal::decode_frame(&frame.record_bytes)?;
            if decoded.lsn != frame.lsn || decoded.lsn != expected {
                return Err(SpydError::Corruption(format!(
                    "streamed WAL LSN sequence mismatch: expected {expected}, got frame {} (decoded {})",
                    frame.lsn, decoded.lsn
                )));
            }
            decoded_records.push(decoded);
            expected = expected.saturating_add(1);
        }

        const APPLY_CHUNK_OPS: usize = 4_096;
        let _apply = self.inner.replica_apply_lock.lock();
        let mut pending = Vec::new();
        for decoded in &decoded_records {
            let start_idx = pending.len();
            record_to_batch_ops(&decoded.record, &mut pending);
            // Preserve standby-local Raft metadata and local split-brain fencing state.
            let mut idx = start_idx;
            while idx < pending.len() {
                let k = pending[idx].key();
                if k.first() == Some(&crate::replication::LOCAL_NAMESPACE) || k == [0x04, 0x05] {
                    pending.remove(idx);
                } else {
                    idx += 1;
                }
            }
            if pending.len() >= APPLY_CHUNK_OPS {
                self.inner.apply_batch(&pending)?;
                pending.clear();
            }
        }
        if !pending.is_empty() {
            self.inner.apply_batch(&pending)?;
        }
        let last_lsn = frames.last().expect("non-empty verified above").lsn;
        Ok(WalReplayOutcome::Applied {
            records_applied: frames.len() as u64,
            last_lsn,
        })
    }

    /// Whether normal access requires the consensus service, including after
    /// restart before attachment.
    pub fn replication_required(&self) -> bool {
        self.replication_required.load(Ordering::Acquire)
    }

    /// Changes after a failed consensus write. Query layers must synchronize
    /// durable state after a possibly ambiguous commit before planning again.
    pub fn replication_fault_epoch(&self) -> u64 {
        self.replication_fault_epoch.load(Ordering::Acquire)
    }

    /// Successful physical consensus writes, used to retain outcome ambiguity
    /// when a later completion barrier or multi-step operation fails.
    pub fn replication_write_epoch(&self) -> u64 {
        self.replication_write_epoch.load(Ordering::Acquire)
    }

    pub fn replication_term_scope(&self, term: u64) -> crate::replication::ReplicationTermScope {
        crate::replication::ReplicationTermScope::enter(&self.inner, term)
    }

    /// Complete a quorum read barrier. Zero denotes a standalone engine;
    /// cluster callers receive the leadership term or an explicit refusal.
    pub fn replication_read_barrier(&self) -> SpydResult<u64> {
        if let Some(replication) = self.replication.read().clone() {
            return replication.read_barrier();
        }
        if self.replication_required.load(Ordering::Acquire) {
            return Err(SpydError::Replication {
                message: "the consensus service is not attached".to_owned(),
                outcome_unknown: false,
            });
        }
        Ok(0)
    }

    /// Look up the value stored under `key`.
    ///
    /// The memtable is consulted before the row store, so a write that has
    /// not been flushed yet is still visible to its own reader.
    pub fn get(&self, key: &[u8]) -> SpydResult<Option<Vec<u8>>> {
        self.inner.ensure_readable()?;
        if let Some(value) = self.inner.memtables.get(key) {
            return Ok(payload_of(&value).map(|payload| payload.to_vec()));
        }

        self.inner.tree.get(key)
    }

    /// Whether a value is stored under `key`.
    pub fn contains_key(&self, key: &[u8]) -> SpydResult<bool> {
        Ok(self.get(key)?.is_some())
    }

    /// Read the values under `keys`, in the order the keys are given.
    ///
    /// A reader that resolves many keys at once — an index scan resolving its
    /// entries to rows — pays a `get` for each, and each `get` fetches a page
    /// from the buffer pool and copies the payload out of it. This orders the
    /// keys once and walks the leaves in key order instead, so a run of keys
    /// that share a leaf is fetched from the pool once. The answer is exactly
    /// what a `get` per key would return, in the order asked for: a key with
    /// no stored value reports `None`.
    pub fn get_many(&self, keys: &[Vec<u8>]) -> SpydResult<Vec<Option<Vec<u8>>>> {
        self.inner.ensure_readable()?;
        let mut answer: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
        // The order the caller asked in, by key, so the walk is in key order
        // and the caller's order is restored at the end.
        let mut order: Vec<usize> = (0..keys.len()).collect();
        order.sort_unstable_by(|left, right| keys[*left].cmp(&keys[*right]));
        let mut missing: Vec<usize> = Vec::new();
        for index in order {
            match self.inner.memtables.get(&keys[index]) {
                Some(value) => {
                    answer[index] = payload_of(&value).map(|payload| payload.to_vec());
                }
                None => missing.push(index),
            }
        }
        if !missing.is_empty() {
            let wanted: Vec<&[u8]> = missing
                .iter()
                .map(|index| keys[*index].as_slice())
                .collect();
            let found = self.inner.tree.get_many(&wanted)?;
            for (slot, value) in missing.into_iter().zip(found) {
                answer[slot] = value;
            }
        }
        Ok(answer)
    }

    /// Return the entries whose keys fall in `[start, end)` in key order.
    ///
    /// The result merges the memtable with the row store, so a key that was
    /// written or deleted after the last flush is reported with its newest
    /// value rather than the one that is still on disk.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> SpydResult<Vec<(Vec<u8>, Vec<u8>)>> {
        // Collected from bounded batches, so no lock is held across the whole
        // range and the tree is never copied out in one piece next to the
        // result. A caller that does not need the whole range at once should
        // use [`StorageEngine::range`], whose memory stays bounded.
        let mut merged = Vec::new();
        let mut next = Some(start.to_vec());
        while let Some(from) = next {
            let batch = self.scan_batch(&from, end, SCAN_COLLECT_BATCH)?;
            merged.extend(batch.entries);
            next = batch.resume;
        }
        Ok(merged)
    }

    /// Return at most `limit` entries whose keys fall in `[start, end)`, in
    /// key order, and where the next batch of the range starts.
    ///
    /// The memory of a call is bounded by its limit, whatever the size of the
    /// range, and no lock is held between calls, so a scan of any length
    /// neither grows with its result nor holds up writers and flushes. The
    /// next batch starts at the returned key, which lies after every key of
    /// this one; `None` means the range is exhausted. A batch may hold fewer
    /// entries than the limit, even none, while the range goes on: deleted
    /// keys that the batch stepped over still count against it.
    ///
    /// Every batch reads the store as it is when the batch runs. Keys come
    /// back in increasing order across batches, each at most once.
    pub fn scan_batch(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SpydResult<ScanBatch> {
        self.inner.ensure_readable()?;
        let limit = limit.max(1);
        if end.is_some_and(|end| end <= start) {
            return Ok(ScanBatch::default());
        }

        let (buffered, buffered_frontier) = self.inner.memtables.range_limited(start, end, limit);
        let (persisted, persisted_more) = self.inner.tree.scan_limited(start, end, limit)?;
        let persisted_frontier = if persisted_more {
            persisted.last().map(|(key, _)| key.clone())
        } else {
            None
        };

        // Both sources are complete up to their frontiers, so the merge is
        // exact up to the smaller one and stops there.
        let frontier = match (buffered_frontier, persisted_frontier) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let within = |key: &Vec<u8>| frontier.as_ref().is_none_or(|frontier| key <= frontier);

        let mut entries = Vec::with_capacity(limit.min(1024));
        let mut buffered = buffered
            .into_iter()
            .filter(|(key, _)| within(key))
            .peekable();
        let mut persisted = persisted
            .into_iter()
            .filter(|(key, _)| within(key))
            .peekable();
        loop {
            let order = match (buffered.peek(), persisted.peek()) {
                (None, None) => break,
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some((a, _)), Some((b, _))) => a.cmp(b),
            };
            // The memtable holds the newer version of a key that both hold.
            if order == std::cmp::Ordering::Equal {
                persisted.next();
            }
            let take_buffered = order != std::cmp::Ordering::Greater;
            let (key, value) = if take_buffered {
                let (key, value) = buffered.next().expect("peeked entry must exist");
                match value {
                    Some(value) => (key, value),
                    None => continue,
                }
            } else {
                persisted.next().expect("peeked entry must exist")
            };
            entries.push((key, value));
            if entries.len() == limit {
                let resume = successor(&entries[limit - 1].0);
                return Ok(ScanBatch {
                    entries,
                    resume: Some(resume),
                });
            }
        }

        Ok(ScanBatch {
            entries,
            resume: frontier.map(|frontier| successor(&frontier)),
        })
    }

    /// Return at most `limit` keys whose entries fall in `[start, end)`, in
    /// key order, and where the next batch starts. Payloads in the tree are
    /// not read or copied.
    pub fn scan_keys_batch(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SpydResult<ScanKeysBatch> {
        self.inner.ensure_readable()?;
        let limit = limit.max(1);
        if end.is_some_and(|end| end <= start) {
            return Ok(ScanKeysBatch::default());
        }

        let (buffered, buffered_frontier) = self.inner.memtables.range_limited(start, end, limit);
        let (persisted, persisted_more) = self.inner.tree.scan_keys_limited(start, end, limit)?;

        let persisted_frontier = if persisted_more {
            persisted.last().cloned()
        } else {
            None
        };
        let frontier = match (buffered_frontier, persisted_frontier) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let within = |key: &Vec<u8>| frontier.as_ref().is_none_or(|frontier| key <= frontier);

        let mut keys = Vec::with_capacity(limit.min(1024));
        let mut buffered = buffered
            .into_iter()
            .filter(|(key, _)| within(key))
            .peekable();
        let mut persisted = persisted.into_iter().filter(|key| within(key)).peekable();
        loop {
            let order = match (buffered.peek(), persisted.peek()) {
                (None, None) => break,
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some((a, _)), Some(b)) => a.cmp(b),
            };
            let mut take = None;
            match order {
                std::cmp::Ordering::Equal => {
                    let (key, value) = buffered.next().expect("peeked entry must exist");
                    persisted.next();
                    if value.is_some() {
                        take = Some(key);
                    }
                }
                std::cmp::Ordering::Less => {
                    let (key, value) = buffered.next().expect("peeked entry must exist");
                    if value.is_some() {
                        take = Some(key);
                    }
                }
                std::cmp::Ordering::Greater => {
                    take = persisted.next();
                }
            }
            if let Some(key) = take {
                keys.push(key);
                if keys.len() == limit {
                    let resume = successor(&keys[limit - 1]);
                    return Ok(ScanKeysBatch {
                        keys,
                        resume: Some(resume),
                    });
                }
            }
        }

        Ok(ScanKeysBatch {
            keys,
            resume: frontier.map(|frontier| successor(&frontier)),
        })
    }

    /// Iterate over the entries in `[start, end)` in key order, reading the
    /// store in batches of `batch_size` entries.
    ///
    /// The iterator holds one batch at a time, so its memory is bounded by
    /// the batch size, and it reads nothing before it is advanced.
    pub fn range(&self, start: &[u8], end: Option<&[u8]>, batch_size: usize) -> RangeIter<'_> {
        RangeIter {
            engine: self,
            next: Some(start.to_vec()),
            end: end.map(<[u8]>::to_vec),
            batch_size: batch_size.max(1),
            buffered: std::collections::VecDeque::new(),
        }
    }

    /// Number of entries visible to a reader.
    ///
    /// The count requires a full traversal of the store and is therefore
    /// intended for verification rather than for the hot path.
    pub fn count(&self) -> SpydResult<u64> {
        // Keys only, in bounded batches: no value is read or copied, and
        // memory does not grow with the store.
        let mut count = 0u64;
        let mut next = Some(Vec::new());
        while let Some(from) = next {
            let batch = self.scan_keys_batch(&from, None, SCAN_COLLECT_BATCH)?;
            count += batch.keys.len() as u64;
            next = batch.resume;
        }
        Ok(count)
    }

    /// Move every buffered write into the row store and make it durable.
    ///
    /// A flush that fails takes the engine out of service, exactly like a
    /// failure of the background flusher. The log and the row store can no
    /// longer be shown to agree, and accepting further writes would
    /// acknowledge work that no flush may ever be able to apply.
    ///
    /// A flush of an engine that is closed or out of service is refused.
    pub fn flush(&self) -> SpydResult<()> {
        self.inner.ensure_serviceable()?;
        self.inner.flush_once(true).inspect_err(|error| {
            self.inner.record_failure(error);
        })
    }

    /// Wait until every write accepted so far is durable in the log.
    ///
    /// The row store needs nothing here: it only changes through a committed
    /// checkpoint, and every write behind the last checkpoint is in the log.
    pub fn sync(&self) -> SpydResult<()> {
        // A store that is opened for reading holds no log, and it has nothing
        // to make durable: it never wrote anything.
        match &self.inner.wal {
            Some(wal) => wal.sync(),
            None => Ok(()),
        }
    }

    /// Flush every buffered write, stop the background flusher, and close the
    /// log.
    ///
    /// Closing an engine that is closed already does nothing. The method is
    /// idempotent because the drop of the engine closes it a second time, and
    /// a second flush would fail against a log that is closed already.
    pub fn close(&mut self) -> SpydResult<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;

        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.flush_signal.notify_all();
        self.inner.wake_stalled_writers();

        if let Some(flusher) = self.flusher.take() {
            flusher.join().map_err(|_| {
                SpydError::Internal("the background flusher thread panicked".to_owned())
            })?;
        }

        // A store that is opened for reading holds no log and has nothing to
        // flush.
        if self.inner.wal.is_none() {
            return Ok(());
        }

        self.inner.flush_once(true)?;
        self.inner.wal()?.close()
    }

    /// Outcome of the recovery pass that ran when the store was opened.
    pub fn recovery(&self) -> RecoveryReport {
        self.recovery
    }

    /// Retire old storage keys after proving no ciphertext needs them.
    ///
    /// The check scans every page and every WAL record with an active-only
    /// cipher, and refuses if the staging area is not empty. A single old
    /// ciphertext keeps the old keys in place. The caller still has to remove
    /// the key files from `storage.encryption_old_key_paths` after this
    /// returns.
    pub fn retire_old_storage_keys(&self) -> SpydResult<usize> {
        if self.read_only {
            return Err(SpydError::Storage(
                spyd_core::error::StorageError::StoreIsReadOnly,
            ));
        }
        self.inner.ensure_serviceable()?;
        self.flush()?;

        let _flush_guard = self.inner.flush_lock.lock();
        let _write_guard = self.inner.write_lock.lock();

        let cipher = self.inner.cipher.as_ref().ok_or_else(|| {
            SpydError::Internal("storage encryption is not configured".to_owned())
        })?;

        let page_cipher = Arc::new(cipher.active_only());
        let pages = self.inner.pool.allocated_pages();
        let region = MmapRegion::open_read_only_with_cipher(
            self.inner.pool.region().path(),
            Some(page_cipher),
        )?;
        for page_id in 0..pages {
            region.read_page(page_id)?;
        }

        let wal_directory = self.inner.wal()?.directory().to_path_buf();
        let wal_cipher = Arc::new(cipher.active_only());
        let reader = WalReader::open_with_cipher(&wal_directory, Some(wal_cipher))?;
        reader.verify_cipher()?;

        if let Some(staging) = &self.inner.staging
            && !staging.is_empty()?
        {
            return Err(SpydError::Internal(
                "the staging area still holds ciphertext; checkpoint it before retiring keys"
                    .to_owned(),
            ));
        }

        Ok(cipher.retire_old_keys())
    }

    /// The directory that holds this store.
    pub fn data_directory(&self) -> &Path {
        &self.inner.data_directory
    }

    /// Rebuild every logical key into a new store directory.
    ///
    /// This is a logical copy for moving an unencrypted v2 store to a new
    /// storage key or rebuilding a store from its current key-value set. The
    /// source is read through its normal snapshot path; the destination is a
    /// fresh v2 store, so no source page layout is reused.
    ///
    /// The destination must be new or empty. It is not swapped into place
    /// automatically: the caller checks it and moves it after closing both
    /// stores. The log is not copied, because every key is applied through the
    /// destination's write path.
    pub fn rebuild_into(&self, destination: &Path, config: &SpydConfig) -> SpydResult<u64> {
        if config.storage.data_dir != destination {
            return Err(SpydError::InvalidArgument(
                "the destination configuration must name the destination directory".to_owned(),
            ));
        }
        if destination.exists() {
            let mut entries = std::fs::read_dir(destination)?;
            if entries.next().is_some() {
                return Err(SpydError::InvalidArgument(format!(
                    "the rebuild destination {} is not empty",
                    destination.display()
                )));
            }
        }
        if destination.starts_with(self.data_directory())
            || self.data_directory().starts_with(destination)
        {
            return Err(SpydError::InvalidArgument(
                "the rebuild destination cannot contain or be inside the source".to_owned(),
            ));
        }

        let mut destination_engine = StorageEngine::open(config)?;
        let mut copied = 0u64;
        let mut resume: Option<Vec<u8>> = None;
        loop {
            let batch = self.scan_batch(resume.as_deref().unwrap_or(b""), None, 128)?;
            if batch.entries.is_empty() {
                match batch.resume {
                    Some(next) => {
                        resume = Some(next);
                        continue;
                    }
                    None => break,
                }
            }
            for (key, value) in &batch.entries {
                destination_engine.put(key, value)?;
                copied += 1;
            }
            match batch.resume {
                Some(next) => resume = Some(next),
                None => break,
            }
        }
        destination_engine.flush()?;
        destination_engine.close()?;
        Ok(copied)
    }

    /// Rotate to the key stored in `path`.
    pub fn rotate_storage_key_from_file(&self, path: &Path) -> SpydResult<u64> {
        let cipher = StorageCipher::load(path)?;
        self.rotate_storage_key(cipher.active_key())
    }

    /// Rotate from a regular file below a server-managed key directory.
    pub fn rotate_storage_key_from_regular_file(&self, path: &Path) -> SpydResult<u64> {
        let file = crate::security::open_regular_file(path)?;
        let key = crate::encryption::read_key_from_file(file, path)?;
        self.rotate_storage_key(key)
    }

    /// Remove the closed log after a full checkpoint.
    ///
    /// This is deliberately callable only after [`StorageEngine::close`] has
    /// flushed every memtable and checkpointed the metadata. The log is then
    /// redundant and can be discarded before reopening the store with a
    /// rotated key. A store that was not closed cleanly keeps its log.
    pub fn purge_closed_wal(&mut self) -> SpydResult<()> {
        if !self.closed {
            return Err(SpydError::Internal(
                "the log can only be purged after the engine has been closed".to_owned(),
            ));
        }
        let directory = self.inner.wal()?.directory().to_path_buf();
        if !directory.exists() {
            return Ok(());
        }
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                std::fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }

    /// Re-encrypt every page with the new active storage key.
    ///
    /// The caller must persist the new key file and keep the previous active
    /// key in `storage.encryption_old_key_paths` until every page and log
    /// segment has been rewritten. The pass is crash-safe: pages are rewritten
    /// through the double-write staging area in bounded batches, and a crash
    /// leaves a readable mixture of old and new ciphertext because both keys
    /// are retained in the key set.
    ///
    /// The log is not rewritten. New log records use the new key immediately,
    /// while old segments remain readable through the retained keys.
    pub fn rotate_storage_key(&self, new_key: [u8; 32]) -> SpydResult<u64> {
        if self.read_only {
            return Err(SpydError::Storage(
                spyd_core::error::StorageError::StoreIsReadOnly,
            ));
        }
        self.inner.ensure_serviceable()?;
        self.flush()?;

        // Stop writers and checkpoints for the pass. The flush lock also
        // keeps the background flusher from checkpointing a page while it is
        // being rewritten.
        let _flush_guard = self.inner.flush_lock.lock();
        let _write_guard = self.inner.write_lock.lock();

        let cipher = self.inner.cipher.as_ref().ok_or_else(|| {
            SpydError::Internal("storage encryption is not configured".to_owned())
        })?;
        let staging = self
            .inner
            .staging
            .as_ref()
            .ok_or_else(|| SpydError::Internal("the store has no staging area".to_owned()))?;
        let region = self.inner.pool.region();

        cipher.rotate(new_key);

        let pages = self.inner.pool.allocated_pages();
        let mut batch = Vec::with_capacity(128);
        let mut rewritten = 0u64;
        for page_id in 0..pages {
            batch.push(region.read_page(page_id)?);
            if batch.len() == 128 || page_id + 1 == pages {
                staging.checkpoint(region, &batch)?;
                rewritten += batch.len() as u64;
                batch.clear();
            }
        }

        Ok(rewritten)
    }

    /// The bounded per-page access history maintained by the buffer pool.
    pub fn access_stats(&self) -> Vec<crate::access::PageAccess> {
        self.inner.pool.access_stats()
    }

    /// WAL groups synchronized since the writer opened.
    pub fn durable_wal_groups(&self) -> u64 {
        self.inner
            .wal
            .as_ref()
            .map_or(0, |wal| wal.durable_groups())
    }

    /// Snapshot of the engine counters.
    pub fn stats(&self) -> EngineStats {
        let pool_stats = self.inner.pool.stats();

        EngineStats {
            pool_hits: pool_stats.hits,
            pool_misses: pool_stats.misses,
            resident_pages: pool_stats.resident_pages,
            flushed_pages: pool_stats.flushed_pages,
            allocated_pages: self.inner.pool.allocated_pages(),
            free_pages: self.inner.tree.free_list().count,
            memtable_bytes: self.inner.memtables.arena_bytes(),
            immutable_memtables: self.inner.memtables.immutable_count(),
            // A store that is opened for reading holds no log, so the sequence
            // number it reports is the one of its last checkpoint.
            last_lsn: self
                .inner
                .wal
                .as_ref()
                .map(|wal| wal.last_lsn())
                .unwrap_or_else(|| self.inner.meta.lock().last_lsn),
            wal_segments: self
                .inner
                .wal
                .as_ref()
                .and_then(|wal| wal.segment_count().ok())
                .unwrap_or(0),
            store_bytes: self.inner.pool.allocated_pages() * PAGE_SIZE as u64,
            store_file_bytes: self.inner.pool.region().size_bytes() as u64,
            wal_bytes: self
                .inner
                .wal
                .as_ref()
                .map(|wal| wal.size_bytes())
                .unwrap_or(0),
            staging_bytes: self.inner.staging_bytes(),
            free_bytes: filesystem_free_bytes(&self.inner.data_directory)
                .ok()
                .flatten()
                .unwrap_or(0),
        }
    }

    /// Description of the failure that took the engine out of service.
    pub fn failure(&self) -> Option<String> {
        self.inner.failure.lock().clone()
    }

    /// Whether the store was opened for reading only.
    ///
    /// A store that is opened for reading serves the reads of the row store
    /// and refuses every write.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Whether the engine is still able to serve writes.
    pub fn is_serviceable(&self) -> bool {
        !self.inner.failed.load(Ordering::Acquire)
    }
}

impl Drop for StorageEngine {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// One batch of a bounded scan, see [`StorageEngine::scan_batch`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanBatch {
    /// The entries of the batch, in key order.
    pub entries: Vec<(Vec<u8>, Vec<u8>)>,
    /// Where the next batch starts, or `None` when the range is exhausted.
    pub resume: Option<Vec<u8>>,
}

/// One batch of a key-only bounded scan, see
/// [`StorageEngine::scan_keys_batch`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanKeysBatch {
    /// The keys of the batch, in key order.
    pub keys: Vec<Vec<u8>>,
    /// Where the next batch starts, or `None` when the range is exhausted.
    pub resume: Option<Vec<u8>>,
}

/// Batch size that [`StorageEngine::scan`] and [`StorageEngine::count`] read
/// with: large enough to amortise a descent, small enough to bound memory and
/// lock hold time.
const SCAN_COLLECT_BATCH: usize = 1_024;

/// The smallest key that sorts after `key`.
fn successor(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    next
}

/// An iterator over a range of the store, see [`StorageEngine::range`].
pub struct RangeIter<'engine> {
    engine: &'engine StorageEngine,
    next: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    batch_size: usize,
    buffered: std::collections::VecDeque<(Vec<u8>, Vec<u8>)>,
}

impl Iterator for RangeIter<'_> {
    type Item = SpydResult<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(entry) = self.buffered.pop_front() {
                return Some(Ok(entry));
            }
            let start = self.next.take()?;
            match self
                .engine
                .scan_batch(&start, self.end.as_deref(), self.batch_size)
            {
                Ok(batch) => {
                    self.next = batch.resume;
                    self.buffered.extend(batch.entries);
                }
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

/// Run the background flusher until the engine is shut down.
fn flusher_loop(inner: Arc<EngineInner>) {
    // A panic in the flusher would end the thread without the engine noticing.
    // The engine would go on accepting writes that the row store never
    // receives, and every writer would wait for a flusher that is gone. The
    // panic is caught here and the engine is taken out of service, so that the
    // failure is reported instead of stalling the writers.
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe({
        let inner = Arc::clone(&inner);
        move || flusher_run(inner)
    }));

    inner.flusher_alive.store(false, Ordering::Release);

    if let Err(payload) = outcome {
        let detail = payload
            .downcast_ref::<&str>()
            .map(|message| (*message).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "the thread was stopped".to_owned());
        log::error!("the background flusher thread panicked: {detail}");
        inner.record_failure(&SpydError::Internal(format!(
            "the background flusher thread panicked: {detail}"
        )));
    }
}

/// The work of the background flusher.
fn flusher_run(inner: Arc<EngineInner>) {
    loop {
        {
            let mut guard = inner.flush_gate.lock();
            inner.flush_signal.wait_for(&mut guard, FLUSH_POLL_INTERVAL);
        }

        if inner.shutdown.load(Ordering::Acquire) {
            break;
        }

        // The writers freeze a memtable that outgrew its budget, so the
        // flusher only drains the memtables that are frozen already. A
        // memtable that filled up while no writer came along is frozen here,
        // and so is every memtable once the log holds more segments than the
        // configuration allows: the segments can only be released after a
        // checkpoint covers them, and the log bounds both the space on the disk
        // and the time that a recovery needs.
        //
        // The flusher freezes only while the queue has room, as a writer
        // does, so the bound on the frozen memtables holds for the flusher as
        // well: a memtable that waits is drained first, and the full one is
        // frozen on the next round.
        let log_too_long = inner
            .wal
            .as_ref()
            .map(|wal| wal.segment_count_estimate() > inner.max_segments)
            .unwrap_or(false);
        let room = inner.memtables.immutable_count() < inner.max_immutable;
        let freeze_full = room && (inner.memtables.should_freeze() || log_too_long);
        if inner.memtables.immutable_count() == 0 && !freeze_full {
            continue;
        }

        #[cfg(test)]
        if PANIC_FLUSHER.load(Ordering::Acquire)
            && PANIC_TARGET.load(Ordering::Acquire) == Arc::as_ptr(&inner) as usize
        {
            PANIC_FLUSHER.store(false, Ordering::Release);
            panic!("the background flusher was told to panic by a test");
        }

        if let Err(error) = inner.flush_once(freeze_full) {
            inner.record_failure(&error);
            break;
        }
    }
}

/// Set by a test to make the background flusher panic.
///
/// The panic has to happen inside the thread that flushes, because that is the
/// thread whose death the engine has to notice. The test uses it to exercise
/// the way the engine reports a flusher that is gone.
#[cfg(test)]
pub(crate) static PANIC_FLUSHER: AtomicBool = AtomicBool::new(false);

/// The one engine whose flusher the panic test may target. A process-global
/// boolean alone would let a parallel test's flusher consume the fault.
#[cfg(test)]
static PANIC_TARGET: AtomicUsize = AtomicUsize::new(0);

/// Load the metadata page of an existing store, or create a new store.
///
/// A store is created only when nothing of a store exists yet: every page of
/// the data file is blank and the log holds no record. That is what a new
/// directory holds, and what an initialisation leaves behind when it is
/// interrupted, because nothing can be written before the initialisation has
/// committed its first checkpoint. A blank metadata page in a store that holds
/// anything else is damage, and creating a new store over it would discard
/// every page and every record that the store still holds.
fn load_or_create_meta(
    region: &MmapRegion,
    pool: &Arc<BufferPool>,
    log_has_records: bool,
) -> SpydResult<(MetaPage, bool)> {
    let blank =
        |page_id| region.with_page_bytes(page_id, |bytes| bytes.iter().all(|&byte| byte == 0));

    if blank(META_PAGE_ID)? {
        let mut written = log_has_records;
        for page_id in 1..region.page_count() as u64 {
            if written {
                break;
            }
            written = !blank(page_id)?;
        }
        if written {
            return Err(SpydError::Corruption(
                "the metadata page of the store is blank, but the store holds pages or log \
                 records; refusing to create a new store over them"
                    .to_owned(),
            ));
        }

        // The pages that an interrupted initialisation allocated are blank, so
        // they are discarded and the store starts from a clean root.
        region.truncate(PAGE_SIZE)?;

        let root = pool.allocate_page(PageType::Leaf)?;
        let root_page_id = root.page_id();
        drop(root);

        // The root and the metadata that names it reach the store as one
        // checkpoint, so a crash cannot leave a metadata page that claims a
        // root the store does not hold.
        let meta = MetaPage::new(root_page_id);
        pool.checkpoint(&[meta.encode()])?;
        pool.restore_page_id_counter(meta.page_count)?;

        return Ok((meta, true));
    }

    let page = read_meta_page(region, None)?;
    let meta = MetaPage::decode(&page)?;
    meta.validate(region.size_bytes() as u64)?;
    pool.restore_page_id_counter(meta.page_count)?;

    Ok((meta, false))
}

/// The metadata page of the store.
///
/// The metadata is part of every checkpoint, so a checkpoint that the store
/// has not received yet holds the newer metadata. The reader of such a store
/// takes it from the checkpoint, so that it never shows a store that is older
/// than the newest complete image of it.
fn read_meta_page(region: &MmapRegion, overlay: Option<&StagedCheckpoint>) -> SpydResult<Page> {
    if let Some(overlay) = overlay
        && let Some(staged) = overlay.page(META_PAGE_ID)?
    {
        // The metadata page is part of every checkpoint, so it is ordered the
        // same way as every other page: the copy with the higher version is
        // the newer one. A store that has received a later checkpoint, or the
        // copy of this one, keeps its own metadata instead of being rolled
        // back to an older root and free list.
        return match region.read_page(META_PAGE_ID) {
            Ok(stored) if stored.version() >= staged.version() => Ok(stored),
            _ => Ok(staged),
        };
    }
    region.read_page(META_PAGE_ID)
}

/// The number of writes of a record that may need a page of their own.
///
/// A write that adds a row may land in a leaf that is full and has to be
/// split, so it may need a page of its own. A write that removes a row never
/// does: it may even release a page, which the free list then holds.
fn writes_of(record: &Record) -> u64 {
    match record {
        Record::Batch { operations } => operations
            .iter()
            .filter(|operation| matches!(operation, BatchOperation::Put { .. }))
            .count() as u64,
        Record::Put { .. } | Record::Insert { .. } | Record::Update { .. } => 1,
        _ => 0,
    }
}

/// The free space of the filesystem that holds `directory`, in bytes.
///
/// The store has to know how much room the filesystem has, because the log,
/// the staging area and the store itself all live on it. A filesystem that
/// cannot be asked is reported as having no known limit, so that a store that
/// runs on one is not refused for a space it cannot measure.
#[cfg(unix)]
fn filesystem_free_bytes(directory: &Path) -> SpydResult<Option<u64>> {
    use std::os::unix::ffi::OsStrExt;

    let path = std::ffi::CString::new(directory.as_os_str().as_bytes())
        .map_err(|_| SpydError::Internal("the path of the store holds a null byte".to_owned()))?;

    // SAFETY: the statistics are written by the call, and the path is a valid
    // null terminated string that outlives the call. `statvfs` fills the
    // structure it is given, and the structure outlives the call.
    let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(path.as_ptr(), &mut stats) } != 0 {
        return Ok(None);
    }

    // The blocks that are left for an unprivileged user are the ones that the
    // engine can use. The blocks that are reserved for the root are not.
    let block = stats.f_bsize as u64;
    Ok(Some((stats.f_bavail as u64).saturating_mul(block)))
}

/// The free space of the volume that holds `directory`, in bytes.
///
/// Windows answers the same question through `GetDiskFreeSpaceExW`. Reporting
/// "unknown" here, as an earlier build did, silently disabled the reserve on
/// the platform where an operator is most likely to set one: `ensure_serviceable`
/// only refuses a write when the free space is *known* to be below the reserve,
/// so an unknown answer is an unenforced one.
#[cfg(windows)]
fn filesystem_free_bytes(directory: &Path) -> SpydResult<Option<u64>> {
    use std::os::windows::ffi::OsStrExt;

    // The API wants a null terminated UTF-16 path. Lossily widening is correct
    // here: a path that cannot be represented is one the API cannot open either,
    // and it answers with an error rather than a wrong number.
    let mut wide: Vec<u16> = directory.as_os_str().encode_wide().collect();
    wide.push(0);

    // SAFETY: `wide` is a null terminated UTF-16 buffer that outlives the call,
    // and the two out-parameters are valid for writes. The call only reads the
    // path and writes the two counters.
    let mut available: u64 = 0;
    let called = unsafe {
        windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW(
            wide.as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut available,
        )
    };
    if called == 0 {
        return Ok(None);
    }
    Ok(Some(available))
}

/// A filesystem whose free space this build cannot ask about.
///
/// A platform without either `statvfs` or `GetDiskFreeSpaceExW` reports an
/// unknown free space rather than a number that it cannot justify. The reserve
/// is then not enforced, which is what a filesystem that cannot be measured
/// allows.
#[cfg(not(any(unix, windows)))]
fn filesystem_free_bytes(_directory: &Path) -> SpydResult<Option<u64>> {
    Ok(None)
}

/// Outcome of incrementally applying an archived WAL range to a live engine.
fn record_to_batch_ops(record: &Record, out: &mut Vec<BatchOperation>) {
    match record {
        Record::Put { key, value }
        | Record::Insert { key, value }
        | Record::Update { key, value } => {
            out.push(BatchOperation::Put {
                key: key.clone(),
                value: value.clone(),
            });
        }
        Record::Delete { key } => {
            out.push(BatchOperation::Delete { key: key.clone() });
        }
        Record::Batch { operations } => {
            out.extend(operations.iter().cloned());
        }
        Record::Checkpoint { .. }
        | Record::TransactionBegin { .. }
        | Record::TransactionCommit { .. }
        | Record::TransactionAbort { .. }
        | Record::SchemaChange { .. } => {}
    }
}

/// One serialized, CRC32C-verified WAL frame transferred during live network streaming.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalStreamFrame {
    pub lsn: LogSequenceNumber,
    pub crc32c: u32,
    pub record_bytes: Vec<u8>,
}

/// A contiguous batch of streamed WAL frames together with the primary's head LSN.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalStreamBatch {
    pub primary_head_lsn: LogSequenceNumber,
    pub first_lsn: LogSequenceNumber,
    pub last_lsn: LogSequenceNumber,
    pub gap_exceeded: bool,
    pub frames: Vec<WalStreamFrame>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalReplayOutcome {
    /// Applied `records_applied` WAL records through `last_lsn`.
    Applied {
        records_applied: u64,
        last_lsn: LogSequenceNumber,
    },
    /// The archive does not cover `expected_lsn` (e.g. segments were pruned
    /// past retention), so a full base + WAL rebuild is required.
    GapExceeded {
        expected_lsn: LogSequenceNumber,
        earliest_available_lsn: Option<LogSequenceNumber>,
    },
}

/// The directory that holds the row store and the write-ahead log.
pub fn data_directory(config: &SpydConfig) -> PathBuf {
    config.storage.data_dir.clone()
}

/// The free space of the volume that holds `directory`, in bytes, when the
/// platform can report it.
pub fn available_filesystem_bytes(directory: &Path) -> SpydResult<Option<u64>> {
    filesystem_free_bytes(directory)
}

fn load_cipher(config: &SpydConfig) -> SpydResult<Option<Arc<StorageCipher>>> {
    match &config.storage.encryption_key_path {
        Some(path) => Ok(Some(Arc::new(StorageCipher::load_with_old(
            path,
            &config.storage.encryption_old_key_paths,
        )?))),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spyd_core::config::WalDurability;
    use tempfile::TempDir;

    #[test]
    fn a_flusher_that_panics_takes_the_engine_out_of_service() {
        let directory = TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = directory.path().to_path_buf();
        config.buffer_pool.pool_size_pages = 16;
        config.memtable.max_size_bytes = 16 * 1024;
        let engine = StorageEngine::open(&config).unwrap();

        // The flusher is told to panic while it flushes. Before the engine
        // noticed a flusher that died, it went on accepting writes that the
        // row store never received, and every writer that filled the memtable
        // waited for a flusher that was gone. Target this engine only: the
        // test must not trip a flusher in a parallel test.
        PANIC_TARGET.store(Arc::as_ptr(&engine.inner) as usize, Ordering::Release);
        PANIC_FLUSHER.store(true, Ordering::Release);

        let value = vec![0x5A; 256];
        let mut refused = None;
        for index in 0..4_000u32 {
            let key = index.to_be_bytes();
            if let Err(error) = engine.put(&key, &value) {
                refused = Some(error);
                break;
            }
        }

        assert!(
            refused.is_some(),
            "the engine went on accepting writes after its flusher died"
        );
        let failure = engine
            .failure()
            .expect("the failure that took the engine out of service");
        assert!(
            failure.contains("flusher"),
            "the engine reported a different failure: {failure}"
        );
        assert!(!engine.is_serviceable());
    }

    #[test]
    fn rounds_of_writes_and_deletes_keep_the_tree_intact_behind_the_engine() {
        let directory = TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = directory.path().to_path_buf();
        config.buffer_pool.pool_size_pages = 16;
        config.memtable.max_size_bytes = 256 * 1024;
        let engine = StorageEngine::open(&config).unwrap();
        let keys = 4_000u64;
        let key = |index: u64| {
            (index % keys)
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .to_be_bytes()
        };

        for index in 0..keys * 6 {
            if (index / keys) % 2 == 1 {
                engine.delete(&key(index)).unwrap();
            } else {
                let mut value = index.to_le_bytes().to_vec();
                value.resize(200, 0xAB);
                engine.put(&key(index), &value).unwrap();
            }
            if index % keys == keys - 1 {
                engine.flush().unwrap();
                {
                    let _flush = engine.inner.flush_lock.lock();
                    crate::row_store::btree::check_invariants(&engine.inner.tree);
                }
                let deleting = (index / keys) % 2 == 1;
                for slot in 0..keys {
                    let stored = engine.get(&key(slot)).unwrap();
                    if deleting {
                        assert!(
                            stored.is_none(),
                            "round {}: key {slot} survived its delete",
                            index / keys
                        );
                    } else {
                        let newest = index - (index - slot) % keys;
                        let stored = stored.unwrap_or_else(|| {
                            panic!("round {}: key {slot} is missing", index / keys)
                        });
                        assert_eq!(u64::from_le_bytes(stored[..8].try_into().unwrap()), newest);
                    }
                }
            }
        }
    }

    #[test]
    fn rounds_that_the_background_flusher_drains_keep_every_value() {
        let directory = TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = directory.path().to_path_buf();
        config.buffer_pool.pool_size_pages = 16;
        config.memtable.max_size_bytes = 256 * 1024;
        let engine = StorageEngine::open(&config).unwrap();
        let keys = 4_000u64;
        let key = |index: u64| {
            (index % keys)
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .to_be_bytes()
        };
        let operations = 20_000u64;

        for index in 0..operations {
            if (index / keys) % 2 == 1 {
                engine.delete(&key(index)).unwrap();
            } else {
                let mut value = index.to_le_bytes().to_vec();
                value.resize(200, 0xAB);
                engine.put(&key(index), &value).unwrap();
            }
        }

        let last = operations - 1;
        let wrong = |engine: &StorageEngine| {
            (0..keys)
                .filter(|&slot| {
                    let newest = last - (last - slot) % keys;
                    let stored = engine
                        .get(&key(slot))
                        .unwrap()
                        .map(|value| u64::from_le_bytes(value[..8].try_into().unwrap()));
                    let expected = if (newest / keys) % 2 == 1 {
                        None
                    } else {
                        Some(newest)
                    };
                    stored != expected
                })
                .count()
        };
        assert_eq!(wrong(&engine), 0, "wrong before the flush");
        engine.flush().unwrap();
        {
            let _flush = engine.inner.flush_lock.lock();
            crate::row_store::btree::check_invariants(&engine.inner.tree);
        }
        assert_eq!(wrong(&engine), 0, "wrong after the flush");
    }

    #[test]
    fn scans_never_miss_an_entry_while_merges_release_and_reuse_pages() {
        let directory = TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = directory.path().to_path_buf();
        config.buffer_pool.pool_size_pages = 16;
        config.memtable.max_size_bytes = 64 * 1024;
        let engine = Arc::new(StorageEngine::open(&config).unwrap());

        // Every tenth key is written once and never again, the others are
        // written and deleted in rounds, which splits, merges, releases, and
        // reuses the leaves that hold the permanent keys while scans walk them.
        let keys = 20_000u64;
        for slot in (0..keys).step_by(10) {
            engine.put(&slot.to_be_bytes(), &[0x5A; 120]).unwrap();
        }
        engine.flush().unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let (engine, stop) = (Arc::clone(&engine), Arc::clone(&stop));
            thread::spawn(move || {
                let mut round = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    for slot in (0..keys).filter(|slot| !slot.is_multiple_of(10)) {
                        if round.is_multiple_of(2) {
                            engine.put(&slot.to_be_bytes(), &[0xC3; 200]).unwrap();
                        } else {
                            engine.delete(&slot.to_be_bytes()).unwrap();
                        }
                    }
                    round += 1;
                }
            })
        };

        // Several scanners keep the pool loading and evicting pages while the
        // flusher checkpoints, which is where a stale copy would surface.
        let failure = Arc::new(parking_lot::Mutex::new(None::<String>));
        let scanners: Vec<_> = (0..3)
            .map(|_| {
                let (engine, stop, failure) =
                    (Arc::clone(&engine), Arc::clone(&stop), Arc::clone(&failure));
                thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        if !engine.is_serviceable() {
                            *failure.lock() =
                                Some(format!("the engine failed: {:?}", engine.failure()));
                            break;
                        }
                        if engine
                            .inner
                            .tree
                            .debug_leaf_chain()
                            .iter()
                            .any(|step| step.3)
                        {
                            *failure.lock() =
                                Some("the leaf chain reached a released page".to_owned());
                            break;
                        }
                        let permanent = engine
                            .scan(b"", None)
                            .unwrap()
                            .iter()
                            .filter(|(key, _)| {
                                u64::from_be_bytes(key[..8].try_into().unwrap()).is_multiple_of(10)
                            })
                            .count();
                        if permanent != 2_000 {
                            *failure.lock() =
                                Some(format!("a scan saw {permanent} of the 2000 permanent keys"));
                            break;
                        }
                    }
                })
            })
            .collect();

        let started = std::time::Instant::now();
        while started.elapsed() < Duration::from_secs(SCAN_STRESS_SECONDS)
            && failure.lock().is_none()
        {
            thread::sleep(Duration::from_millis(50));
        }
        stop.store(true, Ordering::Relaxed);
        for scanner in scanners {
            scanner.join().unwrap();
        }
        writer.join().unwrap();
        let failure = failure.lock().take();
        assert!(failure.is_none(), "{}", failure.unwrap());
    }

    const SCAN_STRESS_SECONDS: u64 = 5;

    #[test]
    fn a_write_that_the_log_could_not_make_durable_takes_the_engine_out_of_service() {
        let directory = TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = directory.path().to_path_buf();
        // A long group commit window keeps the write staged and visible in the
        // memtable, but not yet durable, while the log fails.
        config.wal.durability = WalDurability::Batch;
        config.wal.group_commit_interval = Duration::from_secs(2);
        let engine = Arc::new(StorageEngine::open(&config).unwrap());

        let writer = {
            let engine = Arc::clone(&engine);
            thread::spawn(move || engine.put(b"key", b"value"))
        };
        thread::sleep(Duration::from_millis(200));
        engine
            .inner
            .wal
            .as_ref()
            .expect("a store that is open for writing holds a log")
            .inject_failure("injected failure of the disk");

        assert!(
            writer.join().unwrap().is_err(),
            "the write was acknowledged"
        );
        assert!(!engine.is_serviceable());

        // The write is in the memtable, and the log never made it durable, so
        // the engine must not report it.
        assert!(engine.get(b"key").is_err(), "a failed write was readable");
        assert!(engine.scan(b"", None).is_err());
        assert!(engine.put(b"other", b"value").is_err());
    }
}
