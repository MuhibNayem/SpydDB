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
//! The frozen memtable is applied to the row store in the order of the log.
//! The skip list that holds the memtable is ordered by key, so the entries
//! are sorted by the sequence number that they carry before they are written
//! into the tree. The order matters because the sequence number that a page
//! records has to describe the newest change that the page holds.
//!
//! The order in which a flush makes progress is therefore the order of the
//! log, and a recovery that replays the log produces exactly the state that
//! the row store had before the crash.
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

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use parking_lot::{Condvar, Mutex};
use sonic_core::config::{Environment, SonicConfig};
use sonic_core::{LogSequenceNumber, SonicError, SonicResult};

use crate::buffer_pool::BufferPool;
use crate::double_write::{DOUBLE_WRITE_FILE_NAME, DoubleWriteBuffer, StagingRecovery};
use crate::memtable::skiplist::lsn_of;
use crate::memtable::{MemTables, payload_of};
use crate::meta::{META_PAGE_ID, MetaPage};
use crate::mmap::MmapRegion;
use crate::page::{PAGE_SIZE, PageType};
use crate::row_store::btree::validate_entry;
use crate::row_store::{BTree, FreeList, MAX_ENTRY_PAYLOAD};
use crate::security;
use crate::wal::{BatchOperation, LogRepair, MAX_PAYLOAD_SIZE, Record, WalReader, WalWriter};

/// Name of the row store file inside the data directory.
const DATA_FILE_NAME: &str = "data.db";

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
}

/// The shared state of an open engine.
struct EngineInner {
    pool: Arc<BufferPool>,
    tree: Arc<BTree>,
    wal: Arc<WalWriter>,
    memtables: Arc<MemTables>,
    meta: Mutex<MetaPage>,

    /// Serialises the position in the log with the publication of a write.
    ///
    /// Holding this lock across the log append and the memtable insert is
    /// what makes the log order and the visible order of writes agree.
    write_lock: Mutex<()>,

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

    /// Description of the failure that took the engine out of service.
    failure: Mutex<Option<String>>,
}

impl EngineInner {
    /// Move the frozen memtables into the row store, and with `everything` the
    /// mutable memtable as well.
    fn flush_once(&self, everything: bool) -> SonicResult<()> {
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
                self.wal.prune_flushed(checkpointed)?;
                continue;
            }

            let applied_lsn = memtable.max_lsn();

            // A write may only reach the store once the log holds it durably.
            // A writer whose record the log failed to make durable has been
            // told that its write failed, and a checkpoint that applied the
            // write anyway would make it durable behind its back. The
            // asynchronous mode acknowledges writes before they are durable by
            // definition, and its store may run ahead of its log.
            self.wal.wait_until_durable(applied_lsn)?;

            // The row store is updated in the order of the keys, which is the
            // order of the skip list. Consecutive entries then land in the
            // same leaf, which the pool holds already, instead of a random
            // leaf for every entry. The order does not change the outcome: a
            // memtable holds one entry for every key, and a page raises its
            // log sequence number to the newest change that it receives, in
            // whatever order the changes arrive. The checkpoint that follows
            // commits the memtable as a whole.
            for (key, value) in memtable.iter() {
                let lsn = lsn_of(&value);
                match payload_of(&value) {
                    Some(payload) => {
                        self.tree.put(&key, payload, lsn)?;
                    }
                    None => {
                        self.tree.delete(&key, lsn)?;
                    }
                }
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

            self.wal.append(&Record::Checkpoint {
                checkpoint_lsn: applied_lsn,
            })?;
            self.wal.prune_flushed(applied_lsn)?;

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
    fn admit_write(&self) -> SonicResult<parking_lot::MutexGuard<'_, ()>> {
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
    fn record_failure(&self, error: &SonicError) {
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
    fn ensure_readable(&self) -> SonicResult<()> {
        if self.failed.load(Ordering::Acquire) {
            let reason = self.failure.lock().clone().unwrap_or_default();
            return Err(SonicError::Internal(format!(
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
        apply: impl FnOnce(LogSequenceNumber) -> SonicResult<()>,
    ) -> SonicResult<()> {
        let lsn = {
            let _guard = self.admit_write()?;
            let lsn = self
                .wal
                .stage(record)
                .inspect_err(|error| self.record_failure(error))?;
            apply(lsn).inspect_err(|error| self.record_failure(error))?;
            lsn
        };

        self.wal
            .wait_until_durable(lsn)
            .inspect_err(|error| self.record_failure(error))
    }

    /// Reject a write when the engine is no longer able to serve it.
    fn ensure_serviceable(&self) -> SonicResult<()> {
        if self.shutdown.load(Ordering::Acquire) {
            let reason = self
                .failure
                .lock()
                .clone()
                .unwrap_or_else(|| "the engine is shutting down".to_owned());
            return Err(SonicError::Internal(format!(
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

    /// The exclusive lock of the store, released when the engine is dropped.
    ///
    /// The field is declared last so that it is dropped last, after the drop
    /// of the engine has closed the log and flushed the store.
    _lock: std::fs::File,
}

impl StorageEngine {
    /// Open the store described by `config`, running recovery when the store
    /// already holds data.
    pub fn open(config: &SonicConfig) -> SonicResult<Self> {
        config.validate()?;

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

        let region = Arc::new(MmapRegion::open(&data_file)?);
        let pool = Arc::new(BufferPool::new(
            Arc::clone(&region),
            config.buffer_pool.pool_size_pages,
        ));

        // A checkpoint that committed before a crash is copied into the store
        // again, which also restores a page that the power loss tore while the
        // checkpoint was being copied, and pages that no checkpoint committed
        // are discarded. That happens before the metadata is read, because
        // the metadata is part of every checkpoint.
        let double_write = Arc::new(DoubleWriteBuffer::open(&staging_file)?);
        let staging = double_write.repair(&region)?;

        // The pool never writes a page to the store on its own. The pages it
        // evicts go into the staging area until the next checkpoint commits
        // them.
        pool.set_staging(Arc::clone(&double_write))?;

        let reader = WalReader::open(&wal_directory)?;
        let (mut meta, initialized) = load_or_create_meta(&region, &pool, reader.has_records())?;
        let tree = Arc::new(BTree::open_with_free_list(
            Arc::clone(&pool),
            meta.root_page_id,
            FreeList {
                head: meta.free_head,
                count: meta.free_count,
            },
        ));

        let replay_from = meta.last_lsn.saturating_add(1);
        let mut mutations_replayed = 0u64;
        let summary = reader.replay(replay_from, |frame| {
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

        let wal = Arc::new(WalWriter::open_with_minimum_lsn(
            &wal_directory,
            &config.wal,
            meta.last_lsn,
        )?);
        let log_repair = wal.repair();

        if summary.records_replayed > 0 {
            wal.prune_flushed(meta.last_lsn)?;
        }

        let memtables = Arc::new(MemTables::new(config.memtable.max_size_bytes));

        let inner = Arc::new(EngineInner {
            pool,
            tree,
            wal,
            memtables,
            meta: Mutex::new(meta),
            write_lock: Mutex::new(()),
            flush_lock: Mutex::new(()),
            flush_signal: Condvar::new(),
            flush_gate: Mutex::new(()),
            max_immutable: config.memtable.max_immutable_count.max(1),
            max_segments: config.wal.max_segments,
            stall_signal: Condvar::new(),
            stall_gate: Mutex::new(()),
            shutdown: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            failure: Mutex::new(None),
        });

        let flusher = thread::Builder::new().name("sonic-flusher".into()).spawn({
            let inner = Arc::clone(&inner);
            move || flusher_loop(inner)
        })?;

        Ok(Self {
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
            _lock: lock,
        })
    }

    /// Store `value` under `key`, replacing any previous value.
    ///
    /// The write is acknowledged only after the log record that describes it
    /// is durable.
    pub fn put(&self, key: &[u8], value: &[u8]) -> SonicResult<()> {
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

    /// Remove `key`, returning whether it was present.
    ///
    /// The answer reflects the state observed before the delete was applied
    /// and is advisory under concurrent writes.
    pub fn delete(&self, key: &[u8]) -> SonicResult<bool> {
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
    pub fn write_batch(&self, operations: &[BatchOperation]) -> SonicResult<()> {
        self.inner.ensure_serviceable()?;
        if operations.is_empty() {
            return Ok(());
        }
        let mut payload = 4usize;
        for operation in operations {
            validate_entry(operation.key(), operation.value().unwrap_or(&[]))?;
            payload = payload.saturating_add(operation.encoded_len());
        }
        if payload > MAX_BATCH_PAYLOAD {
            return Err(SonicError::InvalidArgument(format!(
                "a batch of {} operations takes {payload} bytes, which exceeds the \
                 {MAX_BATCH_PAYLOAD} byte limit of a batch; split it into smaller batches",
                operations.len()
            )));
        }

        let record = Record::Batch {
            operations: operations.to_vec(),
        };
        self.inner.publish(&record, |lsn| {
            for operation in operations {
                match operation {
                    BatchOperation::Put { key, value } => {
                        self.inner.memtables.put(key, value, lsn)?;
                    }
                    BatchOperation::Delete { key } => self.inner.memtables.delete(key, lsn)?,
                }
            }
            Ok(())
        })
    }

    /// Look up the value stored under `key`.
    ///
    /// The memtable is consulted before the row store, so a write that has
    /// not been flushed yet is still visible to its own reader.
    pub fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>> {
        self.inner.ensure_readable()?;
        if let Some(value) = self.inner.memtables.get(key) {
            return Ok(payload_of(&value).map(|payload| payload.to_vec()));
        }

        self.inner.tree.get(key)
    }

    /// Whether a value is stored under `key`.
    pub fn contains_key(&self, key: &[u8]) -> SonicResult<bool> {
        Ok(self.get(key)?.is_some())
    }

    /// Return the entries whose keys fall in `[start, end)` in key order.
    ///
    /// The result merges the memtable with the row store, so a key that was
    /// written or deleted after the last flush is reported with its newest
    /// value rather than the one that is still on disk.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> SonicResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.inner.ensure_readable()?;
        let buffered = self.inner.memtables.range(start, end);
        let persisted = self.inner.tree.scan(start, end)?;

        let mut merged = Vec::with_capacity(buffered.len() + persisted.len());
        let mut buffered = buffered.into_iter().peekable();
        let mut persisted = persisted.into_iter().peekable();

        loop {
            match (buffered.peek(), persisted.peek()) {
                (None, None) => break,
                (Some((_, _)), None) => {
                    let (key, value) = buffered.next().expect("peeked entry must exist");
                    if let Some(value) = value {
                        merged.push((key, value));
                    }
                }
                (None, Some(_)) => {
                    let (key, value) = persisted.next().expect("peeked entry must exist");
                    merged.push((key, value));
                }
                (Some((buffered_key, _)), Some((persisted_key, _))) => {
                    if buffered_key < persisted_key {
                        let (key, value) = buffered.next().expect("peeked entry must exist");
                        if let Some(value) = value {
                            merged.push((key, value));
                        }
                    } else if persisted_key < buffered_key {
                        let (key, value) = persisted.next().expect("peeked entry must exist");
                        merged.push((key, value));
                    } else {
                        let (key, value) = buffered.next().expect("peeked entry must exist");
                        persisted.next();
                        if let Some(value) = value {
                            merged.push((key, value));
                        }
                    }
                }
            }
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
    ) -> SonicResult<ScanBatch> {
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
    pub fn count(&self) -> SonicResult<u64> {
        Ok(self.scan(&[], None)?.len() as u64)
    }

    /// Move every buffered write into the row store and make it durable.
    ///
    /// A flush that fails takes the engine out of service, exactly like a
    /// failure of the background flusher. The log and the row store can no
    /// longer be shown to agree, and accepting further writes would
    /// acknowledge work that no flush may ever be able to apply.
    ///
    /// A flush of an engine that is closed or out of service is refused.
    pub fn flush(&self) -> SonicResult<()> {
        self.inner.ensure_serviceable()?;
        self.inner.flush_once(true).inspect_err(|error| {
            self.inner.record_failure(error);
        })
    }

    /// Wait until every write accepted so far is durable in the log.
    ///
    /// The row store needs nothing here: it only changes through a committed
    /// checkpoint, and every write behind the last checkpoint is in the log.
    pub fn sync(&self) -> SonicResult<()> {
        self.inner.wal.sync()
    }

    /// Flush every buffered write, stop the background flusher, and close the
    /// log.
    ///
    /// Closing an engine that is closed already does nothing. The method is
    /// idempotent because the drop of the engine closes it a second time, and
    /// a second flush would fail against a log that is closed already.
    pub fn close(&mut self) -> SonicResult<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;

        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.flush_signal.notify_all();
        self.inner.wake_stalled_writers();

        if let Some(flusher) = self.flusher.take() {
            flusher.join().map_err(|_| {
                SonicError::Internal("the background flusher thread panicked".to_owned())
            })?;
        }

        self.inner.flush_once(true)?;
        self.inner.wal.close()
    }

    /// Outcome of the recovery pass that ran when the store was opened.
    pub fn recovery(&self) -> RecoveryReport {
        self.recovery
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
            last_lsn: self.inner.wal.last_lsn(),
            wal_segments: self.inner.wal.segment_count().unwrap_or(0),
        }
    }

    /// Description of the failure that took the engine out of service.
    pub fn failure(&self) -> Option<String> {
        self.inner.failure.lock().clone()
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
    type Item = SonicResult<(Vec<u8>, Vec<u8>)>;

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
        let log_too_long = inner.wal.segment_count_estimate() > inner.max_segments;
        let room = inner.memtables.immutable_count() < inner.max_immutable;
        let freeze_full = room && (inner.memtables.should_freeze() || log_too_long);
        if inner.memtables.immutable_count() == 0 && !freeze_full {
            continue;
        }

        if let Err(error) = inner.flush_once(freeze_full) {
            inner.record_failure(&error);
            break;
        }
    }
}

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
) -> SonicResult<(MetaPage, bool)> {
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
            return Err(SonicError::Corruption(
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

    let page = region.read_page(META_PAGE_ID)?;
    let meta = MetaPage::decode(&page)?;
    meta.validate(region.size_bytes() as u64)?;
    pool.restore_page_id_counter(meta.page_count)?;

    Ok((meta, false))
}

/// The directory that holds the row store and the write-ahead log.
pub fn data_directory(config: &SonicConfig) -> PathBuf {
    config.storage.data_dir.clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sonic_core::config::WalDurability;
    use tempfile::TempDir;

    #[test]
    fn rounds_of_writes_and_deletes_keep_the_tree_intact_behind_the_engine() {
        let directory = TempDir::new().unwrap();
        let mut config = SonicConfig::default();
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
        let mut config = SonicConfig::default();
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
        let mut config = SonicConfig::default();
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
        let mut config = SonicConfig::default();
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
