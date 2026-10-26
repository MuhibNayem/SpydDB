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
use crate::double_write::{DOUBLE_WRITE_FILE_NAME, DoubleWriteBuffer};
use crate::memtable::{MemTables, payload_of};
use crate::meta::{META_PAGE_ID, MetaPage};
use crate::mmap::MmapRegion;
use crate::page::{PAGE_SIZE, Page, PageType};
use crate::row_store::btree::validate_entry;
use crate::row_store::{BTree, MAX_ENTRY_PAYLOAD};
use crate::security;
use crate::wal::{LogRepair, Record, WalReader, WalWriter};

/// Name of the row store file inside the data directory.
const DATA_FILE_NAME: &str = "data.db";

/// Name of the write-ahead log directory inside the data directory.
const WAL_DIRECTORY_NAME: &str = "wal";

/// Interval at which the background flusher re-checks the memtable budget.
const FLUSH_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Largest key-plus-value payload that the store accepts.
///
/// An entry may take at most half of a page, so that every page that
/// overflows can be split in two. See [`MAX_ENTRY_PAYLOAD`].
pub const MAX_TUPLE_SIZE: usize = MAX_ENTRY_PAYLOAD;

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

    /// What had to be repaired in the log when the store was opened.
    ///
    /// The repair is reported because it discarded bytes of the log. The
    /// bytes that were discarded were the remains of a record that no reader
    /// could reach, so nothing that the store could still recover was lost,
    /// but the operator has to be able to see that the log was shortened.
    pub log_repair: LogRepair,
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
    region: Arc<MmapRegion>,
    pool: Arc<BufferPool>,
    tree: Arc<BTree>,
    wal: Arc<WalWriter>,
    memtables: Arc<MemTables>,
    meta: Mutex<MetaPage>,
    double_write: Arc<DoubleWriteBuffer>,

    /// Serialises the position in the log with the publication of a write.
    ///
    /// Holding this lock across the log append and the memtable insert is
    /// what makes the log order and the visible order of writes agree.
    write_lock: Mutex<()>,

    /// Serialises a flush against any other flush.
    flush_lock: Mutex<()>,

    /// Set when a writer observes that the memtable has outgrown its budget.
    flush_requested: AtomicBool,

    /// Signals the background flusher that work is waiting.
    flush_signal: Condvar,

    /// Guards the wait of the background flusher.
    flush_gate: Mutex<()>,

    /// Set when the engine must stop accepting new work.
    shutdown: AtomicBool,

    /// Set when a background flush failed and the engine can no longer promise
    /// that the log and the row store agree.
    failed: AtomicBool,

    /// Description of the failure that took the engine out of service.
    failure: Mutex<Option<String>>,
}

impl EngineInner {
    /// Move every buffered write into the row store.
    fn flush_once(&self) -> SonicResult<()> {
        let _flush_guard = self.flush_lock.lock();

        {
            // Freezing under the write lock guarantees that every record that
            // reached the log before the freeze is inside the memtable that is
            // about to be drained.
            let _write_guard = self.write_lock.lock();
            self.memtables.freeze();
        }

        while let Some(memtable) = self.memtables.oldest() {
            let applied_lsn = memtable.max_lsn();

            // The row store is updated in the order of the log. The skip list
            // that holds the memtable is ordered by key, so the entries are
            // collected and sorted by the log sequence number that they carry.
            // The order matters because the log sequence number of a page has
            // to describe the newest change that the page holds.
            for (lsn, key, value) in memtable.entries_in_log_order() {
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
                meta.version = meta.version.saturating_add(1);
                meta.encode()
            };

            self.write_pages_and_meta(&meta_page)?;

            // The store is made durable before the log records the checkpoint.
            // The log segments that the checkpoint covers may only be released
            // after that point, because until then neither the pages nor the
            // log can be trusted.
            self.region.sync()?;

            // The store holds the pages durably now, so the staged copies are
            // no longer needed. They are dropped before the log records the
            // checkpoint, because a failure of the log must not leave the
            // staged copies behind: a later recovery would then be tempted to
            // restore them over a page that the store already holds.
            self.double_write.clear()?;

            self.wal.append(&Record::Checkpoint {
                checkpoint_lsn: applied_lsn,
            })?;
            self.wal.prune_flushed(applied_lsn)?;

            // The memtable is released only after the whole flush succeeded.
            // A flush that failed keeps the memtable, so that the entries that
            // it still holds are applied by a later flush instead of being
            // dropped. Releasing it earlier would also hide a key from the
            // readers for as long as the row store does not hold it.
            self.memtables.release_oldest();
        }

        Ok(())
    }

    /// Write the dirty pages and the metadata to the store.
    ///
    /// The pages and the metadata are copied into the staging area and made
    /// durable before they reach the store. A page that a power loss tears
    /// while it is written is then still available in its complete form, and
    /// the next start of the engine restores it before the log is replayed.
    fn write_pages_and_meta(&self, meta_page: &Page) -> SonicResult<()> {
        self.pool.flush_all_staged(|pages| {
            let mut staged = pages.to_vec();
            staged.push(meta_page.clone());
            self.double_write.stage(&staged)?;
            self.double_write.sync()
        })?;

        self.region.write_pages(std::slice::from_ref(meta_page))?;
        Ok(())
    }

    /// Record a background failure and take the engine out of service.
    fn record_failure(&self, error: &SonicError) {
        if self.failed.swap(true, Ordering::AcqRel) {
            return;
        }
        *self.failure.lock() = Some(error.to_string());
        self.shutdown.store(true, Ordering::Release);
        self.flush_signal.notify_all();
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

        if config.environment == Environment::Production {
            security::ensure_private_directory(&data_directory)?;
            security::ensure_private_directory(&wal_directory)?;
        }

        let region = Arc::new(MmapRegion::open(&data_file)?);
        let pool = Arc::new(BufferPool::new(
            Arc::clone(&region),
            config.buffer_pool.pool_size_pages,
        ));

        // A page that a power loss tore while it was written to the store is
        // restored from the staging area before the metadata is read. The
        // metadata may itself have been torn, and the tree cannot be opened at
        // all while a page of it is unreadable.
        let double_write = Arc::new(DoubleWriteBuffer::open(
            &data_directory.join(DOUBLE_WRITE_FILE_NAME),
        )?);

        // The pool writes a page back on its own when it evicts a frame. That
        // page is staged as well, because a page that a power loss tears
        // while it is written cannot be interpreted and the tree cannot
        // descend past it.
        let staging_buffer = Arc::clone(&double_write);
        pool.set_staging_hook(Arc::new(move |pages: &[Page]| {
            staging_buffer.stage(pages)?;
            staging_buffer.sync()
        }))?;

        let repaired = double_write.repair(&region)?;
        if repaired > 0 {
            region.sync()?;
            double_write.clear()?;
        }

        let (mut meta, initialized) = load_or_create_meta(&region, &pool)?;
        let tree = Arc::new(BTree::open(Arc::clone(&pool), meta.root_page_id));

        let reader = WalReader::open(&wal_directory)?;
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
            meta.version = meta.version.saturating_add(1);

            let meta_page = meta.encode();
            pool.flush_all_staged(|pages| {
                let mut staged = pages.to_vec();
                staged.push(meta_page.clone());
                double_write.stage(&staged)?;
                double_write.sync()
            })?;
            region.write_pages(&[meta_page])?;
            region.sync()?;
            double_write.clear()?;
        }

        let wal = Arc::new(WalWriter::open_with_minimum_lsn(
            &wal_directory,
            &config.wal,
            meta.last_lsn,
        )?);
        let log_repair = wal.repair();

        if summary.records_replayed > 0 {
            wal.prune_flushed(meta.last_lsn)?;
        }

        if config.environment == Environment::Production {
            security::ensure_private_file(&data_file)?;
            security::ensure_private_file(double_write.path())?;
            for entry in std::fs::read_dir(&wal_directory)? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    security::ensure_private_file(&entry.path())?;
                }
            }
        }

        let memtables = Arc::new(MemTables::new(config.memtable.max_size_bytes));

        let inner = Arc::new(EngineInner {
            region,
            pool,
            tree,
            wal,
            memtables,
            meta: Mutex::new(meta),
            double_write,
            write_lock: Mutex::new(()),
            flush_lock: Mutex::new(()),
            flush_requested: AtomicBool::new(false),
            flush_signal: Condvar::new(),
            flush_gate: Mutex::new(()),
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
                log_repair,
            },
            closed: false,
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

        let lsn = {
            let _guard = self.inner.write_lock.lock();
            let lsn = self.inner.wal.stage(&record)?;
            self.inner.memtables.put(key, value, lsn)?;
            lsn
        };

        self.inner.wal.wait_until_durable(lsn)?;
        self.request_flush_if_needed();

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

        let lsn = {
            let _guard = self.inner.write_lock.lock();
            let lsn = self.inner.wal.stage(&record)?;
            self.inner.memtables.delete(key, lsn)?;
            lsn
        };

        self.inner.wal.wait_until_durable(lsn)?;
        self.request_flush_if_needed();

        Ok(existed)
    }

    /// Look up the value stored under `key`.
    ///
    /// The memtable is consulted before the row store, so a write that has
    /// not been flushed yet is still visible to its own reader.
    pub fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>> {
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
    pub fn flush(&self) -> SonicResult<()> {
        self.inner.flush_once().inspect_err(|error| {
            self.inner.record_failure(error);
        })
    }

    /// Wait until every write accepted so far is durable in the log.
    ///
    /// The pages that the store holds are written back under the same lock
    /// that a flush uses. Two write backs of the same page must not run at the
    /// same time: the one that finishes last would then put the older copy of
    /// the page into the store, and the store would hold a page that is older
    /// than the log that describes it.
    pub fn sync(&self) -> SonicResult<()> {
        self.inner.wal.sync()?;

        let _flush_guard = self.inner.flush_lock.lock();
        self.inner.pool.flush_all_staged(|pages| {
            self.inner.double_write.stage(pages)?;
            self.inner.double_write.sync()
        })?;
        self.inner.region.sync()?;

        // The store holds the pages durably, so the staged copies are no
        // longer needed.
        self.inner.double_write.clear()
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

        if let Some(flusher) = self.flusher.take() {
            flusher.join().map_err(|_| {
                SonicError::Internal("the background flusher thread panicked".to_owned())
            })?;
        }

        self.inner.flush_once()?;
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

    fn request_flush_if_needed(&self) {
        if self.inner.memtables.should_freeze() {
            self.inner.flush_requested.store(true, Ordering::Release);
            self.inner.flush_signal.notify_one();
        }
    }
}

impl Drop for StorageEngine {
    fn drop(&mut self) {
        let _ = self.close();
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

        let requested = inner.flush_requested.swap(false, Ordering::AcqRel);
        if !requested && !inner.memtables.should_freeze() {
            continue;
        }

        if let Err(error) = inner.flush_once() {
            inner.record_failure(&error);
            break;
        }
    }
}

/// Load the metadata page of an existing store, or create a new store.
fn load_or_create_meta(
    region: &MmapRegion,
    pool: &Arc<BufferPool>,
) -> SonicResult<(MetaPage, bool)> {
    let blank =
        region.with_page_bytes(META_PAGE_ID, |bytes| bytes.iter().all(|&byte| byte == 0))?;

    if blank {
        // A store whose initialisation was interrupted leaves the metadata
        // page empty. Discard the pages that the interrupted attempt allocated
        // and start from a clean root.
        region.truncate(PAGE_SIZE)?;

        let root = pool.allocate_page(PageType::Leaf)?;
        let root_page_id = root.page_id();
        drop(root);

        // The root page must be durable before the metadata claims that it
        // exists.
        pool.flush_all()?;

        let meta = MetaPage::new(root_page_id);
        write_meta(region, &meta)?;
        pool.restore_page_id_counter(meta.page_count)?;

        return Ok((meta, true));
    }

    let page = region.read_page(META_PAGE_ID)?;
    let meta = MetaPage::decode(&page)?;
    meta.validate(region.size_bytes() as u64)?;
    pool.restore_page_id_counter(meta.page_count)?;

    Ok((meta, false))
}

/// Write the metadata page to the store file.
fn write_meta(region: &MmapRegion, meta: &MetaPage) -> SonicResult<()> {
    region.write_pages(&[meta.encode()])
}

/// The directory that holds the row store and the write-ahead log.
pub fn data_directory(config: &SonicConfig) -> PathBuf {
    config.storage.data_dir.clone()
}
