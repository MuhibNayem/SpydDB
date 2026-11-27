//! Write-ahead log writer with group commit.
//!
//! Writers append framed records into a shared buffer and then wait for their
//! record to become durable. A dedicated flusher thread owns the log file,
//! drains the buffer, and issues a single `fsync` for every batch of pending
//! records. Concurrent writers therefore share one `fsync` instead of each
//! paying for their own, which is the standard group-commit mitigation for
//! synchronous commit latency.

use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use spyd_core::config::{WalConfig, WalDurability};
use spyd_core::error::StorageError;
use spyd_core::{LogSequenceNumber, SpydError, SpydResult};

use super::record::{Record, decode_frame_lsn};
use super::segment::{
    self, HeaderTrust, SEGMENT_HEADER_SIZE, SegmentHeader, SegmentInfo, SegmentRead, SegmentReader,
};
use crate::encryption::StorageCipher;

/// Buffer size used when draining the log to the operating system.
const FLUSH_BUFFER_SIZE: usize = 64 * 1024;

/// Amount of buffered data that forces an early flush in batch durability mode.
const BATCH_FLUSH_THRESHOLD: usize = 1024 * 1024;

/// What had to be repaired in the log when it was opened.
///
/// A crash in the middle of an append leaves a partial record at the end of
/// the log. The repair cuts the tail of the log back to the last record that
/// verifies, so that the records that are appended next can be read back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogRepair {
    /// Number of bytes that were discarded from the tail of the log.
    pub discarded_bytes: u64,

    /// Number of segment headers that did not verify and were recovered from
    /// the name of their file and the records inside them.
    pub recovered_headers: u64,

    /// Number of segment headers that were written again because the write of
    /// the header was interrupted.
    pub rewritten_headers: u64,
}

struct WalState {
    active: Vec<u8>,
    spare: Vec<u8>,
    pending_lsn: LogSequenceNumber,
    active_first_lsn: LogSequenceNumber,

    /// Sequence number of the last record that was handed to the operating
    /// system.
    synced_lsn: LogSequenceNumber,

    /// Sequence number of the last record that is durable.
    ///
    /// It follows `synced_lsn` in the synchronous durability modes. In the
    /// asynchronous mode it only moves when [`WalWriter::sync`] forces the log
    /// to the disk, or when the log is closed.
    durable_lsn: LogSequenceNumber,
    durable_groups: u64,

    /// Set when a caller of [`WalWriter::sync`] waits for the log to be forced
    /// to the disk.
    sync_requested: bool,
    next_lsn: LogSequenceNumber,
    failure: Option<String>,
    closed: bool,
}

struct Shared {
    state: Mutex<WalState>,
    flush_signal: Condvar,
    sync_signal: Condvar,
}

/// Append-only write-ahead log writer.
///
/// The writer is safe to share between threads: every mutation appends into a
/// shared buffer under a short lock and then waits for the flusher thread to
/// make it durable, so concurrent writers share a single `fsync`.
pub struct WalWriter {
    shared: Arc<Shared>,
    directory: PathBuf,
    durability: WalDurability,
    shutting_down: AtomicBool,
    flusher: Mutex<Option<JoinHandle<()>>>,
    repair: LogRepair,

    /// Number of segment files of the log, kept without reading the directory.
    segments: Arc<AtomicUsize>,

    /// Storage key used for every payload appended by this writer.
    cipher: Option<Arc<StorageCipher>>,
}

impl WalWriter {
    /// Whether an acknowledged write waits for WAL synchronization.
    pub fn synchronous_durability(&self) -> bool {
        self.durability != WalDurability::Async
    }

    /// Open or create a write-ahead log rooted at `directory`.
    ///
    /// The tail of an existing log is repaired before the log is opened for
    /// appending. A crash in the middle of an append leaves a partial record
    /// behind, and a reader stops at the first record that fails its checksum.
    /// Appending behind such a record would place every new record behind the
    /// damage, where no reader would ever reach it, so the tail is cut back
    /// to the last record that verifies.
    pub fn open(directory: &Path, config: &WalConfig) -> SpydResult<Self> {
        Self::open_with_minimum_lsn(directory, config, 0)
    }

    /// Open a write-ahead log with storage encryption enabled.
    pub fn open_with_cipher(
        directory: &Path,
        config: &WalConfig,
        cipher: Option<Arc<StorageCipher>>,
    ) -> SpydResult<Self> {
        Self::open_with_minimum_lsn_and_cipher(directory, config, 0, cipher)
    }

    /// Open a write-ahead log whose sequence numbers must not fall below
    /// `minimum_lsn`.
    ///
    /// The floor matters when the log lost records that the store had already
    /// applied. The records are gone from the log, but the store still holds
    /// the mutations that they described, so the sequence numbers that the log
    /// hands out may not fall behind the sequence number that the store has
    /// reached.
    pub fn open_with_minimum_lsn(
        directory: &Path,
        config: &WalConfig,
        minimum_lsn: LogSequenceNumber,
    ) -> SpydResult<Self> {
        Self::open_with_minimum_lsn_and_cipher(directory, config, minimum_lsn, None)
    }

    /// Open a write-ahead log with a sequence floor and storage encryption.
    pub fn open_with_minimum_lsn_and_cipher(
        directory: &Path,
        config: &WalConfig,
        minimum_lsn: LogSequenceNumber,
        cipher: Option<Arc<StorageCipher>>,
    ) -> SpydResult<Self> {
        crate::security::create_private_directory(directory)?;

        let segments = segment::list_segments(directory)?;
        let (next_lsn, repair, valid_end) = prepare_log(&segments, minimum_lsn)?;
        let segments = segment::list_segments(directory)?;
        let active = open_active_segment(directory, &segments, valid_end, config.segment_size)?;
        let segment_files = Arc::new(AtomicUsize::new(segments.len().max(1)));

        let shared = Arc::new(Shared {
            state: Mutex::new(WalState {
                active: Vec::with_capacity(FLUSH_BUFFER_SIZE),
                spare: Vec::with_capacity(FLUSH_BUFFER_SIZE),
                pending_lsn: next_lsn - 1,
                active_first_lsn: next_lsn,
                synced_lsn: next_lsn - 1,
                durable_lsn: next_lsn - 1,
                durable_groups: 0,
                sync_requested: false,
                next_lsn,
                failure: None,
                closed: false,
            }),
            flush_signal: Condvar::new(),
            sync_signal: Condvar::new(),
        });

        let durability = config.durability;
        let writer = Self {
            shared: Arc::clone(&shared),
            directory: directory.to_path_buf(),
            durability,
            shutting_down: AtomicBool::new(false),
            flusher: Mutex::new(None),
            repair,
            segments: Arc::clone(&segment_files),
            cipher,
        };

        let flusher_shared = Arc::clone(&shared);
        let flusher_directory = directory.to_path_buf();
        let flusher_durability = config.durability;
        let flusher_interval = config.group_commit_interval;
        let flusher_segment_size = config.segment_size;
        let flusher_segments = Arc::clone(&segment_files);

        let handle = thread::Builder::new()
            .name("spyd-wal-flusher".into())
            .spawn(move || {
                let inner = Arc::clone(&flusher_shared);
                let panicked = catch_unwind(AssertUnwindSafe(move || {
                    flusher_loop(
                        inner,
                        flusher_directory,
                        flusher_durability,
                        flusher_interval,
                        flusher_segment_size,
                        Some(active),
                        flusher_segments,
                    );
                }))
                .is_err();
                if panicked {
                    let mut state = flusher_shared.state.lock();
                    if state.failure.is_none() {
                        state.failure = Some("the write-ahead log flusher panicked".to_owned());
                    }
                    drop(state);
                    flusher_shared.sync_signal.notify_all();
                }
            })?;
        *writer.flusher.lock() = Some(handle);

        Ok(writer)
    }

    /// What had to be repaired in the log when it was opened.
    pub fn repair(&self) -> LogRepair {
        self.repair
    }

    /// Buffer a record and return the sequence number assigned to it.
    ///
    /// The record is not durable when this call returns. Use
    /// [`WalWriter::wait_until_durable`] to wait for the group commit that
    /// publishes it. Separating the two steps lets a caller publish a write
    /// to its in-memory state while the log position is still held, which is
    /// what keeps the order of the log and the order of the visible writes
    /// in agreement.
    pub fn stage(&self, record: &Record) -> SpydResult<LogSequenceNumber> {
        let lsn = {
            let mut state = self.shared.state.lock();
            if let Some(failure) = &state.failure {
                return Err(SpydError::Storage(StorageError::WalError(failure.clone())));
            }
            if state.closed {
                return Err(SpydError::Storage(StorageError::WalError(
                    "write-ahead log is closed".to_owned(),
                )));
            }

            let lsn = state.next_lsn;

            // The record is encoded before the sequence number is consumed. A
            // record that cannot be encoded therefore leaves no hole in the
            // sequence, and the first sequence number of the buffer still
            // names a record that is really in the log.
            let encoded = match &self.cipher {
                Some(cipher) => record.encode_encrypted(lsn, cipher)?,
                None => record.encode(lsn)?,
            };

            state.next_lsn += 1;
            if state.active.is_empty() {
                state.active_first_lsn = lsn;
            }
            state.active.extend_from_slice(&encoded);
            state.pending_lsn = lsn;
            lsn
        };

        self.shared.flush_signal.notify_one();

        Ok(lsn)
    }

    /// Wait until the record with the given sequence number has reached the
    /// configured durability point.
    ///
    /// The asynchronous mode does not wait at all; [`WalWriter::sync`] makes
    /// its records durable.
    pub fn wait_until_durable(&self, lsn: LogSequenceNumber) -> SpydResult<()> {
        if self.durability == WalDurability::Async {
            return Ok(());
        }
        self.wait_for_durable(lsn)
    }

    fn wait_for_durable(&self, lsn: LogSequenceNumber) -> SpydResult<()> {
        let mut state = self.shared.state.lock();
        while state.durable_lsn < lsn {
            if let Some(failure) = &state.failure {
                return Err(SpydError::Storage(StorageError::WalError(failure.clone())));
            }
            self.shared.sync_signal.wait(&mut state);
        }

        Ok(())
    }

    /// Append a record and wait for it to reach the configured durability point.
    pub fn append(&self, record: &Record) -> SpydResult<LogSequenceNumber> {
        let lsn = self.stage(record)?;
        self.wait_until_durable(lsn)?;

        Ok(lsn)
    }

    /// Force every record appended so far to durable storage, in every
    /// durability mode.
    pub fn sync(&self) -> SpydResult<()> {
        let target = {
            let mut state = self.shared.state.lock();
            if state.durable_lsn >= state.pending_lsn {
                return Ok(());
            }
            state.sync_requested = true;
            state.pending_lsn
        };
        self.shared.flush_signal.notify_one();
        self.wait_for_durable(target)
    }

    /// Make the log fail as a failed write to the disk would.
    #[cfg(test)]
    pub(crate) fn inject_failure(&self, failure: &str) {
        self.shared.state.lock().failure = Some(failure.to_owned());
        self.shared.sync_signal.notify_all();
    }

    /// Number of nonempty WAL groups successfully synchronized since open.
    pub fn durable_groups(&self) -> u64 {
        self.shared.state.lock().durable_groups
    }

    /// Sequence number of the last record that is durable.
    pub fn durable_lsn(&self) -> LogSequenceNumber {
        self.shared.state.lock().durable_lsn
    }

    /// Sequence number of the most recently appended record.
    pub fn last_lsn(&self) -> LogSequenceNumber {
        self.shared.state.lock().pending_lsn
    }

    /// Sequence number that will be assigned to the next appended record.
    pub fn next_lsn(&self) -> LogSequenceNumber {
        self.shared.state.lock().next_lsn
    }

    /// Number of segment files of the log, as the writer counts them.
    ///
    /// The count is kept in memory, so it costs nothing to read. It covers the
    /// segments that the writer created and released.
    pub fn segment_count_estimate(&self) -> usize {
        self.segments.load(Ordering::Acquire)
    }

    /// Directory that holds the log segments.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Number of segment files currently retained in the log directory.
    pub fn segment_count(&self) -> SpydResult<usize> {
        Ok(segment::list_segments(&self.directory)?.len())
    }

    /// Size of the log on disk, in bytes.
    ///
    /// The size is measured from the files of the log, so it covers the
    /// segments that a reader would have to read. A segment that cannot be
    /// measured is left out of the total, and a directory that cannot be read
    /// yields no size at all.
    pub fn size_bytes(&self) -> u64 {
        let Ok(segments) = segment::list_segments(&self.directory) else {
            return 0;
        };

        segments
            .iter()
            .filter_map(|segment| std::fs::metadata(&segment.path).ok())
            .map(|metadata| metadata.len())
            .sum()
    }

    /// Delete segment files whose records are all covered by `flushed_lsn`.
    ///
    /// A segment may be removed only when the segment that follows it starts
    /// at or before `flushed_lsn + 1`, which proves that every record inside
    /// it has already been persisted into the row store. The first sequence
    /// number of the following segment is only known when its header verified
    /// or when one of its records could be read, so a segment whose first
    /// sequence number is unknown never releases the segment before it.
    pub fn prune_flushed(&self, flushed_lsn: LogSequenceNumber) -> SpydResult<usize> {
        let segments = segment::list_segments(&self.directory)?;
        let mut removed = 0usize;

        for window in segments.windows(2) {
            let (current, next) = (&window[0], &window[1]);
            let Some(next_first_lsn) = next.first_lsn else {
                continue;
            };
            if next_first_lsn <= flushed_lsn + 1 && current.path.exists() {
                std::fs::remove_file(&current.path)?;
                removed += 1;
            }
        }

        self.segments.store(
            segments.len().saturating_sub(removed).max(1),
            Ordering::Release,
        );

        Ok(removed)
    }

    /// Stop the flusher thread after draining everything that is buffered.
    ///
    /// Closing is idempotent: the first call drains the log and joins the
    /// flusher, and later calls report the recorded failure, if any.
    pub fn close(&self) -> SpydResult<()> {
        self.shutting_down.store(true, Ordering::SeqCst);

        {
            let mut state = self.shared.state.lock();
            state.closed = true;
        }
        self.shared.flush_signal.notify_all();

        let handle = self.flusher.lock().take();
        if let Some(flusher) = handle {
            flusher.join().map_err(|_| {
                SpydError::Storage(StorageError::WalError(
                    "write-ahead log flusher panicked".to_owned(),
                ))
            })?;
        }

        let state = self.shared.state.lock();
        match &state.failure {
            Some(failure) => Err(SpydError::Storage(StorageError::WalError(failure.clone()))),
            None => Ok(()),
        }
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        if !self.shutting_down.swap(true, Ordering::SeqCst) {
            let _ = self.close();
        }
    }
}

/// Prepare the log for appending and report what had to be repaired.
///
/// The tail of the last segment is cut back to the last record that verifies.
/// The bytes that are discarded are the remains of a record whose write was
/// interrupted, or the remains of a record that no longer matches its
/// checksum. Nothing that a reader could reach is discarded: a reader stops at
/// the first record that fails its checksum, so the records behind such a
/// record were already out of reach.
fn prepare_log(
    segments: &[SegmentInfo],
    minimum_lsn: LogSequenceNumber,
) -> SpydResult<(LogSequenceNumber, LogRepair, u64)> {
    let mut repair = LogRepair {
        recovered_headers: segments
            .iter()
            .filter(|segment| segment.header_trust == HeaderTrust::Recovered)
            .count() as u64,
        discarded_bytes: 0,
        rewritten_headers: 0,
    };

    let Some(last) = segments.last() else {
        return Ok((minimum_lsn + 1, repair, SEGMENT_HEADER_SIZE as u64));
    };

    if last.size_bytes < SEGMENT_HEADER_SIZE as u64 {
        let next_lsn = next_lsn_after(segments, minimum_lsn)?;
        rewrite_segment_header(last, next_lsn)?;
        repair.rewritten_headers = 1;
        return Ok((next_lsn, repair, SEGMENT_HEADER_SIZE as u64));
    }

    let scan = scan_segment(&last.path)?;
    let next_lsn = match scan.last_valid_lsn {
        Some(lsn) => lsn.max(minimum_lsn) + 1,
        None => next_lsn_after(segments, minimum_lsn)?,
    };

    // Behind the last record that verifies there is either the zeros of a
    // preallocated segment, which is the normal state, or the remains of a
    // torn or unreadable record. Those remains are overwritten with zeros, so
    // the space stays allocated and nothing stale can ever be read behind
    // the end of the log.
    if scan.valid_end < last.size_bytes {
        let damaged = damaged_tail_bytes(&last.path, scan.valid_end)?;
        if damaged > 0 {
            zero_segment_tail(&last.path, scan.valid_end, last.size_bytes)?;
            repair.discarded_bytes = damaged;
            log::warn!(
                "discarded {} bytes from the tail of the log segment {}, which ended in a torn \
                 or unreadable record",
                repair.discarded_bytes,
                last.path.display()
            );
        }
    }

    Ok((next_lsn, repair, scan.valid_end))
}

/// How many bytes behind `from` are not zero: the remains of a damaged record.
fn damaged_tail_bytes(path: &Path, from: u64) -> SpydResult<u64> {
    use std::io::Read;
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(from))?;
    let mut buffer = vec![0u8; 64 * 1024];
    let mut offset = from;
    let mut last_nonzero = None;
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        if let Some(position) = buffer[..read].iter().rposition(|byte| *byte != 0) {
            last_nonzero = Some(offset + position as u64);
        }
        offset += read as u64;
    }
    Ok(last_nonzero.map_or(0, |last| last + 1 - from))
}

/// Overwrite `[from, to)` of a segment with zeros and make it durable.
fn zero_segment_tail(path: &Path, from: u64, to: u64) -> SpydResult<()> {
    let mut file = OpenOptions::new().write(true).open(path)?;
    file.seek(SeekFrom::Start(from))?;
    write_zeros(&mut file, to.saturating_sub(from))?;
    file.sync_all()?;
    Ok(())
}

/// Write `count` zero bytes at the current position.
fn write_zeros(file: &mut File, count: u64) -> SpydResult<()> {
    const CHUNK: usize = 1024 * 1024;
    let zeros = vec![0u8; CHUNK.min(count as usize).max(1)];
    let mut left = count;
    while left > 0 {
        let step = left.min(zeros.len() as u64) as usize;
        file.write_all(&zeros[..step])?;
        left -= step as u64;
    }
    Ok(())
}

/// The records that a scan of a segment found.
struct SegmentScan {
    /// Offset just behind the last record that verifies.
    valid_end: u64,

    /// Sequence number of the last record that verifies.
    last_valid_lsn: Option<LogSequenceNumber>,
}

/// Scan the records of a segment and report how far the records that verify
/// reach.
///
/// The scan stops at the first record that does not verify, because a reader
/// stops at the same place and no record behind it can be reached.
fn scan_segment(path: &Path) -> SpydResult<SegmentScan> {
    let mut reader = SegmentReader::open(path)?;
    let mut valid_end = SEGMENT_HEADER_SIZE as u64;
    let mut last_valid_lsn = None;

    while let SegmentRead::Record(frame) = reader.read_record()? {
        match decode_frame_lsn(&frame) {
            Ok(lsn) => {
                valid_end += frame.len() as u64;
                last_valid_lsn = Some(lsn);
            }
            Err(_) => break,
        }
    }

    Ok(SegmentScan {
        valid_end,
        last_valid_lsn,
    })
}

/// Find the sequence number that the next record appended to the log must use.
///
/// The sequence number is taken from the last record of the log that verifies.
/// A segment that holds no record that verifies is passed over, so a segment
/// whose records were all lost does not hand the sequence numbers of the log
/// back.
fn next_lsn_after(
    segments: &[SegmentInfo],
    minimum_lsn: LogSequenceNumber,
) -> SpydResult<LogSequenceNumber> {
    for segment in segments.iter().rev() {
        if segment.size_bytes < SEGMENT_HEADER_SIZE as u64 {
            continue;
        }
        let scan = scan_segment(&segment.path)?;
        if let Some(lsn) = scan.last_valid_lsn {
            return Ok(lsn.max(minimum_lsn) + 1);
        }
    }

    Ok(minimum_lsn + 1)
}

/// Give a segment whose header was interrupted a header that verifies again.
///
/// The write of the header of a segment is finished and made durable before
/// the first record is appended to it, so a segment that is shorter than its
/// header holds no record at all. The segment is given a header again so that
/// the records that are appended to it can be read back.
fn rewrite_segment_header(info: &SegmentInfo, first_lsn: LogSequenceNumber) -> SpydResult<()> {
    let previous_segment_id = if info.segment_id == 0 {
        segment::NO_PREVIOUS_SEGMENT
    } else {
        info.segment_id - 1
    };

    let header = SegmentHeader::new(
        info.segment_id,
        previous_segment_id,
        first_lsn,
        spyd_core::util::wall_clock_us(),
    );

    let mut file = OpenOptions::new().write(true).open(&info.path)?;
    file.set_len(0)?;
    file.write_all(&header.encode())?;
    file.sync_all()?;

    Ok(())
}

fn flusher_loop(
    shared: Arc<Shared>,
    directory: PathBuf,
    durability: WalDurability,
    group_commit_interval: Duration,
    segment_size: u64,
    segment_state: Option<ActiveSegment>,
    segments: Arc<AtomicUsize>,
) {
    let mut segment_state = segment_state;

    loop {
        let (mut data, target_lsn, first_lsn, forced) = {
            let mut state = shared.state.lock();
            while state.active.is_empty() && !state.closed && !state.sync_requested {
                shared.flush_signal.wait(&mut state);
            }
            if state.active.is_empty() && state.closed {
                break;
            }
            let forced = std::mem::take(&mut state.sync_requested);

            if durability == WalDurability::Batch && !state.closed {
                let deadline = Instant::now() + group_commit_interval;
                while state.active.len() < BATCH_FLUSH_THRESHOLD && Instant::now() < deadline {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    shared.flush_signal.wait_for(&mut state, remaining);
                }
            }

            let target_lsn = state.pending_lsn;
            let first_lsn = state.active_first_lsn;
            let mut data = std::mem::take(&mut state.spare);
            std::mem::swap(&mut state.active, &mut data);
            (data, target_lsn, first_lsn, forced)
        };

        let synchronise = forced || durability != WalDurability::Async;
        let outcome = write_batch(
            &mut segment_state,
            &directory,
            &data,
            first_lsn,
            segment_size,
            synchronise,
            &segments,
        );

        data.clear();

        {
            let mut state = shared.state.lock();
            state.spare = data;
            match &outcome {
                Ok(()) => {
                    state.synced_lsn = target_lsn;
                    if synchronise {
                        if target_lsn > state.durable_lsn {
                            state.durable_groups = state.durable_groups.saturating_add(1);
                        }
                        state.durable_lsn = target_lsn;
                    }
                }
                Err(error) => state.failure = Some(error.to_string()),
            }
        }
        shared.sync_signal.notify_all();

        if outcome.is_err() {
            return;
        }
    }

    // The records that the asynchronous mode never synchronised are made
    // durable when the log closes.
    if let Some(segment) = segment_state {
        let mut state = shared.state.lock();
        match segment.file.sync_all() {
            Ok(()) => state.durable_lsn = state.synced_lsn,
            Err(error) => state.failure = Some(error.to_string()),
        }
        drop(state);
        shared.sync_signal.notify_all();
    }
}

fn write_batch(
    segment_state: &mut Option<ActiveSegment>,
    directory: &Path,
    data: &[u8],
    first_lsn: LogSequenceNumber,
    segment_size: u64,
    synchronise: bool,
    segments: &AtomicUsize,
) -> SpydResult<()> {
    let segment = match segment_state {
        Some(segment) => segment,
        None => {
            return Err(SpydError::Storage(StorageError::WalError(
                "write-ahead log flusher stopped".to_owned(),
            )));
        }
    };

    if segment.bytes_written + data.len() as u64 > segment_size && !data.is_empty() {
        segment.file.sync_all()?;
        let previous_segment_id = segment.segment_id;
        let next_segment_id = previous_segment_id + 1;
        let file = create_segment_file(
            directory,
            next_segment_id,
            previous_segment_id,
            first_lsn,
            segment_size,
        )?;
        *segment = ActiveSegment {
            file,
            segment_id: next_segment_id,
            bytes_written: SEGMENT_HEADER_SIZE as u64,
            allocated: initial_allocation(segment_size),
        };
        segments.fetch_add(1, Ordering::AcqRel);
    }

    segment.reserve(data.len() as u64, segment_size)?;
    segment.file.write_all(data)?;
    segment.bytes_written += data.len() as u64;

    if synchronise {
        segment.file.sync_data()?;
    }

    Ok(())
}

struct ActiveSegment {
    file: File,
    segment_id: u64,
    bytes_written: u64,
    /// The zero-filled length of the file; writes below it change no
    /// filesystem metadata.
    allocated: u64,
}

impl ActiveSegment {
    /// Make sure `[bytes_written, bytes_written + len)` is allocated,
    /// extending the zeros by at least one chunk, and sync the new length.
    fn reserve(&mut self, len: u64, segment_size: u64) -> SpydResult<()> {
        let needed = self.bytes_written + len;
        if needed <= self.allocated {
            return Ok(());
        }
        let target = needed.max((self.allocated + PREALLOCATION_CHUNK).min(segment_size));
        self.file.seek(SeekFrom::Start(self.allocated))?;
        write_zeros(&mut self.file, target - self.allocated)?;
        self.file.sync_all()?;
        self.allocated = target;
        self.file.seek(SeekFrom::Start(self.bytes_written))?;
        Ok(())
    }
}

/// Open the segment that the log appends to, positioned at `valid_end`, the
/// end of its last record that verifies.
///
/// Anything behind that point is zeros (a preallocated chunk, or a damaged
/// tail that the open already zeroed); the first append that passes the end
/// of the file extends it by a chunk.
fn open_active_segment(
    directory: &Path,
    segments: &[SegmentInfo],
    valid_end: u64,
    segment_size: u64,
) -> SpydResult<ActiveSegment> {
    // `segment_size` sizes the first chunk of a new segment.
    match segments.last() {
        Some(last) => {
            let mut file = OpenOptions::new().read(true).write(true).open(&last.path)?;
            let allocated = file.metadata()?.len().max(valid_end);
            file.seek(SeekFrom::Start(valid_end))?;
            Ok(ActiveSegment {
                file,
                segment_id: last.segment_id,
                bytes_written: valid_end,
                allocated,
            })
        }
        None => {
            let file =
                create_segment_file(directory, 0, segment::NO_PREVIOUS_SEGMENT, 1, segment_size)?;
            Ok(ActiveSegment {
                file,
                segment_id: 0,
                bytes_written: SEGMENT_HEADER_SIZE as u64,
                allocated: initial_allocation(segment_size),
            })
        }
    }
}

/// How far ahead of the write position a segment is zero-filled.
///
/// Each extension is one metadata commit at the next sync; every sync in
/// between overwrites blocks that are already allocated and commits data
/// only. A chunk rather than the whole segment keeps an idle database (and
/// every tenant database) from holding a full segment of zeros.
const PREALLOCATION_CHUNK: u64 = 1024 * 1024;

/// The zero-filled length of a new segment: one chunk, within the segment.
fn initial_allocation(segment_size: u64) -> u64 {
    segment_size
        .min(SEGMENT_HEADER_SIZE as u64 + PREALLOCATION_CHUNK)
        .max(SEGMENT_HEADER_SIZE as u64)
}

/// Create a segment, zero-filled for its first chunk, positioned for the
/// first record.
///
/// The zeros are written, not reserved: a reserved range is "unwritten" to
/// the filesystem, and the first write into it would still commit metadata
/// at every sync. With the blocks written once here, an append overwrites
/// allocated data and `fdatasync` makes it durable without a journal commit.
fn create_segment_file(
    directory: &Path,
    segment_id: u64,
    previous_segment_id: u64,
    first_lsn: LogSequenceNumber,
    segment_size: u64,
) -> SpydResult<File> {
    let path = directory.join(segment::segment_file_name(segment_id));
    let mut file = crate::security::open_private_file(&path)?;
    file.set_len(0)?;

    let header = SegmentHeader::new(
        segment_id,
        previous_segment_id,
        first_lsn,
        spyd_core::util::wall_clock_us(),
    );
    file.write_all(&header.encode())?;
    write_zeros(
        &mut file,
        initial_allocation(segment_size) - SEGMENT_HEADER_SIZE as u64,
    )?;
    file.sync_all()?;
    file.seek(SeekFrom::Start(SEGMENT_HEADER_SIZE as u64))?;

    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use spyd_core::config::WalConfig;
    use tempfile::TempDir;

    fn config(durability: WalDurability) -> WalConfig {
        WalConfig {
            durability,
            group_commit_interval: Duration::from_millis(1),
            ..WalConfig::default()
        }
    }

    #[test]
    fn test_append_assigns_monotonic_lsns() {
        let dir = TempDir::new().unwrap();
        let writer = WalWriter::open(dir.path(), &config(WalDurability::Sync)).unwrap();

        let first = writer
            .append(&Record::Insert {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            })
            .unwrap();
        let second = writer
            .append(&Record::Update {
                key: b"a".to_vec(),
                value: b"2".to_vec(),
            })
            .unwrap();

        assert_eq!(second, first + 1);
        writer.close().unwrap();
    }

    fn small_segments(durability: WalDurability) -> WalConfig {
        WalConfig {
            segment_size: 64 * 1024,
            ..config(durability)
        }
    }

    fn insert(writer: &WalWriter, key: &str) -> LogSequenceNumber {
        writer
            .append(&Record::Insert {
                key: key.as_bytes().to_vec(),
                value: b"v".to_vec(),
            })
            .unwrap()
    }

    fn replayed_keys(directory: &Path) -> (Vec<Vec<u8>>, bool) {
        let reader = crate::wal::reader::WalReader::open(directory).unwrap();
        let mut keys = Vec::new();
        let summary = reader
            .replay(1, |frame| {
                if let Some(key) = frame.record.key() {
                    keys.push(key.to_vec());
                }
                Ok(())
            })
            .unwrap();
        (keys, summary.truncated_tail)
    }

    #[test]
    fn a_segment_is_preallocated_and_reopens_at_its_logical_end() {
        let dir = TempDir::new().unwrap();
        let cfg = small_segments(WalDurability::Sync);
        {
            let writer = WalWriter::open(dir.path(), &cfg).unwrap();
            insert(&writer, "a");
            insert(&writer, "b");
            writer.close().unwrap();
        }
        let segment = dir.path().join(segment::segment_file_name(0));
        assert_eq!(
            std::fs::metadata(&segment).unwrap().len(),
            initial_allocation(cfg.segment_size),
            "the segment is zero-filled ahead of the writer"
        );
        // Reopening appends right behind the last record, not behind the zeros.
        {
            let writer = WalWriter::open(dir.path(), &cfg).unwrap();
            assert_eq!(writer.repair().discarded_bytes, 0, "zeros are not damage");
            assert_eq!(insert(&writer, "c"), 3);
            writer.close().unwrap();
        }
        let (keys, torn) = replayed_keys(dir.path());
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert!(!torn);
        assert_eq!(
            std::fs::metadata(&segment).unwrap().len(),
            initial_allocation(cfg.segment_size)
        );
    }

    #[test]
    fn a_torn_record_in_a_preallocated_segment_is_zeroed_and_the_log_continues() {
        let dir = TempDir::new().unwrap();
        let cfg = small_segments(WalDurability::Sync);
        let end_of_b = {
            let writer = WalWriter::open(dir.path(), &cfg).unwrap();
            insert(&writer, "a");
            insert(&writer, "b");
            writer.close().unwrap();
            scan_segment(&dir.path().join(segment::segment_file_name(0)))
                .unwrap()
                .valid_end
        };
        // A crash tore the next record: half a header behind the last one.
        {
            let mut file = OpenOptions::new()
                .write(true)
                .open(dir.path().join(segment::segment_file_name(0)))
                .unwrap();
            file.seek(SeekFrom::Start(end_of_b)).unwrap();
            file.write_all(&[0x2A, 0, 0, 0, 0x99, 0x17, 0, 1, 2, 3])
                .unwrap();
            file.sync_all().unwrap();
        }
        {
            let writer = WalWriter::open(dir.path(), &cfg).unwrap();
            assert_eq!(
                writer.repair().discarded_bytes,
                10,
                "only the torn bytes are discarded"
            );
            assert_eq!(insert(&writer, "c"), 3);
            writer.close().unwrap();
        }
        let (keys, torn) = replayed_keys(dir.path());
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert!(!torn, "the repaired log reads cleanly to its end");
    }

    #[test]
    fn rotation_preallocates_each_new_segment() {
        let dir = TempDir::new().unwrap();
        let cfg = small_segments(WalDurability::Sync);
        let writer = WalWriter::open(dir.path(), &cfg).unwrap();
        let big = vec![7u8; 8 * 1024];
        for index in 0..20u32 {
            writer
                .append(&Record::Insert {
                    key: index.to_be_bytes().to_vec(),
                    value: big.clone(),
                })
                .unwrap();
        }
        writer.close().unwrap();
        let segments = segment::list_segments(dir.path()).unwrap();
        assert!(segments.len() >= 3, "the log rotated");
        for info in &segments {
            assert!(
                info.size_bytes >= initial_allocation(cfg.segment_size).min(cfg.segment_size),
                "segment {} is preallocated",
                info.segment_id
            );
        }
        assert_eq!(replayed_keys(dir.path()).0.len(), 20);
    }

    #[test]
    fn test_append_survives_reopen() {
        let dir = TempDir::new().unwrap();
        {
            let writer = WalWriter::open(dir.path(), &config(WalDurability::Sync)).unwrap();
            writer
                .append(&Record::Insert {
                    key: b"a".to_vec(),
                    value: b"1".to_vec(),
                })
                .unwrap();
            writer
                .append(&Record::Insert {
                    key: b"b".to_vec(),
                    value: b"2".to_vec(),
                })
                .unwrap();
            writer.close().unwrap();
        }

        let writer = WalWriter::open(dir.path(), &config(WalDurability::Sync)).unwrap();
        let lsn = writer
            .append(&Record::Insert {
                key: b"c".to_vec(),
                value: b"3".to_vec(),
            })
            .unwrap();
        assert_eq!(lsn, 3);
        writer.close().unwrap();
    }

    #[test]
    fn test_a_record_that_cannot_be_encoded_does_not_consume_a_sequence_number() {
        let dir = TempDir::new().unwrap();
        let writer = WalWriter::open(dir.path(), &config(WalDurability::Sync)).unwrap();

        let oversized = vec![0xABu8; 2 * 1024 * 1024];
        let error = writer
            .stage(&Record::Insert {
                key: b"key".to_vec(),
                value: oversized,
            })
            .unwrap_err();
        assert!(
            error.to_string().contains("limit"),
            "unexpected error: {error}"
        );

        assert_eq!(writer.next_lsn(), 1);

        let lsn = writer
            .append(&Record::Insert {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            })
            .unwrap();
        assert_eq!(lsn, 1);
        writer.close().unwrap();
    }

    #[test]
    fn test_async_durability_does_not_block() {
        let dir = TempDir::new().unwrap();
        let writer = WalWriter::open(dir.path(), &config(WalDurability::Async)).unwrap();
        writer
            .append(&Record::Insert {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            })
            .unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn test_segment_rotation_creates_multiple_files() {
        let dir = TempDir::new().unwrap();
        let mut cfg = config(WalDurability::Sync);
        cfg.segment_size = 1024;

        let writer = WalWriter::open(dir.path(), &cfg).unwrap();
        for index in 0..64u16 {
            writer
                .append(&Record::Insert {
                    key: index.to_le_bytes().to_vec(),
                    value: vec![0xAB; 128],
                })
                .unwrap();
        }
        writer.close().unwrap();

        let segments = segment::list_segments(dir.path()).unwrap();
        assert!(segments.len() > 1, "expected the log to roll over segments");
    }

    #[test]
    fn test_prune_removes_fully_flushed_segments() {
        let dir = TempDir::new().unwrap();
        let mut cfg = config(WalDurability::Sync);
        cfg.segment_size = 1024;

        let writer = WalWriter::open(dir.path(), &cfg).unwrap();
        for index in 0..64u16 {
            writer
                .append(&Record::Insert {
                    key: index.to_le_bytes().to_vec(),
                    value: vec![0xAB; 128],
                })
                .unwrap();
        }
        let last_lsn = writer.last_lsn();
        writer.close().unwrap();

        let before = segment::list_segments(dir.path()).unwrap().len();
        let writer = WalWriter::open(dir.path(), &cfg).unwrap();
        let removed = writer.prune_flushed(last_lsn).unwrap();
        assert!(removed > 0);
        let after = segment::list_segments(dir.path()).unwrap().len();
        assert_eq!(after, before - removed);
    }
}
