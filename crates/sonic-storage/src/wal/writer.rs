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
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use sonic_core::config::{WalConfig, WalDurability};
use sonic_core::error::StorageError;
use sonic_core::{LogSequenceNumber, SonicError, SonicResult};

use super::record::Record;
use super::segment::{self, SEGMENT_HEADER_SIZE, SegmentHeader, SegmentInfo};

/// Buffer size used when draining the log to the operating system.
const FLUSH_BUFFER_SIZE: usize = 64 * 1024;

/// Amount of buffered data that forces an early flush in batch durability mode.
const BATCH_FLUSH_THRESHOLD: usize = 1024 * 1024;

struct WalState {
    active: Vec<u8>,
    spare: Vec<u8>,
    pending_lsn: LogSequenceNumber,
    active_first_lsn: LogSequenceNumber,
    synced_lsn: LogSequenceNumber,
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
}

impl WalWriter {
    /// Open or create a write-ahead log rooted at `directory`.
    pub fn open(directory: &Path, config: &WalConfig) -> SonicResult<Self> {
        crate::security::create_private_directory(directory)?;

        let segments = segment::list_segments(directory)?;
        let next_lsn = match segments.last() {
            Some(last) => last_lsn_of(last)? + 1,
            None => 1,
        };

        let shared = Arc::new(Shared {
            state: Mutex::new(WalState {
                active: Vec::with_capacity(FLUSH_BUFFER_SIZE),
                spare: Vec::with_capacity(FLUSH_BUFFER_SIZE),
                pending_lsn: next_lsn - 1,
                active_first_lsn: next_lsn,
                synced_lsn: next_lsn - 1,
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
        };

        let flusher_shared = Arc::clone(&shared);
        let flusher_directory = directory.to_path_buf();
        let flusher_durability = config.durability;
        let flusher_interval = config.group_commit_interval;
        let flusher_segment_size = config.segment_size;

        let handle = thread::Builder::new()
            .name("sonic-wal-flusher".into())
            .spawn(move || {
                flusher_loop(
                    flusher_shared,
                    flusher_directory,
                    flusher_durability,
                    flusher_interval,
                    flusher_segment_size,
                )
            })?;
        *writer.flusher.lock() = Some(handle);

        Ok(writer)
    }

    /// Buffer a record and return the sequence number assigned to it.
    ///
    /// The record is not durable when this call returns. Use
    /// [`WalWriter::wait_until_durable`] to wait for the group commit that
    /// publishes it. Separating the two steps lets a caller publish a write
    /// to its in-memory state while the log position is still held, which is
    /// what keeps the order of the log and the order of the visible writes
    /// in agreement.
    pub fn stage(&self, record: &Record) -> SonicResult<LogSequenceNumber> {
        let lsn = {
            let mut state = self.shared.state.lock();
            if let Some(failure) = &state.failure {
                return Err(SonicError::Storage(StorageError::WalError(failure.clone())));
            }
            if state.closed {
                return Err(SonicError::Storage(StorageError::WalError(
                    "write-ahead log is closed".to_owned(),
                )));
            }

            let lsn = state.next_lsn;
            state.next_lsn += 1;
            if state.active.is_empty() {
                state.active_first_lsn = lsn;
            }
            state.active.extend_from_slice(&record.encode(lsn)?);
            state.pending_lsn = lsn;
            lsn
        };

        self.shared.flush_signal.notify_one();

        Ok(lsn)
    }

    /// Wait until the record with the given sequence number is durable.
    pub fn wait_until_durable(&self, lsn: LogSequenceNumber) -> SonicResult<()> {
        if self.durability == WalDurability::Async {
            return Ok(());
        }

        let mut state = self.shared.state.lock();
        while state.synced_lsn < lsn {
            if let Some(failure) = &state.failure {
                return Err(SonicError::Storage(StorageError::WalError(failure.clone())));
            }
            self.shared.sync_signal.wait(&mut state);
        }

        Ok(())
    }

    /// Append a record and wait for it to reach the configured durability point.
    pub fn append(&self, record: &Record) -> SonicResult<LogSequenceNumber> {
        let lsn = self.stage(record)?;
        self.wait_until_durable(lsn)?;

        Ok(lsn)
    }

    /// Force every buffered record to durable storage.
    pub fn sync(&self) -> SonicResult<()> {
        let target = {
            let state = self.shared.state.lock();
            state.pending_lsn
        };
        self.wait_until_durable(target)
    }

    /// Sequence number of the most recently appended record.
    pub fn last_lsn(&self) -> LogSequenceNumber {
        self.shared.state.lock().pending_lsn
    }

    /// Sequence number that will be assigned to the next appended record.
    pub fn next_lsn(&self) -> LogSequenceNumber {
        self.shared.state.lock().next_lsn
    }

    /// Number of segment files currently retained in the log directory.
    pub fn segment_count(&self) -> SonicResult<usize> {
        Ok(segment::list_segments(&self.directory)?.len())
    }

    /// Delete segment files whose records are all covered by `flushed_lsn`.
    ///
    /// A segment may be removed only when the segment that follows it starts
    /// at or before `flushed_lsn + 1`, which proves that every record inside
    /// it has already been persisted into the row store.
    pub fn prune_flushed(&self, flushed_lsn: LogSequenceNumber) -> SonicResult<usize> {
        let segments = segment::list_segments(&self.directory)?;
        let mut removed = 0usize;

        for window in segments.windows(2) {
            let (current, next) = (&window[0], &window[1]);
            if next.header.first_lsn <= flushed_lsn + 1 && current.path.exists() {
                std::fs::remove_file(&current.path)?;
                removed += 1;
            }
        }

        Ok(removed)
    }

    /// Stop the flusher thread after draining everything that is buffered.
    ///
    /// Closing is idempotent: the first call drains the log and joins the
    /// flusher, and later calls report the recorded failure, if any.
    pub fn close(&self) -> SonicResult<()> {
        self.shutting_down.store(true, Ordering::SeqCst);

        {
            let mut state = self.shared.state.lock();
            state.closed = true;
        }
        self.shared.flush_signal.notify_all();

        let handle = self.flusher.lock().take();
        if let Some(flusher) = handle {
            flusher.join().map_err(|_| {
                SonicError::Storage(StorageError::WalError(
                    "write-ahead log flusher panicked".to_owned(),
                ))
            })?;
        }

        let state = self.shared.state.lock();
        match &state.failure {
            Some(failure) => Err(SonicError::Storage(StorageError::WalError(failure.clone()))),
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

fn flusher_loop(
    shared: Arc<Shared>,
    directory: PathBuf,
    durability: WalDurability,
    group_commit_interval: Duration,
    segment_size: u64,
) {
    let mut segment_state = match open_active_segment(&directory) {
        Ok(state) => Some(state),
        Err(error) => {
            record_failure(&shared, error.to_string());
            return;
        }
    };

    loop {
        let (mut data, target_lsn, first_lsn) = {
            let mut state = shared.state.lock();
            while state.active.is_empty() && !state.closed {
                shared.flush_signal.wait(&mut state);
            }
            if state.active.is_empty() && state.closed {
                break;
            }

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
            (data, target_lsn, first_lsn)
        };

        let outcome = write_batch(
            &mut segment_state,
            &directory,
            &data,
            first_lsn,
            segment_size,
            durability,
        );

        data.clear();

        {
            let mut state = shared.state.lock();
            state.spare = data;
            match &outcome {
                Ok(()) => state.synced_lsn = target_lsn,
                Err(error) => state.failure = Some(error.to_string()),
            }
        }
        shared.sync_signal.notify_all();

        if outcome.is_err() {
            return;
        }
    }

    if let Some(segment) = segment_state {
        let _ = segment.file.sync_all();
    }
}

fn write_batch(
    segment_state: &mut Option<ActiveSegment>,
    directory: &Path,
    data: &[u8],
    first_lsn: LogSequenceNumber,
    segment_size: u64,
    durability: WalDurability,
) -> SonicResult<()> {
    let segment = match segment_state {
        Some(segment) => segment,
        None => {
            return Err(SonicError::Storage(StorageError::WalError(
                "write-ahead log flusher stopped".to_owned(),
            )));
        }
    };

    if segment.bytes_written + data.len() as u64 > segment_size && !data.is_empty() {
        segment.file.sync_all()?;
        let previous_segment_id = segment.segment_id;
        let next_segment_id = previous_segment_id + 1;
        let mut file =
            create_segment_file(directory, next_segment_id, previous_segment_id, first_lsn)?;
        file.seek(SeekFrom::End(0))?;
        *segment = ActiveSegment {
            file,
            segment_id: next_segment_id,
            bytes_written: SEGMENT_HEADER_SIZE as u64,
        };
    }

    let segment = segment_state.as_mut().unwrap();
    segment.file.write_all(data)?;
    segment.bytes_written += data.len() as u64;

    match durability {
        WalDurability::Async => {}
        WalDurability::Sync | WalDurability::Batch => {
            segment.file.sync_data()?;
        }
    }

    Ok(())
}

struct ActiveSegment {
    file: File,
    segment_id: u64,
    bytes_written: u64,
}

fn open_active_segment(directory: &Path) -> SonicResult<ActiveSegment> {
    let segments = segment::list_segments(directory)?;
    match segments.last() {
        Some(last) => {
            let mut file = OpenOptions::new().read(true).write(true).open(&last.path)?;
            file.seek(SeekFrom::End(0))?;
            Ok(ActiveSegment {
                file,
                segment_id: last.segment_id,
                bytes_written: last.size_bytes,
            })
        }
        None => {
            let file = create_segment_file(directory, 0, segment::NO_PREVIOUS_SEGMENT, 1)?;
            Ok(ActiveSegment {
                file,
                segment_id: 0,
                bytes_written: SEGMENT_HEADER_SIZE as u64,
            })
        }
    }
}

fn create_segment_file(
    directory: &Path,
    segment_id: u64,
    previous_segment_id: u64,
    first_lsn: LogSequenceNumber,
) -> SonicResult<File> {
    let path = directory.join(segment::segment_file_name(segment_id));
    let mut file = crate::security::open_private_file(&path)?;
    file.set_len(0)?;

    let header = SegmentHeader::new(
        segment_id,
        previous_segment_id,
        first_lsn,
        sonic_core::util::wall_clock_us(),
    );
    file.write_all(&header.encode())?;
    file.sync_all()?;

    Ok(file)
}

fn last_lsn_of(info: &SegmentInfo) -> SonicResult<LogSequenceNumber> {
    let mut reader = segment::SegmentReader::open(&info.path)?;
    let mut last = info.header.first_lsn.saturating_sub(1);

    while let segment::SegmentRead::Record(frame) = reader.read_record()? {
        if frame.len() >= 16 {
            last = u64::from_le_bytes(frame[8..16].try_into().unwrap());
        }
    }

    Ok(last)
}

fn record_failure(shared: &Shared, message: String) {
    {
        let mut state = shared.state.lock();
        state.failure = Some(message);
    }
    shared.sync_signal.notify_all();
}

#[cfg(test)]
mod tests {
    use super::*;
    use sonic_core::config::WalConfig;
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
