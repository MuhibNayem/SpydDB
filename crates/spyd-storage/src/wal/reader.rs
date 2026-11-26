//! Write-ahead log reader and crash recovery.
//!
//! Recovery replays the log in sequence order, and what it replays is always
//! a prefix of the log: every record from the checkpoint onwards, without a
//! gap, up to the first record that does not verify.
//!
//! Damage is only expected at the end of the last segment. A crash in the
//! middle of an append leaves a record there that was never acknowledged, and
//! a power loss can even let a later record of that last batch reach the disk
//! while an earlier one did not. The replay stops at the damage, and the
//! records that verify behind it are counted and reported, so that an
//! operator can see them.
//!
//! Every other segment was made durable in full before the log moved on to
//! the next one, so damage in it, or a gap between the sequence numbers of
//! two records, means that the disk lost acknowledged records. The replay
//! refuses to continue instead of applying the records behind the gap, which
//! would leave a store that holds later writes without the earlier ones.
//!
//! The checksum of a record covers the fields of its header as well as its
//! payload. The length, the type, and the sequence number decide how a record
//! is read and where it belongs in the log, so a record whose header was
//! damaged is rejected instead of being interpreted.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use spyd_core::error::StorageError;
use spyd_core::{LogSequenceNumber, SpydError, SpydResult};

use super::record::{Record, RecordFrame, decode_frame_lsn, decode_frame_with_cipher};
use super::segment::{self, HeaderTrust, SegmentInfo};
use crate::encryption::StorageCipher;

/// Outcome of a replay pass over the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplaySummary {
    /// Number of records handed to the replay handler.
    pub records_replayed: u64,

    /// Sequence number of the last record that was replayed.
    pub last_lsn: LogSequenceNumber,

    /// Whether the log ended with a record that failed validation.
    pub truncated_tail: bool,

    /// Number of records that verify but lie behind the damage at the end of
    /// the log, and that were therefore not replayed.
    ///
    /// The records were part of the last batch that the log was writing when
    /// it stopped, so they were never acknowledged. A power loss can make the
    /// disk keep a later record of a batch and lose an earlier one.
    pub records_after_damage: u64,
}

/// Largest distance from the last record that verified at which a record
/// behind the damage is still recognised as one of the log.
const RESYNC_LSN_WINDOW: u64 = 1 << 20;

/// Sequential reader over the segments of a write-ahead log.
pub struct WalReader {
    directory: PathBuf,
    segments: Vec<SegmentInfo>,
    cipher: Option<Arc<StorageCipher>>,
}

impl WalReader {
    /// Open the log stored in `directory` and index its segments.
    pub fn open(directory: &Path) -> SpydResult<Self> {
        Self::open_with_cipher(directory, None)
    }

    /// Open the log with storage encryption enabled.
    pub fn open_with_cipher(
        directory: &Path,
        cipher: Option<Arc<StorageCipher>>,
    ) -> SpydResult<Self> {
        let segments = segment::list_segments(directory)?;
        Ok(Self {
            directory: directory.to_path_buf(),
            segments,
            cipher,
        })
    }

    /// Number of segment files in the log.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Whether any segment of the log holds a record that verifies.
    pub fn has_records(&self) -> bool {
        self.segments
            .iter()
            .any(|segment| segment.first_lsn.is_some())
    }

    /// Number of segment files whose header did not verify.
    ///
    /// The identity of such a segment was recovered from the name of its file
    /// and the sequence range that it holds was recovered from the records
    /// inside it, so its records are still replayed.
    pub fn recovered_segment_count(&self) -> u64 {
        self.segments
            .iter()
            .filter(|segment| segment.header_trust == HeaderTrust::Recovered)
            .count() as u64
    }

    /// Sequence number of the earliest valid record present in the log, or
    /// `None` if the log holds no records.
    pub fn first_lsn(&self) -> SpydResult<Option<LogSequenceNumber>> {
        for info in &self.segments {
            let mut reader = segment::SegmentReader::open(&info.path)?;
            match reader.read_record()? {
                segment::SegmentRead::Record(frame) => {
                    let decoded = decode_frame_with_cipher(&frame, self.cipher.as_deref())?;
                    return Ok(Some(decoded.lsn));
                }
                segment::SegmentRead::EndOfSegment => continue,
                segment::SegmentRead::TornTail => return Ok(None),
            }
        }
        Ok(None)
    }

    /// Sequence number of the last checkpoint recorded in the log.
    pub fn last_checkpoint_lsn(&self) -> SpydResult<LogSequenceNumber> {
        let mut checkpoint = 0u64;

        for info in &self.segments {
            let mut reader = segment::SegmentReader::open(&info.path)?;
            while let segment::SegmentRead::Record(frame) = reader.read_record()? {
                let decoded = match decode_frame_with_cipher(&frame, self.cipher.as_deref()) {
                    Ok(decoded) => decoded,
                    Err(_) => break,
                };
                if let Record::Checkpoint { checkpoint_lsn } = decoded.record {
                    checkpoint = checkpoint_lsn;
                }
            }
        }

        Ok(checkpoint)
    }

    /// Replay every record with a sequence number at or above `from_lsn`.
    ///
    /// The handler receives each decoded record in log order. The replayed
    /// records are contiguous and start at `from_lsn`, and the replay stops at
    /// the first record of the last segment that does not verify. Damage in
    /// any other segment, and a gap in the sequence numbers, are reported as
    /// corruption.
    pub fn replay<F>(&self, from_lsn: LogSequenceNumber, handler: F) -> SpydResult<ReplaySummary>
    where
        F: FnMut(&RecordFrame) -> SpydResult<()>,
    {
        self.replay_until(from_lsn, None, handler)
    }

    /// Replay through `to_lsn`, or every record when `to_lsn` is `None`.
    ///
    /// A restore uses this to stop at a point-in-time target without applying
    /// records that were committed later. The summary's `last_lsn` is the
    /// last record actually applied, not the last record in the archive.
    pub fn replay_until<F>(
        &self,
        from_lsn: LogSequenceNumber,
        to_lsn: Option<LogSequenceNumber>,
        handler: F,
    ) -> SpydResult<ReplaySummary>
    where
        F: FnMut(&RecordFrame) -> SpydResult<()>,
    {
        self.replay_segments(0, from_lsn, to_lsn, handler)
    }

    /// Replay records in `[from_lsn, to_lsn]`, skipping verified leading
    /// segments whose successor already starts at or before `from_lsn`.
    ///
    /// Unlike [`Self::replay_until`], which scans from segment 0 to validate
    /// the full log during crash recovery, this method is O(delta segments)
    /// for incremental replica catch-up over a retained WAL archive.
    pub fn replay_range<F>(
        &self,
        from_lsn: LogSequenceNumber,
        to_lsn: Option<LogSequenceNumber>,
        handler: F,
    ) -> SpydResult<ReplaySummary>
    where
        F: FnMut(&RecordFrame) -> SpydResult<()>,
    {
        let mut start_segment = 0usize;
        while start_segment + 1 < self.segments.len() {
            let next = &self.segments[start_segment + 1];
            if next.header_trust == HeaderTrust::Verified
                && next.first_lsn.is_some_and(|first| first <= from_lsn)
            {
                start_segment += 1;
            } else {
                break;
            }
        }
        self.replay_segments(start_segment, from_lsn, to_lsn, handler)
    }

    fn replay_segments<F>(
        &self,
        start_segment: usize,
        from_lsn: LogSequenceNumber,
        to_lsn: Option<LogSequenceNumber>,
        mut handler: F,
    ) -> SpydResult<ReplaySummary>
    where
        F: FnMut(&RecordFrame) -> SpydResult<()>,
    {
        let mut summary = ReplaySummary {
            records_replayed: 0,
            last_lsn: from_lsn.saturating_sub(1),
            truncated_tail: false,
            records_after_damage: 0,
        };
        let mut last_verified: Option<LogSequenceNumber> = None;
        let last_segment = self.segments.len().saturating_sub(1);

        for (position, info) in self.segments.iter().enumerate().skip(start_segment) {
            let mut reader = segment::SegmentReader::open(&info.path)?;
            let mut offset = segment::SEGMENT_HEADER_SIZE as u64;

            loop {
                let frame = match reader.read_record()? {
                    segment::SegmentRead::Record(frame) => frame,
                    segment::SegmentRead::EndOfSegment => break,
                    segment::SegmentRead::TornTail => Vec::new(),
                };

                let decoded = if frame.is_empty() {
                    Err(())
                } else {
                    match decode_frame_with_cipher(&frame, self.cipher.as_deref()) {
                        Ok(decoded) => Ok(decoded),
                        Err(SpydError::Storage(StorageError::WalChecksumMismatch { .. })) => {
                            Err(())
                        }
                        Err(error) => return Err(error),
                    }
                };

                let Ok(decoded) = decoded else {
                    if position != last_segment {
                        return Err(SpydError::Corruption(format!(
                            "write-ahead log segment {} is damaged at byte {offset}, and the {} \
                             segments behind it hold records that cannot be replayed without it",
                            info.path.display(),
                            last_segment - position
                        )));
                    }
                    summary.truncated_tail = true;
                    summary.records_after_damage =
                        count_records_after(&info.path, offset, last_verified)?;
                    return Ok(summary);
                };

                offset += frame.len() as u64;
                last_verified = Some(decoded.lsn);

                if decoded.lsn < from_lsn {
                    continue;
                }
                if to_lsn.is_some_and(|limit| decoded.lsn > limit) {
                    return Ok(summary);
                }

                let expected = if summary.records_replayed == 0 {
                    from_lsn
                } else {
                    summary.last_lsn + 1
                };
                if decoded.lsn != expected {
                    return Err(SpydError::Corruption(format!(
                        "the write-ahead log jumps from sequence number {} to {}, so the \
                         records in between are lost",
                        expected.saturating_sub(1),
                        decoded.lsn
                    )));
                }

                handler(&decoded)?;
                summary.records_replayed += 1;
                summary.last_lsn = decoded.lsn;
            }
        }

        Ok(summary)
    }

    /// Verify that every record in the log can be decoded with the configured
    /// cipher, without enforcing sequence continuity.
    ///
    /// This is the retirement check: a reader constructed with an active-only
    /// cipher fails here when any segment still needs a retained old key.
    pub fn verify_cipher(&self) -> SpydResult<u64> {
        let mut records = 0u64;
        for info in &self.segments {
            let mut reader = segment::SegmentReader::open(&info.path)?;
            while let segment::SegmentRead::Record(frame) = reader.read_record()? {
                decode_frame_with_cipher(&frame, self.cipher.as_deref())?;
                records += 1;
            }
        }
        Ok(records)
    }

    /// Directory that holds the log segments.
    pub fn directory(&self) -> &Path {
        &self.directory
    }
}

/// Count the records that verify behind the damage at `damaged_at`.
///
/// A record is recognised by its header before its checksum is computed: its
/// sequence number has to lie within a window behind the last record that
/// verified, and its length has to fit into the segment. The search is
/// therefore linear in the size of the damaged tail.
fn count_records_after(
    path: &Path,
    damaged_at: u64,
    last_verified: Option<LogSequenceNumber>,
) -> SpydResult<u64> {
    let bytes = std::fs::read(path)?;
    let after = last_verified.unwrap_or(0);
    let mut offset = damaged_at as usize + 1;
    let mut found = 0u64;

    while offset + super::record::RECORD_HEADER_SIZE <= bytes.len() {
        let header = &bytes[offset..offset + super::record::RECORD_HEADER_SIZE];
        let payload_len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
        let lsn = u64::from_le_bytes(header[8..16].try_into().unwrap());
        let end = offset + super::record::RECORD_HEADER_SIZE + payload_len;

        if lsn > after
            && lsn <= after.saturating_add(RESYNC_LSN_WINDOW)
            && payload_len <= super::record::MAX_FRAME_PAYLOAD_SIZE as usize
            && end <= bytes.len()
            && decode_frame_lsn(&bytes[offset..end]).is_ok()
        {
            found += 1;
            offset = end;
        } else {
            offset += 1;
        }
    }

    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::writer::WalWriter;
    use spyd_core::config::{WalConfig, WalDurability};
    use std::time::Duration;
    use tempfile::TempDir;

    fn config() -> WalConfig {
        WalConfig {
            durability: WalDurability::Sync,
            group_commit_interval: Duration::from_millis(1),
            ..WalConfig::default()
        }
    }

    fn write_sample(dir: &Path) {
        let writer = WalWriter::open(dir, &config()).unwrap();
        writer
            .append(&Record::Insert {
                key: b"a".to_vec(),
                value: b"1".to_vec(),
            })
            .unwrap();
        writer
            .append(&Record::Update {
                key: b"a".to_vec(),
                value: b"2".to_vec(),
            })
            .unwrap();
        writer
            .append(&Record::Checkpoint { checkpoint_lsn: 2 })
            .unwrap();
        writer
            .append(&Record::Delete { key: b"a".to_vec() })
            .unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn test_replay_returns_records_in_order() {
        let dir = TempDir::new().unwrap();
        write_sample(dir.path());

        let reader = WalReader::open(dir.path()).unwrap();
        let mut seen = Vec::new();
        let summary = reader
            .replay(1, |frame| {
                seen.push(frame.lsn);
                Ok(())
            })
            .unwrap();

        assert_eq!(seen, vec![1, 2, 3, 4]);
        assert_eq!(summary.records_replayed, 4);
        assert_eq!(summary.last_lsn, 4);
        assert!(!summary.truncated_tail);
    }

    #[test]
    fn test_replay_skips_records_below_from_lsn() {
        let dir = TempDir::new().unwrap();
        write_sample(dir.path());

        let reader = WalReader::open(dir.path()).unwrap();
        let mut seen = Vec::new();
        reader
            .replay(3, |frame| {
                seen.push(frame.lsn);
                Ok(())
            })
            .unwrap();

        assert_eq!(seen, vec![3, 4]);
    }

    #[test]
    fn test_replay_reports_last_checkpoint() {
        let dir = TempDir::new().unwrap();
        write_sample(dir.path());

        let reader = WalReader::open(dir.path()).unwrap();
        assert_eq!(reader.last_checkpoint_lsn().unwrap(), 2);
    }

    #[test]
    fn test_replay_stops_at_corrupted_record() {
        let dir = TempDir::new().unwrap();
        write_sample(dir.path());

        // Damage the last byte of the last record. The segment is zero-filled
        // ahead of the writer, so the end of the records is found by reading
        // them, not from the length of the file.
        let path = dir.path().join(segment::segment_file_name(0));
        let mut end = segment::SEGMENT_HEADER_SIZE;
        let mut segment_reader = segment::SegmentReader::open(&path).unwrap();
        while let segment::SegmentRead::Record(frame) = segment_reader.read_record().unwrap() {
            end += frame.len();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[end - 1] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let reader = WalReader::open(dir.path()).unwrap();
        let summary = reader.replay(1, |_| Ok(())).unwrap();

        assert_eq!(summary.records_replayed, 3);
        assert!(summary.truncated_tail);
    }

    #[test]
    fn test_a_torn_tail_is_repaired_so_that_the_records_after_it_are_readable() {
        let dir = TempDir::new().unwrap();
        {
            let writer = WalWriter::open(dir.path(), &config()).unwrap();
            writer
                .append(&Record::Insert {
                    key: b"a".to_vec(),
                    value: b"1".to_vec(),
                })
                .unwrap();
            writer.close().unwrap();
        }

        // A crash in the middle of an append leaves the remains of a record
        // at the end of the log.
        let path = dir.path().join(segment::segment_file_name(0));
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(&[0xAB; 37]);
        std::fs::write(&path, &bytes).unwrap();

        let writer = WalWriter::open(dir.path(), &config()).unwrap();
        assert!(writer.repair().discarded_bytes > 0);
        writer
            .append(&Record::Insert {
                key: b"b".to_vec(),
                value: b"2".to_vec(),
            })
            .unwrap();
        writer.close().unwrap();

        // The record that was appended behind the torn tail has to be
        // readable, otherwise the write was acknowledged and lost.
        let reader = WalReader::open(dir.path()).unwrap();
        let mut seen = Vec::new();
        let summary = reader
            .replay(1, |frame| {
                seen.push(frame.lsn);
                Ok(())
            })
            .unwrap();

        assert_eq!(seen, vec![1, 2]);
        assert!(!summary.truncated_tail);
    }

    #[test]
    fn test_a_damaged_segment_header_does_not_hide_the_records() {
        let dir = TempDir::new().unwrap();
        write_sample(dir.path());

        let path = dir.path().join(segment::segment_file_name(0));
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[32] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let reader = WalReader::open(dir.path()).unwrap();
        assert_eq!(reader.recovered_segment_count(), 1);

        let mut seen = Vec::new();
        let summary = reader
            .replay(1, |frame| {
                seen.push(frame.lsn);
                Ok(())
            })
            .unwrap();

        assert_eq!(seen, vec![1, 2, 3, 4]);
        assert_eq!(summary.records_replayed, 4);
        assert!(!summary.truncated_tail);
    }
}
