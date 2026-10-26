//! Write-ahead log reader and crash recovery.
//!
//! Recovery replays the log in sequence order. A segment is replayed up to
//! the first record that fails its checksum, and the rest of that segment is
//! left unreplayed. The segment that follows is replayed from its start, so a
//! record is either replayed in full or not at all, and a crash during an
//! append can never expose a partially applied mutation.
//!
//! The checksum of a record covers the fields of its header as well as its
//! payload. The length, the type, and the sequence number decide how a record
//! is read and where it belongs in the log, so a record whose header was
//! damaged is rejected instead of being interpreted.

use std::path::{Path, PathBuf};

use sonic_core::error::StorageError;
use sonic_core::{LogSequenceNumber, SonicError, SonicResult};

use super::record::{Record, RecordFrame, decode_frame};
use super::segment::{self, HeaderTrust, SegmentInfo};

/// Outcome of a replay pass over the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplaySummary {
    /// Number of records handed to the replay handler.
    pub records_replayed: u64,

    /// Sequence number of the last record that was replayed.
    pub last_lsn: LogSequenceNumber,

    /// Whether the log ended with a record that failed validation.
    pub truncated_tail: bool,
}

/// Sequential reader over the segments of a write-ahead log.
pub struct WalReader {
    directory: PathBuf,
    segments: Vec<SegmentInfo>,
}

impl WalReader {
    /// Open the log stored in `directory` and index its segments.
    pub fn open(directory: &Path) -> SonicResult<Self> {
        let segments = segment::list_segments(directory)?;
        Ok(Self {
            directory: directory.to_path_buf(),
            segments,
        })
    }

    /// Number of segment files in the log.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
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

    /// Sequence number of the last checkpoint recorded in the log.
    pub fn last_checkpoint_lsn(&self) -> SonicResult<LogSequenceNumber> {
        let mut checkpoint = 0u64;

        for info in &self.segments {
            let mut reader = segment::SegmentReader::open(&info.path)?;
            while let segment::SegmentRead::Record(frame) = reader.read_record()? {
                let decoded = match decode_frame(&frame) {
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
    /// The handler receives each decoded record in log order. A segment is
    /// replayed up to the first record that fails validation, and the records
    /// behind it are left unreplayed.
    pub fn replay<F>(
        &self,
        from_lsn: LogSequenceNumber,
        mut handler: F,
    ) -> SonicResult<ReplaySummary>
    where
        F: FnMut(&RecordFrame) -> SonicResult<()>,
    {
        let mut summary = ReplaySummary {
            records_replayed: 0,
            last_lsn: from_lsn.saturating_sub(1),
            truncated_tail: false,
        };

        for info in &self.segments {
            let mut reader = segment::SegmentReader::open(&info.path)?;

            loop {
                let frame = match reader.read_record()? {
                    segment::SegmentRead::Record(frame) => frame,
                    segment::SegmentRead::EndOfSegment => break,
                    segment::SegmentRead::TornTail => {
                        summary.truncated_tail = true;
                        break;
                    }
                };

                let decoded = match decode_frame(&frame) {
                    Ok(decoded) => decoded,
                    Err(SonicError::Storage(StorageError::WalChecksumMismatch { .. })) => {
                        summary.truncated_tail = true;
                        break;
                    }
                    Err(error) => return Err(error),
                };

                if decoded.lsn < from_lsn {
                    continue;
                }

                handler(&decoded)?;
                summary.records_replayed += 1;
                summary.last_lsn = decoded.lsn;
            }
        }

        Ok(summary)
    }

    /// Directory that holds the log segments.
    pub fn directory(&self) -> &Path {
        &self.directory
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::writer::WalWriter;
    use sonic_core::config::{WalConfig, WalDurability};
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

        let path = dir.path().join(segment::segment_file_name(0));
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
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
