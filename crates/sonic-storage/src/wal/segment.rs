//! Write-ahead log segment files.
//!
//! The log is stored as a sequence of fixed-capacity segment files. Each
//! segment begins with a 512-byte header that identifies the segment, records
//! the segment it follows, and pins the first log sequence number it contains.

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use sonic_core::{LogSequenceNumber, SonicError, SonicResult};

use super::record::{RECORD_HEADER_SIZE, framed_size};

/// Size of the fixed segment header in bytes.
pub const SEGMENT_HEADER_SIZE: usize = 512;

/// Magic bytes at the start of every segment file.
pub const SEGMENT_MAGIC: [u8; 4] = *b"SNDB";

/// On-disk format version of the segment header.
pub const SEGMENT_FORMAT_VERSION: u32 = 1;

/// Identifier stored in the previous-segment field when there is no predecessor.
pub const NO_PREVIOUS_SEGMENT: u64 = u64::MAX;

const OFFSET_MAGIC: usize = 0;
const OFFSET_VERSION: usize = 4;
const OFFSET_SEGMENT_ID: usize = 8;
const OFFSET_CREATED_AT: usize = 16;
const OFFSET_PREVIOUS_SEGMENT: usize = 24;
const OFFSET_FIRST_LSN: usize = 32;

/// Header stored at the beginning of every segment file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeader {
    /// Monotonically increasing identifier of this segment.
    pub segment_id: u64,

    /// Wall-clock creation time in microseconds since the Unix epoch.
    pub created_at_us: i64,

    /// Identifier of the segment that precedes this one.
    pub previous_segment_id: u64,

    /// Sequence number of the first record stored in this segment.
    pub first_lsn: LogSequenceNumber,
}

impl SegmentHeader {
    /// Build a header for a new segment.
    pub fn new(
        segment_id: u64,
        previous_segment_id: u64,
        first_lsn: LogSequenceNumber,
        created_at_us: i64,
    ) -> Self {
        Self {
            segment_id,
            created_at_us,
            previous_segment_id,
            first_lsn,
        }
    }

    /// Encode this header into the 512-byte on-disk representation.
    pub fn encode(&self) -> [u8; SEGMENT_HEADER_SIZE] {
        let mut buffer = [0u8; SEGMENT_HEADER_SIZE];
        buffer[OFFSET_MAGIC..OFFSET_MAGIC + 4].copy_from_slice(&SEGMENT_MAGIC);
        buffer[OFFSET_VERSION..OFFSET_VERSION + 4]
            .copy_from_slice(&SEGMENT_FORMAT_VERSION.to_le_bytes());
        buffer[OFFSET_SEGMENT_ID..OFFSET_SEGMENT_ID + 8]
            .copy_from_slice(&self.segment_id.to_le_bytes());
        buffer[OFFSET_CREATED_AT..OFFSET_CREATED_AT + 8]
            .copy_from_slice(&self.created_at_us.to_le_bytes());
        buffer[OFFSET_PREVIOUS_SEGMENT..OFFSET_PREVIOUS_SEGMENT + 8]
            .copy_from_slice(&self.previous_segment_id.to_le_bytes());
        buffer[OFFSET_FIRST_LSN..OFFSET_FIRST_LSN + 8]
            .copy_from_slice(&self.first_lsn.to_le_bytes());
        buffer
    }

    /// Decode a segment header from raw bytes.
    pub fn decode(bytes: &[u8]) -> SonicResult<Self> {
        if bytes.len() < SEGMENT_HEADER_SIZE {
            return Err(SonicError::Corruption(format!(
                "segment header shorter than {SEGMENT_HEADER_SIZE} bytes"
            )));
        }

        let magic: [u8; 4] = bytes[OFFSET_MAGIC..OFFSET_MAGIC + 4].try_into().unwrap();
        if magic != SEGMENT_MAGIC {
            return Err(SonicError::Corruption(format!(
                "bad segment magic: expected {SEGMENT_MAGIC:?}, found {magic:?}"
            )));
        }

        let version = u32::from_le_bytes(
            bytes[OFFSET_VERSION..OFFSET_VERSION + 4]
                .try_into()
                .unwrap(),
        );
        if version != SEGMENT_FORMAT_VERSION {
            return Err(SonicError::Corruption(format!(
                "unsupported segment version {version}, expected {SEGMENT_FORMAT_VERSION}"
            )));
        }

        Ok(Self {
            segment_id: u64::from_le_bytes(
                bytes[OFFSET_SEGMENT_ID..OFFSET_SEGMENT_ID + 8]
                    .try_into()
                    .unwrap(),
            ),
            created_at_us: i64::from_le_bytes(
                bytes[OFFSET_CREATED_AT..OFFSET_CREATED_AT + 8]
                    .try_into()
                    .unwrap(),
            ),
            previous_segment_id: u64::from_le_bytes(
                bytes[OFFSET_PREVIOUS_SEGMENT..OFFSET_PREVIOUS_SEGMENT + 8]
                    .try_into()
                    .unwrap(),
            ),
            first_lsn: u64::from_le_bytes(
                bytes[OFFSET_FIRST_LSN..OFFSET_FIRST_LSN + 8]
                    .try_into()
                    .unwrap(),
            ),
        })
    }
}

/// Summary of a segment file discovered on disk.
#[derive(Debug, Clone)]
pub struct SegmentInfo {
    /// Monotonically increasing identifier of this segment.
    pub segment_id: u64,
    /// Absolute path of the segment file.
    pub path: PathBuf,
    /// Header recovered from the segment file.
    pub header: SegmentHeader,
    /// Total size of the segment file in bytes.
    pub size_bytes: u64,
}

/// Build the canonical file name for a segment identifier.
pub fn segment_file_name(segment_id: u64) -> String {
    format!("sonic-wal-{segment_id:020}.log")
}

/// Parse a segment identifier out of a segment file name.
pub fn parse_segment_file_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("sonic-wal-")?.strip_suffix(".log")?;
    digits.parse().ok()
}

/// Discover every segment file present in `directory`, ordered by identifier.
pub fn list_segments(directory: &Path) -> SonicResult<Vec<SegmentInfo>> {
    let mut segments = Vec::new();

    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(segments),
        Err(error) => return Err(error.into()),
    };

    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = match name.to_str() {
            Some(name) => name,
            None => continue,
        };
        let segment_id = match parse_segment_file_name(name) {
            Some(segment_id) => segment_id,
            None => continue,
        };

        let path = entry.path();
        let metadata = entry.metadata()?;
        let mut file = File::open(&path)?;
        let mut header_bytes = [0u8; SEGMENT_HEADER_SIZE];
        file.read_exact(&mut header_bytes)?;

        segments.push(SegmentInfo {
            segment_id,
            path,
            header: SegmentHeader::decode(&header_bytes)?,
            size_bytes: metadata.len(),
        });
    }

    segments.sort_by_key(|segment| segment.segment_id);
    Ok(segments)
}

/// Result of attempting to read the next record from a segment.
#[derive(Debug)]
pub enum SegmentRead {
    /// A complete framed record.
    Record(Vec<u8>),
    /// The segment ended on a record boundary.
    EndOfSegment,
    /// The segment ended in the middle of a record.
    TornTail,
}

/// Sequential reader over the records of a single segment file.
pub struct SegmentReader {
    reader: BufReader<File>,
    header: SegmentHeader,
}

impl SegmentReader {
    /// Open a segment file and read its header.
    pub fn open(path: &Path) -> SonicResult<Self> {
        let mut file = File::open(path)?;
        let mut header_bytes = [0u8; SEGMENT_HEADER_SIZE];
        file.read_exact(&mut header_bytes)?;
        let header = SegmentHeader::decode(&header_bytes)?;

        file.seek(SeekFrom::Start(SEGMENT_HEADER_SIZE as u64))?;

        Ok(Self {
            reader: BufReader::with_capacity(64 * 1024, file),
            header,
        })
    }

    /// Header of the segment being read.
    pub fn header(&self) -> SegmentHeader {
        self.header
    }

    /// Read the next complete record from this segment.
    pub fn read_record(&mut self) -> SonicResult<SegmentRead> {
        let mut header = [0u8; RECORD_HEADER_SIZE];

        let mut filled = 0usize;
        while filled < RECORD_HEADER_SIZE {
            match self.reader.read(&mut header[filled..])? {
                0 => {
                    return Ok(if filled == 0 {
                        SegmentRead::EndOfSegment
                    } else {
                        SegmentRead::TornTail
                    });
                }
                read => filled += read,
            }
        }

        let payload_len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
        if payload_len > super::record::MAX_PAYLOAD_SIZE as usize {
            return Ok(SegmentRead::TornTail);
        }
        let total = framed_size(payload_len);

        let mut frame = vec![0u8; total];
        frame[..RECORD_HEADER_SIZE].copy_from_slice(&header);

        let mut filled = 0usize;
        while filled < payload_len {
            match self
                .reader
                .read(&mut frame[RECORD_HEADER_SIZE + filled..])?
            {
                0 => return Ok(SegmentRead::TornTail),
                read => filled += read,
            }
        }

        Ok(SegmentRead::Record(frame))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_header_roundtrip() {
        let header = SegmentHeader::new(4, 3, 120, 1_700_000_000_000_000);
        let encoded = header.encode();
        assert_eq!(encoded.len(), SEGMENT_HEADER_SIZE);
        assert_eq!(SegmentHeader::decode(&encoded).unwrap(), header);
    }

    #[test]
    fn test_header_rejects_bad_magic() {
        let mut header = SegmentHeader::new(1, NO_PREVIOUS_SEGMENT, 1, 0).encode();
        header[0] = b'X';
        assert!(SegmentHeader::decode(&header).is_err());
    }

    #[test]
    fn test_file_name_roundtrip() {
        assert_eq!(parse_segment_file_name(&segment_file_name(42)), Some(42));
        assert_eq!(parse_segment_file_name("other.log"), None);
        assert_eq!(parse_segment_file_name("sonic-wal-abc.log"), None);
    }
}
