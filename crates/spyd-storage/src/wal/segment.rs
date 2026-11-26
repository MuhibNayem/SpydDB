//! Write-ahead log segment files.
//!
//! The log is stored as a sequence of fixed-capacity segment files. Each
//! segment begins with a 512-byte header that identifies the segment, records
//! the segment it follows, and pins the first log sequence number it contains.
//!
//! The header carries a checksum of its own. The sequence number that it
//! records decides which records a segment holds, and the sequence number of
//! the segment that follows it decides when the segment may be released, so a
//! header that does not verify must never be believed.
//!
//! A header that does not verify is not fatal. Every field of the header can
//! be recovered: the identity of the segment comes from the name of its file,
//! and the sequence range that it holds comes from the records inside it,
//! which carry a checksum of their own. A segment whose header was damaged is
//! therefore recovered instead of being discarded, because the records it
//! holds are the only copy of the mutations that they describe.

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use spyd_core::{LogSequenceNumber, SpydError, SpydResult};

use super::record::{RECORD_HEADER_SIZE, decode_frame_lsn, framed_size};

/// Size of the fixed segment header in bytes.
pub const SEGMENT_HEADER_SIZE: usize = 512;

/// Magic bytes at the start of every segment file.
pub const SEGMENT_MAGIC: [u8; 4] = *b"SNDB";

/// On-disk format version of the segment header.
pub const SEGMENT_FORMAT_VERSION: u32 = 2;

/// On-disk format version of a segment that was written before the header
/// carried a checksum of its own.
///
/// A segment of that version has no checksum in its header, so the checksum
/// field is empty and the version field still names the format that the file
/// was written in. Such a file is reported rather than recovered, because the
/// records inside it are framed in the older format and cannot be read.
pub const SEGMENT_FORMAT_VERSION_WITHOUT_CHECKSUM: u32 = 1;

/// Identifier stored in the previous-segment field when there is no predecessor.
pub const NO_PREVIOUS_SEGMENT: u64 = u64::MAX;

const OFFSET_MAGIC: usize = 0;
const OFFSET_VERSION: usize = 4;
const OFFSET_SEGMENT_ID: usize = 8;
const OFFSET_CREATED_AT: usize = 16;
const OFFSET_PREVIOUS_SEGMENT: usize = 24;
const OFFSET_FIRST_LSN: usize = 32;
const OFFSET_CHECKSUM: usize = 40;

/// Number of leading header bytes that the checksum covers.
const CHECKSUMMED_HEADER_SIZE: usize = OFFSET_CHECKSUM;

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

        let checksum = header_checksum(&buffer);
        buffer[OFFSET_CHECKSUM..OFFSET_CHECKSUM + 4].copy_from_slice(&checksum.to_le_bytes());

        buffer
    }

    /// Decode a segment header from raw bytes, rejecting anything that does
    /// not verify.
    ///
    /// The header carries a checksum over its own fields. The sequence number
    /// that the header records decides which records a segment holds, and the
    /// release of a segment is decided by the sequence number of the segment
    /// that follows it. A header whose fields were damaged would therefore
    /// release records that were never flushed, so a header that does not
    /// verify is rejected instead of being believed.
    pub fn decode(bytes: &[u8]) -> SpydResult<Self> {
        if bytes.len() < SEGMENT_HEADER_SIZE {
            return Err(SpydError::Corruption(format!(
                "segment header shorter than {SEGMENT_HEADER_SIZE} bytes"
            )));
        }

        match classify_header(&RawHeader::complete(bytes)) {
            HeaderRead::Verified(header) => Ok(header),
            HeaderRead::UnsupportedFormat(version) => Err(SpydError::Corruption(format!(
                "unsupported segment format version {version}, expected {SEGMENT_FORMAT_VERSION}"
            ))),
            HeaderRead::Damaged => Err(SpydError::Corruption(
                "segment header does not verify".to_owned(),
            )),
            HeaderRead::Torn => Err(SpydError::Corruption(format!(
                "segment header shorter than {SEGMENT_HEADER_SIZE} bytes"
            ))),
        }
    }

    /// Parse the fields of a header without checking the checksum.
    ///
    /// The values that are returned are only as trustworthy as the bytes that
    /// they came from. They are used to report the damage that a segment
    /// suffered, never to decide which records it holds.
    fn parse_fields(bytes: &[u8; SEGMENT_HEADER_SIZE]) -> Self {
        Self {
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
        }
    }
}

/// Compute the checksum of a segment header.
///
/// The checksum covers the fields that identify the segment and the sequence
/// number that it starts at. The checksum field itself is left out of the
/// range.
fn header_checksum(header: &[u8]) -> u32 {
    crc32c::crc32c(&header[..CHECKSUMMED_HEADER_SIZE])
}

/// The header bytes of a segment file, together with how many of them the
/// file actually holds.
struct RawHeader {
    /// The bytes of the header, zero padded when the file is shorter.
    bytes: [u8; SEGMENT_HEADER_SIZE],

    /// Number of bytes that the file actually holds.
    len: usize,
}

impl RawHeader {
    /// Build a header from a buffer that is known to be complete.
    fn complete(bytes: &[u8]) -> Self {
        let mut raw = [0u8; SEGMENT_HEADER_SIZE];
        raw[..SEGMENT_HEADER_SIZE].copy_from_slice(&bytes[..SEGMENT_HEADER_SIZE]);
        Self {
            bytes: raw,
            len: SEGMENT_HEADER_SIZE,
        }
    }

    /// Whether the file holds the whole header.
    fn is_complete(&self) -> bool {
        self.len == SEGMENT_HEADER_SIZE
    }
}

/// Outcome of reading the header of a segment file.
#[derive(Debug)]
enum HeaderRead {
    /// The header verified against the checksum that it carries.
    Verified(SegmentHeader),

    /// The header did not verify. None of its fields is trusted, so the
    /// identity of the segment is recovered from the name of its file and the
    /// sequence range that it holds from the records inside it.
    Damaged,

    /// The file is shorter than the header, so the write of the header was
    /// interrupted before it finished.
    Torn,

    /// The file holds a header in a format that this build cannot read.
    UnsupportedFormat(u32),
}

/// Classify the header of a segment file.
///
/// The checksum is examined before the format version. The version field is
/// covered by the checksum, so a version that is read out of a header that
/// did not verify was damaged itself and says nothing about the format of the
/// file. A file whose checksum field is empty and whose version names the
/// format that preceded the checksum is the one case in which the version can
/// still be believed, because that file never had a checksum to damage.
fn classify_header(raw: &RawHeader) -> HeaderRead {
    if !raw.is_complete() {
        return HeaderRead::Torn;
    }

    let bytes = &raw.bytes;
    let stored_checksum = u32::from_le_bytes(
        bytes[OFFSET_CHECKSUM..OFFSET_CHECKSUM + 4]
            .try_into()
            .unwrap(),
    );
    let computed_checksum = header_checksum(bytes);
    let version = u32::from_le_bytes(
        bytes[OFFSET_VERSION..OFFSET_VERSION + 4]
            .try_into()
            .unwrap(),
    );

    if stored_checksum != computed_checksum {
        if stored_checksum == 0 && version == SEGMENT_FORMAT_VERSION_WITHOUT_CHECKSUM {
            return HeaderRead::UnsupportedFormat(version);
        }
        return HeaderRead::Damaged;
    }

    let magic: [u8; 4] = bytes[OFFSET_MAGIC..OFFSET_MAGIC + 4].try_into().unwrap();
    if magic != SEGMENT_MAGIC {
        return HeaderRead::Damaged;
    }

    if version != SEGMENT_FORMAT_VERSION {
        return HeaderRead::UnsupportedFormat(version);
    }

    HeaderRead::Verified(SegmentHeader::parse_fields(bytes))
}

/// Trust placed in the header of a segment file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeaderTrust {
    /// The header verified against the checksum that it carries.
    Verified,

    /// The header did not verify. The identity of the segment was recovered
    /// from the name of its file, and the sequence range that it holds was
    /// recovered from the records inside it.
    Recovered,
}

/// Summary of a segment file discovered on disk.
#[derive(Debug, Clone)]
pub struct SegmentInfo {
    /// Identifier of this segment, taken from the name of its file.
    pub segment_id: u64,

    /// Absolute path of the segment file.
    pub path: PathBuf,

    /// Whether the header of the file verified against its own checksum.
    pub header_trust: HeaderTrust,

    /// Sequence number of the first record that the segment holds.
    ///
    /// The value is `None` when the header did not verify and the segment
    /// holds no record that verifies. The first sequence number of a segment
    /// is what proves that the records of the segment before it have been
    /// persisted, so a segment whose first sequence number is unknown is
    /// never used to release the segment before it.
    pub first_lsn: Option<LogSequenceNumber>,

    /// Total size of the segment file in bytes.
    pub size_bytes: u64,
}

/// Build the canonical file name for a segment identifier.
pub fn segment_file_name(segment_id: u64) -> String {
    format!("spyd-wal-{segment_id:020}.log")
}

/// Parse a segment identifier out of a segment file name.
pub fn parse_segment_file_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("spyd-wal-")?.strip_suffix(".log")?;
    digits.parse().ok()
}

/// Discover every segment file present in `directory`, ordered by identifier.
///
/// A file whose name follows the pattern of a segment is a segment, even when
/// its header is damaged. The identity of the segment comes from the name of
/// the file, and the sequence number that it starts at is recovered from the
/// records inside it. A file that holds a header in a format that this build
/// cannot read is reported instead of being skipped, because the records
/// inside it are framed in a way that this build would misread.
pub fn list_segments(directory: &Path) -> SpydResult<Vec<SegmentInfo>> {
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
        let raw = read_header_bytes(&mut file)?;

        let info = match classify_header(&raw) {
            HeaderRead::Verified(header) => SegmentInfo {
                segment_id,
                path,
                header_trust: HeaderTrust::Verified,
                first_lsn: Some(header.first_lsn),
                size_bytes: metadata.len(),
            },
            HeaderRead::Damaged => {
                let first_lsn = first_record_lsn(&path)?;
                SegmentInfo {
                    segment_id,
                    path,
                    header_trust: HeaderTrust::Recovered,
                    first_lsn,
                    size_bytes: metadata.len(),
                }
            }
            HeaderRead::Torn => SegmentInfo {
                segment_id,
                path,
                header_trust: HeaderTrust::Recovered,
                first_lsn: None,
                size_bytes: metadata.len(),
            },
            HeaderRead::UnsupportedFormat(version) => {
                return Err(SpydError::Corruption(format!(
                    "segment {} holds format version {version}, which this build cannot read",
                    path.display()
                )));
            }
        };

        segments.push(info);
    }

    segments.sort_by_key(|segment| segment.segment_id);
    Ok(segments)
}

/// Read the header bytes of a segment file.
///
/// A file that is shorter than the header is returned as it is, because a
/// write of the header that was interrupted leaves a file of that shape.
fn read_header_bytes(file: &mut File) -> SpydResult<RawHeader> {
    let mut bytes = [0u8; SEGMENT_HEADER_SIZE];
    let mut len = 0usize;

    while len < SEGMENT_HEADER_SIZE {
        match file.read(&mut bytes[len..])? {
            0 => break,
            read => len += read,
        }
    }

    Ok(RawHeader { bytes, len })
}

/// Read the sequence number of the first record of a segment.
///
/// The header of the segment did not verify, so the sequence number that the
/// segment starts at is recovered from the first record inside it. That record
/// carries a checksum of its own, so a sequence number that is recovered this
/// way is as trustworthy as one that was read out of an intact header.
fn first_record_lsn(path: &Path) -> SpydResult<Option<LogSequenceNumber>> {
    let mut reader = SegmentReader::open(path)?;

    match reader.read_record()? {
        SegmentRead::Record(frame) => match decode_frame_lsn(&frame) {
            Ok(lsn) => Ok(Some(lsn)),
            Err(_) => Ok(None),
        },
        SegmentRead::EndOfSegment | SegmentRead::TornTail => Ok(None),
    }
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
    header: Option<SegmentHeader>,
}

impl SegmentReader {
    /// Open a segment file and position the reader at its first record.
    ///
    /// The header of the segment is read but is not required to verify. The
    /// records of a segment carry a checksum of their own, so they can be
    /// read out of a segment whose header was damaged.
    pub fn open(path: &Path) -> SpydResult<Self> {
        let mut file = File::open(path)?;
        let raw = read_header_bytes(&mut file)?;

        let header = match classify_header(&raw) {
            HeaderRead::Verified(header) => Some(header),
            _ => None,
        };

        file.seek(SeekFrom::Start(SEGMENT_HEADER_SIZE as u64))?;

        Ok(Self {
            reader: BufReader::with_capacity(64 * 1024, file),
            header,
        })
    }

    /// Header of the segment being read, when it verified.
    pub fn header(&self) -> Option<SegmentHeader> {
        self.header
    }

    /// Read the next complete record from this segment.
    pub fn read_record(&mut self) -> SpydResult<SegmentRead> {
        let mut header = [0u8; RECORD_HEADER_SIZE];

        let mut filled = 0usize;
        while filled < RECORD_HEADER_SIZE {
            match self.reader.read(&mut header[filled..])? {
                0 => {
                    // Zeros before the end of the file are the unused part
                    // of a preallocated segment, not a torn record.
                    return Ok(if header[..filled].iter().all(|byte| *byte == 0) {
                        SegmentRead::EndOfSegment
                    } else {
                        SegmentRead::TornTail
                    });
                }
                read => filled += read,
            }
        }
        // A segment is zero-filled to its full size when it is created, so
        // appends overwrite allocated blocks and a sync commits data only. A
        // record header is never all zeros (its sequence number is at least
        // one and it carries a checksum), so one marks the end of the log.
        if header.iter().all(|byte| *byte == 0) {
            return Ok(SegmentRead::EndOfSegment);
        }

        let payload_len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
        if payload_len > super::record::MAX_FRAME_PAYLOAD_SIZE as usize {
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
    fn test_header_rejects_a_damaged_field() {
        let mut header = SegmentHeader::new(1, NO_PREVIOUS_SEGMENT, 7, 0).encode();
        header[OFFSET_FIRST_LSN] ^= 0xFF;
        assert!(SegmentHeader::decode(&header).is_err());
    }

    #[test]
    fn test_header_rejects_an_unsupported_version() {
        let mut header = SegmentHeader::new(1, NO_PREVIOUS_SEGMENT, 1, 0).encode();
        let version = SEGMENT_FORMAT_VERSION + 1;
        header[OFFSET_VERSION..OFFSET_VERSION + 4].copy_from_slice(&version.to_le_bytes());
        assert!(SegmentHeader::decode(&header).is_err());
    }

    #[test]
    fn test_file_name_roundtrip() {
        assert_eq!(parse_segment_file_name(&segment_file_name(42)), Some(42));
        assert_eq!(parse_segment_file_name("other.log"), None);
        assert_eq!(parse_segment_file_name("spyd-wal-abc.log"), None);
    }

    #[test]
    fn test_a_damaged_header_is_recovered_rather_than_rejected() {
        let mut header = SegmentHeader::new(1, NO_PREVIOUS_SEGMENT, 1, 0).encode();
        header[OFFSET_CHECKSUM] ^= 0xFF;

        match classify_header(&RawHeader::complete(&header)) {
            HeaderRead::Damaged => {}
            other => panic!("expected a damaged header, found {other:?}"),
        }
    }

    #[test]
    fn test_a_header_without_a_checksum_is_reported_as_an_old_format() {
        let mut header = SegmentHeader::new(1, NO_PREVIOUS_SEGMENT, 1, 0).encode();
        header[OFFSET_VERSION..OFFSET_VERSION + 4]
            .copy_from_slice(&SEGMENT_FORMAT_VERSION_WITHOUT_CHECKSUM.to_le_bytes());
        header[OFFSET_CHECKSUM..OFFSET_CHECKSUM + 4].copy_from_slice(&[0u8; 4]);

        match classify_header(&RawHeader::complete(&header)) {
            HeaderRead::UnsupportedFormat(version) => {
                assert_eq!(version, SEGMENT_FORMAT_VERSION_WITHOUT_CHECKSUM);
            }
            other => panic!("expected an unsupported format, found {other:?}"),
        }
    }

    #[test]
    fn test_a_short_file_is_reported_as_torn() {
        let raw = RawHeader {
            bytes: [0u8; SEGMENT_HEADER_SIZE],
            len: 12,
        };
        assert!(matches!(classify_header(&raw), HeaderRead::Torn));
    }
}
