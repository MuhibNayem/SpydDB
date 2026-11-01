//! Write-ahead log record encoding.
//!
//! Every record is framed with a fixed 24-byte header that carries the
//! payload length, the record type, the log sequence number, and a CRC32C
//! checksum over the header and the payload. The checksum lets recovery
//! distinguish a complete record from one that was torn by a crash mid-write.
//!
//! The checksum covers the header as well as the payload. The length, the
//! type, and the sequence number decide how a record is read and where it
//! belongs in the log, so a record whose header was damaged must be rejected
//! rather than interpreted. A record whose sequence number was damaged and
//! accepted would be replayed at the wrong position in the log, or skipped
//! altogether, and the write that it describes would be lost.

use sonic_core::{LogSequenceNumber, SonicError, SonicResult};

use crate::encryption::StorageCipher;

/// Size of the fixed record header in bytes.
pub const RECORD_HEADER_SIZE: usize = 24;

const OFFSET_LENGTH: usize = 0;
const OFFSET_TYPE: usize = 4;
const OFFSET_LSN: usize = 8;
const OFFSET_CHECKSUM: usize = 16;

/// Header byte that marks an encrypted payload.
///
/// The byte lies in the reserved part of the header, so the length, type,
/// sequence number, and checksum keep their positions.
const OFFSET_FLAGS: usize = 5;

/// Flag value for a payload encrypted with the storage key.
pub const RECORD_FLAG_ENCRYPTED: u8 = 0x01;

/// Number of leading header bytes that the checksum covers.
///
/// The checksum field itself and the reserved bytes behind it are outside the
/// covered range.
const CHECKSUMMED_HEADER_SIZE: usize = OFFSET_CHECKSUM;

/// Maximum payload size accepted for a single record.
///
/// The limit bounds the memory that a single damaged record can ask the
/// reader to allocate, because the reader has to allocate the frame before it
/// can verify the checksum that covers the length.
pub const MAX_PAYLOAD_SIZE: u32 = 1024 * 1024;

/// Largest framed payload, including the AEAD tag of an encrypted record.
pub const MAX_FRAME_PAYLOAD_SIZE: u32 = MAX_PAYLOAD_SIZE + 16;

/// Discriminant of a write-ahead log record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RecordType {
    /// Insert a key that is not yet present.
    Insert = 0x01,
    /// Update the value of an existing key.
    Update = 0x02,
    /// Remove a key.
    Delete = 0x03,
    /// Insert or replace the value stored under a key.
    Put = 0x04,
    /// Apply several writes as one: all of them, or, after a crash, none.
    Batch = 0x05,
    /// Begin a transaction.
    TransactionBegin = 0x10,
    /// Commit a transaction.
    TransactionCommit = 0x11,
    /// Abort a transaction.
    TransactionAbort = 0x12,
    /// Record a flush checkpoint.
    Checkpoint = 0x20,
    /// Record a schema definition change.
    SchemaChange = 0x30,
}

impl RecordType {
    /// Decode a record type from its on-disk representation.
    pub fn from_u8(value: u8) -> SonicResult<Self> {
        match value {
            0x01 => Ok(RecordType::Insert),
            0x02 => Ok(RecordType::Update),
            0x03 => Ok(RecordType::Delete),
            0x04 => Ok(RecordType::Put),
            0x05 => Ok(RecordType::Batch),
            0x10 => Ok(RecordType::TransactionBegin),
            0x11 => Ok(RecordType::TransactionCommit),
            0x12 => Ok(RecordType::TransactionAbort),
            0x20 => Ok(RecordType::Checkpoint),
            0x30 => Ok(RecordType::SchemaChange),
            other => Err(SonicError::Corruption(format!(
                "unknown WAL record type: 0x{other:02X}"
            ))),
        }
    }
}

/// A single write-ahead log record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record {
    /// Insert a key that is not yet present.
    Insert {
        /// Key being inserted.
        key: Vec<u8>,
        /// Value being inserted.
        value: Vec<u8>,
    },
    /// Update the value of an existing key.
    Update {
        /// Key being updated.
        key: Vec<u8>,
        /// New value.
        value: Vec<u8>,
    },
    /// Remove a key.
    Delete {
        /// Key being removed.
        key: Vec<u8>,
    },
    /// Insert or replace the value stored under a key.
    Put {
        /// Key being written.
        key: Vec<u8>,
        /// Value being written.
        value: Vec<u8>,
    },
    /// Apply several writes as one.
    ///
    /// The writes share one record and therefore one checksum, so recovery
    /// replays either all of them or, when the crash tore the record, none.
    Batch {
        /// The writes, in the order in which they are applied.
        operations: Vec<BatchOperation>,
    },
    /// Begin a transaction.
    TransactionBegin {
        /// Identifier of the transaction.
        transaction_id: u64,
    },
    /// Commit a transaction.
    TransactionCommit {
        /// Identifier of the transaction.
        transaction_id: u64,
    },
    /// Abort a transaction.
    TransactionAbort {
        /// Identifier of the transaction.
        transaction_id: u64,
    },
    /// Record a flush checkpoint.
    Checkpoint {
        /// Sequence number of the last record included in the checkpoint.
        checkpoint_lsn: LogSequenceNumber,
    },
    /// Record a schema definition change.
    SchemaChange {
        /// Identifier of the affected schema.
        schema_id: u64,
        /// Serialised schema definition.
        definition: Vec<u8>,
    },
}

impl Record {
    /// Discriminant of this record.
    pub fn record_type(&self) -> RecordType {
        match self {
            Record::Insert { .. } => RecordType::Insert,
            Record::Update { .. } => RecordType::Update,
            Record::Delete { .. } => RecordType::Delete,
            Record::Put { .. } => RecordType::Put,
            Record::Batch { .. } => RecordType::Batch,
            Record::TransactionBegin { .. } => RecordType::TransactionBegin,
            Record::TransactionCommit { .. } => RecordType::TransactionCommit,
            Record::TransactionAbort { .. } => RecordType::TransactionAbort,
            Record::Checkpoint { .. } => RecordType::Checkpoint,
            Record::SchemaChange { .. } => RecordType::SchemaChange,
        }
    }

    /// Key affected by this record, when it carries one.
    pub fn key(&self) -> Option<&[u8]> {
        match self {
            Record::Insert { key, .. } | Record::Update { key, .. } | Record::Delete { key } => {
                Some(key)
            }
            Record::Put { key, .. } => Some(key),
            _ => None,
        }
    }

    /// Encode this record into a complete framed log record.
    ///
    /// Encoding fails when the payload exceeds the maximum record size, because
    /// a record that cannot be represented on disk must be rejected rather
    /// than truncated.
    pub fn encode(&self, lsn: LogSequenceNumber) -> SonicResult<Vec<u8>> {
        self.encode_inner(lsn, None)
    }

    /// Encode this record with an encrypted payload.
    ///
    /// The length in the header is the ciphertext length, which includes the
    /// 16-byte authentication tag. The checksum covers the ciphertext, so a
    /// reader can reject a torn frame before it asks the cipher to decrypt it.
    pub fn encode_encrypted(
        &self,
        lsn: LogSequenceNumber,
        cipher: &StorageCipher,
    ) -> SonicResult<Vec<u8>> {
        self.encode_inner(lsn, Some(cipher))
    }

    fn encode_inner(
        &self,
        lsn: LogSequenceNumber,
        cipher: Option<&StorageCipher>,
    ) -> SonicResult<Vec<u8>> {
        let plaintext = self.encode_payload()?;
        if plaintext.len() > MAX_PAYLOAD_SIZE as usize {
            return Err(SonicError::InvalidArgument(format!(
                "write-ahead log record payload of {} bytes exceeds the {MAX_PAYLOAD_SIZE} byte limit",
                plaintext.len()
            )));
        }

        let (payload, flags) = match cipher {
            Some(cipher) => (
                cipher
                    .encrypt_wal(lsn, self.record_type() as u8, &plaintext)?
                    .0,
                RECORD_FLAG_ENCRYPTED,
            ),
            None => (plaintext, 0),
        };
        let mut buffer = Vec::with_capacity(RECORD_HEADER_SIZE + payload.len());

        buffer.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        buffer.push(self.record_type() as u8);
        buffer.push(flags);
        buffer.extend_from_slice(&[0u8; 2]);
        buffer.extend_from_slice(&lsn.to_le_bytes());
        buffer.extend_from_slice(&[0u8; 8]);
        buffer.extend_from_slice(&payload);

        let checksum = frame_checksum(&buffer, payload.len());
        buffer[OFFSET_CHECKSUM..OFFSET_CHECKSUM + 4].copy_from_slice(&checksum.to_le_bytes());

        Ok(buffer)
    }

    fn encode_payload(&self) -> SonicResult<Vec<u8>> {
        let mut payload = Vec::new();
        match self {
            Record::Insert { key, value }
            | Record::Update { key, value }
            | Record::Put { key, value } => {
                payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
                payload.extend_from_slice(&(value.len() as u32).to_le_bytes());
                payload.extend_from_slice(key);
                payload.extend_from_slice(value);
            }
            Record::Delete { key } => {
                payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
                payload.extend_from_slice(key);
            }
            Record::Batch { operations } => {
                // A batch that holds no operation cannot be read back, because
                // the reader refuses a count of zero. Refusing it here keeps
                // the two ends of the format in step: a record that the
                // encoder writes is a record that the decoder reads.
                if operations.is_empty() {
                    return Err(SonicError::InvalidArgument(
                        "a write-ahead log batch holds no operation".to_owned(),
                    ));
                }
                payload.reserve(
                    4 + operations
                        .iter()
                        .map(BatchOperation::encoded_len)
                        .sum::<usize>(),
                );
                payload.extend_from_slice(&(operations.len() as u32).to_le_bytes());
                for operation in operations {
                    match operation {
                        BatchOperation::Put { key, value } => {
                            payload.push(BATCH_PUT);
                            payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
                            payload.extend_from_slice(&(value.len() as u32).to_le_bytes());
                            payload.extend_from_slice(key);
                            payload.extend_from_slice(value);
                        }
                        BatchOperation::Delete { key } => {
                            payload.push(BATCH_DELETE);
                            payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
                            payload.extend_from_slice(key);
                        }
                    }
                }
            }
            Record::TransactionBegin { transaction_id }
            | Record::TransactionCommit { transaction_id }
            | Record::TransactionAbort { transaction_id } => {
                payload.extend_from_slice(&transaction_id.to_le_bytes());
            }
            Record::Checkpoint { checkpoint_lsn } => {
                payload.extend_from_slice(&checkpoint_lsn.to_le_bytes());
            }
            Record::SchemaChange {
                schema_id,
                definition,
            } => {
                payload.extend_from_slice(&schema_id.to_le_bytes());
                payload.extend_from_slice(&(definition.len() as u32).to_le_bytes());
                payload.extend_from_slice(definition);
            }
        }
        Ok(payload)
    }

    /// Decode the payload of a framed record.
    pub fn decode(record_type: RecordType, payload: &[u8]) -> SonicResult<Record> {
        match record_type {
            RecordType::Insert | RecordType::Update | RecordType::Put => {
                let (key, value) = decode_key_value(payload)?;
                if record_type == RecordType::Insert {
                    Ok(Record::Insert { key, value })
                } else if record_type == RecordType::Update {
                    Ok(Record::Update { key, value })
                } else {
                    Ok(Record::Put { key, value })
                }
            }
            RecordType::Delete => {
                if payload.len() < 4 {
                    return Err(SonicError::Corruption("truncated delete payload".into()));
                }
                let key_len = read_u32(payload, 0)? as usize;
                let expected_len = 4usize.checked_add(key_len).ok_or_else(|| {
                    SonicError::Corruption("key length overflows address space".into())
                })?;
                if payload.len() != expected_len {
                    return Err(SonicError::Corruption(format!(
                        "WAL delete payload length mismatch: expected {expected_len} bytes, found {}",
                        payload.len()
                    )));
                }
                let key = payload[4..expected_len].to_vec();
                Ok(Record::Delete { key })
            }
            RecordType::Batch => decode_batch(payload),
            RecordType::TransactionBegin => {
                if payload.len() != 8 {
                    return Err(SonicError::Corruption(
                        "invalid transaction begin payload size".into(),
                    ));
                }
                Ok(Record::TransactionBegin {
                    transaction_id: read_u64(payload, 0)?,
                })
            }
            RecordType::TransactionCommit => {
                if payload.len() != 8 {
                    return Err(SonicError::Corruption(
                        "invalid transaction commit payload size".into(),
                    ));
                }
                Ok(Record::TransactionCommit {
                    transaction_id: read_u64(payload, 0)?,
                })
            }
            RecordType::TransactionAbort => {
                if payload.len() != 8 {
                    return Err(SonicError::Corruption(
                        "invalid transaction abort payload size".into(),
                    ));
                }
                Ok(Record::TransactionAbort {
                    transaction_id: read_u64(payload, 0)?,
                })
            }
            RecordType::Checkpoint => {
                if payload.len() != 8 {
                    return Err(SonicError::Corruption(
                        "invalid checkpoint payload size".into(),
                    ));
                }
                Ok(Record::Checkpoint {
                    checkpoint_lsn: read_u64(payload, 0)?,
                })
            }
            RecordType::SchemaChange => {
                if payload.len() < 12 {
                    return Err(SonicError::Corruption(
                        "truncated schema change payload".into(),
                    ));
                }
                let schema_id = read_u64(payload, 0)?;
                let definition_len = read_u32(payload, 8)? as usize;
                let expected_len = 12usize.checked_add(definition_len).ok_or_else(|| {
                    SonicError::Corruption(
                        "schema definition length overflows address space".into(),
                    )
                })?;
                if payload.len() != expected_len {
                    return Err(SonicError::Corruption(format!(
                        "WAL schema change payload length mismatch: expected {expected_len} bytes, found {}",
                        payload.len()
                    )));
                }
                let definition = payload[12..expected_len].to_vec();
                Ok(Record::SchemaChange {
                    schema_id,
                    definition,
                })
            }
        }
    }
}

const BATCH_PUT: u8 = 1;
const BATCH_DELETE: u8 = 2;

/// One write of a [`Record::Batch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchOperation {
    /// Store `value` under `key`, replacing any previous value.
    Put {
        /// Key being written.
        key: Vec<u8>,
        /// Value being written.
        value: Vec<u8>,
    },
    /// Remove `key`.
    Delete {
        /// Key being removed.
        key: Vec<u8>,
    },
}

impl BatchOperation {
    /// The key that the operation writes.
    pub fn key(&self) -> &[u8] {
        match self {
            BatchOperation::Put { key, .. } | BatchOperation::Delete { key } => key,
        }
    }

    /// The value that the operation stores, or `None` for a delete.
    pub fn value(&self) -> Option<&[u8]> {
        match self {
            BatchOperation::Put { value, .. } => Some(value),
            BatchOperation::Delete { .. } => None,
        }
    }

    /// Number of bytes that the operation takes in the payload of a batch.
    pub fn encoded_len(&self) -> usize {
        match self {
            BatchOperation::Put { key, value } => 9 + key.len() + value.len(),
            BatchOperation::Delete { key } => 5 + key.len(),
        }
    }
}

/// Decode the payload of a batch, which has to account for every byte.
fn decode_batch(payload: &[u8]) -> SonicResult<Record> {
    let corrupt = |what: &str| SonicError::Corruption(format!("WAL batch payload: {what}"));
    let count = read_u32(payload, 0).map_err(|_| corrupt("truncated count"))? as usize;
    if count == 0 {
        return Err(corrupt("a batch holds no operation"));
    }
    // Every operation takes at least five bytes, so a count that the payload
    // cannot hold is refused before anything is allocated for it.
    if count > (payload.len() - 4) / 5 {
        return Err(corrupt("the count exceeds what the payload can hold"));
    }

    let mut operations = Vec::with_capacity(count);
    let mut offset = 4usize;
    let take = |length: usize, offset: &mut usize| -> SonicResult<Vec<u8>> {
        let end = offset
            .checked_add(length)
            .filter(|&end| end <= payload.len())
            .ok_or_else(|| corrupt("an operation runs past the end"))?;
        let bytes = payload[*offset..end].to_vec();
        *offset = end;
        Ok(bytes)
    };
    for _ in 0..count {
        let tag = *payload
            .get(offset)
            .ok_or_else(|| corrupt("an operation runs past the end"))?;
        offset += 1;
        let key_len =
            read_u32(payload, offset).map_err(|_| corrupt("truncated key length"))? as usize;
        offset += 4;
        let operation = match tag {
            BATCH_PUT => {
                let value_len = read_u32(payload, offset)
                    .map_err(|_| corrupt("truncated value length"))?
                    as usize;
                offset += 4;
                let key = take(key_len, &mut offset)?;
                let value = take(value_len, &mut offset)?;
                BatchOperation::Put { key, value }
            }
            BATCH_DELETE => BatchOperation::Delete {
                key: take(key_len, &mut offset)?,
            },
            other => return Err(corrupt(&format!("unknown operation 0x{other:02X}"))),
        };
        operations.push(operation);
    }
    if offset != payload.len() {
        return Err(corrupt("bytes follow the last operation"));
    }
    Ok(Record::Batch { operations })
}

/// A framed record read back from the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordFrame {
    /// Sequence number assigned when the record was appended.
    pub lsn: LogSequenceNumber,
    /// Decoded record body.
    pub record: Record,
}

/// Decode a framed record from the bytes returned by the log reader.
pub fn decode_frame(bytes: &[u8]) -> SonicResult<RecordFrame> {
    decode_frame_with_cipher(bytes, None)
}

/// Decode a framed record, decrypting its payload when it is encrypted.
pub fn decode_frame_with_cipher(
    bytes: &[u8],
    cipher: Option<&StorageCipher>,
) -> SonicResult<RecordFrame> {
    if bytes.len() < RECORD_HEADER_SIZE {
        return Err(SonicError::Corruption(format!(
            "WAL record shorter than the {RECORD_HEADER_SIZE} byte header"
        )));
    }

    let payload_len = read_u32(bytes, OFFSET_LENGTH)? as usize;
    if payload_len > MAX_FRAME_PAYLOAD_SIZE as usize {
        return Err(SonicError::Corruption(format!(
            "WAL record payload of {payload_len} bytes exceeds the {MAX_PAYLOAD_SIZE} byte limit"
        )));
    }
    if RECORD_HEADER_SIZE + payload_len > bytes.len() {
        return Err(SonicError::Corruption(format!(
            "WAL record declares {payload_len} payload bytes but only {} are present",
            bytes.len().saturating_sub(RECORD_HEADER_SIZE)
        )));
    }

    let record_type = RecordType::from_u8(bytes[OFFSET_TYPE]);
    let lsn = read_u64(bytes, OFFSET_LSN)?;
    let expected_crc = read_u32(bytes, OFFSET_CHECKSUM)?;
    let payload = &bytes[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + payload_len];

    let actual_crc = frame_checksum(bytes, payload_len);
    if actual_crc != expected_crc {
        return Err(SonicError::Storage(
            sonic_core::error::StorageError::WalChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
                lsn,
            },
        ));
    }

    let record_type = record_type?;
    let encrypted = bytes[OFFSET_FLAGS] & RECORD_FLAG_ENCRYPTED != 0;
    let record = if encrypted {
        let cipher = cipher.ok_or_else(|| {
            SonicError::Corruption(format!(
                "write-ahead log record {lsn} is encrypted, but no storage key was supplied"
            ))
        })?;
        let plaintext = cipher.decrypt_wal(lsn, record_type as u8, payload)?;
        if plaintext.len() > MAX_PAYLOAD_SIZE as usize {
            return Err(SonicError::Corruption(format!(
                "decrypted write-ahead log record {lsn} exceeds the payload limit"
            )));
        }
        Record::decode(record_type, &plaintext)?
    } else if bytes[OFFSET_FLAGS] != 0 {
        return Err(SonicError::Corruption(format!(
            "write-ahead log record {lsn} has unknown flags 0x{:02X}",
            bytes[OFFSET_FLAGS]
        )));
    } else {
        Record::decode(record_type, payload)?
    };

    Ok(RecordFrame { lsn, record })
}

/// Decode and verify the header of a frame without touching its payload.
///
/// Segment discovery and tail repair use this to recover the sequence number
/// of an encrypted record without needing the storage key. The checksum still
/// covers the ciphertext, so a torn or damaged frame is rejected here.
pub fn decode_frame_lsn(bytes: &[u8]) -> SonicResult<LogSequenceNumber> {
    if bytes.len() < RECORD_HEADER_SIZE {
        return Err(SonicError::Corruption(payload_error(
            "record shorter than the header",
        )));
    }
    let payload_len = read_u32(bytes, OFFSET_LENGTH)? as usize;
    if payload_len > MAX_FRAME_PAYLOAD_SIZE as usize {
        return Err(SonicError::Corruption(format!(
            "WAL record payload of {payload_len} bytes exceeds the limit"
        )));
    }
    if RECORD_HEADER_SIZE + payload_len > bytes.len() {
        return Err(SonicError::Corruption(
            "WAL record is shorter than its declared payload".to_owned(),
        ));
    }
    let expected_crc = read_u32(bytes, OFFSET_CHECKSUM)?;
    let actual_crc = frame_checksum(bytes, payload_len);
    if actual_crc != expected_crc {
        return Err(SonicError::Storage(
            sonic_core::error::StorageError::WalChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
                lsn: read_u64(bytes, OFFSET_LSN)?,
            },
        ));
    }
    read_u64(bytes, OFFSET_LSN)
}

fn payload_error(message: &str) -> String {
    format!("WAL record: {message}")
}

/// Compute the checksum of a framed record.
///
/// The checksum covers the header fields that decide how the record is read
/// and where it belongs in the log, together with the payload. The checksum
/// field itself is left out of the range.
fn frame_checksum(frame: &[u8], payload_len: usize) -> u32 {
    let checksum = crc32c::crc32c(&frame[..CHECKSUMMED_HEADER_SIZE]);
    crc32c::crc32c_append(
        checksum,
        &frame[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + payload_len],
    )
}

/// Total framed size of a record with the given payload length.
pub fn framed_size(payload_len: usize) -> usize {
    RECORD_HEADER_SIZE + payload_len
}

fn decode_key_value(payload: &[u8]) -> SonicResult<(Vec<u8>, Vec<u8>)> {
    if payload.len() < 8 {
        return Err(SonicError::Corruption("truncated key-value payload".into()));
    }
    let key_len = read_u32(payload, 0)? as usize;
    let value_len = read_u32(payload, 4)? as usize;
    let key_end = 8usize
        .checked_add(key_len)
        .ok_or_else(|| SonicError::Corruption("key length overflows address space".into()))?;
    let total_len = key_end
        .checked_add(value_len)
        .ok_or_else(|| SonicError::Corruption("value length overflows address space".into()))?;

    if payload.len() != total_len {
        return Err(SonicError::Corruption(format!(
            "WAL record payload length mismatch: expected {total_len} bytes, found {}",
            payload.len()
        )));
    }

    let key = payload[8..key_end].to_vec();
    let value = payload[key_end..total_len].to_vec();
    Ok((key, value))
}

fn read_u32(bytes: &[u8], offset: usize) -> SonicResult<u32> {
    bytes
        .get(offset..offset + 4)
        .map(|slice| u32::from_le_bytes(slice.try_into().unwrap()))
        .ok_or_else(|| SonicError::Corruption("truncated WAL payload".into()))
}

fn read_u64(bytes: &[u8], offset: usize) -> SonicResult<u64> {
    bytes
        .get(offset..offset + 8)
        .map(|slice| u64::from_le_bytes(slice.try_into().unwrap()))
        .ok_or_else(|| SonicError::Corruption("truncated WAL payload".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_batch_that_holds_no_operation_is_refused() {
        // The reader refuses a batch that holds no operation, so the writer
        // refuses one as well: a record that the encoder writes has to be a
        // record that the decoder reads. A batch that the encoder accepted
        // would end the log at that record, and every record behind it would
        // be lost without a word.
        let empty = Record::Batch {
            operations: Vec::new(),
        };
        assert!(empty.encode(1).is_err());

        let one = Record::Batch {
            operations: vec![BatchOperation::Put {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
            }],
        };
        let encoded = one
            .encode(1)
            .expect("a batch with one operation is written");
        assert!(decode_frame(&encoded).is_ok());
    }

    fn samples() -> Vec<Record> {
        vec![
            Record::Insert {
                key: b"alpha".to_vec(),
                value: b"one".to_vec(),
            },
            Record::Update {
                key: b"alpha".to_vec(),
                value: b"two".to_vec(),
            },
            Record::Delete {
                key: b"alpha".to_vec(),
            },
            Record::Put {
                key: b"alpha".to_vec(),
                value: b"three".to_vec(),
            },
            Record::TransactionBegin { transaction_id: 7 },
            Record::TransactionCommit { transaction_id: 7 },
            Record::TransactionAbort { transaction_id: 7 },
            Record::Checkpoint { checkpoint_lsn: 99 },
            Record::SchemaChange {
                schema_id: 3,
                definition: b"schema bytes".to_vec(),
            },
            sample_batch(),
        ]
    }

    fn sample_batch() -> Record {
        Record::Batch {
            operations: vec![
                BatchOperation::Put {
                    key: b"row".to_vec(),
                    value: b"value".to_vec(),
                },
                BatchOperation::Delete {
                    key: b"old".to_vec(),
                },
                BatchOperation::Put {
                    key: b"empty".to_vec(),
                    value: Vec::new(),
                },
            ],
        }
    }

    #[test]
    fn test_a_damaged_batch_payload_is_refused_and_never_panics() {
        let payload = sample_batch().encode_payload().unwrap();
        assert!(Record::decode(RecordType::Batch, &payload).is_ok());

        // Every truncation, and every extension, accounts for the bytes wrongly.
        for length in 0..payload.len() {
            assert!(Record::decode(RecordType::Batch, &payload[..length]).is_err());
        }
        let mut longer = payload.clone();
        longer.push(0);
        assert!(Record::decode(RecordType::Batch, &longer).is_err());

        // Every flipped byte either decodes to a well-formed batch or is
        // refused; none panics or allocates what the payload cannot hold.
        for index in 0..payload.len() {
            for flip in [0x01u8, 0x80, 0xFF] {
                let mut damaged = payload.clone();
                damaged[index] ^= flip;
                let _ = Record::decode(RecordType::Batch, &damaged);
            }
        }

        // A count that claims more operations than the payload holds, and an
        // empty batch, are refused.
        let mut huge = payload.clone();
        huge[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(Record::decode(RecordType::Batch, &huge).is_err());
        assert!(Record::decode(RecordType::Batch, &0u32.to_le_bytes()).is_err());
    }

    #[test]
    fn test_record_roundtrip() {
        for record in samples() {
            let framed = record.encode(42).unwrap();
            let decoded = decode_frame(&framed).unwrap();
            assert_eq!(decoded.lsn, 42);
            assert_eq!(decoded.record, record);
        }
    }

    #[test]
    fn test_record_type_matches_discriminant() {
        for record in samples() {
            let framed = record.encode(1).unwrap();
            let raw_type = framed[OFFSET_TYPE];
            assert_eq!(raw_type, record.record_type() as u8);
        }
    }

    #[test]
    fn test_decode_detects_checksum_corruption() {
        let mut framed = Record::Put {
            key: b"alpha".to_vec(),
            value: b"one".to_vec(),
        }
        .encode(1)
        .unwrap();
        let last = framed.len() - 1;
        framed[last] ^= 0xFF;
        assert!(decode_frame(&framed).is_err());
    }

    #[test]
    fn test_decode_rejects_short_frame() {
        assert!(decode_frame(&[0u8; 8]).is_err());
    }

    #[test]
    fn test_record_type_from_u8_rejects_unknown() {
        assert!(RecordType::from_u8(0xEE).is_err());
    }

    #[test]
    fn test_key_accessor() {
        let insert = Record::Insert {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        };
        assert_eq!(insert.key(), Some(&b"k"[..]));
        assert!(Record::Checkpoint { checkpoint_lsn: 1 }.key().is_none());
    }

    #[test]
    fn test_a_value_larger_than_a_u16_length_round_trips() {
        let value = vec![0xA5u8; 100_000];
        let framed = Record::Put {
            key: b"large".to_vec(),
            value: value.clone(),
        }
        .encode(7)
        .unwrap();

        let decoded = decode_frame(&framed).unwrap();
        assert_eq!(
            decoded.record,
            Record::Put {
                key: b"large".to_vec(),
                value
            }
        );
    }

    #[test]
    fn test_a_record_beyond_the_payload_limit_is_rejected() {
        let value = vec![0u8; MAX_PAYLOAD_SIZE as usize + 1];
        assert!(
            Record::Put {
                key: b"k".to_vec(),
                value,
            }
            .encode(1)
            .is_err()
        );
    }
}
