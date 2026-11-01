//! Persistent columnar segments.
//!
//! A columnar collection stores each batch of rows in one immutable segment.
//! The primary-key row entry becomes a small pointer to `(segment, ordinal)`;
//! the version chain of that pointer supplies snapshot visibility, and the
//! segment itself is a versioned data value in the same store. An old snapshot
//! therefore sees both the old pointer and the old segment, while a newer
//! snapshot sees the replacement. A row whose pointer no longer names the
//! segment position is skipped by a segment scan, which also makes deletes and
//! primary-key moves correct without rewriting a segment.
//!
//! A segment is a real column layout: each field has its own null bitmap,
//! offsets, and byte stream. A field whose values repeat is dictionary
//! encoded. The whole segment carries a CRC32C, every field identifier must
//! match the catalog, and an encrypted field stays encrypted inside the
//! segment.

use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};
use sonic_storage::MAX_ENTRY_PAYLOAD;
use std::collections::HashMap;

use crate::catalog::DATA_NAMESPACE;
use crate::encryption::Keyring;
use crate::row::{decode_field, encode_field, encryption_aad};

const MAGIC: &[u8; 4] = b"SCLM";
const VERSION: u8 = 1;
const POINTER_MAGIC: &[u8; 3] = b"SCP";
const POINTER_VERSION: u8 = 1;
/// Marker where a row key would hold its collection identifier. Collection
/// identifiers start at one, so zero can never name a row.
const SEGMENT_MARKER: [u8; 5] = [0, 0, 0, 0, 1];
const COUNTER_MARKER: [u8; 5] = [0, 0, 0, 0, 2];
const PLAIN: u8 = 0;
const DICTIONARY: u8 = 1;
const NULL: u32 = u32::MAX;
/// Most bytes a segment may take. It must fit one storage entry.
const MAX_SEGMENT_BYTES: usize = MAX_ENTRY_PAYLOAD - 64;

/// The layout that a segment is written with.
pub(crate) struct Layout<'a> {
    pub collection: u32,
    pub fields: &'a [(u16, DataType)],
    pub encrypted: &'a [bool],
    /// The value that a field added after this segment was written reads as.
    pub missing: &'a [Value],
    pub tenant: Option<u64>,
    pub keyring: Option<&'a Keyring>,
}

/// The prefix of every segment of `collection` in `tenant`.
pub(crate) fn collection_prefix(tenant: Option<u64>, collection: u32) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE];
    match tenant {
        Some(tenant) => {
            key.extend_from_slice(&[0, 0, 0, 0, crate::catalog::TENANT_COLUMN_MARKER]);
            key.extend_from_slice(&tenant.to_be_bytes());
        }
        None => key.extend_from_slice(&SEGMENT_MARKER),
    }
    key.extend_from_slice(&collection.to_be_bytes());
    key
}

/// The key of one segment.
pub(crate) fn segment_key(tenant: Option<u64>, collection: u32, segment: u64) -> Vec<u8> {
    let mut key = collection_prefix(tenant, collection);
    key.extend_from_slice(&segment.to_be_bytes());
    key
}

/// The segment number held in a segment key.
pub(crate) fn segment_number(key: &[u8]) -> SonicResult<u64> {
    let at = key
        .len()
        .checked_sub(8)
        .ok_or_else(|| SonicError::Corruption("a columnar segment key is truncated".to_owned()))?;
    Ok(u64::from_be_bytes(
        key[at..].try_into().expect("eight bytes"),
    ))
}

/// The key of the durable segment counter of `collection` in `tenant`.
pub(crate) fn counter_key(tenant: Option<u64>, collection: u32) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE];
    match tenant {
        Some(tenant) => {
            key.extend_from_slice(&[0, 0, 0, 0, crate::catalog::TENANT_COUNTER_MARKER]);
            key.extend_from_slice(&tenant.to_be_bytes());
        }
        None => key.extend_from_slice(&COUNTER_MARKER),
    }
    key.extend_from_slice(&collection.to_be_bytes());
    key
}

/// A pointer from a primary-key row to a position in a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Pointer {
    pub segment: u64,
    pub ordinal: u32,
}

/// The pointer stored in the row value.
pub(crate) fn encode_pointer(pointer: Pointer) -> Vec<u8> {
    let mut value = Vec::with_capacity(16);
    value.extend_from_slice(POINTER_MAGIC);
    value.push(POINTER_VERSION);
    value.extend_from_slice(&pointer.segment.to_be_bytes());
    value.extend_from_slice(&pointer.ordinal.to_be_bytes());
    value
}

/// Read a pointer, or `None` when the value is a normal row.
pub(crate) fn decode_pointer(value: &[u8]) -> Option<Pointer> {
    if value.len() != 16 || &value[..3] != POINTER_MAGIC || value[3] != POINTER_VERSION {
        return None;
    }
    let segment = u64::from_be_bytes(value[4..12].try_into().ok()?);
    let ordinal = u32::from_be_bytes(value[12..16].try_into().ok()?);
    Some(Pointer { segment, ordinal })
}

/// Encode a batch of rows as one columnar segment.
pub(crate) fn encode(layout: &Layout<'_>, rows: &[Vec<Value>]) -> SonicResult<Vec<u8>> {
    if rows.is_empty() {
        return Err(SonicError::InvalidArgument(
            "a columnar segment cannot be empty".to_owned(),
        ));
    }
    let row_count = u32::try_from(rows.len()).map_err(|_| {
        SonicError::InvalidArgument("a columnar segment holds too many rows".to_owned())
    })?;
    let field_count = u16::try_from(layout.fields.len()).map_err(|_| {
        SonicError::InvalidArgument("a columnar segment holds too many fields".to_owned())
    })?;
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    out.push(VERSION);
    out.extend_from_slice(&row_count.to_le_bytes());
    out.extend_from_slice(&field_count.to_le_bytes());

    for (position, (id, data_type)) in layout.fields.iter().enumerate() {
        let column = column(layout, position, *id, data_type, rows, row_count)?;
        out.extend_from_slice(&id.to_le_bytes());
        out.push(u8::from(*layout.encrypted.get(position).unwrap_or(&false)));
        out.extend_from_slice(&(column.null.len() as u32).to_le_bytes());
        out.extend_from_slice(&(column.body.len() as u32).to_le_bytes());
        out.extend_from_slice(&column.null);
        out.extend_from_slice(&column.body);
    }
    let checksum = crc32c::crc32c(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    if out.len() > MAX_SEGMENT_BYTES {
        return Err(SonicError::InvalidArgument(format!(
            "the columnar segment takes {} bytes, more than the {} bytes one entry may hold; \
             insert fewer rows in one statement",
            out.len(),
            MAX_SEGMENT_BYTES
        )));
    }
    Ok(out)
}

struct EncodedColumn {
    null: Vec<u8>,
    body: Vec<u8>,
}

fn column(
    layout: &Layout<'_>,
    position: usize,
    id: u16,
    data_type: &DataType,
    rows: &[Vec<Value>],
    row_count: u32,
) -> SonicResult<EncodedColumn> {
    let rows_usize = row_count as usize;
    let mut null = vec![0u8; rows_usize.div_ceil(8)];
    let mut encoded: Vec<Option<Vec<u8>>> = Vec::with_capacity(rows_usize);
    let encrypted = layout.encrypted.get(position).copied().unwrap_or(false);
    for (index, row) in rows.iter().enumerate() {
        let value = row.get(position).ok_or_else(|| {
            SonicError::Internal("a columnar segment row is missing a field".to_owned())
        })?;
        if matches!(value, Value::Null) {
            null[index / 8] |= 1 << (index % 8);
            encoded.push(None);
            continue;
        }
        let mut bytes = Vec::new();
        encode_field(&mut bytes, value, data_type)?;
        if encrypted {
            let keyring = layout.keyring.ok_or_else(|| {
                SonicError::InvalidArgument(
                    "an encrypted field cannot be written without a keyring".to_owned(),
                )
            })?;
            bytes = keyring.encrypt(
                &bytes,
                &encryption_aad(layout.tenant, layout.collection, id),
            )?;
        }
        encoded.push(Some(bytes));
    }

    let non_null = encoded.iter().filter(|value| value.is_some()).count();
    let mut unique: HashMap<&[u8], u32> = HashMap::new();
    let mut dictionary: Vec<&[u8]> = Vec::new();
    for value in encoded.iter().flatten() {
        if !unique.contains_key(value.as_slice()) {
            let id = u32::try_from(dictionary.len()).map_err(|_| {
                SonicError::InvalidArgument("a columnar dictionary is too large".to_owned())
            })?;
            unique.insert(value.as_slice(), id);
            dictionary.push(value.as_slice());
        }
    }
    let use_dictionary =
        !encrypted && non_null >= 16 && dictionary.len().saturating_mul(2) <= non_null;

    let mut body = Vec::new();
    if use_dictionary {
        body.push(DICTIONARY);
        body.extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
        for value in &dictionary {
            body.extend_from_slice(&(value.len() as u32).to_le_bytes());
            body.extend_from_slice(value);
        }
        for value in &encoded {
            let id = value.as_deref().map_or(NULL, |value| unique[value]);
            body.extend_from_slice(&id.to_le_bytes());
        }
    } else {
        body.push(PLAIN);
        let mut offset = 0u32;
        body.extend_from_slice(&offset.to_le_bytes());
        for value in &encoded {
            if let Some(value) = value {
                offset = offset.checked_add(value.len() as u32).ok_or_else(|| {
                    SonicError::InvalidArgument("a columnar column is too large".to_owned())
                })?;
            }
            body.extend_from_slice(&offset.to_le_bytes());
        }
        for value in encoded.iter().flatten() {
            body.extend_from_slice(value);
        }
    }
    Ok(EncodedColumn { null, body })
}

/// Whether an encoding error only means that the batch has to be split.
pub(crate) fn segment_too_large(error: &SonicError) -> bool {
    matches!(error, SonicError::InvalidArgument(message) if message.contains("one entry may hold"))
}

/// Decode every row of a segment, in the order in which it was written.
pub(crate) fn decode(layout: &Layout<'_>, bytes: &[u8]) -> SonicResult<Vec<Vec<Value>>> {
    if bytes.len() < 5 + 4 + 2 + 4 || !bytes.starts_with(MAGIC) {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let (&version, rest) = bytes[4..].split_first().expect("checked length");
    if version != VERSION {
        return Err(corrupt(&format!(
            "the columnar segment has format {version}, this build reads {VERSION}"
        )));
    }
    let checksum_at = bytes.len() - 4;
    let expected = u32::from_le_bytes(
        bytes[checksum_at..]
            .try_into()
            .expect("four checksum bytes"),
    );
    if crc32c::crc32c(&bytes[..checksum_at]) != expected {
        return Err(corrupt("the columnar segment checksum does not match"));
    }
    let mut rest = &rest[..checksum_at.saturating_sub(5)];
    let row_count = take_u32(&mut rest)? as usize;
    let stored_fields = take_u16(&mut rest)? as usize;
    if stored_fields > layout.fields.len().saturating_add(1_024) {
        return Err(corrupt("a columnar segment has too many fields"));
    }
    if row_count == 0 || row_count > row_ceiling(layout) {
        return Err(corrupt("the columnar segment has an invalid row count"));
    }
    if layout.missing.len() != layout.fields.len() {
        return Err(SonicError::Internal(
            "the columnar layout has a different number of defaults from fields".to_owned(),
        ));
    }
    let mut rows = vec![layout.missing.to_vec(); row_count];
    for _ in 0..stored_fields {
        let stored_id = take_u16(&mut rest)?;
        let flags = take_u8(&mut rest)?;
        let null_len = take_u32(&mut rest)? as usize;
        let body_len = take_u32(&mut rest)? as usize;
        if rest.len() < null_len + body_len {
            return Err(corrupt("a columnar segment is truncated"));
        }
        let null = &rest[..null_len];
        let body = &rest[null_len..null_len + body_len];
        rest = &rest[null_len + body_len..];
        let Some(position) = layout.fields.iter().position(|(id, _)| *id == stored_id) else {
            // The field was dropped after this segment was written. Its
            // bytes are still bounded and skipped; no reader may see them.
            continue;
        };
        let data_type = &layout.fields[position].1;
        if (flags & 1 != 0) != layout.encrypted.get(position).copied().unwrap_or(false) {
            return Err(corrupt(
                "a columnar segment disagrees with the catalog about encryption",
            ));
        }
        let column = decode_column(layout, position, data_type, null, body, row_count)?;
        for (row, value) in rows.iter_mut().zip(column) {
            row[position] = value;
        }
    }
    if !rest.is_empty() {
        return Err(corrupt("a columnar segment has trailing bytes"));
    }
    Ok(rows)
}

/// Decode one row without materialising the rest of its segment.
///
/// A point lookup or a row update must not pay for every row in the segment.
/// The null bitmaps, offset tables, and dictionary identifiers make a single
/// column value addressable, so the other rows are never decoded.
pub(crate) fn decode_row(
    layout: &Layout<'_>,
    bytes: &[u8],
    ordinal: u32,
) -> SonicResult<Vec<Value>> {
    let (row_count, stored_fields, mut rest) = header(bytes)?;
    if ordinal as usize >= row_count {
        return Err(corrupt(
            "a columnar pointer names a row outside its segment",
        ));
    }
    if layout.missing.len() != layout.fields.len() {
        return Err(SonicError::Internal(
            "the columnar layout has a different number of defaults from fields".to_owned(),
        ));
    }
    let mut row = layout.missing.to_vec();
    for _ in 0..stored_fields {
        let stored_id = take_u16(&mut rest)?;
        let flags = take_u8(&mut rest)?;
        let null_len = take_u32(&mut rest)? as usize;
        let body_len = take_u32(&mut rest)? as usize;
        if rest.len() < null_len + body_len {
            return Err(corrupt("a columnar segment is truncated"));
        }
        let null = &rest[..null_len];
        let body = &rest[null_len..null_len + body_len];
        rest = &rest[null_len + body_len..];
        let Some(position) = layout.fields.iter().position(|(id, _)| *id == stored_id) else {
            continue;
        };
        if is_null(null, ordinal as usize) {
            row[position] = Value::Null;
            continue;
        }
        if (flags & 1 != 0) != layout.encrypted.get(position).copied().unwrap_or(false) {
            return Err(corrupt(
                "a columnar segment disagrees with the catalog about encryption",
            ));
        }
        row[position] = decode_at(
            layout,
            position,
            &layout.fields[position].1,
            body,
            row_count,
            ordinal as usize,
        )?;
    }
    if !rest.is_empty() {
        return Err(corrupt("a columnar segment has trailing bytes"));
    }
    Ok(row)
}

/// Validate the common segment header and return the field body.
fn header(bytes: &[u8]) -> SonicResult<(usize, usize, &[u8])> {
    if bytes.len() < 15 || !bytes.starts_with(MAGIC) || bytes[4] != VERSION {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let checksum_at = bytes.len() - 4;
    let expected = u32::from_le_bytes(
        bytes[checksum_at..]
            .try_into()
            .expect("four checksum bytes"),
    );
    if crc32c::crc32c(&bytes[..checksum_at]) != expected {
        return Err(corrupt("the columnar segment checksum does not match"));
    }
    let mut rest = &bytes[5..checksum_at];
    let row_count = take_u32(&mut rest)? as usize;
    let stored_fields = take_u16(&mut rest)? as usize;
    if row_count == 0 || stored_fields > 1_024 {
        return Err(corrupt("the columnar segment has an invalid header"));
    }
    Ok((row_count, stored_fields, rest))
}

fn decode_at(
    layout: &Layout<'_>,
    position: usize,
    data_type: &DataType,
    body: &[u8],
    row_count: usize,
    ordinal: usize,
) -> SonicResult<Value> {
    let mut rest = body;
    match take_u8(&mut rest)? {
        DICTIONARY => {
            let count = take_u32(&mut rest)? as usize;
            let mut dictionary = Vec::with_capacity(count);
            for _ in 0..count {
                let len = take_u32(&mut rest)? as usize;
                if rest.len() < len {
                    return Err(corrupt("a columnar dictionary is truncated"));
                }
                dictionary.push(&rest[..len]);
                rest = &rest[len..];
            }
            let ids = take_ids(&mut rest, ordinal + 1)?;
            let id = ids[ordinal];
            if id == NULL {
                return Ok(Value::Null);
            }
            let value = dictionary
                .get(id as usize)
                .ok_or_else(|| corrupt("a columnar dictionary identifier is out of range"))?;
            decode_one(layout, position, data_type, value)
        }
        PLAIN => {
            let offsets = take_offsets(&mut rest, row_count)?;
            let (start, end) = (offsets[ordinal] as usize, offsets[ordinal + 1] as usize);
            let value = rest
                .get(start..end)
                .ok_or_else(|| corrupt("a columnar offset is out of range"))?;
            decode_one(layout, position, data_type, value)
        }
        _ => Err(corrupt("a columnar column has an unknown encoding")),
    }
}

fn decode_column(
    layout: &Layout<'_>,
    position: usize,
    data_type: &DataType,
    null: &[u8],
    body: &[u8],
    row_count: usize,
) -> SonicResult<Vec<Value>> {
    if null.len() != row_count.div_ceil(8) {
        return Err(corrupt("a columnar null bitmap has the wrong length"));
    }
    let mut rest = body;
    let encoding = take_u8(&mut rest)?;
    let mut values = Vec::with_capacity(row_count);
    let encrypted = layout.encrypted.get(position).copied().unwrap_or(false);
    match encoding {
        DICTIONARY => {
            if encrypted {
                return Err(corrupt("an encrypted column cannot be dictionary encoded"));
            }
            let count = take_u32(&mut rest)? as usize;
            let mut dictionary = Vec::with_capacity(count);
            for _ in 0..count {
                let len = take_u32(&mut rest)? as usize;
                if rest.len() < len {
                    return Err(corrupt("a columnar dictionary is truncated"));
                }
                dictionary.push(&rest[..len]);
                rest = &rest[len..];
            }
            let ids = take_ids(&mut rest, row_count)?;
            for (index, id) in ids.iter().enumerate() {
                if is_null(null, index) {
                    if *id != NULL {
                        return Err(corrupt("a null has a dictionary value"));
                    }
                    values.push(Value::Null);
                    continue;
                }
                let value = dictionary
                    .get(*id as usize)
                    .ok_or_else(|| corrupt("a columnar dictionary identifier is out of range"))?;
                values.push(decode_one(layout, position, data_type, value)?);
            }
        }
        PLAIN => {
            let offsets = take_offsets(&mut rest, row_count)?;
            let data = rest;
            for (index, pair) in offsets.windows(2).enumerate() {
                if is_null(null, index) {
                    values.push(Value::Null);
                    continue;
                }
                let (start, end) = (pair[0] as usize, pair[1] as usize);
                let value = data
                    .get(start..end)
                    .ok_or_else(|| corrupt("a columnar offset is out of range"))?;
                values.push(decode_one(layout, position, data_type, value)?);
            }
        }
        _ => return Err(corrupt("a columnar column has an unknown encoding")),
    }
    Ok(values)
}

fn decode_one(
    layout: &Layout<'_>,
    position: usize,
    data_type: &DataType,
    bytes: &[u8],
) -> SonicResult<Value> {
    let mut input = bytes;
    let value = if layout.encrypted.get(position).copied().unwrap_or(false) {
        let keyring = layout.keyring.ok_or_else(|| {
            SonicError::InvalidArgument(
                "an encrypted field cannot be read without a keyring".to_owned(),
            )
        })?;
        let plaintext = keyring
            .decrypt(
                bytes,
                &encryption_aad(layout.tenant, layout.collection, layout.fields[position].0),
            )
            .or_else(|_| {
                keyring.decrypt(
                    bytes,
                    &crate::row::legacy_encryption_aad(
                        layout.collection,
                        layout.fields[position].0,
                    ),
                )
            })?;
        let mut input = plaintext.as_slice();
        let value = decode_field(&mut input, data_type)?;
        if !input.is_empty() {
            return Err(corrupt("an encrypted column value has trailing bytes"));
        }
        value
    } else {
        let value = decode_field(&mut input, data_type)?;
        if !input.is_empty() {
            return Err(corrupt("a column value has trailing bytes"));
        }
        value
    };
    Ok(value)
}

fn row_ceiling(layout: &Layout<'_>) -> usize {
    let fields = layout.fields.len().max(1);
    MAX_SEGMENT_BYTES / (fields * 8).max(1)
}

fn is_null(bitmap: &[u8], index: usize) -> bool {
    bitmap
        .get(index / 8)
        .is_some_and(|byte| byte & (1 << (index % 8)) != 0)
}

fn take_u8(input: &mut &[u8]) -> SonicResult<u8> {
    let (&value, rest) = input
        .split_first()
        .ok_or_else(|| corrupt("a columnar segment is truncated"))?;
    *input = rest;
    Ok(value)
}

fn take_u16(input: &mut &[u8]) -> SonicResult<u16> {
    if input.len() < 2 {
        return Err(corrupt("a columnar segment is truncated"));
    }
    let value = u16::from_le_bytes(input[..2].try_into().expect("two bytes"));
    *input = &input[2..];
    Ok(value)
}

fn take_u32(input: &mut &[u8]) -> SonicResult<u32> {
    if input.len() < 4 {
        return Err(corrupt("a columnar segment is truncated"));
    }
    let value = u32::from_le_bytes(input[..4].try_into().expect("four bytes"));
    *input = &input[4..];
    Ok(value)
}

fn take_ids(input: &mut &[u8], rows: usize) -> SonicResult<Vec<u32>> {
    let needed = rows
        .checked_mul(4)
        .ok_or_else(|| corrupt("a columnar segment is too large"))?;
    if input.len() < needed {
        return Err(corrupt("a columnar dictionary is truncated"));
    }
    let ids = input[..needed]
        .chunks_exact(4)
        .map(|bytes| u32::from_le_bytes(bytes.try_into().expect("four bytes")))
        .collect();
    *input = &input[needed..];
    Ok(ids)
}

fn take_offsets(input: &mut &[u8], rows: usize) -> SonicResult<Vec<u32>> {
    let needed = (rows + 1)
        .checked_mul(4)
        .ok_or_else(|| corrupt("a columnar segment is too large"))?;
    if input.len() < needed {
        return Err(corrupt("a columnar offset table is truncated"));
    }
    let offsets = input[..needed]
        .chunks_exact(4)
        .map(|bytes| u32::from_le_bytes(bytes.try_into().expect("four bytes")))
        .collect();
    *input = &input[needed..];
    Ok(offsets)
}

fn corrupt(message: &str) -> SonicError {
    SonicError::Corruption(message.to_owned())
}

/// The segment counter as a value.
pub(crate) fn decode_counter(bytes: &[u8]) -> SonicResult<u64> {
    bytes
        .try_into()
        .map(u64::from_le_bytes)
        .map_err(|_| corrupt("a columnar segment counter is damaged"))
}

/// The counter value as bytes.
pub(crate) fn encode_counter(value: u64) -> Vec<u8> {
    value.to_le_bytes().to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn layout() -> (Vec<(u16, DataType)>, Vec<bool>) {
        (
            vec![(1, DataType::U64), (2, DataType::Text), (3, DataType::I64)],
            vec![false, false, false],
        )
    }

    #[test]
    fn a_segment_round_trips_columns_nulls_and_dictionary_values() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows = vec![
            vec![Value::U64(1), Value::Text(Arc::from("a")), Value::I64(10)],
            vec![Value::U64(2), Value::Null, Value::I64(-10)],
            vec![Value::U64(3), Value::Text(Arc::from("a")), Value::Null],
        ];
        let bytes = encode(&layout, &rows).unwrap();
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
    }

    #[test]
    fn repeated_text_uses_a_dictionary_and_round_trips() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows: Vec<Vec<Value>> = (0..100)
            .map(|id| {
                vec![
                    Value::U64(id),
                    Value::Text(Arc::from(if id % 2 == 0 { "even" } else { "odd" })),
                    Value::I64(id as i64),
                ]
            })
            .collect();
        let bytes = encode(&layout, &rows).unwrap();
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
    }

    #[test]
    fn a_single_row_can_be_decoded_without_the_others() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows: Vec<Vec<Value>> = (0..40)
            .map(|id| {
                vec![
                    Value::U64(id),
                    Value::Text(Arc::from(if id % 2 == 0 { "even" } else { "odd" })),
                    Value::I64(id as i64),
                ]
            })
            .collect();
        let bytes = encode(&layout, &rows).unwrap();
        for ordinal in [0, 1, 17, 39] {
            assert_eq!(
                decode_row(&layout, &bytes, ordinal).unwrap(),
                rows[ordinal as usize]
            );
        }
        assert!(decode_row(&layout, &bytes, 40).is_err());
    }

    #[test]
    fn a_segment_refuses_a_corrupted_byte() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let mut bytes =
            encode(&layout, &[vec![Value::U64(1), Value::Null, Value::I64(2)]]).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x40;
        assert!(decode(&layout, &bytes).is_err());
    }

    #[test]
    fn a_pointer_round_trips_and_does_not_collide_with_a_row() {
        let pointer = Pointer {
            segment: 44,
            ordinal: 9,
        };
        let bytes = encode_pointer(pointer);
        assert_eq!(decode_pointer(&bytes), Some(pointer));
        assert_eq!(
            decode_pointer(&[
                crate::row::ROW_FORMAT,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0
            ]),
            None
        );
    }
}
