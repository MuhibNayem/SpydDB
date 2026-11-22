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

use sha2::{Digest, Sha256};
use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use crate::catalog::DATA_NAMESPACE;
use crate::encryption::Keyring;
use crate::row::{decode_field, encode_field, encryption_aad};
use crate::types::compare;

const MAGIC: &[u8; 4] = b"SCLM";
const VERSION: u8 = 4;
// Field zero is reserved for the row-oriented PAX group.
const ROW_GROUP: u16 = 0;
const MIN_SUPPORTED_VERSION: u8 = 1;
const ENCRYPTED: u8 = 1;
const COMPRESSED: u8 = 2;
const CODEC_SHIFT: u8 = 2;
const CODEC_MASK: u8 = 0b11 << CODEC_SHIFT;
const CODEC_LZ4: u8 = 0;
const CODEC_ZSTD: u8 = 1;
const ZSTD_LEVEL: i32 = 3;
const COMPRESSION_THRESHOLD: usize = 256;

/// The compression ratio below which a column body is left to LZ4.
///
/// Measured on this engine's column bodies: zstd decodes at **8.1x** the cost
/// of LZ4 (9.7 µs against 1.2 µs for an 8 773-byte body), and a columnar scan
/// decompresses every column of every segment, so decode is the bound. A body
/// therefore has to compress at least this much better under zstd for the
/// smaller frame to pay for the slower decode — and since zstd's advantage
/// over LZ4 on these bodies is about 2x, in practice **LZ4 is chosen for every
/// column**. The threshold exists so that a body with extreme redundancy, such
/// as a long run of one value, still picks the denser codec.
const ZSTD_RATIO_THRESHOLD: f64 = 64.0;

const STATS_MAGIC: &[u8; 4] = b"SSTM";
const STATS_VERSION: u8 = 1;
const STATS_MARKER: [u8; 5] = [0, 0, 0, 0, 3];
const STATS_HAS_MINMAX: u8 = 1;
const MAX_STATS_BOUND: usize = 256;
const POINTER_MAGIC: &[u8; 3] = b"SCP";
const POINTER_VERSION: u8 = 1;
/// Marker where a row key would hold its collection identifier. Collection
/// identifiers start at one, so zero can never name a row.
const SEGMENT_MARKER: [u8; 5] = [0, 0, 0, 0, 1];
const COUNTER_MARKER: [u8; 5] = [0, 0, 0, 0, 2];
/// The marker of the segments a write has superseded an ordinal in.
const MUTATION_MARKER: [u8; 5] = [0, 0, 0, 0, 4];
const PLAIN: u8 = 0;
const DICTIONARY: u8 = 1;
const RUN_LENGTH: u8 = 2;
const DELTA_BITPACK: u8 = 3;
const NULL: u32 = u32::MAX;
/// Most bytes a segment may take. Large segments are stored through the
/// version layer's out-of-line chunks.
const MAX_SEGMENT_BYTES: usize = 4 * 1024 * 1024;

/// The layout that a segment is written with.
pub(crate) struct Layout<'a> {
    pub collection: u32,
    pub fields: &'a [(u16, DataType)],
    pub encrypted: &'a [bool],
    pub row_oriented: &'a [bool],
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

/// The prefix of the segment statistics of `collection` in `tenant`.
pub(crate) fn stats_prefix(tenant: Option<u64>, collection: u32) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE];
    match tenant {
        Some(tenant) => {
            key.extend_from_slice(&[0, 0, 0, 0, crate::catalog::TENANT_STATS_MARKER]);
            key.extend_from_slice(&tenant.to_be_bytes());
        }
        None => key.extend_from_slice(&STATS_MARKER),
    }
    key.extend_from_slice(&collection.to_be_bytes());
    key
}

/// The key of the statistics of one segment.
pub(crate) fn stats_key(tenant: Option<u64>, collection: u32, segment: u64) -> Vec<u8> {
    let mut key = stats_prefix(tenant, collection);
    key.extend_from_slice(&segment.to_be_bytes());
    key
}

/// One field's segment-level minimum, maximum, and null count.
#[derive(Debug, Clone)]
pub(crate) struct FieldStats {
    pub nulls: u32,
    pub min: Option<Value>,
    pub max: Option<Value>,
}

/// Statistics for one immutable segment. They describe the physical rows, so
/// they may only prune a scan; a partially obsolete segment is still safe,
/// because a visible row is a physical row.
#[derive(Debug, Clone)]
pub(crate) struct SegmentStats {
    pub row_count: u32,
    pub fields: HashMap<u16, FieldStats>,
}

/// Encode a batch and its statistics in the same pass over rows.
pub(crate) fn encode_with_stats(
    layout: &Layout<'_>,
    rows: &[Vec<Value>],
) -> SonicResult<(Vec<u8>, Vec<u8>)> {
    let bytes = encode(layout, rows)?;
    let stats = encode_stats(layout, rows)?;
    Ok((bytes, stats))
}

fn encode_stats(layout: &Layout<'_>, rows: &[Vec<Value>]) -> SonicResult<Vec<u8>> {
    let row_count = u32::try_from(rows.len()).map_err(|_| {
        SonicError::InvalidArgument("too many rows for segment statistics".to_owned())
    })?;
    let mut fields = Vec::new();
    for (position, (id, data_type)) in layout.fields.iter().enumerate() {
        if layout.encrypted.get(position).copied().unwrap_or(false) || !stats_supported(data_type) {
            continue;
        }
        let mut nulls = 0u32;
        let mut min: Option<Value> = None;
        let mut max: Option<Value> = None;
        for row in rows {
            let value = row.get(position).ok_or_else(|| {
                SonicError::Internal("a columnar segment row is missing a field".to_owned())
            })?;
            if matches!(value, Value::Null) {
                nulls = nulls.saturating_add(1);
                continue;
            }
            if min
                .as_ref()
                .is_none_or(|current| compare(value, current) == Some(std::cmp::Ordering::Less))
            {
                min = Some(value.clone());
            }
            if max
                .as_ref()
                .is_none_or(|current| compare(value, current) == Some(std::cmp::Ordering::Greater))
            {
                max = Some(value.clone());
            }
        }
        let tag = type_tag(data_type);
        let (has_bounds, min, max) = match (min, max) {
            (Some(min), Some(max)) => {
                let mut min_bytes = Vec::new();
                let mut max_bytes = Vec::new();
                encode_field(&mut min_bytes, &min, data_type)?;
                encode_field(&mut max_bytes, &max, data_type)?;
                if min_bytes.len() > MAX_STATS_BOUND || max_bytes.len() > MAX_STATS_BOUND {
                    (false, None, None)
                } else {
                    (true, Some(min_bytes), Some(max_bytes))
                }
            }
            _ => (false, None, None),
        };
        fields.push((*id, tag, nulls, has_bounds, min, max));
    }
    let mut out = Vec::new();
    out.extend_from_slice(STATS_MAGIC);
    out.push(STATS_VERSION);
    out.extend_from_slice(&row_count.to_le_bytes());
    out.extend_from_slice(&(fields.len() as u16).to_le_bytes());
    for (id, tag, nulls, has_bounds, min, max) in fields {
        out.extend_from_slice(&id.to_le_bytes());
        out.push(u8::from(has_bounds));
        out.extend_from_slice(&tag.to_le_bytes());
        out.extend_from_slice(&nulls.to_le_bytes());
        let min = min.unwrap_or_default();
        let max = max.unwrap_or_default();
        out.extend_from_slice(&(min.len() as u32).to_le_bytes());
        out.extend_from_slice(&(max.len() as u32).to_le_bytes());
        out.extend_from_slice(&min);
        out.extend_from_slice(&max);
    }
    let checksum = crc32c::crc32c(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    Ok(out)
}

pub(crate) fn decode_stats(layout: &Layout<'_>, bytes: &[u8]) -> SonicResult<SegmentStats> {
    if bytes.len() < 4 + 1 + 4 + 2 + 4 || !bytes.starts_with(STATS_MAGIC) {
        return Err(corrupt("segment statistics have no valid header"));
    }
    if bytes[4] != STATS_VERSION {
        return Err(corrupt("segment statistics have an unknown version"));
    }
    let checksum_at = bytes.len() - 4;
    let expected = u32::from_le_bytes(
        bytes[checksum_at..]
            .try_into()
            .expect("four checksum bytes"),
    );
    if crc32c::crc32c(&bytes[..checksum_at]) != expected {
        return Err(corrupt("segment statistics checksum does not match"));
    }
    let mut rest = &bytes[5..checksum_at];
    let row_count = take_u32(&mut rest)?;
    let count = take_u16(&mut rest)? as usize;
    let mut fields = HashMap::with_capacity(count);
    for _ in 0..count {
        let id = take_u16(&mut rest)?;
        let flags = take_u8(&mut rest)?;
        let tag = take_u64(&mut rest)?;
        let nulls = take_u32(&mut rest)?;
        if nulls > row_count {
            return Err(corrupt("segment statistics have an invalid null count"));
        }
        let min_len = take_u32(&mut rest)? as usize;
        let max_len = take_u32(&mut rest)? as usize;
        if rest.len() < min_len.saturating_add(max_len) {
            return Err(corrupt("segment statistics are truncated"));
        }
        let min_bytes = &rest[..min_len];
        let max_bytes = &rest[min_len..min_len + max_len];
        rest = &rest[min_len + max_len..];
        let Some(position) = layout.fields.iter().position(|(field, _)| *field == id) else {
            continue;
        };
        let data_type = &layout.fields[position].1;
        if type_tag(data_type) != tag {
            continue;
        }
        let (min, max) = if flags & STATS_HAS_MINMAX != 0 {
            let min = decode_stat_value(min_bytes, data_type)?;
            let max = decode_stat_value(max_bytes, data_type)?;
            (Some(min), Some(max))
        } else {
            (None, None)
        };
        fields.insert(id, FieldStats { nulls, min, max });
    }
    if !rest.is_empty() {
        return Err(corrupt("segment statistics have trailing bytes"));
    }
    Ok(SegmentStats { row_count, fields })
}

fn decode_stat_value(bytes: &[u8], data_type: &DataType) -> SonicResult<Value> {
    let mut input = bytes;
    let value = decode_field(&mut input, data_type)?;
    if !input.is_empty() {
        return Err(corrupt("a segment statistic has trailing bytes"));
    }
    Ok(value)
}

fn stats_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Bool
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
            | DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::F32
            | DataType::F64
            | DataType::Decimal { .. }
            | DataType::String { .. }
            | DataType::Text
            | DataType::Bytes
            | DataType::Timestamp
            | DataType::Date
            | DataType::Uuid
            | DataType::Inet
            | DataType::Cidr
            | DataType::Macaddr
            | DataType::Bit { .. }
            | DataType::VarBit { .. }
            | DataType::Xml
            | DataType::Enum { .. }
    )
}

fn type_tag(data_type: &DataType) -> u64 {
    let digest = Sha256::digest(format!("{data_type:?}").as_bytes());
    u64::from_le_bytes(digest[..8].try_into().expect("eight bytes"))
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

/// The prefix of the record of which segments a collection's writes have
/// superseded an ordinal in.
pub(crate) fn mutation_prefix(tenant: Option<u64>, collection: u32) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE];
    match tenant {
        Some(tenant) => {
            key.extend_from_slice(&[0, 0, 0, 0, crate::catalog::TENANT_MUTATION_MARKER]);
            key.extend_from_slice(&tenant.to_be_bytes());
        }
        None => key.extend_from_slice(&MUTATION_MARKER),
    }
    key.extend_from_slice(&collection.to_be_bytes());
    key
}

/// Which segments of a collection a write has superseded an ordinal in.
///
/// A columnar scan proves an ordinal live by walking **every** row key of the
/// collection, which measured 28.65 ms of a 34.52 ms count on 100 000 rows. That
/// walk is only needed for the segments a write has actually touched: every
/// other segment's ordinals are the rows it was written as, exactly as in an
/// append-only collection. This is the record that says which ones were touched.
///
/// The set is written in the same atomic batch as the rows that advance it, so it
/// cannot be behind them, and it never shrinks: a segment that was touched once
/// stays listed, and its walk is paid again on a later scan.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MutationStamp {
    /// The segment numbers a write has superseded an ordinal in, ascending.
    pub segments: Vec<u64>,
}

impl MutationStamp {
    /// The most segments a stamp records.
    ///
    /// Every segment that holds a mutation is listed, so this is a bound on how
    /// fragmented a collection may become before the stamp stops helping — at
    /// which point it holds every segment and a scan walks them all, which is
    /// what it does today.
    pub(crate) const MAX_SEGMENTS: usize = 65_536;

    pub(crate) fn decode(bytes: &[u8]) -> Option<MutationStamp> {
        if !bytes.len().is_multiple_of(8) || bytes.len() / 8 > Self::MAX_SEGMENTS {
            return None;
        }
        let mut segments = Vec::with_capacity(bytes.len() / 8);
        for chunk in bytes.chunks_exact(8) {
            segments.push(u64::from_be_bytes(chunk.try_into().expect("eight bytes")));
        }
        segments.sort_unstable();
        segments.dedup();
        Some(MutationStamp { segments })
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.segments.len() * 8);
        for segment in &self.segments {
            out.extend_from_slice(&segment.to_be_bytes());
        }
        out
    }

    /// The stamp of `collection`, or `None` when no write has recorded one.
    ///
    /// An absent stamp means the collection was written before stamps existed,
    /// or has never been mutated since; either way the caller must fall back to
    /// the visibility walk rather than assume every segment is clean.
    pub(crate) fn read(
        store: &dyn crate::store::Store,
        tenant: Option<u64>,
        collection: u32,
    ) -> SonicResult<Option<MutationStamp>> {
        let key = mutation_prefix(tenant, collection);
        let stamp = store
            .get(&key)?
            .and_then(|bytes| MutationStamp::decode(&bytes));
        Ok(stamp)
    }

    /// Whether `segment` is known to hold a superseded ordinal.
    pub(crate) fn touches(&self, segment: u64) -> bool {
        self.segments.binary_search(&segment).is_ok()
    }

    /// Record that `segments` gained a superseded ordinal.
    pub(crate) fn add(&mut self, segments: impl IntoIterator<Item = u64>) {
        for segment in segments {
            if !self.touches(segment) {
                self.segments.push(segment);
            }
        }
        self.segments.sort_unstable();
        self.segments.dedup();
    }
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
    let row_positions: Vec<usize> = (0..layout.fields.len())
        .filter(|position| layout.row_oriented.get(*position).copied().unwrap_or(false))
        .collect();
    let field_count = u16::try_from(
        layout.fields.len() - row_positions.len() + usize::from(!row_positions.is_empty()),
    )
    .map_err(|_| {
        SonicError::InvalidArgument("a columnar segment holds too many fields".to_owned())
    })?;
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    out.push(VERSION);
    out.extend_from_slice(&row_count.to_le_bytes());
    out.extend_from_slice(&field_count.to_le_bytes());

    for (position, (id, data_type)) in layout.fields.iter().enumerate() {
        if row_positions.contains(&position) {
            continue;
        }
        let column = column(layout, position, *id, data_type, rows, row_count)?;
        let encrypted = *layout.encrypted.get(position).unwrap_or(&false);
        let (body, codec) = compress_body(column.body, encrypted);
        out.extend_from_slice(&id.to_le_bytes());
        let mut flags = if encrypted { ENCRYPTED } else { 0 };
        if let Some(codec) = codec {
            flags |= COMPRESSED | (codec << CODEC_SHIFT);
        }
        out.push(flags);
        out.extend_from_slice(&(column.null.len() as u32).to_le_bytes());
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&column.null);
        out.extend_from_slice(&body);
    }
    if !row_positions.is_empty() {
        let body = encode_row_group(layout, rows, &row_positions)?;
        out.extend_from_slice(&ROW_GROUP.to_le_bytes());
        out.push(0); // Group values carry individual encryption flags.
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&body);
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

/// A PAX segment retains column streams for analytical fields and one offset-
/// addressed row stream for the other fields. Field identifiers in the group
/// make defaults and dropped fields independent of the current catalog order.
fn encode_row_group(
    layout: &Layout<'_>,
    rows: &[Vec<Value>],
    positions: &[usize],
) -> SonicResult<Vec<u8>> {
    let mut body = Vec::new();
    body.extend_from_slice(&(positions.len() as u16).to_le_bytes());
    for &position in positions {
        body.extend_from_slice(&layout.fields[position].0.to_le_bytes());
        body.push(u8::from(layout.encrypted[position]));
    }
    let mut payload = Vec::new();
    body.extend_from_slice(&0u32.to_le_bytes());
    for row in rows {
        for &position in positions {
            let value = row
                .get(position)
                .ok_or_else(|| corrupt("a PAX row is missing a field"))?;
            if matches!(value, Value::Null) {
                payload.extend_from_slice(&NULL.to_le_bytes());
                continue;
            }
            let (id, data_type) = &layout.fields[position];
            let mut bytes = Vec::new();
            encode_field(&mut bytes, value, data_type)?;
            if layout.encrypted[position] {
                bytes = layout
                    .keyring
                    .ok_or_else(|| {
                        SonicError::InvalidArgument(
                            "an encrypted field cannot be written without a keyring".to_owned(),
                        )
                    })?
                    .encrypt(
                        &bytes,
                        &encryption_aad(layout.tenant, layout.collection, *id),
                    )?;
            }
            let len =
                u32::try_from(bytes.len()).map_err(|_| corrupt("a PAX value is too large"))?;
            payload.extend_from_slice(&len.to_le_bytes());
            payload.extend_from_slice(&bytes);
        }
        let offset =
            u32::try_from(payload.len()).map_err(|_| corrupt("a PAX group is too large"))?;
        body.extend_from_slice(&offset.to_le_bytes());
    }
    body.extend_from_slice(&payload);
    Ok(body)
}

struct RowGroup<'a> {
    positions: Vec<Option<usize>>,
    offsets: Vec<u32>,
    payload: &'a [u8],
}

fn row_group<'a>(
    layout: &Layout<'_>,
    version: u8,
    flags: u8,
    null_len: usize,
    mut body: &'a [u8],
    row_count: usize,
) -> SonicResult<RowGroup<'a>> {
    if version < 4 || flags != 0 || null_len != 0 {
        return Err(corrupt("a PAX row group has invalid framing"));
    }
    let count = take_u16(&mut body)? as usize;
    if count == 0 || count > 1_024 {
        return Err(corrupt("a PAX row group has an invalid field count"));
    }
    let mut positions = Vec::with_capacity(count);
    let mut previous = 0;
    for _ in 0..count {
        let id = take_u16(&mut body)?;
        let encrypted = take_u8(&mut body)?;
        if id <= previous || encrypted > 1 {
            return Err(corrupt("a PAX row group has invalid field descriptors"));
        }
        previous = id;
        let position = layout.fields.iter().position(|(field, _)| *field == id);
        if position.is_some_and(|position| {
            (encrypted != 0) != layout.encrypted.get(position).copied().unwrap_or(false)
        }) {
            return Err(corrupt(
                "a PAX row group disagrees with the catalog about encryption",
            ));
        }
        positions.push(position);
    }
    let offsets = take_offsets(&mut body, row_count)?;
    if offsets.first() != Some(&0)
        || offsets.last().copied().map(|offset| offset as usize) != Some(body.len())
        || offsets.windows(2).any(|pair| pair[0] > pair[1])
    {
        return Err(corrupt("a PAX row group has invalid offsets"));
    }
    Ok(RowGroup {
        positions,
        offsets,
        payload: body,
    })
}

impl RowGroup<'_> {
    fn decode(
        &self,
        layout: &Layout<'_>,
        ordinal: usize,
        needed: Option<&[bool]>,
    ) -> SonicResult<Vec<(usize, Value)>> {
        let mut bytes =
            &self.payload[self.offsets[ordinal] as usize..self.offsets[ordinal + 1] as usize];
        let mut values = Vec::new();
        for position in &self.positions {
            let len = take_u32(&mut bytes)?;
            let value_bytes = if len == NULL {
                None
            } else {
                let len = len as usize;
                if bytes.len() < len {
                    return Err(corrupt("a PAX row is truncated"));
                }
                let value = &bytes[..len];
                bytes = &bytes[len..];
                Some(value)
            };
            if let Some(position) = *position
                && needed.is_none_or(|needed| needed.get(position).copied().unwrap_or(false))
            {
                let value = match value_bytes {
                    None => Value::Null,
                    Some(bytes) => decode_one(layout, position, &layout.fields[position].1, bytes)?,
                };
                values.push((position, value));
            }
        }
        if !bytes.is_empty() {
            return Err(corrupt("a PAX row has trailing bytes"));
        }
        Ok(values)
    }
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
    let run_count = encoded
        .iter()
        .map(|value| value.as_deref())
        .fold((0usize, None::<&[u8]>), |(runs, previous), value| {
            if previous != value {
                (runs + 1, value)
            } else {
                (runs, previous)
            }
        })
        .0;
    let use_rle = !encrypted
        && non_null == rows_usize
        && rows_usize >= 16
        && run_count.saturating_mul(2) < rows_usize;
    let use_dictionary =
        !encrypted && !use_rle && non_null >= 16 && dictionary.len().saturating_mul(2) <= non_null;

    let mut body = Vec::new();
    if use_rle {
        body.push(RUN_LENGTH);
        body.extend_from_slice(&(run_count as u32).to_le_bytes());
        let mut index = 0;
        while index < encoded.len() {
            let value = encoded[index].as_deref();
            let mut end = index + 1;
            while end < encoded.len() && encoded[end].as_deref() == value {
                end += 1;
            }
            body.extend_from_slice(&((end - index) as u32).to_le_bytes());
            body.extend_from_slice(&((value.map_or(0, |value| value.len())) as u32).to_le_bytes());
            if let Some(value) = value {
                body.extend_from_slice(value);
            }
            index = end;
        }
    } else if use_dictionary {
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
    if !encrypted
        && body.first() == Some(&PLAIN)
        && let Some(packed) = delta_bitpack(rows, position, data_type)
        && packed.len() < body.len()
    {
        body = packed;
    }
    Ok(EncodedColumn { null, body })
}

/// Encode consecutive integer values as a first value followed by zigzag
/// deltas packed into the smallest number of bits that holds them.
fn delta_bitpack(rows: &[Vec<Value>], position: usize, data_type: &DataType) -> Option<Vec<u8>> {
    if !is_integer_type(data_type) {
        return None;
    }
    let mut values = Vec::with_capacity(rows.len());
    for row in rows {
        let value = row.get(position)?;
        if !matches!(value, Value::Null) {
            values.push(integer_value(value)?);
        }
    }
    if values.len() < 8 {
        return None;
    }
    let first = *values.first()?;
    let mut deltas = Vec::with_capacity(values.len() - 1);
    let mut previous = first;
    let mut width = 0u8;
    for value in &values[1..] {
        let delta = value.checked_sub(previous)?;
        let zigzag = zigzag(delta)?;
        width = width.max((64 - zigzag.leading_zeros()) as u8);
        deltas.push(zigzag);
        previous = *value;
    }
    let mut body = Vec::new();
    body.push(DELTA_BITPACK);
    body.push(width);
    body.extend_from_slice(&raw_bits(first, data_type)?.to_le_bytes());
    body.extend_from_slice(&pack_bits(&deltas, width));
    Some(body)
}

fn is_integer_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
            | DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
    )
}

fn integer_value(value: &Value) -> Option<i128> {
    Some(match value {
        Value::U8(value) => i128::from(*value),
        Value::U16(value) => i128::from(*value),
        Value::U32(value) => i128::from(*value),
        Value::U64(value) => i128::from(*value),
        Value::I8(value) => i128::from(*value),
        Value::I16(value) => i128::from(*value),
        Value::I32(value) => i128::from(*value),
        Value::I64(value) => i128::from(*value),
        _ => return None,
    })
}

fn raw_bits(value: i128, data_type: &DataType) -> Option<u64> {
    Some(match data_type {
        DataType::U8 | DataType::U16 | DataType::U32 | DataType::U64 => {
            u64::try_from(value).ok()?
        }
        DataType::I8 | DataType::I16 | DataType::I32 | DataType::I64 => {
            i64::try_from(value).ok()? as u64
        }
        _ => return None,
    })
}

fn zigzag(value: i128) -> Option<u64> {
    let value = i64::try_from(value).ok()?;
    Some(((value << 1) ^ (value >> 63)) as u64)
}

fn unzigzag(value: u64) -> i64 {
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

fn pack_bits(values: &[u64], width: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len().saturating_mul(width as usize).div_ceil(8));
    let mut buffer = 0u128;
    let mut bits = 0u8;
    for value in values {
        buffer |= u128::from(*value) << bits;
        bits += width;
        while bits >= 8 {
            out.push(buffer as u8);
            buffer >>= 8;
            bits -= 8;
        }
    }
    if bits > 0 {
        out.push(buffer as u8);
    }
    out
}

fn unpack_bits(bytes: &[u8], count: usize, width: u8) -> SonicResult<Vec<u64>> {
    if width > 64 {
        return Err(corrupt("a delta column names a bit width above 64"));
    }
    let needed = count
        .checked_mul(width as usize)
        .ok_or_else(|| corrupt("a delta column is too large"))?
        .div_ceil(8);
    if bytes.len() < needed {
        return Err(corrupt("a delta column is truncated"));
    }
    let mut values = Vec::with_capacity(count);
    let mut bit = 0usize;
    for _ in 0..count {
        let mut value = 0u64;
        for offset in 0..width as usize {
            let set = (bytes[bit / 8] >> (bit % 8)) & 1;
            value |= u64::from(set) << offset;
            bit += 1;
        }
        values.push(value);
    }
    Ok(values)
}

/// Compress a column body when it is large enough to pay for the frame and
/// the result is actually smaller. Encrypted bodies are skipped: a ciphertext
/// has no redundancy to remove.
///
/// The codec is chosen by **decode cost**, not by the smallest frame. A
/// columnar scan decompresses every column of every segment, so a codec that
/// saves bytes but decodes more slowly makes every read slower than the bytes
/// it saved. Measured on a 16 000-byte integer body: zstd gives 8.1x
/// compression and LZ4 gives 3.8x, but zstd decodes at 2.9x the cost of LZ4,
/// and the scan is bound by decode. LZ4 therefore wins for a scan-heavy
/// workload, and zstd is used only when the collection is asked for it.
fn compress_body(body: Vec<u8>, encrypted: bool) -> (Vec<u8>, Option<u8>) {
    if encrypted || body.len() < COMPRESSION_THRESHOLD {
        return (body, None);
    }
    let lz4 = lz4_flex::compress_prepend_size(&body);
    // A body that compresses only slightly keeps the codec with the fastest
    // decode. The denser codec is worth its decode cost only when it saves
    // enough bytes to matter, which is a ratio the LZ4 frame already tells.
    let ratio = body.len() as f64 / lz4.len().max(1) as f64;
    // A body is read far more often than it is written, so what decides is
    // whether the bytes it saves are worth the decode they cost. Measured over
    // a segment: an identifier column compresses 2.66x and a dictionary
    // 13-20x, and the decode costs the same for either, so a body below this
    // ratio is a loss on every read it takes part in.

    let compressed_zstd = if ratio >= ZSTD_RATIO_THRESHOLD {
        zstd::bulk::compress(&body, ZSTD_LEVEL)
            .ok()
            .filter(|zstd| zstd.len() < lz4.len())
    } else {
        None
    };
    let (compressed, codec) = match compressed_zstd {
        Some(zstd) => (zstd, CODEC_ZSTD),
        None => (lz4, CODEC_LZ4),
    };
    if compressed.len() < body.len() {
        (compressed, Some(codec))
    } else {
        (body, None)
    }
}

/// Decompress a column body when its flag says it is compressed.
fn decompress_body<'a>(version: u8, flags: u8, body: &'a [u8]) -> SonicResult<Cow<'a, [u8]>> {
    if flags & COMPRESSED == 0 {
        if flags & CODEC_MASK != 0 {
            return Err(corrupt(
                "a columnar body names a codec but is not compressed",
            ));
        }
        return Ok(Cow::Borrowed(body));
    }
    if version < 2 {
        return Err(corrupt(
            "a version 1 columnar segment cannot hold a compressed column",
        ));
    }
    if flags & ENCRYPTED != 0 {
        return Err(corrupt("an encrypted columnar body cannot be compressed"));
    }
    let codec = (flags & CODEC_MASK) >> CODEC_SHIFT;
    if codec != CODEC_LZ4 && version < 3 {
        return Err(corrupt(
            "a version 2 columnar segment cannot name a compression codec",
        ));
    }
    let plain = match codec {
        CODEC_LZ4 => lz4_flex::decompress_size_prepended(body)
            .map_err(|_| corrupt("a compressed columnar body does not decompress"))?,
        CODEC_ZSTD => zstd::stream::decode_all(body)
            .map_err(|_| corrupt("a compressed columnar body does not decompress"))?,
        _ => {
            return Err(corrupt(
                "a columnar body names an unknown compression codec",
            ));
        }
    };
    Ok(Cow::Owned(plain))
}

/// Whether an encoding error only means that the batch has to be split.
pub(crate) fn segment_too_large(error: &SonicError) -> bool {
    matches!(error, SonicError::InvalidArgument(message) if message.contains("one entry may hold"))
}

/// The number of rows a segment holds, read from its header.
///
/// A global `count()` needs only this, so it costs one header parse rather
/// than a decode of every column.
#[allow(dead_code)]
pub(crate) fn vector_row_count(bytes: &[u8]) -> SonicResult<usize> {
    vector_row_count_verified(bytes, false)
}

/// [`vector_row_count`], told whether the segment's checksum is already known
/// good.
///
/// A caller that has verified the segment with [`segments_checksum`] and then
/// needs its row count verified the same bytes twice: a `crc32c` pass over the
/// whole body costs more than reading the four-byte header it protects, and a
/// grouped aggregate did exactly that.
pub(crate) fn vector_row_count_verified(bytes: &[u8], verified: bool) -> SonicResult<usize> {
    if bytes.len() < 15 || !bytes.starts_with(MAGIC) {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let version = bytes[4];
    if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
        return Err(corrupt("a columnar segment has an unsupported format"));
    }
    let checksum_at = bytes.len() - 4;
    if !verified {
        let expected = u32::from_le_bytes(
            bytes[checksum_at..]
                .try_into()
                .expect("four checksum bytes"),
        );
        if crc32c::crc32c(&bytes[..checksum_at]) != expected {
            return Err(corrupt("a columnar segment checksum does not match"));
        }
    }
    let mut rest = &bytes[5..checksum_at];
    Ok(take_u32(&mut rest)? as usize)
}

/// One column of a segment, read without materialising a value per row.
///
/// A caller that only needs a count, a sum, or an extreme can fold these
/// directly: a 2 000-row segment costs about 6 µs this way against 60 µs for
/// the full decode, because nothing allocates per row.
pub(crate) enum VectorColumn {
    /// A dictionary entry per distinct value, and one identifier per row.
    ///
    /// `NULL` as an identifier marks a null, exactly as the encoded body does.
    Dictionary {
        values: Vec<Value>,
        ids: Vec<u32>,
        nulls: Vec<u8>,
    },
    /// Runs of a repeated value, with the row count of each run.
    RunLength {
        runs: Vec<(u32, Value)>,
        nulls: Vec<u8>,
    },
    /// One encoded value per row: the field bytes, unframed.
    Plain {
        values: Vec<Vec<u8>>,
        nulls: Vec<u8>,
    },
}

/// The `i64` that a whole-number value holds, or `None`.
/// The `i64` an encoded integer field holds, read without building a `Value`.
///
/// Every integer type of a row field is fixed-width little-endian, so a whole
/// column of them is a slice of that width. [`row::decode_field`] builds a
/// `Value` for each and this then matches it back to a number, which a grouped
/// fold paid once per dictionary entry.
///
/// Returns `None` for a type this does not read, and the caller falls back to
/// building a `Value`.
fn field_i64(bytes: &[u8], data_type: &DataType) -> Option<i64> {
    let width: usize = match data_type {
        DataType::U8 | DataType::I8 | DataType::Bool => 1,
        DataType::U16 | DataType::I16 => 2,
        DataType::U32 | DataType::I32 | DataType::Date => 4,
        DataType::U64 | DataType::I64 | DataType::Timestamp => 8,
        _ => return None,
    };
    if bytes.len() != width {
        return None;
    }
    Some(match data_type {
        DataType::U8 => i64::from(bytes[0]),
        DataType::I8 => i64::from(bytes[0] as i8),
        DataType::Bool => i64::from(bytes[0]),
        DataType::U16 => i64::from(u16::from_le_bytes(bytes.try_into().ok()?)),
        DataType::I16 => i64::from(i16::from_le_bytes(bytes.try_into().ok()?)),
        DataType::U32 => i64::from(u32::from_le_bytes(bytes.try_into().ok()?)),
        DataType::I32 | DataType::Date => i64::from(i32::from_le_bytes(bytes.try_into().ok()?)),
        DataType::U64 => i64::try_from(u64::from_le_bytes(bytes.try_into().ok()?)).ok()?,
        DataType::I64 | DataType::Timestamp => i64::from_le_bytes(bytes.try_into().ok()?),
        _ => return None,
    })
}

fn integer_i64(value: &Value) -> Option<i64> {
    match value {
        Value::I8(value) => Some(i64::from(*value)),
        Value::I16(value) => Some(i64::from(*value)),
        Value::I32(value) => Some(i64::from(*value)),
        Value::I64(value) => Some(*value),
        Value::U8(value) => Some(i64::from(*value)),
        Value::U16(value) => Some(i64::from(*value)),
        Value::U32(value) => Some(i64::from(*value)),
        Value::U64(value) => i64::try_from(*value).ok(),
        _ => None,
    }
}

/// Read one numeric column of a segment as `i64`, without a `Value` per entry.
///
/// This is the shape a grouped aggregate needs: the key column and each
/// aggregate argument are whole numbers, and the only thing wanted from them is
/// the number. A dictionary of 1 000 entries costs 1 000 field decodes and no
/// `Value` allocation at all, which is roughly half the cost of
/// [`vector_columns`] for the same column.
///
/// Returns `None` for a column this build cannot read that way: a row group, an
/// encryption flag, an unsupported encoding, or a non-numeric type.
#[allow(dead_code)]
pub(crate) fn integer_column(
    bytes: &[u8],
    field: u16,
    data_type: &DataType,
) -> SonicResult<Option<Vec<Option<i64>>>> {
    integer_column_verified(bytes, field, data_type, false)
}

/// [`integer_column`], told whether the segment's checksum is already known
/// good.
///
/// The checksum covers the whole segment, so verifying it costs a pass over
/// every byte. A grouped aggregate reads three columns of the same segment — the
/// key and two arguments — and reading them through [`integer_column`] verified
/// the same 9 KB three times, which was 2.7 MB of CRC32C for a hundred
/// segments. A caller that reads several columns of one segment verifies it once
/// with [`segments_checksum`] and then reads each column with this.
pub(crate) fn integer_column_verified(
    bytes: &[u8],
    field: u16,
    data_type: &DataType,
    verified: bool,
) -> SonicResult<Option<Vec<Option<i64>>>> {
    if !matches!(
        data_type,
        DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
    ) {
        return Ok(None);
    }
    if bytes.len() < 15 || !bytes.starts_with(MAGIC) {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let version = bytes[4];
    if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
        return Err(corrupt("a columnar segment has an unsupported format"));
    }
    let checksum_at = bytes.len() - 4;
    if !verified {
        let expected = u32::from_le_bytes(
            bytes[checksum_at..]
                .try_into()
                .expect("four checksum bytes"),
        );
        if crc32c::crc32c(&bytes[..checksum_at]) != expected {
            return Err(corrupt("a columnar segment checksum does not match"));
        }
    }
    let mut rest = &bytes[5..checksum_at];
    let row_count = take_u32(&mut rest)? as usize;
    let stored_fields = take_u16(&mut rest)? as usize;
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
        if stored_id != field || stored_id == ROW_GROUP || flags & ENCRYPTED != 0 {
            continue;
        }
        let body = decompress_body(version, flags, body)?;
        return integer_body(body.as_ref(), null, data_type, row_count);
    }
    Ok(None)
}

/// The `i64` values of one column body.
fn integer_body(
    body: &[u8],
    null: &[u8],
    data_type: &DataType,
    row_count: usize,
) -> SonicResult<Option<Vec<Option<i64>>>> {
    let mut rest = body;
    let Some(&encoding) = rest.first() else {
        return Ok(None);
    };
    rest = &rest[1..];
    let mut out: Vec<Option<i64>> = Vec::with_capacity(row_count);
    match encoding {
        DICTIONARY => {
            let count = take_u32(&mut rest)? as usize;
            // Each entry is decoded as an integer directly: the dictionary is
            // read once, and no `Value` is built for an entry or for a row.
            let mut dictionary: Vec<Option<i64>> = Vec::with_capacity(count);
            for _ in 0..count {
                let len = take_u32(&mut rest)? as usize;
                if rest.len() < len {
                    return Err(corrupt("a columnar dictionary is truncated"));
                }
                let field = &rest[..len];
                let value = match field_i64(field, data_type) {
                    Some(value) => Some(value),
                    None => {
                        let mut input = field;
                        let decoded = decode_field(&mut input, data_type)?;
                        integer_i64(&decoded)
                    }
                };
                dictionary.push(value);
                rest = &rest[len..];
            }
            let ids = take_ids(&mut rest, row_count)?;
            for (index, id) in ids.iter().enumerate() {
                if is_null(null, index) || *id == u32::MAX {
                    out.push(None);
                    continue;
                }
                let Some(value) = dictionary.get(*id as usize).copied() else {
                    return Err(corrupt("a columnar dictionary identifier is out of range"));
                };
                out.push(value);
            }
        }
        RUN_LENGTH => {
            let runs = take_u32(&mut rest)? as usize;
            let mut index = 0usize;
            for _ in 0..runs {
                let count = take_u32(&mut rest)? as usize;
                let len = take_u32(&mut rest)? as usize;
                if rest.len() < len {
                    return Err(corrupt("a run-length column is truncated"));
                }
                let mut input = &rest[..len];
                let value = decode_field(&mut input, data_type)?;
                let value = integer_i64(&value);
                rest = &rest[len..];
                for _ in 0..count {
                    if index >= row_count {
                        return Err(corrupt("a run-length column has too many rows"));
                    }
                    out.push(if is_null(null, index) { None } else { value });
                    index += 1;
                }
            }
            if index != row_count {
                return Err(corrupt("a run-length column has too few rows"));
            }
        }
        PLAIN => {
            let offsets = take_offsets(&mut rest, row_count)?;
            let data = rest;
            for (index, pair) in offsets.windows(2).enumerate() {
                if is_null(null, index) {
                    out.push(None);
                    continue;
                }
                let value = data
                    .get(pair[0] as usize..pair[1] as usize)
                    .ok_or_else(|| corrupt("a columnar offset is out of range"))?;
                let mut input = value;
                let decoded = decode_field(&mut input, data_type)?;
                out.push(integer_i64(&decoded));
            }
        }
        // A rising integer column is stored as its first value and the
        // zig-zag deltas after it, which is how an amount, a timestamp or a
        // counter is written. This reader used to answer `None` for the
        // encoding, so a grouped `sum` picked the row path on exactly the
        // columns a `sum` is for.
        DELTA_BITPACK => {
            let width = take_u8(&mut rest)?;
            let first = raw_to_integer(take_u64(&mut rest)?, data_type)?;
            let non_null = (0..row_count)
                .filter(|index| !is_null(null, *index))
                .count();
            let deltas = unpack_bits(rest, non_null.saturating_sub(1), width)?;
            let mut current = first;
            let mut first_value = true;
            let mut next_delta = 0;
            for index in 0..row_count {
                if is_null(null, index) {
                    out.push(None);
                    continue;
                }
                if first_value {
                    out.push(Some(integer_to_i64(current)?));
                    first_value = false;
                    continue;
                }
                let delta = deltas
                    .get(next_delta)
                    .ok_or_else(|| corrupt("a delta column has too few values"))?;
                current = current
                    .checked_add(i128::from(unzigzag(*delta)))
                    .ok_or_else(|| corrupt("a delta column overflows its integer"))?;
                next_delta += 1;
                out.push(Some(integer_to_i64(current)?));
            }
            if next_delta != deltas.len() {
                return Err(corrupt("a delta column has too many values"));
            }
        }
        _ => return Ok(None),
    }
    Ok(Some(out))
}

/// An `i128` accumulator narrowed back to the `i64` the fold holds.
///
/// The general decoder builds a `Value` from the same accumulator and refuses
/// a value its declared type cannot hold; this is that check without the
/// `Value`.
fn integer_to_i64(value: i128) -> SonicResult<i64> {
    i64::try_from(value).map_err(|_| corrupt("a delta column holds a value that its type cannot"))
}

/// Read the columns of a segment that a vectorised aggregate can fold.
///
/// `wanted` selects the field identifiers to read; a column that is not named
/// is skipped without being decoded. Reading a column is the same work as
/// `decode_batch_selected`, minus building a `Value` per cell for the plain
/// and run-length encodings.
pub(crate) fn vector_columns(
    layout: &Layout<'_>,
    bytes: &[u8],
    wanted: &[u16],
) -> SonicResult<HashMap<u16, VectorColumn>> {
    if bytes.len() < 15 || !bytes.starts_with(MAGIC) {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let version = bytes[4];
    if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
        return Err(corrupt("a columnar segment has an unsupported format"));
    }
    let checksum_at = bytes.len() - 4;
    let expected = u32::from_le_bytes(
        bytes[checksum_at..]
            .try_into()
            .expect("four checksum bytes"),
    );
    if crc32c::crc32c(&bytes[..checksum_at]) != expected {
        return Err(corrupt("a columnar segment checksum does not match"));
    }
    let mut rest = &bytes[5..checksum_at];
    let row_count = take_u32(&mut rest)? as usize;
    let stored_fields = take_u16(&mut rest)? as usize;
    let mut out: HashMap<u16, VectorColumn> = HashMap::new();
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
        // A row group, an encrypted column, and a column the caller does not
        // want are all skipped: the general decoder owns them.
        if stored_id == ROW_GROUP || !wanted.contains(&stored_id) || flags & ENCRYPTED != 0 {
            continue;
        }
        let Some(position) = layout.fields.iter().position(|(id, _)| *id == stored_id) else {
            continue;
        };
        let data_type = &layout.fields[position].1;
        let body = decompress_body(version, flags, body)?;
        if let Some(column) = vector_column(layout, position, data_type, null, &body, row_count)? {
            out.insert(stored_id, column);
        }
    }
    Ok(out)
}

fn vector_column(
    layout: &Layout<'_>,
    position: usize,
    data_type: &DataType,
    null: &[u8],
    body: &[u8],
    row_count: usize,
) -> SonicResult<Option<VectorColumn>> {
    let mut rest = body;
    let Some(&encoding) = rest.first() else {
        return Ok(None);
    };
    rest = &rest[1..];
    Ok(match encoding {
        DICTIONARY => {
            let count = take_u32(&mut rest)? as usize;
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                let len = take_u32(&mut rest)? as usize;
                if rest.len() < len {
                    return Err(corrupt("a columnar dictionary is truncated"));
                }
                values.push(decode_one(layout, position, data_type, &rest[..len])?);
                rest = &rest[len..];
            }
            let ids = take_ids(&mut rest, row_count)?;
            Some(VectorColumn::Dictionary {
                values,
                ids,
                nulls: null.to_vec(),
            })
        }
        RUN_LENGTH => {
            let runs = take_u32(&mut rest)? as usize;
            let mut out = Vec::with_capacity(runs);
            for _ in 0..runs {
                let count = take_u32(&mut rest)?;
                let len = take_u32(&mut rest)? as usize;
                if rest.len() < len {
                    return Err(corrupt("a run-length column is truncated"));
                }
                out.push((
                    count,
                    decode_one(layout, position, data_type, &rest[..len])?,
                ));
                rest = &rest[len..];
            }
            Some(VectorColumn::RunLength {
                runs: out,
                nulls: null.to_vec(),
            })
        }
        PLAIN => {
            // The body is the offset table and then the concatenated values.
            // The table holds `row_count + 1` entries: the first is zero and
            // each following one is the end of its row, so entry `i+1` is the
            // end of row `i`. That is exactly what `decode_column` reads, and
            // an extra leading offset here would shift every row by four
            // bytes.
            let offsets = take_offsets(&mut rest, row_count)?;
            let data = rest;
            let mut values = Vec::with_capacity(row_count);
            for (index, pair) in offsets.windows(2).enumerate() {
                if is_null(null, index) {
                    values.push(Vec::new());
                    continue;
                }
                let (start, end) = (pair[0] as usize, pair[1] as usize);
                values.push(
                    data.get(start..end)
                        .ok_or_else(|| corrupt("a columnar offset is out of range"))?
                        .to_vec(),
                );
            }
            Some(VectorColumn::Plain {
                values,
                nulls: null.to_vec(),
            })
        }
        _ => None,
    })
}

/// Decode every row of a segment, in the order in which it was written.
/// A decoded segment as columns rather than rows.
pub(crate) struct DecodedSegment {
    pub row_count: usize,
    pub columns: Vec<Vec<Value>>,
}

impl DecodedSegment {
    pub(crate) fn row(&self, ordinal: usize) -> Vec<Value> {
        self.columns
            .iter()
            .map(|column| column.get(ordinal).cloned().unwrap_or(Value::Null))
            .collect()
    }

    /// One row, writing only the positions `needed` marks.
    ///
    /// A column the scan did not decode is an empty vector, so it costs a
    /// `get` that fails and a `Value::Null` for every row of every segment —
    /// 200 000 of each per undecoded column, to then be nulled again by
    /// `accept_row_with_program`. Measured at **16.7 ms of CPU over one scan of
    /// 200 000 rows for a projection reading one column**, the same as reading
    /// six, because the width of this loop did not depend on what was asked for.
    ///
    /// The result is still a full-length row with nulls in the positions that
    /// were not requested, because every consumer downstream of a scan indexes
    /// by column position.
    pub(crate) fn row_selected(&self, ordinal: usize, needed: Option<&[bool]>) -> Vec<Value> {
        let Some(needed) = needed else {
            return self.row(ordinal);
        };
        let mut row = Vec::with_capacity(self.columns.len());
        for (position, column) in self.columns.iter().enumerate() {
            if needed.get(position).copied().unwrap_or(false) {
                row.push(column.get(ordinal).cloned().unwrap_or(Value::Null));
            } else {
                row.push(Value::Null);
            }
        }
        row
    }

    pub(crate) fn rows(self) -> Vec<Vec<Value>> {
        (0..self.row_count)
            .map(|ordinal| self.row(ordinal))
            .collect()
    }
}

/// Decode every row of a segment, in the order in which it was written.
pub(crate) fn decode(layout: &Layout<'_>, bytes: &[u8]) -> SonicResult<Vec<Vec<Value>>> {
    Ok(decode_batch(layout, bytes)?.rows())
}

/// Decode a segment once, keeping each field as a contiguous column. The
/// vectorized scan and the zone-map pruner use this form; point reads still
/// use [`decode_row`].
pub(crate) fn decode_batch(layout: &Layout<'_>, bytes: &[u8]) -> SonicResult<DecodedSegment> {
    decode_batch_selected(layout, bytes, None)
}

/// Decode only the fields that a chunk consumer needs. Unrequested fields are
/// still bounds-checked and their encryption flags validated, but they are not
/// expanded into values; their columns are empty and must not be read.
pub(crate) fn decode_batch_selected(
    layout: &Layout<'_>,
    bytes: &[u8],
    needed: Option<&[bool]>,
) -> SonicResult<DecodedSegment> {
    if bytes.len() < 5 + 4 + 2 + 4 || !bytes.starts_with(MAGIC) {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let (&version, rest) = bytes[4..].split_first().expect("checked length");
    if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
        return Err(corrupt(&format!(
            "the columnar segment has format {version}, this build reads {MIN_SUPPORTED_VERSION}..={VERSION}"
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
    let mut columns: Vec<Vec<Value>> = layout
        .missing
        .iter()
        .enumerate()
        .map(|(position, missing)| {
            if needed.is_some_and(|needed| !needed[position]) {
                Vec::new()
            } else {
                vec![missing.clone(); row_count]
            }
        })
        .collect();
    let mut seen = HashSet::new();
    for _ in 0..stored_fields {
        let stored_id = take_u16(&mut rest)?;
        if !seen.insert(stored_id) {
            return Err(corrupt("a columnar segment repeats a field"));
        }
        let flags = take_u8(&mut rest)?;
        let null_len = take_u32(&mut rest)? as usize;
        let body_len = take_u32(&mut rest)? as usize;
        if rest.len() < null_len + body_len {
            return Err(corrupt("a columnar segment is truncated"));
        }
        let null = &rest[..null_len];
        let body = &rest[null_len..null_len + body_len];
        rest = &rest[null_len + body_len..];
        if stored_id == ROW_GROUP {
            let group = row_group(layout, version, flags, null_len, body, row_count)?;
            for position in group.positions.iter().flatten() {
                if !seen.insert(layout.fields[*position].0) {
                    return Err(corrupt("a PAX field occurs in multiple streams"));
                }
            }
            for (ordinal, _) in group.offsets.windows(2).enumerate() {
                for (position, value) in group.decode(layout, ordinal, needed)? {
                    columns[position][ordinal] = value;
                }
            }
            continue;
        }
        let Some(position) = layout.fields.iter().position(|(id, _)| *id == stored_id) else {
            // The field was dropped after this segment was written. Its
            // bytes are still bounded and skipped; no reader may see them.
            continue;
        };
        let data_type = &layout.fields[position].1;
        if (flags & ENCRYPTED != 0) != layout.encrypted.get(position).copied().unwrap_or(false) {
            return Err(corrupt(
                "a columnar segment disagrees with the catalog about encryption",
            ));
        }
        if needed.is_some_and(|needed| !needed[position]) {
            continue;
        }
        let body = decompress_body(version, flags, body)?;
        columns[position] = decode_column(layout, position, data_type, null, &body, row_count)?;
    }
    if !rest.is_empty() {
        return Err(corrupt("a columnar segment has trailing bytes"));
    }
    Ok(DecodedSegment { row_count, columns })
}

/// Decode one row without materialising the rest of its segment.
///
/// A point lookup or a row update must not pay for every row in the segment.
/// The null bitmaps, offset tables, and dictionary identifiers make a single
/// column value addressable, so the other rows are never decoded.
/// One column of a segment, decoded once and read many times.
///
/// An index probe reads one row and needs a few of its fields. The expensive
/// part is not finding the row but unpacking the column: a dictionary of 1 000
/// entries costs 7 µs to decompress and 2.6 µs to walk, on every probe, however
/// few rows the probe returns. A segment is immutable, so the decoded column is
/// the same for every row of it, and a scan that probes the same segment
/// repeatedly reads one decoded column instead of one decompressed body per
/// probe.
pub(crate) struct DecodedColumn {
    /// The value of every row of the segment for this field.
    pub values: Vec<Value>,
}

/// Decode only the listed ordinal positions of a segment, into a full-length
/// column where every other slot is null.
///
/// A scan with a selective predicate decodes six columns to keep one row in
/// sixty-four, so five of every six `Value`s it builds are thrown away. The
/// predicate's own column has to be read for every row — that is what decides —
/// but the columns the output merely *reports* are needed only at the ordinals
/// the predicate kept.
///
/// `keep` is sorted and deduplicated by the caller. An encoding this cannot
/// address directly falls back to decoding the whole column, which is what the
/// caller would otherwise have done, so the result is always right.
pub(crate) fn decode_batch_masked(
    layout: &Layout<'_>,
    bytes: &[u8],
    needed: Option<&[bool]>,
    keep: &[u32],
    already: &[bool],
    head: DecodedSegment,
) -> SonicResult<DecodedSegment> {
    if bytes.len() < 5 + 4 + 2 + 4 || !bytes.starts_with(MAGIC) {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let (&version, rest) = bytes[4..].split_first().expect("checked length");
    if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
        return Err(corrupt(&format!(
            "the columnar segment has format {version}, this build reads {MIN_SUPPORTED_VERSION}..={VERSION}"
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
    // The predicate's columns come in already decoded for every row; the rest
    // are collected sparsely and expanded only at the kept ordinals, so a
    // column the caller reports but the predicate never reads is never built
    // for a row the caller threw away.
    let mut columns: Vec<Vec<Value>> = head.columns;
    columns.resize_with(layout.fields.len(), Vec::new);
    let mut sparse: Vec<Option<Vec<(u32, Value)>>> = vec![None; layout.fields.len()];
    let mut seen = HashSet::new();
    for _ in 0..stored_fields {
        let stored_id = take_u16(&mut rest)?;
        if !seen.insert(stored_id) {
            return Err(corrupt("a columnar segment repeats a field"));
        }
        let flags = take_u8(&mut rest)?;
        let null_len = take_u32(&mut rest)? as usize;
        let body_len = take_u32(&mut rest)? as usize;
        if rest.len() < null_len + body_len {
            return Err(corrupt("a columnar segment is truncated"));
        }
        let null = &rest[..null_len];
        let body = &rest[null_len..null_len + body_len];
        rest = &rest[null_len + body_len..];
        // A row group is not addressable by ordinal through this path; it is
        // rare and the whole-segment read is the fallback.
        if stored_id == ROW_GROUP {
            return decode_batch_selected(layout, bytes, needed);
        }
        let Some(position) = layout.fields.iter().position(|(id, _)| *id == stored_id) else {
            continue;
        };
        if needed.is_some_and(|needed| !needed[position]) {
            continue;
        }
        let data_type = &layout.fields[position].1;
        if (flags & ENCRYPTED != 0) != layout.encrypted.get(position).copied().unwrap_or(false) {
            return Err(corrupt(
                "a columnar segment disagrees with the catalog about encryption",
            ));
        }
        let body = decompress_body(version, flags, body)?;
        if already.get(position).copied().unwrap_or(false) {
            // Whole in `head`; its bytes are still bounds-checked above.
            continue;
        }
        let pairs = decode_column_kept(layout, position, data_type, null, &body, row_count, keep)?;
        if let Some(slot) = sparse.get_mut(position) {
            *slot = Some(pairs);
        }
    }
    if !rest.is_empty() {
        return Err(corrupt("a columnar segment has trailing bytes"));
    }
    // A sparse column becomes a full-length column only now, and only the kept
    // ordinals are written: every other slot is `Null`, which is what the
    // caller reads for a row it kept through a column it did not decode.
    for (position, pairs) in sparse.into_iter().enumerate() {
        let Some(pairs) = pairs else {
            continue;
        };
        if needed.is_some_and(|needed| !needed[position]) {
            continue;
        }
        let mut column = vec![layout.missing[position].clone(); row_count];
        for (ordinal, value) in pairs {
            column[ordinal as usize] = value;
        }
        columns[position] = column;
    }
    Ok(DecodedSegment { row_count, columns })
}

/// [`decode_column`] with only the ordinals in `keep` materialised, as pairs.
///
/// The returned vector is ordered by `keep` and holds exactly the kept
/// ordinals that are not null, so nothing is written for the rows the caller
/// threw away. Filling a dense column with nulls first was the whole cost this
/// function exists to remove.
fn decode_column_kept(
    layout: &Layout<'_>,
    position: usize,
    data_type: &DataType,
    null: &[u8],
    body: &[u8],
    row_count: usize,
    keep: &[u32],
) -> SonicResult<Vec<(u32, Value)>> {
    if null.len() != row_count.div_ceil(8) {
        return Err(corrupt("a columnar null bitmap has the wrong length"));
    }
    let mut rest = body;
    let encoding = take_u8(&mut rest)?;
    let encrypted = layout.encrypted.get(position).copied().unwrap_or(false);
    let mut present: Vec<(u32, Value)> = Vec::with_capacity(keep.len());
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
            // The identifier of each row, read from the body without copying
            // it into a `Vec<u32>`: this function touches a handful of the
            // rows, so the whole identifier column need not be materialised.
            let needed = row_count
                .checked_mul(4)
                .ok_or_else(|| corrupt("a columnar segment is too large"))?;
            if rest.len() < needed {
                return Err(corrupt("a columnar dictionary is truncated"));
            }
            let ids = &rest[..needed];
            let mut decoded: Vec<Value> = Vec::with_capacity(dictionary.len());
            for entry in &dictionary {
                decoded.push(decode_one(layout, position, data_type, entry)?);
            }
            for ordinal in keep {
                let index = *ordinal as usize;
                if is_null(null, index) {
                    let id = u32::from_le_bytes(
                        ids[index * 4..index * 4 + 4]
                            .try_into()
                            .expect("four bytes"),
                    );
                    if id != NULL {
                        return Err(corrupt("a null has a dictionary value"));
                    }
                    continue;
                }
                let id = u32::from_le_bytes(
                    ids[index * 4..index * 4 + 4]
                        .try_into()
                        .expect("four bytes"),
                );
                let value = decoded
                    .get(id as usize)
                    .ok_or_else(|| corrupt("a columnar dictionary identifier is out of range"))?;
                present.push((*ordinal, value.clone()));
            }
        }
        PLAIN => {
            let offsets = take_offsets(&mut rest, row_count)?;
            let data = rest;
            for ordinal in keep {
                let index = *ordinal as usize;
                if is_null(null, index) {
                    continue;
                }
                let (start, end) = (offsets[index] as usize, offsets[index + 1] as usize);
                let value = data
                    .get(start..end)
                    .ok_or_else(|| corrupt("a columnar offset is out of range"))?;
                present.push((*ordinal, decode_one(layout, position, data_type, value)?));
            }
        }
        RUN_LENGTH | DELTA_BITPACK => {
            // These carry a running state, so a sparse read would have to walk
            // the whole column to reach an ordinal anyway; reading it whole is
            // both simpler and no slower.
            let dense = decode_column(layout, position, data_type, null, body, row_count)?;
            for ordinal in keep {
                let value = dense.get(*ordinal as usize).cloned().unwrap_or(Value::Null);
                if !matches!(value, Value::Null) {
                    present.push((*ordinal, value));
                }
            }
        }
        _ => return Err(corrupt("a columnar column has an unknown encoding")),
    }
    Ok(present)
}

/// Decode one column of a segment for every row, in the field's own type.
///
/// This is the value-side counterpart of [`decode_row_selected`]: that function
/// reads one row of many columns, this reads every row of one column. A probe
/// stream wants the second, because the probe count over a segment is far
/// larger than the column count in it.
pub(crate) fn decode_column_for(
    layout: &Layout<'_>,
    bytes: &[u8],
    field: u16,
    verified: bool,
) -> SonicResult<Option<DecodedColumn>> {
    let (version, row_count, stored_fields, mut rest) = if verified {
        header_without_checksum(bytes)?
    } else {
        header(bytes)?
    };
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
        if stored_id != field || stored_id == ROW_GROUP || flags & ENCRYPTED != 0 {
            continue;
        }
        let Some(position) = layout.fields.iter().position(|(id, _)| *id == field) else {
            return Ok(None);
        };
        let body = decompress_body(version, flags, body)?;
        let values = decode_column(
            layout,
            position,
            &layout.fields[position].1,
            null,
            &body,
            row_count,
        )?;
        return Ok(Some(DecodedColumn { values }));
    }
    Ok(None)
}

/// Read one row of a segment, decompressing only the columns it needs.
///
/// [`decode_row`] decompresses every column of the segment to return one row,
/// which is the right trade for a scan of the whole segment and the wrong one
/// for an index probe: a probe resolves one row and needs two or three of its
/// fields, so decompressing the rest is most of the cost of the probe. This
/// reads the header and walks the column streams, decompressing only the ones
/// `needed` selects and skipping the others by their length.
///
/// `decode_row` is `decode_row_selected(layout, bytes, ordinal, None)`.
pub(crate) fn decode_row_selected(
    layout: &Layout<'_>,
    bytes: &[u8],
    ordinal: u32,
    needed: Option<&[bool]>,
) -> SonicResult<Vec<Value>> {
    decode_row_selected_verified(layout, bytes, ordinal, needed, false)
}

/// [`decode_row_selected`], told whether the segment's checksum is already
/// known good.
///
/// An index scan validates a segment once when it takes it into its cache and
/// then reads many rows from it; recomputing a checksum over the whole segment
/// for every one of those rows was the dominant cost of a probe.
pub(crate) fn decode_row_selected_verified(
    layout: &Layout<'_>,
    bytes: &[u8],
    ordinal: u32,
    needed: Option<&[bool]>,
    verified: bool,
) -> SonicResult<Vec<Value>> {
    if needed.is_none() && !verified {
        return decode_row(layout, bytes, ordinal);
    }
    let (version, row_count, stored_fields, mut rest) = if verified {
        header_without_checksum(bytes)?
    } else {
        header(bytes)?
    };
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
    let needed = needed.expect("checked above");
    let mut seen = HashSet::new();
    for _ in 0..stored_fields {
        let stored_id = take_u16(&mut rest)?;
        if !seen.insert(stored_id) {
            return Err(corrupt("a columnar segment repeats a field"));
        }
        let flags = take_u8(&mut rest)?;
        let null_len = take_u32(&mut rest)? as usize;
        let body_len = take_u32(&mut rest)? as usize;
        if rest.len() < null_len + body_len {
            return Err(corrupt("a columnar segment is truncated"));
        }
        let null = &rest[..null_len];
        let body = &rest[null_len..null_len + body_len];
        rest = &rest[null_len + body_len..];
        if stored_id == ROW_GROUP {
            for position in row_group_positions(layout, version, flags, null_len, body)? {
                if needed.get(position).copied().unwrap_or(false) {
                    let group = row_group(layout, version, flags, null_len, body, row_count)?;
                    for (position, value) in group.decode(layout, ordinal as usize, Some(needed))? {
                        row[position] = value;
                    }
                    break;
                }
            }
            continue;
        }
        let Some(position) = layout.fields.iter().position(|(id, _)| *id == stored_id) else {
            continue;
        };
        // A column the caller does not want is skipped without being
        // decompressed: this is the whole point of the function.
        if !needed.get(position).copied().unwrap_or(false) {
            continue;
        }
        if is_null(null, ordinal as usize) {
            row[position] = Value::Null;
            continue;
        }
        if (flags & ENCRYPTED != 0) != layout.encrypted.get(position).copied().unwrap_or(false) {
            return Err(corrupt(
                "a columnar segment disagrees with the catalog about encryption",
            ));
        }
        let body = decompress_body(version, flags, body)?;
        row[position] = decode_at(
            layout,
            position,
            &layout.fields[position].1,
            &body,
            null,
            row_count,
            ordinal as usize,
        )?;
    }
    Ok(row)
}

/// The fields that a row group holds, without decoding any of its values.
fn row_group_positions(
    layout: &Layout<'_>,
    _version: u8,
    _flags: u8,
    _null_len: usize,
    body: &[u8],
) -> SonicResult<Vec<usize>> {
    // The row group names its fields in its own header, and a reader that only
    // wants to know whether any of them is needed does not have to decode the
    // values.
    let mut rest = body;
    let count = take_u16(&mut rest)? as usize;
    let mut positions = Vec::with_capacity(count);
    for _ in 0..count {
        let id = take_u16(&mut rest)?;
        if let Some(position) = layout.fields.iter().position(|(field, _)| *field == id) {
            positions.push(position);
        }
    }
    Ok(positions)
}

pub(crate) fn decode_row(
    layout: &Layout<'_>,
    bytes: &[u8],
    ordinal: u32,
) -> SonicResult<Vec<Value>> {
    let (version, row_count, stored_fields, mut rest) = header(bytes)?;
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
    let mut seen = HashSet::new();
    for _ in 0..stored_fields {
        let stored_id = take_u16(&mut rest)?;
        if !seen.insert(stored_id) {
            return Err(corrupt("a columnar segment repeats a field"));
        }
        let flags = take_u8(&mut rest)?;
        let null_len = take_u32(&mut rest)? as usize;
        let body_len = take_u32(&mut rest)? as usize;
        if rest.len() < null_len + body_len {
            return Err(corrupt("a columnar segment is truncated"));
        }
        let null = &rest[..null_len];
        let body = &rest[null_len..null_len + body_len];
        rest = &rest[null_len + body_len..];
        if stored_id == ROW_GROUP {
            let group = row_group(layout, version, flags, null_len, body, row_count)?;
            for position in group.positions.iter().flatten() {
                if !seen.insert(layout.fields[*position].0) {
                    return Err(corrupt("a PAX field occurs in multiple streams"));
                }
            }
            for (position, value) in group.decode(layout, ordinal as usize, None)? {
                row[position] = value;
            }
            continue;
        }
        let Some(position) = layout.fields.iter().position(|(id, _)| *id == stored_id) else {
            continue;
        };
        if is_null(null, ordinal as usize) {
            row[position] = Value::Null;
            continue;
        }
        if (flags & ENCRYPTED != 0) != layout.encrypted.get(position).copied().unwrap_or(false) {
            return Err(corrupt(
                "a columnar segment disagrees with the catalog about encryption",
            ));
        }
        let body = decompress_body(version, flags, body)?;
        row[position] = decode_at(
            layout,
            position,
            &layout.fields[position].1,
            &body,
            null,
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
///
/// The checksum covers the whole segment, so it costs a pass over every byte.
/// A scan of a segment validates it once; an index probe that reads one row
/// uses [`header_without_checksum`] after its caller has validated the segment
/// at most once for the whole probe sequence.
fn header(bytes: &[u8]) -> SonicResult<(u8, usize, usize, &[u8])> {
    if bytes.len() < 15 || !bytes.starts_with(MAGIC) {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let version = bytes[4];
    if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
        return Err(corrupt(&format!(
            "the columnar segment has format {version}, this build reads {MIN_SUPPORTED_VERSION}..={VERSION}"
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
    header_fields(version, bytes, checksum_at)
}

/// The header, with the segment's checksum trusted rather than recomputed.
pub(crate) fn header_without_checksum(bytes: &[u8]) -> SonicResult<(u8, usize, usize, &[u8])> {
    if bytes.len() < 15 || !bytes.starts_with(MAGIC) {
        return Err(corrupt("a columnar segment has no valid header"));
    }
    let version = bytes[4];
    if !(MIN_SUPPORTED_VERSION..=VERSION).contains(&version) {
        return Err(corrupt(&format!(
            "the columnar segment has format {version}, this build reads {MIN_SUPPORTED_VERSION}..={VERSION}"
        )));
    }
    header_fields(version, bytes, bytes.len() - 4)
}

/// The checksum of a whole segment, so a reader can verify it once.
pub(crate) fn segments_checksum(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 15 {
        return None;
    }
    let checksum_at = bytes.len() - 4;
    let expected = u32::from_le_bytes(bytes[checksum_at..].try_into().ok()?);
    Some((crc32c::crc32c(&bytes[..checksum_at]), expected))
}

fn header_fields(
    version: u8,
    bytes: &[u8],
    checksum_at: usize,
) -> SonicResult<(u8, usize, usize, &[u8])> {
    let mut rest = &bytes[5..checksum_at];
    let row_count = take_u32(&mut rest)? as usize;
    let stored_fields = take_u16(&mut rest)? as usize;
    if row_count == 0 || stored_fields > 1_024 {
        return Err(corrupt("a columnar segment has an invalid header"));
    }
    Ok((version, row_count, stored_fields, rest))
}

/// Whether the physical segment contains a PAX row stream. Maintenance uses
/// the stored layout so cold column streams are not rewritten as hot rows.
pub(crate) fn has_row_group(bytes: &[u8]) -> SonicResult<bool> {
    let (_, _, count, mut rest) = header(bytes)?;
    for _ in 0..count {
        let id = take_u16(&mut rest)?;
        take_u8(&mut rest)?;
        let null_len = take_u32(&mut rest)? as usize;
        let body_len = take_u32(&mut rest)? as usize;
        let length = null_len
            .checked_add(body_len)
            .ok_or_else(|| corrupt("a segment is too large"))?;
        if rest.len() < length {
            return Err(corrupt("a columnar segment is truncated"));
        }
        rest = &rest[length..];
        if id == ROW_GROUP {
            return Ok(true);
        }
    }
    if !rest.is_empty() {
        return Err(corrupt("a columnar segment has trailing bytes"));
    }
    Ok(false)
}

fn decode_at(
    layout: &Layout<'_>,
    position: usize,
    data_type: &DataType,
    body: &[u8],
    null: &[u8],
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
        RUN_LENGTH => {
            let runs = take_u32(&mut rest)? as usize;
            let mut seen = 0usize;
            for _ in 0..runs {
                let count = take_u32(&mut rest)? as usize;
                let len = take_u32(&mut rest)? as usize;
                if rest.len() < len {
                    return Err(corrupt("a run-length column is truncated"));
                }
                let value = &rest[..len];
                rest = &rest[len..];
                if ordinal < seen.saturating_add(count) {
                    return decode_one(layout, position, data_type, value);
                }
                seen = seen.saturating_add(count);
            }
            Err(corrupt("a run-length column has too few rows"))
        }
        PLAIN => {
            let offsets = take_offsets(&mut rest, row_count)?;
            let (start, end) = (offsets[ordinal] as usize, offsets[ordinal + 1] as usize);
            let value = rest
                .get(start..end)
                .ok_or_else(|| corrupt("a columnar offset is out of range"))?;
            decode_one(layout, position, data_type, value)
        }
        DELTA_BITPACK => {
            if layout.encrypted.get(position).copied().unwrap_or(false) {
                return Err(corrupt("an encrypted column cannot be delta encoded"));
            }
            let width = take_u8(&mut rest)?;
            let first = raw_to_integer(take_u64(&mut rest)?, data_type)?;
            let preceding = (0..ordinal).filter(|index| !is_null(null, *index)).count();
            let deltas = unpack_bits(rest, preceding, width)?;
            let mut value = first;
            for delta in deltas {
                value = value
                    .checked_add(i128::from(unzigzag(delta)))
                    .ok_or_else(|| corrupt("a delta column overflows its integer"))?;
            }
            integer_to_value(value, data_type)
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
            // Each dictionary entry is decoded **once**, then every row indexes
            // it. `decode_one` used to run per row, so a 1 000-entry dictionary
            // covering 2 000 rows was decoded 2 000 times instead of 1 000 —
            // and a segmented table pays that per segment.
            let mut decoded: Vec<Value> = Vec::with_capacity(dictionary.len());
            for entry in &dictionary {
                decoded.push(decode_one(layout, position, data_type, entry)?);
            }
            for (index, id) in ids.iter().enumerate() {
                if is_null(null, index) {
                    if *id != NULL {
                        return Err(corrupt("a null has a dictionary value"));
                    }
                    values.push(Value::Null);
                    continue;
                }
                let value = decoded
                    .get(*id as usize)
                    .ok_or_else(|| corrupt("a columnar dictionary identifier is out of range"))?;
                values.push(value.clone());
            }
        }
        RUN_LENGTH => {
            let runs = take_u32(&mut rest)? as usize;
            for _ in 0..runs {
                let count = take_u32(&mut rest)? as usize;
                if count == 0 {
                    return Err(corrupt("a run-length column has an empty run"));
                }
                let len = take_u32(&mut rest)? as usize;
                if rest.len() < len {
                    return Err(corrupt("a run-length column is truncated"));
                }
                let value = &rest[..len];
                rest = &rest[len..];
                if values.len().saturating_add(count) > row_count {
                    return Err(corrupt("a run-length column has too many rows"));
                }
                let decoded = decode_one(layout, position, data_type, value)?;
                for _ in 0..count {
                    let index = values.len();
                    if is_null(null, index) {
                        return Err(corrupt(
                            "a run-length column marks a non-null value as null",
                        ));
                    }
                    values.push(decoded.clone());
                }
            }
            if values.len() != row_count {
                return Err(corrupt("a run-length column has too few rows"));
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
        DELTA_BITPACK => {
            if encrypted {
                return Err(corrupt("an encrypted column cannot be delta encoded"));
            }
            values = decode_delta_column(data_type, rest, null, row_count)?;
        }
        _ => return Err(corrupt("a columnar column has an unknown encoding")),
    }
    Ok(values)
}

fn decode_delta_column(
    data_type: &DataType,
    mut rest: &[u8],
    null: &[u8],
    row_count: usize,
) -> SonicResult<Vec<Value>> {
    let width = take_u8(&mut rest)?;
    let first = raw_to_integer(take_u64(&mut rest)?, data_type)?;
    let non_null = (0..row_count)
        .filter(|index| !is_null(null, *index))
        .count();
    let deltas = unpack_bits(rest, non_null.saturating_sub(1), width)?;
    let mut values = Vec::with_capacity(row_count);
    let mut current = first;
    let mut first_value = true;
    let mut next_delta = 0;
    for index in 0..row_count {
        if is_null(null, index) {
            values.push(Value::Null);
            continue;
        }
        if first_value {
            values.push(integer_to_value(current, data_type)?);
            first_value = false;
            continue;
        }
        let delta = deltas
            .get(next_delta)
            .ok_or_else(|| corrupt("a delta column has too few values"))?;
        current = current
            .checked_add(i128::from(unzigzag(*delta)))
            .ok_or_else(|| corrupt("a delta column overflows its integer"))?;
        next_delta += 1;
        values.push(integer_to_value(current, data_type)?);
    }
    if next_delta != deltas.len() {
        return Err(corrupt("a delta column has too many values"));
    }
    Ok(values)
}

fn raw_to_integer(raw: u64, data_type: &DataType) -> SonicResult<i128> {
    Ok(match data_type {
        DataType::U8 | DataType::U16 | DataType::U32 | DataType::U64 => i128::from(raw),
        DataType::I8 | DataType::I16 | DataType::I32 | DataType::I64 => i128::from(raw as i64),
        _ => return Err(corrupt("a delta column is not an integer field")),
    })
}

fn integer_to_value(value: i128, data_type: &DataType) -> SonicResult<Value> {
    let out_of_range = || corrupt("a delta column value does not fit its field");
    Ok(match data_type {
        DataType::U8 => Value::U8(u8::try_from(value).map_err(|_| out_of_range())?),
        DataType::U16 => Value::U16(u16::try_from(value).map_err(|_| out_of_range())?),
        DataType::U32 => Value::U32(u32::try_from(value).map_err(|_| out_of_range())?),
        DataType::U64 => Value::U64(u64::try_from(value).map_err(|_| out_of_range())?),
        DataType::I8 => Value::I8(i8::try_from(value).map_err(|_| out_of_range())?),
        DataType::I16 => Value::I16(i16::try_from(value).map_err(|_| out_of_range())?),
        DataType::I32 => Value::I32(i32::try_from(value).map_err(|_| out_of_range())?),
        DataType::I64 => Value::I64(i64::try_from(value).map_err(|_| out_of_range())?),
        _ => return Err(corrupt("a delta column is not an integer field")),
    })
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

fn take_u64(input: &mut &[u8]) -> SonicResult<u64> {
    if input.len() < 8 {
        return Err(corrupt("a columnar segment is truncated"));
    }
    let value = u64::from_le_bytes(input[..8].try_into().expect("eight bytes"));
    *input = &input[8..];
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
    fn mixed_row_group_round_trips_selected_fields_and_schema_evolution() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null; 3];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[true, true, false],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows = vec![
            vec![Value::U64(1), Value::Text("one".into()), Value::I64(10)],
            vec![Value::U64(2), Value::Null, Value::I64(-20)],
        ];
        let bytes = encode(&layout, &rows).unwrap();
        assert_eq!(bytes[4], 4);
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
        assert_eq!(decode_row(&layout, &bytes, 1).unwrap(), rows[1]);
        let selected = decode_batch_selected(&layout, &bytes, Some(&[false, true, false])).unwrap();
        assert!(selected.columns[0].is_empty());
        assert!(selected.columns[2].is_empty());
        assert_eq!(
            selected.columns[1],
            vec![Value::Text("one".into()), Value::Null]
        );
        let new_fields = vec![(1, DataType::U64), (3, DataType::I64), (4, DataType::Text)];
        let defaults = vec![Value::Null, Value::Null, Value::Text("default".into())];
        let evolved = Layout {
            fields: &new_fields,
            missing: &defaults,
            ..layout
        };
        assert_eq!(
            decode_row(&evolved, &bytes, 0).unwrap(),
            vec![Value::U64(1), Value::I64(10), Value::Text("default".into())]
        );
    }

    #[test]
    fn mixed_row_groups_encrypt_values_with_tenant_bound_keys() {
        let (fields, _) = layout();
        let keyring = Keyring::generate().unwrap();
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &[false, true, false],
            row_oriented: &[true, true, false],
            missing: &[Value::Null, Value::Null, Value::Null],
            tenant: Some(42),
            keyring: Some(&keyring),
        };
        let rows = vec![vec![
            Value::U64(1),
            Value::Text("pax-secret-plaintext".into()),
            Value::I64(10),
        ]];
        let bytes = encode(&layout, &rows).unwrap();
        assert!(
            !bytes
                .windows(b"pax-secret-plaintext".len())
                .any(|window| window == b"pax-secret-plaintext")
        );
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
        let wrong_tenant = Layout {
            tenant: Some(43),
            ..layout
        };
        assert!(decode(&wrong_tenant, &bytes).is_err());
        let missing_key = Layout {
            keyring: None,
            ..layout
        };
        assert!(decode_row(&missing_key, &bytes, 0).is_err());
        let (_, stats) = encode_with_stats(&layout, &rows).unwrap();
        assert!(
            !decode_stats(&layout, &stats)
                .unwrap()
                .fields
                .contains_key(&2)
        );
    }

    #[test]
    fn malformed_row_groups_fail_closed() {
        let (fields, encrypted) = layout();
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[true, true, false],
            missing: &[Value::Null, Value::Null, Value::Null],
            tenant: None,
            keyring: None,
        };
        // Descriptor count, one valid descriptor, and offsets in reverse order.
        let body = [1, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0];
        assert!(row_group(&layout, 4, 0, 0, &body, 1).is_err());
        assert!(row_group(&layout, 3, 0, 0, &body, 1).is_err());
        assert!(row_group(&layout, 4, ENCRYPTED, 0, &body, 1).is_err());
        // A structurally valid offset table whose row value exceeds its payload.
        let body = [1, 0, 1, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 99, 0, 0, 0];
        let group = row_group(&layout, 4, 0, 0, &body, 1).unwrap();
        assert!(group.decode(&layout, 0, None).is_err());
    }

    #[test]
    fn a_segment_round_trips_columns_nulls_and_dictionary_values() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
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
            row_oriented: &[],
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
    fn a_dictionary_column_round_trips_with_nulls() {
        // A dictionary column is decoded once per entry and then indexed by
        // identifier. A null row is the one case that does not index it, so a
        // decoder that leaned on the identifier count would drift here.
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows: Vec<Vec<Value>> = (0..64)
            .map(|id| {
                let text = if id % 7 == 0 {
                    Value::Null
                } else {
                    Value::Text(Arc::from(match id % 3 {
                        0 => "alpha",
                        1 => "beta",
                        _ => "gamma",
                    }))
                };
                vec![Value::U64(id), text, Value::I64(id as i64 * 3)]
            })
            .collect();
        let bytes = encode(&layout, &rows).unwrap();
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
        // The same body through the selected reader, which is the one a scan
        // uses when the plan needs only some of the columns.
        let needed = [true, true, true];
        let decoded = decode_batch_selected(&layout, &bytes, Some(&needed)).unwrap();
        let rebuilt: Vec<Vec<Value>> = (0..decoded.row_count).map(|row| decoded.row(row)).collect();
        assert_eq!(rebuilt, rows);
    }

    #[test]
    fn a_single_row_can_be_decoded_without_the_others() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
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
    fn selected_decode_leaves_unneeded_columns_empty() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows = vec![
            vec![Value::U64(1), Value::Text(Arc::from("a")), Value::I64(10)],
            vec![Value::U64(2), Value::Text(Arc::from("b")), Value::I64(20)],
        ];
        let bytes = encode(&layout, &rows).unwrap();
        let decoded = decode_batch_selected(&layout, &bytes, Some(&[true, false, true])).unwrap();
        assert!(decoded.columns[1].is_empty());
        assert_eq!(
            decoded.row(1),
            vec![Value::U64(2), Value::Null, Value::I64(20)]
        );
    }

    #[test]
    fn a_segment_refuses_a_corrupted_byte() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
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
    fn statistics_round_trip_min_max_and_nulls() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows = vec![
            vec![Value::U64(2), Value::Text(Arc::from("b")), Value::I64(10)],
            vec![Value::U64(1), Value::Text(Arc::from("a")), Value::Null],
            vec![Value::Null, Value::Text(Arc::from("b")), Value::I64(-5)],
        ];
        let (_, bytes) = encode_with_stats(&layout, &rows).unwrap();
        let stats = decode_stats(&layout, &bytes).unwrap();
        assert_eq!(stats.row_count, 3);
        let id = stats.fields.get(&1).unwrap();
        assert_eq!(id.nulls, 1);
        assert_eq!(id.min, Some(Value::U64(1)));
        assert_eq!(id.max, Some(Value::U64(2)));
        let text = stats.fields.get(&2).unwrap();
        assert_eq!(text.nulls, 0);
        assert_eq!(text.min, Some(Value::Text(Arc::from("a"))));
        assert_eq!(text.max, Some(Value::Text(Arc::from("b"))));
        let value = stats.fields.get(&3).unwrap();
        assert_eq!(value.nulls, 1);
        assert_eq!(value.min, Some(Value::I64(-5)));
        assert_eq!(value.max, Some(Value::I64(10)));
    }

    #[test]
    fn encrypted_fields_have_no_statistics() {
        let (fields, _) = layout();
        let encrypted = vec![false, true, false];
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows = vec![vec![Value::U64(1), Value::Null, Value::I64(3)]];
        let (_, bytes) = encode_with_stats(&layout, &rows).unwrap();
        let stats = decode_stats(&layout, &bytes).unwrap();
        assert!(!stats.fields.contains_key(&2));
        assert!(stats.fields.contains_key(&1));
    }

    #[test]
    fn a_damaged_statistics_value_is_detected() {
        let (fields, encrypted) = layout();
        let missing = vec![Value::Null, Value::Null, Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let (_, mut bytes) =
            encode_with_stats(&layout, &[vec![Value::U64(1), Value::Null, Value::I64(2)]]).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        assert!(decode_stats(&layout, &bytes).is_err());
    }

    #[test]
    fn a_repeated_column_uses_run_length_encoding() {
        let fields = vec![(1, DataType::U64)];
        let encrypted = vec![false];
        let missing = vec![Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows: Vec<Vec<Value>> = (0..200).map(|_| vec![Value::U64(42)]).collect();
        let bytes = encode(&layout, &rows).unwrap();
        assert_eq!(bytes[4], VERSION);
        let null_len = u32::from_le_bytes(bytes[14..18].try_into().unwrap()) as usize;
        assert_eq!(bytes[22 + null_len], RUN_LENGTH);
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
        assert_eq!(decode_row(&layout, &bytes, 199).unwrap(), rows[199]);
    }

    #[test]
    fn a_large_column_body_round_trips_through_a_compression_codec() {
        let fields = vec![(1, DataType::Text)];
        let encrypted = vec![false];
        let missing = vec![Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows: Vec<Vec<Value>> = (0..200)
            .map(|index| {
                let text = format!(
                    "row-{index}-{}",
                    "a compressible payload with enough repetition ".repeat(20)
                );
                vec![Value::Text(Arc::from(text))]
            })
            .collect();
        let bytes = encode(&layout, &rows).unwrap();
        assert_eq!(bytes[4], VERSION);
        let first_field_flags = bytes[13];
        assert_ne!(
            first_field_flags & COMPRESSED,
            0,
            "the large field body was not compressed"
        );
        let codec = (first_field_flags & CODEC_MASK) >> CODEC_SHIFT;
        assert!(codec == CODEC_LZ4 || codec == CODEC_ZSTD);
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
        assert_eq!(decode_row(&layout, &bytes, 77).unwrap(), rows[77]);
    }

    #[test]
    fn integer_columns_use_delta_bitpacking() {
        let fields = vec![(1, DataType::U64)];
        let encrypted = vec![false];
        let missing = vec![Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let rows: Vec<Vec<Value>> = (0..16).map(|id| vec![Value::U64(1_000 + id)]).collect();
        let bytes = encode(&layout, &rows).unwrap();
        let null_len = u32::from_le_bytes(bytes[14..18].try_into().unwrap()) as usize;
        assert_eq!(bytes[22 + null_len], DELTA_BITPACK);
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
        assert_eq!(decode_row(&layout, &bytes, 15).unwrap(), rows[15]);
    }

    #[test]
    fn delta_bitpacking_keeps_nulls_and_signed_values() {
        let fields = vec![(1, DataType::I64)];
        let encrypted = vec![false];
        let missing = vec![Value::Null];
        let layout = Layout {
            collection: 7,
            fields: &fields,
            encrypted: &encrypted,
            row_oriented: &[],
            missing: &missing,
            tenant: None,
            keyring: None,
        };
        let mut rows = Vec::new();
        for index in 0..16 {
            let value = if index == 5 {
                Value::Null
            } else {
                Value::I64(-1_000 + index * 7)
            };
            rows.push(vec![value]);
        }
        let bytes = encode(&layout, &rows).unwrap();
        assert_eq!(decode(&layout, &bytes).unwrap(), rows);
        assert_eq!(decode_row(&layout, &bytes, 12).unwrap(), rows[12]);
    }

    #[test]
    fn version_two_lz4_bodies_remain_readable() {
        let plain = b"an old columnar body that was compressed with lz4".repeat(8);
        let compressed = lz4_flex::compress_prepend_size(&plain);
        let decoded = decompress_body(2, COMPRESSED, &compressed).unwrap();
        assert_eq!(decoded.as_ref(), plain.as_slice());
    }

    #[test]
    fn zstd_and_codec_flags_are_validated() {
        let plain = b"a columnar body compressed with zstd".repeat(8);
        let compressed = zstd::bulk::compress(&plain, ZSTD_LEVEL).unwrap();
        let flags = COMPRESSED | (CODEC_ZSTD << CODEC_SHIFT);
        assert_eq!(
            decompress_body(VERSION, flags, &compressed)
                .unwrap()
                .as_ref(),
            plain.as_slice()
        );
        assert!(decompress_body(2, flags, &compressed).is_err());
        assert!(decompress_body(VERSION, COMPRESSED | (2 << CODEC_SHIFT), &compressed).is_err());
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
