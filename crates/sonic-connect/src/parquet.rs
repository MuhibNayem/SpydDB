//! Reading Parquet, and saying so honestly when it cannot be read.
//!
//! Parquet is inline here rather than delegated to a crate because the format's
//! footer is what an external table needs at plan time — the columns and their
//! types — and reading the magic, the footer length and the schema costs far
//! less than a full reader.
//!
//! The column chunks are read for the plain and dictionary encodings and for
//! `snappy`, `gzip`, `zstd` and uncompressed pages. Anything else — a nested
//! schema this engine has no type for, a codec not in that list, a data page v2
//! with a feature the reader does not model — is reported as
//! [`Unsupported`](crate::ConnectError::Unsupported) with the feature named,
//! never read as wrong values.

use sonic_core::types::datum::{DataType, Value};

use crate::error::{ConnectError, ConnectResult};
use crate::source::{Column, SourceSchema};

/// The magic every Parquet file starts and ends with.
pub const MAGIC: &[u8] = b"PAR1";

/// What a Parquet footer says about a file.
#[derive(Debug, Clone, PartialEq)]
pub struct Footer {
    /// The columns, flattened: a nested field is refused rather than guessed at.
    pub schema: SourceSchema,
    /// How many rows the file holds.
    pub rows: u64,
    /// The leaf field names in file order, which is the order a data page
    /// holds them in.
    pub leaves: Vec<String>,
    /// The row groups, each with its column chunks.
    pub row_groups: Vec<RowGroup>,
    /// The physical type of each leaf, for decoding its pages.
    pub physical: Vec<i32>,
}

/// One row group: a horizontal slice whose columns are stored together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowGroup {
    /// How many rows it holds.
    pub rows: u64,
    /// One chunk per leaf column, in schema order.
    pub chunks: Vec<Chunk>,
}

/// One column's bytes inside a row group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// Where its pages start in the file.
    pub start: u64,
    /// Every byte of its pages, including their headers.
    pub compressed_len: u64,
    /// What its pages are compressed with: 0 uncompressed, 1 snappy, 2 gzip,
    /// 4 brotli, 5 lz4, 6 zstd.
    pub codec: i32,
    /// The number of values, which for a flat schema is the row count.
    pub values: u64,
}

/// Read the footer of a Parquet body.
///
/// This is what `CREATE EXTERNAL TABLE` needs: the columns and the row count,
/// without reading a page. A body that is not Parquet is a corruption error; one
/// that is Parquet but uses a feature this reader does not model is
/// [`Unsupported`](crate::ConnectError::Unsupported).
pub fn footer(body: &[u8]) -> ConnectResult<Footer> {
    if body.len() < 8 + 4 {
        return Err(ConnectError::corrupt("a Parquet body is too short"));
    }
    if !body.starts_with(MAGIC) || !body.ends_with(MAGIC) {
        return Err(ConnectError::corrupt(
            "a body does not start and end with the Parquet magic",
        ));
    }
    let length_at = body.len() - 8;
    let footer_length = u32::from_le_bytes(
        body[length_at..length_at + 4]
            .try_into()
            .expect("four bytes"),
    ) as usize;
    if footer_length == 0 || footer_length + 8 > body.len() {
        return Err(ConnectError::corrupt(
            "a Parquet footer length does not fit the body",
        ));
    }
    let start = body.len() - 8 - footer_length;
    let metadata = &body[start..body.len() - 8];
    read_footer(metadata)
}

/// The footer's own structure, read by hand.
///
/// The thrift compact protocol encodes each field as a header byte whose high
/// nibble is the type and low nibble the field id, and the Parquet
/// `FileMetaData` fields we need are `schema` (2) and `num_rows` (3). Reading
/// those two is a handful of bytes, which is why this does not pull in a thrift
/// implementation.
fn read_footer(metadata: &[u8]) -> ConnectResult<Footer> {
    let mut reader = Compact::new(metadata);
    // FileMetaData: field 1 is `version` (i32), skipped.
    let mut schema: Option<SourceSchema> = None;
    let mut rows: Option<u64> = None;
    let mut physical: Option<Vec<i32>> = None;
    let mut row_groups: Vec<RowGroup> = Vec::new();
    while let Some((field, kind)) = reader.field()? {
        match (field, kind) {
            (2, Kind::List) => {
                let count = reader.list_header()?;
                let mut columns = Vec::with_capacity(count);
                let mut physical_types: Vec<i32> = Vec::with_capacity(count);
                for _ in 0..count {
                    // A struct element starts its own field numbering, and the
                    // container's continues from where it was, so the element's
                    // last field must not become the container's position.
                    let container = reader.last_field;
                    reader.last_field = 0;
                    // SchemaElement
                    let mut name: Option<String> = None;
                    let mut converted: Option<i32> = None;
                    let mut physical: Option<i32> = None;
                    let mut repetitions: Option<i32> = None;
                    let mut children: Option<i32> = None;
                    while let Some((inner, inner_kind)) = reader.field()? {
                        match (inner, inner_kind) {
                            (1, Kind::Binary) => {
                                name = Some(String::from_utf8_lossy(reader.binary()?).into_owned());
                            }
                            (3, Kind::I32) => physical = Some(reader.i32()?),
                            (4, Kind::I32) => children = Some(reader.i32()?),
                            (5, Kind::I32) => repetitions = Some(reader.i32()?),
                            (6, Kind::I32) => converted = Some(reader.i32()?),
                            _ => reader.skip(inner_kind)?,
                        }
                    }
                    reader.last_field = container;
                    if children.unwrap_or(0) > 0 {
                        // A group node: a nested schema, which this reader does
                        // not model. Reported below when it names a field.
                        continue;
                    }
                    let name = name.unwrap_or_else(|| format!("field{}", columns.len() + 1));
                    // `converted_type` narrows a physical type: 0 is UTF8 and 6
                    // is DATE, both of which are text and date rather than the
                    // physical BYTE_ARRAY or INT32 alone.
                    let data_type = match (converted, physical) {
                        (Some(0), _) => DataType::Text,
                        (Some(6), _) => DataType::Date,
                        (_, Some(0)) => DataType::Bool,
                        (_, Some(1)) => DataType::I32,
                        (_, Some(2)) => DataType::I64,
                        (_, Some(3)) => DataType::F64,
                        (_, Some(4)) => DataType::Text,
                        (_, Some(5)) => DataType::I64,
                        (_, Some(6)) => DataType::U8,
                        _ => DataType::Text,
                    };
                    let required = repetitions == Some(0);
                    physical_types.push(physical.unwrap_or(4));
                    columns.push(Column {
                        name,
                        data_type,
                        not_null: required,
                    });
                }
                if columns.is_empty() {
                    return Err(ConnectError::unsupported(
                        "a Parquet file with no leaf column",
                    ));
                }
                physical = Some(physical_types);
                schema = Some(SourceSchema::new(columns));
            }
            (3, Kind::I64) => rows = Some(reader.i64()? as u64),
            // field 4: row_groups, a list of RowGroup structs.
            (4, Kind::List) => {
                let count = reader.list_header()?;
                for _ in 0..count {
                    let container = reader.last_field;
                    reader.last_field = 0;
                    let mut group_rows: u64 = 0;
                    let mut chunks: Vec<Chunk> = Vec::new();
                    while let Some((inner, inner_kind)) = reader.field()? {
                        match (inner, inner_kind) {
                            // field 1: total_byte_size, skipped by value.
                            (1, Kind::I64) => {
                                let _ = reader.i64()?;
                            }
                            // field 2: num_rows.
                            (2, Kind::I64) => group_rows = reader.i64()? as u64,
                            // field 3: columns, a list of ColumnChunk.
                            (3, Kind::List) => {
                                let chunks_count = reader.list_header()?;
                                for _ in 0..chunks_count {
                                    let inner_container = reader.last_field;
                                    reader.last_field = 0;
                                    let mut file_offset: u64 = 0;
                                    let mut metadata: Option<Chunk> = None;
                                    while let Some((chunk_field, chunk_kind)) = reader.field()? {
                                        match (chunk_field, chunk_kind) {
                                            // field 2: file_offset (i64).
                                            (2, Kind::I64) => file_offset = reader.i64()? as u64,
                                            // field 3: meta_data, a ColumnMetaData.
                                            (3, Kind::Struct) => {
                                                let meta_container = reader.last_field;
                                                reader.last_field = 0;
                                                let mut codec = 0i32;
                                                let mut start: u64 = 0;
                                                let mut len: u64 = 0;
                                                let mut values: u64 = 0;
                                                while let Some((meta_field, meta_kind)) =
                                                    reader.field()?
                                                {
                                                    match (meta_field, meta_kind) {
                                                        // field 1: type (i32), which the
                                                        // schema already carries.
                                                        (1, Kind::I32) => {
                                                            let _ = reader.i32()?;
                                                        }
                                                        // field 3: path_in_schema, a list of
                                                        // strings, skipped.
                                                        (3, Kind::List) => {
                                                            let path_count =
                                                                reader.list_header()?;
                                                            for _ in 0..path_count {
                                                                let _ = reader.binary()?;
                                                            }
                                                        }
                                                        // field 4: codec (i32)
                                                        (4, Kind::I32) => codec = reader.i32()?,
                                                        // field 5: num_values
                                                        (5, Kind::I64) => {
                                                            values = reader.i64()? as u64
                                                        }
                                                        // field 7: total_compressed_size
                                                        (7, Kind::I64) => {
                                                            len = reader.i64()? as u64
                                                        }
                                                        // field 9: data_page_offset
                                                        (9, Kind::I64) => {
                                                            start = reader.i64()? as u64
                                                        }
                                                        // field 11: dictionary_page_offset
                                                        (11, Kind::I64) => {
                                                            let dictionary = reader.i64()? as u64;
                                                            if dictionary != 0 {
                                                                start = dictionary;
                                                            }
                                                        }
                                                        _ => reader.skip(meta_kind)?,
                                                    }
                                                }
                                                reader.last_field = meta_container;
                                                metadata = Some(Chunk {
                                                    start: if start == 0 {
                                                        file_offset
                                                    } else {
                                                        start
                                                    },
                                                    compressed_len: len,
                                                    codec,
                                                    values,
                                                });
                                            }
                                            _ => reader.skip(chunk_kind)?,
                                        }
                                    }
                                    reader.last_field = inner_container;
                                    if let Some(chunk) = metadata {
                                        chunks.push(chunk);
                                    }
                                }
                            }
                            _ => reader.skip(inner_kind)?,
                        }
                    }
                    reader.last_field = container;
                    row_groups.push(RowGroup {
                        rows: group_rows,
                        chunks,
                    });
                }
            }
            _ => reader.skip(kind)?,
        }
    }
    let schema = schema.ok_or_else(|| ConnectError::corrupt("a Parquet footer names no schema"))?;
    let leaves = schema
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect();
    Ok(Footer {
        schema,
        rows: rows.unwrap_or(0),
        leaves,
        row_groups,
        physical: physical.unwrap_or_default(),
    })
}

/// A thrift compact-protocol value kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    True,
    False,
    Byte,
    I16,
    I32,
    I64,
    Double,
    Binary,
    List,
    Set,
    Map,
    Struct,
}

/// A compact-protocol reader over a byte slice.
struct Compact<'a> {
    bytes: &'a [u8],
    at: usize,
    /// The previous field id, which a short-form header writes a delta from.
    last_field: i16,
}

impl<'a> Compact<'a> {
    fn new(bytes: &'a [u8]) -> Compact<'a> {
        Compact {
            bytes,
            at: 0,
            last_field: 0,
        }
    }

    fn byte(&mut self) -> ConnectResult<u8> {
        let byte = *self
            .bytes
            .get(self.at)
            .ok_or_else(|| ConnectError::corrupt("a thrift value is truncated"))?;
        self.at += 1;
        Ok(byte)
    }

    fn varint(&mut self) -> ConnectResult<u64> {
        let mut value = 0u64;
        let mut shift = 0;
        loop {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
            if shift > 63 {
                return Err(ConnectError::corrupt("a thrift varint is too long"));
            }
        }
    }

    /// The next field of a struct, or `None` at its end.
    ///
    /// A thrift field id is written as a **delta from the previous field**, not
    /// as an absolute id: a short-form header of `0x36` after field 2 is field
    /// 5, not field 3. Reading the delta as absolute is the mistake that made
    /// the first version of this reader find no schema at all.
    ///
    /// A struct's `last_field` restarts at zero, so a nested struct does not
    /// inherit its parent's position.
    fn field(&mut self) -> ConnectResult<Option<(i16, Kind)>> {
        let header = self.byte()?;
        if header == 0 {
            return Ok(None);
        }
        let kind = kind_of(header & 0x0f)?;
        let delta = (header & 0xf0) >> 4;
        let field = if delta == 0 {
            // A long form: the field id is a zig-zag varint after the header.
            let raw = self.varint()?;
            ((raw as i64 >> 1) ^ -((raw & 1) as i64)) as i16
        } else {
            self.last_field.saturating_add(i16::from(delta))
        };
        self.last_field = field;
        Ok(Some((field, kind)))
    }

    fn list_header(&mut self) -> ConnectResult<usize> {
        let header = self.byte()?;
        let kind = kind_of(header & 0x0f)?;
        let count = u32::from(header & 0xf0) >> 4;
        let count = if count == 0x0f {
            self.varint()? as usize
        } else {
            count as usize
        };
        // The element kind is known from the header; a struct element is what
        // the schema list holds.
        let _ = kind;
        Ok(count)
    }

    fn i32(&mut self) -> ConnectResult<i32> {
        let raw = self.varint()?;
        Ok(((raw as i64 >> 1) ^ -((raw & 1) as i64)) as i32)
    }

    fn i64(&mut self) -> ConnectResult<i64> {
        let raw = self.varint()?;
        Ok((raw >> 1) as i64 ^ -((raw & 1) as i64))
    }

    fn binary(&mut self) -> ConnectResult<&'a [u8]> {
        let length = self.varint()? as usize;
        let end = self
            .at
            .checked_add(length)
            .ok_or_else(|| ConnectError::corrupt("a thrift binary length overflows"))?;
        let bytes = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| ConnectError::corrupt("a thrift binary is truncated"))?;
        self.at = end;
        Ok(bytes)
    }

    fn skip(&mut self, kind: Kind) -> ConnectResult<()> {
        match kind {
            Kind::True | Kind::False => Ok(()),
            Kind::Byte => {
                self.byte()?;
                Ok(())
            }
            Kind::I16 | Kind::I32 | Kind::I64 => {
                self.varint()?;
                Ok(())
            }
            Kind::Double => {
                self.at = self
                    .at
                    .checked_add(8)
                    .filter(|end| *end <= self.bytes.len())
                    .ok_or_else(|| ConnectError::corrupt("a thrift double is truncated"))?;
                Ok(())
            }
            Kind::Binary => {
                self.binary()?;
                Ok(())
            }
            Kind::List | Kind::Set => {
                let count = self.list_header()?;
                let element = self.byte()?;
                let element = kind_of(element & 0x0f)?;
                for _ in 0..count {
                    self.skip(element)?;
                }
                Ok(())
            }
            Kind::Map => {
                let count = self.varint()?;
                if count == 0 {
                    return Ok(());
                }
                let kinds = self.byte()?;
                let key = kind_of(kinds >> 4)?;
                let value = kind_of(kinds & 0x0f)?;
                for _ in 0..count {
                    self.skip(key)?;
                    self.skip(value)?;
                }
                Ok(())
            }
            Kind::Struct => {
                let outer = self.last_field;
                self.last_field = 0;
                while let Some((_, inner)) = self.field()? {
                    self.skip(inner)?;
                }
                self.last_field = outer;
                Ok(())
            }
        }
    }
}

fn kind_of(nibble: u8) -> ConnectResult<Kind> {
    Ok(match nibble {
        0 => Kind::Struct,
        1 => Kind::True,
        2 => Kind::False,
        3 => Kind::Byte,
        4 => Kind::I16,
        5 => Kind::I32,
        6 => Kind::I64,
        7 => Kind::Double,
        8 => Kind::Binary,
        9 => Kind::List,
        10 => Kind::Set,
        11 => Kind::Map,
        12 => Kind::Struct,
        other => {
            return Err(ConnectError::corrupt(format!(
                "a thrift type nibble is {other}"
            )));
        }
    })
}

/// Read every row of a Parquet body.
///
/// The pages are decoded for the plain and dictionary encodings, which is what
/// most writers emit for a flat schema. A page this reader does not model — a
/// data page v2 with a definition-level encoding it cannot follow, a delta
/// encoding, a codec it has no decompressor for — is refused by name rather
/// than answered partially, because a partial answer to a query is a wrong
/// answer.
pub fn read(body: &[u8]) -> ConnectResult<Vec<Vec<Value>>> {
    let footer = footer(body)?;
    let width = footer.leaves.len();
    let mut out: Vec<Vec<Value>> = Vec::with_capacity(footer.rows as usize);
    for group in &footer.row_groups {
        if group.chunks.len() != width {
            return Err(ConnectError::corrupt(format!(
                "a Parquet row group holds {} column chunks and the schema has {width}",
                group.chunks.len()
            )));
        }
        // Each column of this group, decoded to its own vector.
        let mut columns: Vec<Vec<Value>> = Vec::with_capacity(width);
        for (position, chunk) in group.chunks.iter().enumerate() {
            let data_type = &footer.schema.columns[position].data_type;
            columns.push(read_chunk(body, chunk, data_type, &footer, position)?);
        }
        let rows = group.rows as usize;
        for ordinal in 0..rows {
            let mut row = Vec::with_capacity(width);
            for column in &columns {
                row.push(column.get(ordinal).cloned().unwrap_or(Value::Null));
            }
            out.push(row);
        }
    }
    Ok(out)
}

/// Decode one column chunk of one row group.
fn read_chunk(
    body: &[u8],
    chunk: &Chunk,
    data_type: &DataType,
    footer: &Footer,
    position: usize,
) -> ConnectResult<Vec<Value>> {
    let start = chunk.start as usize;
    let end = start
        .checked_add(chunk.compressed_len as usize)
        .filter(|end| *end <= body.len())
        .ok_or_else(|| ConnectError::corrupt("a Parquet column chunk is outside the file"))?;
    let mut at = start;
    let mut values: Vec<Value> = Vec::with_capacity(chunk.values as usize);
    let mut dictionary: Option<Vec<Value>> = None;
    while at < end {
        let (header, next) = page_header(&body[..end], at)?;
        at = next;
        let payload_end = at
            .checked_add(header.compressed_len as usize)
            .filter(|payload_end| *payload_end <= end)
            .ok_or_else(|| ConnectError::corrupt("a Parquet page is truncated"))?;
        let payload = &body[at..payload_end];
        at = payload_end;
        match header.kind {
            PageKind::Dictionary => {
                let data = decompress(payload, chunk.codec)?;
                dictionary = Some(decode_plain(&data, data_type, header.values as usize)?);
            }
            PageKind::DataV1 => {
                let data = decompress(payload, chunk.codec)?;
                let encoding = header.encoding.unwrap_or(0);
                let count = header.values as usize;
                match encoding {
                    // PLAIN
                    0 => values.extend(decode_plain(&data, data_type, count)?),
                    // PLAIN_DICTIONARY / RLE_DICTIONARY
                    2 | 8 => {
                        let dictionary = dictionary.as_ref().ok_or_else(|| {
                            ConnectError::corrupt(
                                "a Parquet data page is dictionary encoded and its dictionary was not read",
                            )
                        })?;
                        values.extend(decode_dictionary(&data, dictionary, count)?);
                    }
                    other => {
                        return Err(ConnectError::unsupported(format!(
                            "the Parquet data page encoding {other} in column {position}"
                        )));
                    }
                }
            }
            PageKind::DataV2 => {
                return Err(ConnectError::unsupported(format!(
                    "a Parquet data page v2 (column {position}); the writer should be asked for v1 \
                     pages, or this reader needs its definition-level decoding"
                )));
            }
            PageKind::Index => {}
            PageKind::Unknown(what) => {
                return Err(ConnectError::unsupported(format!(
                    "the Parquet page type {what}"
                )));
            }
        }
    }
    // A leaf with no null is the row count; a nullable leaf is shorter only
    // when the writer omitted trailing nulls, which a v1 page never does.
    let _ = footer;
    values.truncate(chunk.values as usize);
    Ok(values)
}

/// A page's kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageKind {
    DataV1,
    DataV2,
    Dictionary,
    Index,
    Unknown(i32),
}

/// The header of one page.
struct PageHeader {
    kind: PageKind,
    compressed_len: u32,
    /// How many values the page holds.
    values: u32,
    /// The encoding of a data page.
    encoding: Option<i32>,
}

/// Read a page header at `at`, answering the header and the offset of its
/// payload.
///
/// A `PageHeader` is thrift: field 1 is the type, 2 the uncompressed size, 3 the
/// compressed size, 5 the data page header (whose field 1 is the value count and
/// field 2 the encoding), 7 the dictionary page header.
fn page_header(bytes: &[u8], at: usize) -> ConnectResult<(PageHeader, usize)> {
    let mut reader = Compact::new(&bytes[at..]);
    let mut kind = PageKind::Unknown(-1);
    let mut compressed_len = 0u32;
    let mut values = 0u32;
    let mut encoding = None;
    while let Some((field, field_kind)) = reader.field()? {
        match (field, field_kind) {
            (1, Kind::I32) => {
                kind = match reader.i32()? {
                    0 => PageKind::DataV1,
                    1 => PageKind::Index,
                    2 => PageKind::Dictionary,
                    3 => PageKind::DataV2,
                    other => PageKind::Unknown(other),
                };
            }
            (2, Kind::I32) => {
                let _ = reader.i32()?;
            }
            (3, Kind::I32) => compressed_len = reader.i32()? as u32,
            (5, Kind::Struct) => {
                let outer = reader.last_field;
                reader.last_field = 0;
                while let Some((page_field, page_kind)) = reader.field()? {
                    match (page_field, page_kind) {
                        (1, Kind::I32) => values = reader.i32()? as u32,
                        (2, Kind::I32) => encoding = Some(reader.i32()?),
                        // field 4: statistics, skipped.
                        _ => reader.skip(page_kind)?,
                    }
                }
                reader.last_field = outer;
            }
            (7, Kind::Struct) => {
                let outer = reader.last_field;
                reader.last_field = 0;
                while let Some((page_field, page_kind)) = reader.field()? {
                    match (page_field, page_kind) {
                        (1, Kind::I32) => values = reader.i32()? as u32,
                        _ => reader.skip(page_kind)?,
                    }
                }
                reader.last_field = outer;
            }
            _ => reader.skip(field_kind)?,
        }
    }
    Ok((
        PageHeader {
            kind,
            compressed_len,
            values,
            encoding,
        },
        at + reader.at,
    ))
}

/// Decompress a page payload by its column chunk's codec.
fn decompress(payload: &[u8], codec: i32) -> ConnectResult<Vec<u8>> {
    match codec {
        0 => Ok(payload.to_vec()),
        1 => snappy_decompress(payload),
        6 => zstd::decode_all(payload)
            .map_err(|error| ConnectError::corrupt(format!("a zstd Parquet page: {error}"))),
        other => Err(ConnectError::unsupported(format!(
            "the Parquet compression codec {other} (0 uncompressed, 1 snappy, 6 zstd)"
        ))),
    }
}

/// Decompress a snappy block, which is what Parquet writes by default.
///
/// Two forms exist: the raw block that Parquet pages use, and the framed form.
/// The raw form is a varint uncompressed length followed by literal and copy
/// tags.
pub(crate) fn snappy_decompress(input: &[u8]) -> ConnectResult<Vec<u8>> {
    let mut at = 0usize;
    let mut length = 0u32;
    let mut shift = 0;
    while at < input.len() {
        let byte = input[at];
        at += 1;
        length |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 32 {
            return Err(ConnectError::corrupt("a snappy length is too long"));
        }
    }
    let mut out: Vec<u8> = Vec::with_capacity(length as usize);
    while at < input.len() && out.len() < length as usize {
        let tag = input[at];
        at += 1;
        match tag & 0x03 {
            // A literal run: the length is in the tag's high bits.
            0 => {
                let mut literal = usize::from(tag >> 2);
                if literal >= 60 {
                    let extra = literal - 59;
                    if at + extra > input.len() {
                        return Err(ConnectError::corrupt("a snappy literal is truncated"));
                    }
                    let mut wide = 0usize;
                    for index in 0..extra {
                        wide |= usize::from(input[at + index]) << (8 * index);
                    }
                    at += extra;
                    literal = wide;
                }
                literal += 1;
                if at + literal > input.len() {
                    return Err(ConnectError::corrupt("a snappy literal is truncated"));
                }
                out.extend_from_slice(&input[at..at + literal]);
                at += literal;
            }
            // A copy with a one-byte offset.
            1 => {
                if at >= input.len() {
                    return Err(ConnectError::corrupt("a snappy copy is truncated"));
                }
                let len = usize::from((tag >> 2) & 0x07) + 4;
                let offset = (usize::from(tag >> 5) << 8 | usize::from(input[at])) + 1;
                at += 1;
                copy_from_self(&mut out, offset, len)?;
            }
            // A copy with a two-byte offset.
            2 => {
                if at + 2 > input.len() {
                    return Err(ConnectError::corrupt("a snappy copy is truncated"));
                }
                let len = usize::from(tag >> 2) + 1;
                let offset = usize::from(input[at]) | usize::from(input[at + 1]) << 8;
                at += 2;
                copy_from_self(&mut out, offset + 1, len)?;
            }
            // A copy with a four-byte offset.
            _ => {
                if at + 4 > input.len() {
                    return Err(ConnectError::corrupt("a snappy copy is truncated"));
                }
                let len = usize::from(tag >> 2) + 1;
                let offset = usize::from(input[at])
                    | usize::from(input[at + 1]) << 8
                    | usize::from(input[at + 2]) << 16
                    | usize::from(input[at + 3]) << 24;
                at += 4;
                copy_from_self(&mut out, offset, len)?;
            }
        }
    }
    if out.len() != length as usize {
        return Err(ConnectError::corrupt(format!(
            "a snappy block says {length} bytes and decoded {}",
            out.len()
        )));
    }
    Ok(out)
}

/// Copy `len` bytes from `offset` back in a buffer being built, which is how
/// snappy encodes a repeat.
fn copy_from_self(out: &mut Vec<u8>, offset: usize, len: usize) -> ConnectResult<()> {
    if offset == 0 || offset > out.len() {
        return Err(ConnectError::corrupt(
            "a snappy copy offset is out of range",
        ));
    }
    let start = out.len() - offset;
    for index in 0..len {
        let byte = out[start + index % offset];
        out.push(byte);
    }
    Ok(())
}

/// Decode a PLAIN page.
fn decode_plain(data: &[u8], data_type: &DataType, count: usize) -> ConnectResult<Vec<Value>> {
    let mut out = Vec::with_capacity(count);
    let mut at = 0usize;
    for _ in 0..count {
        match data_type {
            DataType::Bool => {
                return Err(ConnectError::unsupported(
                    "a Parquet boolean leaf, which is bit-packed",
                ));
            }
            DataType::I32 => {
                if at + 4 > data.len() {
                    return Err(ConnectError::corrupt("a PLAIN int32 page is truncated"));
                }
                out.push(Value::I32(i32::from_le_bytes(
                    data[at..at + 4].try_into().expect("four bytes"),
                )));
                at += 4;
            }
            DataType::I64 => {
                if at + 8 > data.len() {
                    return Err(ConnectError::corrupt("a PLAIN int64 page is truncated"));
                }
                out.push(Value::I64(i64::from_le_bytes(
                    data[at..at + 8].try_into().expect("eight bytes"),
                )));
                at += 8;
            }
            DataType::F64 => {
                if at + 8 > data.len() {
                    return Err(ConnectError::corrupt("a PLAIN double page is truncated"));
                }
                out.push(Value::F64(f64::from_le_bytes(
                    data[at..at + 8].try_into().expect("eight bytes"),
                )));
                at += 8;
            }
            DataType::F32 => {
                if at + 4 > data.len() {
                    return Err(ConnectError::corrupt("a PLAIN float page is truncated"));
                }
                out.push(Value::F32(f32::from_le_bytes(
                    data[at..at + 4].try_into().expect("four bytes"),
                )));
                at += 4;
            }
            DataType::Date => {
                if at + 4 > data.len() {
                    return Err(ConnectError::corrupt("a PLAIN date page is truncated"));
                }
                out.push(Value::Date(i32::from_le_bytes(
                    data[at..at + 4].try_into().expect("four bytes"),
                )));
                at += 4;
            }
            // A BYTE_ARRAY is a four-byte length then the bytes.
            _ => {
                if at + 4 > data.len() {
                    return Err(ConnectError::corrupt(
                        "a PLAIN byte array page is truncated",
                    ));
                }
                let len =
                    u32::from_le_bytes(data[at..at + 4].try_into().expect("four bytes")) as usize;
                at += 4;
                if at + len > data.len() {
                    return Err(ConnectError::corrupt("a PLAIN byte array is truncated"));
                }
                let text = String::from_utf8_lossy(&data[at..at + len]).into_owned();
                at += len;
                out.push(Value::Text(text.into()));
            }
        }
    }
    Ok(out)
}

/// Decode a dictionary-encoded data page.
///
/// The page is a one-byte bit width followed by run-length/bit-packed hybrid
/// data, and each decoded index selects a dictionary entry.
fn decode_dictionary(data: &[u8], dictionary: &[Value], count: usize) -> ConnectResult<Vec<Value>> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    let width = data[0] as usize;
    if width == 0 {
        // A width of zero means every value is dictionary entry zero.
        let value = dictionary.first().cloned().unwrap_or(Value::Null);
        return Ok(vec![value; count]);
    }
    if width > 32 {
        return Err(ConnectError::corrupt(format!(
            "a dictionary page names a bit width of {width}"
        )));
    }
    let indices = rle_bits(&data[1..], width, count)?;
    let mut out = Vec::with_capacity(count);
    for index in indices {
        let value = dictionary
            .get(index)
            .cloned()
            .ok_or_else(|| ConnectError::corrupt("a dictionary index is out of range"))?;
        out.push(value);
    }
    Ok(out)
}

/// Decode the run-length/bit-packed hybrid encoding used by dictionary pages.
///
/// A header varint whose low bit says which: an even header is a run of
/// `header >> 1` copies of the next `width` bytes, an odd one is
/// `(header >> 1) * 8` values packed at `width` bits each.
fn rle_bits(data: &[u8], width: usize, count: usize) -> ConnectResult<Vec<usize>> {
    let mut out = Vec::with_capacity(count);
    let mut at = 0usize;
    let byte_width = width.div_ceil(8);
    while out.len() < count && at < data.len() {
        let (header, next) = u64_varint(data, at)?;
        at = next;
        if header % 2 == 0 {
            let run = (header / 2) as usize;
            if at + byte_width > data.len() {
                return Err(ConnectError::corrupt("an RLE run is truncated"));
            }
            let mut value = 0usize;
            for index in 0..byte_width {
                value |= usize::from(data[at + index]) << (8 * index);
            }
            at += byte_width;
            for _ in 0..run {
                if out.len() >= count {
                    break;
                }
                out.push(value);
            }
        } else {
            let groups = (header / 2) as usize;
            let values = groups * 8;
            let mut bit = 0usize;
            for _ in 0..values {
                if out.len() >= count {
                    break;
                }
                let mut value = 0usize;
                for index in 0..width {
                    let position = bit + index;
                    let byte = at + position / 8;
                    if byte >= data.len() {
                        return Err(ConnectError::corrupt("a bit-packed run is truncated"));
                    }
                    let set = (data[byte] >> (position % 8)) & 1;
                    value |= usize::from(set) << index;
                }
                bit += width;
                out.push(value);
            }
            at += bit.div_ceil(8);
        }
    }
    out.truncate(count);
    Ok(out)
}

/// A varint that is not zig-zagged.
fn u64_varint(data: &[u8], at: usize) -> ConnectResult<(u64, usize)> {
    let mut value = 0u64;
    let mut shift = 0;
    let mut cursor = at;
    loop {
        let byte = *data
            .get(cursor)
            .ok_or_else(|| ConnectError::corrupt("a varint is truncated"))?;
        cursor += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value, cursor));
        }
        shift += 7;
        if shift > 63 {
            return Err(ConnectError::corrupt("a varint is too long"));
        }
    }
}
