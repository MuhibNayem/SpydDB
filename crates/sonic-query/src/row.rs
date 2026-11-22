//! The stored form of a row.
//!
//! A row is stored under a key that holds its primary key, and the value
//! holds every other field. Each field is written as its identifier and its
//! bytes, in the order of the identifiers, and a null is not written at all,
//! so a sparse row costs only the fields it has.
//!
//! A field that was added to a collection that held rows, with a default,
//! reads as that default in the rows written before it. A row written after
//! it that holds null there says so with a marker, so that the two are never
//! confused; the marker costs one byte, and only fields with such a default
//! carry it.
//!
//! Field identifiers are never reused. A field that is added later is simply
//! absent from the rows written before it, and a field that is dropped stays
//! known to the catalog with its type, so that its bytes in an old row can
//! still be stepped over until the row is written again.

use std::sync::Arc;

use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};

use crate::keys::rescale;

/// Version of the row format, the first byte of every stored row.
///
/// Version 2 adds authenticated encrypted-field tags. Version 1 rows remain
/// readable because they contain only plain tags.
pub const ROW_FORMAT: u8 = 2;
const OLD_ROW_FORMAT: u8 = 1;
const ENCRYPTED_TAG: u64 = 1 << 63;

/// The type of every field identifier that a stored row may hold.
pub trait FieldTypes {
    /// The type of the field with identifier `id`, if the field exists or
    /// existed.
    fn type_of(&self, id: u16) -> Option<&DataType>;
}

/// Encode the fields of a row into `out`: for each its identifier, its type,
/// its value, and whether a null has to be written rather than left out.
///
/// The fields have to be sorted by identifier, without repeats, and every
/// value has to be of the type of its field or null.
pub fn encode_row<'a>(
    out: &mut Vec<u8>,
    fields: impl IntoIterator<Item = (u16, &'a DataType, &'a Value, bool)>,
) -> SonicResult<()> {
    out.push(ROW_FORMAT);
    let mut previous: Option<u16> = None;
    for (id, data_type, value, keep_null) in fields {
        if previous.is_some_and(|previous| previous >= id) {
            return Err(SonicError::Internal(format!(
                "the fields of a row are not in the order of their identifiers at field {id}"
            )));
        }
        previous = Some(id);
        if let Value::Null = value {
            if keep_null {
                write_varint(out, (u64::from(id) << 1) | 1);
            }
            continue;
        }
        write_varint(out, u64::from(id) << 1);
        encode_field(out, value, data_type)?;
    }
    Ok(())
}

/// Decode a stored row into its identifiers and values, in the order of the
/// identifiers. A null that was left out is absent; one that was written is
/// there as a null.
pub fn decode_row(bytes: &[u8], types: &impl FieldTypes) -> SonicResult<Vec<(u16, Value)>> {
    decode_row_with(bytes, types, |_| true)
}

/// Decode a stored row, reading the values of the fields that `needed`
/// selects and stepping over the others.
///
/// A field that is stepped over is still validated structurally: the length of
/// a variable-width value is read and checked against the row, so a damaged
/// row is refused even when the damaged field is not read. The bytes of the
/// value itself (a UTF-8 payload, a JSON document, a vector) are not
/// interpreted, which is what makes a scan that does not read them cheaper.
pub fn decode_row_with(
    bytes: &[u8],
    types: &impl FieldTypes,
    needed: impl Fn(u16) -> bool,
) -> SonicResult<Vec<(u16, Value)>> {
    decode_row_with_keys(bytes, types, needed, None, 0, None)
}

pub(crate) fn decode_row_with_keys(
    bytes: &[u8],
    types: &impl FieldTypes,
    needed: impl Fn(u16) -> bool,
    keyring: Option<&crate::encryption::Keyring>,
    collection_id: u32,
    tenant: Option<u64>,
) -> SonicResult<Vec<(u16, Value)>> {
    let (&format, mut input) = bytes
        .split_first()
        .ok_or_else(|| corrupt("the row is empty"))?;
    if format != ROW_FORMAT && format != OLD_ROW_FORMAT {
        return Err(corrupt(&format!(
            "the row has format {format}, this build reads {OLD_ROW_FORMAT} and {ROW_FORMAT}"
        )));
    }
    let mut fields = Vec::new();
    let mut previous: Option<u16> = None;
    while !input.is_empty() {
        let tag = read_varint(&mut input)?;
        let field_id = tag & !ENCRYPTED_TAG;
        let id = u16::try_from(field_id >> 1)
            .map_err(|_| corrupt("a field identifier is out of range"))?;
        if previous.is_some_and(|previous| previous >= id) {
            return Err(corrupt("the fields are out of order"));
        }
        previous = Some(id);
        let data_type = types.type_of(id).ok_or_else(|| {
            corrupt(&format!(
                "the row holds field {id}, which the catalog never had"
            ))
        })?;
        if tag & 1 == 1 {
            if needed(id) {
                fields.push((id, Value::Null));
            }
            continue;
        }
        if tag & ENCRYPTED_TAG == ENCRYPTED_TAG {
            if format == OLD_ROW_FORMAT {
                return Err(corrupt("an old row uses the encrypted field tag"));
            }
            let ciphertext = read_bytes(&mut input)?;
            if needed(id) {
                let keyring = keyring
                    .ok_or_else(|| corrupt("an encrypted field was read without a keyring"))?;
                let plaintext = keyring
                    .decrypt(ciphertext, &encryption_aad(tenant, collection_id, id))
                    .or_else(|_| {
                        keyring.decrypt(ciphertext, &legacy_encryption_aad(collection_id, id))
                    })?;
                let mut plaintext = plaintext.as_slice();
                let value = decode_field(&mut plaintext, data_type)?;
                if !plaintext.is_empty() {
                    return Err(corrupt("an encrypted field has trailing bytes"));
                }
                fields.push((id, value));
            }
            continue;
        }
        if !needed(id) {
            skip_field(&mut input, data_type)?;
            continue;
        }
        fields.push((id, decode_field(&mut input, data_type)?));
    }
    Ok(fields)
}

pub(crate) fn encryption_aad(tenant: Option<u64>, collection_id: u32, field_id: u16) -> Vec<u8> {
    match tenant {
        Some(tenant) => format!("sonicdb-row:{tenant}:{collection_id}:{field_id}").into_bytes(),
        None => legacy_encryption_aad(collection_id, field_id),
    }
}

/// The associated data used before physical tenant isolation. It remains a
/// decryption fallback for data written by an older build.
pub(crate) fn legacy_encryption_aad(collection_id: u32, field_id: u16) -> Vec<u8> {
    format!("sonicdb-row:{collection_id}:{field_id}").into_bytes()
}

/// A blind-index token domain. The token is independent of encryption
/// rotation and is scoped by the tenant-scoped index key prefix.
pub(crate) fn blind_aad(collection_id: u32, field_id: u16) -> Vec<u8> {
    // Keep the historical token domain: existing blind indexes must remain
    // readable. Tenant isolation comes from the tenant-scoped index key.
    legacy_encryption_aad(collection_id, field_id)
}

fn corrupt(what: &str) -> SonicError {
    SonicError::Corruption(format!("row: {what}"))
}

fn mismatch(data_type: &DataType) -> SonicError {
    sonic_core::error::QueryError::TypeError(format!(
        "the value is not of the type {data_type} of its field"
    ))
    .into()
}

pub(crate) fn encode_field(
    out: &mut Vec<u8>,
    value: &Value,
    data_type: &DataType,
) -> SonicResult<()> {
    match (data_type, value) {
        (DataType::Bool, Value::Bool(value)) => out.push(u8::from(*value)),
        (DataType::U8, Value::U8(value)) => out.push(*value),
        (DataType::U16, Value::U16(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (DataType::U32, Value::U32(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (DataType::U64, Value::U64(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (DataType::I8, Value::I8(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (DataType::I16, Value::I16(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (DataType::I32, Value::I32(value)) | (DataType::Date, Value::Date(value)) => {
            out.extend_from_slice(&value.to_le_bytes());
        }
        (DataType::I64, Value::I64(value)) | (DataType::Timestamp, Value::Timestamp(value)) => {
            out.extend_from_slice(&value.to_le_bytes());
        }
        (DataType::F32, Value::F32(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (DataType::F64, Value::F64(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (
            DataType::Decimal { precision, scale },
            Value::Decimal {
                mantissa,
                scale: from,
            },
        ) => {
            let mantissa = rescale(*mantissa, *from, *scale, *precision)?;
            out.extend_from_slice(&mantissa.to_le_bytes());
        }
        (DataType::String { .. } | DataType::Text, Value::String(text) | Value::Text(text)) => {
            write_bytes(out, text.as_bytes());
        }
        (DataType::Bytes, Value::Bytes(bytes)) => write_bytes(out, bytes),
        (DataType::Json | DataType::Hstore | DataType::Composite { .. }, Value::Json(document)) => {
            let text = serde_json::to_vec(document).map_err(|error| {
                SonicError::Internal(format!("a document cannot be written: {error}"))
            })?;
            write_bytes(out, &text);
        }
        (DataType::Vector { dimensions }, Value::Vector(items)) => {
            if items.len() != *dimensions as usize {
                return Err(sonic_core::error::QueryError::TypeError(format!(
                    "the vector has {} dimensions, its field {dimensions}",
                    items.len()
                ))
                .into());
            }
            for item in items.iter() {
                out.extend_from_slice(&item.to_le_bytes());
            }
        }
        (DataType::GeoPoint, Value::GeoPoint { lat, lng }) => {
            out.extend_from_slice(&lat.to_le_bytes());
            out.extend_from_slice(&lng.to_le_bytes());
        }
        (DataType::GeoPolygon, Value::Json(document)) => {
            if crate::geo::Polygon::from_json(document).is_none() {
                return Err(mismatch(data_type));
            }
            let text = serde_json::to_vec(document).map_err(|error| {
                SonicError::Internal(format!("a polygon cannot be written: {error}"))
            })?;
            write_bytes(out, &text);
        }
        (DataType::Uuid, Value::Uuid(bytes)) => out.extend_from_slice(bytes),
        (DataType::Inet, Value::Inet(address)) => encode_network(out, &address.network()),
        (DataType::Cidr, Value::Cidr(network)) => {
            if !network.network().is_network() {
                return Err(mismatch(data_type));
            }
            encode_network(out, &network.network());
        }
        (DataType::Macaddr, Value::Macaddr(address)) => out.extend_from_slice(address.bytes()),
        (DataType::Bit { length }, Value::Bit(bits)) => {
            if bits.len() != *length {
                return Err(mismatch(data_type));
            }
            write_bit_string(out, bits);
        }
        (DataType::VarBit { max_len }, Value::Bit(bits)) => {
            if bits.len() > max_len.unwrap_or(sonic_core::types::bits::MAX_BITS) {
                return Err(mismatch(data_type));
            }
            write_bit_string(out, bits);
        }
        (DataType::Xml, Value::Xml(document)) => write_bytes(out, document.as_str().as_bytes()),
        // A range is written as its value encoding, which carries its kind and
        // its bounds and is framed by `write_bytes`, so that a field that a
        // scan does not read can be stepped over without knowing its bounds.
        (DataType::Range { kind }, Value::Range(range)) => {
            if range.kind() != *kind {
                return Err(mismatch(data_type));
            }
            let mut bytes = Vec::new();
            Value::Range(Arc::clone(range)).encode(&mut bytes);
            write_bytes(out, &bytes);
        }
        // An array is its length, then for each element a marker and the
        // encoding of the element. A null element takes the marker and
        // nothing else, so a sparse array costs only its markers.
        (DataType::Array { element }, Value::Array(items)) => {
            write_varint(out, items.len() as u64);
            for item in items.iter() {
                match item {
                    Value::Null => out.push(0),
                    other => {
                        out.push(1);
                        encode_field(out, other, element)?;
                    }
                }
            }
        }
        (DataType::Enum { variants }, Value::Enum(index)) => {
            if usize::from(*index) >= variants.len() {
                return Err(mismatch(data_type));
            }
            out.extend_from_slice(&index.to_le_bytes());
        }
        _ => return Err(mismatch(data_type)),
    }
    Ok(())
}

pub(crate) fn decode_field(input: &mut &[u8], data_type: &DataType) -> SonicResult<Value> {
    Ok(match data_type {
        DataType::Bool => match take::<1>(input)?[0] {
            0 => Value::Bool(false),
            1 => Value::Bool(true),
            _ => return Err(corrupt("a boolean is neither 0 nor 1")),
        },
        DataType::U8 => Value::U8(take::<1>(input)?[0]),
        DataType::U16 => Value::U16(u16::from_le_bytes(take(input)?)),
        DataType::U32 => Value::U32(u32::from_le_bytes(take(input)?)),
        DataType::U64 => Value::U64(u64::from_le_bytes(take(input)?)),
        DataType::I8 => Value::I8(i8::from_le_bytes(take(input)?)),
        DataType::I16 => Value::I16(i16::from_le_bytes(take(input)?)),
        DataType::I32 => Value::I32(i32::from_le_bytes(take(input)?)),
        DataType::Date => Value::Date(i32::from_le_bytes(take(input)?)),
        DataType::I64 => Value::I64(i64::from_le_bytes(take(input)?)),
        DataType::Timestamp => Value::Timestamp(i64::from_le_bytes(take(input)?)),
        DataType::F32 => Value::F32(f32::from_le_bytes(take(input)?)),
        DataType::F64 => Value::F64(f64::from_le_bytes(take(input)?)),
        DataType::Decimal { scale, .. } => Value::Decimal {
            mantissa: i128::from_le_bytes(take(input)?),
            scale: *scale,
        },
        DataType::String { .. } => Value::String(Arc::from(utf8(read_bytes(input)?)?)),
        DataType::Text => Value::Text(Arc::from(utf8(read_bytes(input)?)?)),
        DataType::Bytes => Value::Bytes(Arc::from(read_bytes(input)?)),
        DataType::Json | DataType::Hstore | DataType::Composite { .. } => Value::Json(
            serde_json::from_slice(read_bytes(input)?)
                .map_err(|_| corrupt("a document is not valid JSON"))?,
        ),
        DataType::Vector { dimensions } => {
            let length = (*dimensions as usize)
                .checked_mul(4)
                .filter(|&length| length <= input.len())
                .ok_or_else(|| corrupt("the row ends inside a vector"))?;
            let (bytes, rest) = input.split_at(length);
            *input = rest;
            Value::Vector(
                bytes
                    .chunks_exact(4)
                    .map(|chunk| f32::from_le_bytes(chunk.try_into().expect("four bytes")))
                    .collect(),
            )
        }
        DataType::GeoPoint => Value::GeoPoint {
            lat: f64::from_le_bytes(take(input)?),
            lng: f64::from_le_bytes(take(input)?),
        },
        DataType::GeoPolygon => {
            let document: serde_json::Value = serde_json::from_slice(read_bytes(input)?)
                .map_err(|_| corrupt("a polygon is not valid JSON"))?;
            if crate::geo::Polygon::from_json(&document).is_none() {
                return Err(corrupt("a stored polygon is not a valid closed ring set"));
            }
            Value::Json(document)
        }
        DataType::Uuid => Value::Uuid(take(input)?),
        DataType::Inet | DataType::Cidr => {
            let network = read_network(input)?;
            if matches!(data_type, DataType::Cidr) {
                Value::Cidr(
                    sonic_core::types::network::Cidr::from_network(network)
                        .ok_or_else(|| corrupt("a cidr value has a bit set beyond its prefix"))?,
                )
            } else {
                Value::Inet(sonic_core::types::network::Inet::from_network(network))
            }
        }
        DataType::Macaddr => Value::Macaddr(sonic_core::types::network::Macaddr::from_bytes(take(
            input,
        )?)),
        DataType::Bit { length } => {
            let bits = read_bit_string(input)?;
            if bits.len() != *length {
                return Err(corrupt("a bit string is not as long as its column"));
            }
            Value::Bit(bits)
        }
        DataType::VarBit { max_len } => {
            let bits = read_bit_string(input)?;
            if bits.len() > max_len.unwrap_or(sonic_core::types::bits::MAX_BITS) {
                return Err(corrupt("a bit string is longer than its column"));
            }
            Value::Bit(bits)
        }
        DataType::Xml => {
            let text = utf8(read_bytes(input)?)?;
            Value::Xml(
                sonic_core::types::xml::Xml::parse(text)
                    .map_err(|error| corrupt(&format!("a document is not well formed: {error}")))?,
            )
        }
        DataType::Range { kind } => {
            let bytes = read_bytes(input)?;
            let (value, consumed) = Value::decode(bytes)
                .map_err(|error| corrupt(&format!("a stored range is not valid: {error}")))?;
            let Value::Range(range) = value else {
                return Err(corrupt("a stored range field holds another kind of value"));
            };
            if range.kind() != *kind {
                return Err(corrupt(
                    "a stored range field holds a range of another kind",
                ));
            }
            if consumed != bytes.len() {
                return Err(corrupt("a stored range field has trailing bytes"));
            }
            Value::Range(range)
        }
        DataType::Enum { variants } => {
            let index = u16::from_le_bytes(take(input)?);
            if usize::from(index) >= variants.len() {
                return Err(corrupt("an enum variant is out of range"));
            }
            Value::Enum(index)
        }
        DataType::Array { element } => {
            let count = usize::try_from(read_varint(input)?)
                .ok()
                .filter(|&count| count <= input.len())
                .ok_or_else(|| corrupt("an array declares more elements than its bytes hold"))?;
            let mut items = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                match take::<1>(input)?[0] {
                    0 => items.push(Value::Null),
                    1 => items.push(decode_field(input, element)?),
                    _ => return Err(corrupt("an array element has an unknown marker")),
                }
            }
            Value::Array(items.into())
        }
    })
}

/// Step over one encoded field, validating its framing.
fn skip_field(input: &mut &[u8], data_type: &DataType) -> SonicResult<()> {
    match data_type {
        DataType::Bool | DataType::U8 | DataType::I8 => {
            let _ = take::<1>(input)?;
        }
        DataType::U16 | DataType::I16 => {
            let _ = take::<2>(input)?;
        }
        DataType::U32 | DataType::I32 | DataType::F32 | DataType::Date => {
            let _ = take::<4>(input)?;
        }
        DataType::U64 | DataType::I64 | DataType::F64 | DataType::Timestamp => {
            let _ = take::<8>(input)?;
        }
        DataType::Decimal { .. } | DataType::GeoPoint | DataType::Uuid => {
            let _ = take::<16>(input)?;
        }
        DataType::Macaddr => {
            let _ = take::<6>(input)?;
        }
        DataType::Inet | DataType::Cidr => {
            let tag = take::<1>(input)?[0];
            let family = sonic_core::types::network::Family::from_tag(tag)
                .ok_or_else(|| corrupt("an address names a family that does not exist"))?;
            skip_bytes(input, family.bytes() + 1)?;
        }
        DataType::Bit { .. } | DataType::VarBit { .. } => {
            let len = u32::from_le_bytes(take(input)?);
            if len > sonic_core::types::bits::MAX_BITS {
                return Err(corrupt("a bit string is longer than any value may be"));
            }
            skip_bytes(input, sonic_core::types::bits::packed_len(len))?;
        }
        DataType::String { .. }
        | DataType::Text
        | DataType::Bytes
        | DataType::Json
        | DataType::Hstore
        | DataType::Composite { .. }
        | DataType::Xml
        | DataType::Range { .. }
        | DataType::GeoPolygon => {
            let _ = read_bytes(input)?;
        }
        DataType::Vector { dimensions } => {
            let length = (*dimensions as usize)
                .checked_mul(4)
                .ok_or_else(|| corrupt("a vector length overflows the address space"))?;
            skip_bytes(input, length)?;
        }
        DataType::Enum { .. } => {
            let _ = take::<2>(input)?;
        }
        DataType::Array { element } => {
            let count = usize::try_from(read_varint(input)?)
                .ok()
                .filter(|&count| count <= input.len())
                .ok_or_else(|| corrupt("an array declares more elements than its bytes hold"))?;
            for _ in 0..count {
                match take::<1>(input)?[0] {
                    0 => {}
                    1 => skip_field(input, element)?,
                    _ => return Err(corrupt("an array element has an unknown marker")),
                }
            }
        }
    }
    Ok(())
}

fn skip_bytes(input: &mut &[u8], length: usize) -> SonicResult<()> {
    if input.len() < length {
        return Err(corrupt("the row ends inside a field"));
    }
    *input = &input[length..];
    Ok(())
}

/// Take exactly `length` bytes and leave the rest.
fn take_bytes(input: &mut &[u8], length: usize) -> SonicResult<Vec<u8>> {
    if input.len() < length {
        return Err(corrupt("the row ends inside a field"));
    }
    let (head, rest) = input.split_at(length);
    *input = rest;
    Ok(head.to_vec())
}

/// Append an address as its family, its bytes, and its prefix.
fn encode_network(out: &mut Vec<u8>, network: &sonic_core::types::network::Network) {
    out.push(network.family().tag());
    out.extend_from_slice(network.address());
    out.push(network.prefix());
}

/// Read an address and the prefix that follows it.
fn read_network(input: &mut &[u8]) -> SonicResult<sonic_core::types::network::Network> {
    use sonic_core::types::network::{Family, Network};
    let tag = take::<1>(input)?[0];
    let family =
        Family::from_tag(tag).ok_or_else(|| corrupt("an address names an unknown family"))?;
    let address = take_bytes(input, family.bytes())?;
    let prefix = take::<1>(input)?[0];
    Network::new(family, &address, prefix)
        .ok_or_else(|| corrupt("an address has a prefix longer than its family allows"))
}

/// Append a bit string as its number of bits and its packed bits.
fn write_bit_string(out: &mut Vec<u8>, bits: &sonic_core::types::bits::BitString) {
    out.extend_from_slice(&bits.len().to_le_bytes());
    out.extend_from_slice(bits.bytes());
}

/// Read the number of bits and the packed bits of a bit string.
fn read_bit_string(input: &mut &[u8]) -> SonicResult<sonic_core::types::bits::BitString> {
    use sonic_core::types::bits::{BitString, MAX_BITS, packed_len};
    let len = u32::from_le_bytes(take(input)?);
    if len > MAX_BITS {
        return Err(corrupt("a bit string is longer than any value may be"));
    }
    let packed = take_bytes(input, packed_len(len))?;
    BitString::from_packed(packed, len)
        .ok_or_else(|| corrupt("a bit string has a bit set beyond its length"))
}

fn utf8(bytes: &[u8]) -> SonicResult<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("a string is not UTF-8"))
}

fn take<const N: usize>(input: &mut &[u8]) -> SonicResult<[u8; N]> {
    if input.len() < N {
        return Err(corrupt("the row ends inside a field"));
    }
    let (head, rest) = input.split_at(N);
    *input = rest;
    Ok(head.try_into().expect("split at N"))
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn read_bytes<'a>(input: &mut &'a [u8]) -> SonicResult<&'a [u8]> {
    let length = usize::try_from(read_varint(input)?)
        .ok()
        .filter(|&length| length <= input.len())
        .ok_or_else(|| corrupt("the row ends inside a field"))?;
    let (bytes, rest) = input.split_at(length);
    *input = rest;
    Ok(bytes)
}

/// Append `value` as an unsigned LEB128 integer.
pub fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Read an unsigned LEB128 integer, refusing one that is not minimal or
/// overflows 64 bits.
pub fn read_varint(input: &mut &[u8]) -> SonicResult<u64> {
    let mut value = 0u64;
    for (index, &byte) in input.iter().enumerate().take(10) {
        let bits = u64::from(byte & 0x7F);
        if index == 9 && byte > 1 {
            break;
        }
        value |= bits << (7 * index);
        if byte & 0x80 == 0 {
            if index > 0 && byte == 0 {
                return Err(corrupt("a number is not written in its shortest form"));
            }
            *input = &input[index + 1..];
            return Ok(value);
        }
    }
    Err(corrupt("a number is truncated or too large"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    struct Types(HashMap<u16, DataType>);

    impl FieldTypes for Types {
        fn type_of(&self, id: u16) -> Option<&DataType> {
            self.0.get(&id)
        }
    }

    fn sample() -> (Types, Vec<(u16, DataType, Value)>) {
        let fields = vec![
            (1, DataType::Bool, Value::Bool(true)),
            (2, DataType::I64, Value::I64(-42)),
            (
                3,
                DataType::String { max_len: Some(10) },
                Value::String(Arc::from("héllo\0")),
            ),
            (4, DataType::F64, Value::F64(-0.5)),
            (
                5,
                DataType::Decimal {
                    precision: 12,
                    scale: 2,
                },
                Value::Decimal {
                    mantissa: 12_345,
                    scale: 2,
                },
            ),
            (
                6,
                DataType::Bytes,
                Value::Bytes(Arc::from(&[0u8, 1, 255][..])),
            ),
            (
                7,
                DataType::Json,
                Value::Json(serde_json::json!({"a": [1, 2]})),
            ),
            (
                8,
                DataType::Vector { dimensions: 3 },
                Value::Vector(Arc::from(&[1.0f32, 2.0, 3.0][..])),
            ),
            (
                9,
                DataType::GeoPoint,
                Value::GeoPoint {
                    lat: 23.8,
                    lng: 90.4,
                },
            ),
            (
                10,
                DataType::Enum {
                    variants: vec![Arc::from("a"), Arc::from("b")],
                },
                Value::Enum(1),
            ),
            (
                11,
                DataType::Timestamp,
                Value::Timestamp(1_700_000_000_000_000),
            ),
            (12, DataType::U16, Value::Null),
            (
                13,
                DataType::Uuid,
                Value::Uuid(
                    sonic_core::types::uuid::parse("550e8400-e29b-41d4-a716-446655440000")
                        .expect("a uuid"),
                ),
            ),
            (
                300,
                DataType::Text,
                Value::Text(Arc::from("a long field id")),
            ),
            (
                301,
                DataType::Array {
                    element: Box::new(DataType::I64),
                },
                Value::Array(vec![Value::I64(1), Value::Null, Value::I64(-2)].into()),
            ),
            (
                302,
                DataType::Array {
                    element: Box::new(DataType::Text),
                },
                Value::Array(vec![Value::Text(Arc::from("a\0b")), Value::Null].into()),
            ),
            (
                303,
                DataType::Array {
                    element: Box::new(DataType::I64),
                },
                Value::Array(Vec::new().into()),
            ),
        ];
        let types = Types(
            fields
                .iter()
                .map(|(id, data_type, _)| (*id, data_type.clone()))
                .collect(),
        );
        (types, fields)
    }

    #[test]
    fn a_row_reads_back_without_its_nulls() {
        let (types, fields) = sample();
        let mut out = Vec::new();
        encode_row(
            &mut out,
            fields
                .iter()
                .map(|(id, data_type, value)| (*id, data_type, value, false)),
        )
        .unwrap();
        let decoded = decode_row(&out, &types).unwrap();
        let expected: Vec<_> = fields
            .into_iter()
            .filter(|(_, _, value)| !matches!(value, Value::Null))
            .map(|(id, _, value)| (id, value))
            .collect();
        assert_eq!(decoded, expected);
    }

    #[test]
    fn a_null_that_is_kept_reads_back_as_null() {
        let types = Types(
            [(1, DataType::I64), (2, DataType::I64)]
                .into_iter()
                .collect(),
        );
        let mut out = Vec::new();
        let (null, one) = (Value::Null, Value::I64(1));
        encode_row(
            &mut out,
            [
                (1, &DataType::I64, &null, true),
                (2, &DataType::I64, &one, false),
            ],
        )
        .unwrap();
        assert_eq!(
            decode_row(&out, &types).unwrap(),
            vec![(1, Value::Null), (2, Value::I64(1))]
        );
        out.clear();
        encode_row(&mut out, [(1, &DataType::I64, &null, false)]).unwrap();
        assert!(decode_row(&out, &types).unwrap().is_empty());
    }

    #[test]
    fn an_empty_row_is_one_byte() {
        let mut out = Vec::new();
        encode_row(&mut out, std::iter::empty()).unwrap();
        assert_eq!(out, [ROW_FORMAT]);
        assert!(decode_row(&out, &Types(HashMap::new())).unwrap().is_empty());
    }

    #[test]
    fn fields_out_of_order_or_of_the_wrong_type_are_refused() {
        let mut out = Vec::new();
        let (a, b) = (Value::I64(1), Value::I64(2));
        assert!(
            encode_row(
                &mut out,
                [
                    (2, &DataType::I64, &a, false),
                    (1, &DataType::I64, &b, false)
                ]
            )
            .is_err()
        );
        out.clear();
        assert!(encode_row(&mut out, [(1, &DataType::I32, &a, false)]).is_err());
        out.clear();
        assert!(
            encode_row(
                &mut out,
                [(
                    1,
                    &DataType::Vector { dimensions: 2 },
                    &Value::Vector(Arc::from(&[1.0f32][..])),
                    false
                )]
            )
            .is_err()
        );
    }

    #[test]
    fn damaged_rows_are_refused_and_never_panic() {
        let (types, fields) = sample();
        let mut out = Vec::new();
        encode_row(
            &mut out,
            fields
                .iter()
                .map(|(id, data_type, value)| (*id, data_type, value, false)),
        )
        .unwrap();
        for length in 0..out.len() {
            let _ = decode_row(&out[..length], &types);
        }
        for index in 0..out.len() {
            for flip in [0x01u8, 0x80, 0xFF] {
                let mut damaged = out.clone();
                damaged[index] ^= flip;
                let _ = decode_row(&damaged, &types);
            }
        }
        assert!(decode_row(&[ROW_FORMAT + 1], &types).is_err());
        // A field that the catalog never had cannot be stepped over.
        assert!(decode_row(&[ROW_FORMAT, 99 << 1, 0], &types).is_err());
    }

    #[test]
    fn an_unneeded_field_is_stepped_over_without_being_interpreted() {
        let types = Types(
            [(1, DataType::U64), (2, DataType::Text)]
                .into_iter()
                .collect(),
        );
        let mut bytes = vec![ROW_FORMAT];
        write_varint(&mut bytes, 1 << 1);
        bytes.extend_from_slice(&42u64.to_le_bytes());
        write_varint(&mut bytes, 2 << 1);
        write_varint(&mut bytes, 2);
        bytes.extend_from_slice(&[0xFF, 0xFF]);

        let decoded = decode_row_with(&bytes, &types, |id| id == 1).unwrap();
        assert_eq!(decoded, vec![(1, Value::U64(42))]);
        assert!(
            decode_row(&bytes, &types).is_err(),
            "the invalid text was read although it was not needed"
        );
    }

    #[test]
    fn varints_are_minimal_and_bounded() {
        for value in [0u64, 1, 127, 128, 300, u64::from(u32::MAX), u64::MAX] {
            let mut out = Vec::new();
            write_varint(&mut out, value);
            let mut input = out.as_slice();
            assert_eq!(read_varint(&mut input).unwrap(), value);
            assert!(input.is_empty());
        }
        assert!(read_varint(&mut &[0x80, 0x00][..]).is_err());
        assert!(read_varint(&mut &[0xFF; 11][..]).is_err());
        assert!(
            read_varint(&mut &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02][..])
                .is_err()
        );
        assert!(read_varint(&mut &[0x80][..]).is_err());
    }
}
