//! Keys that sort like the values they encode.
//!
//! The row store orders keys by their bytes. A key built here from a list of
//! values compares, byte by byte, exactly as the values compare one after the
//! other, so that a range of values is a range of keys and an index answers
//! `where age between 20 and 30` with one scan.
//!
//! Every value is preceded by a marker that says whether it is null, so nulls
//! sort before every other value of an ascending column. Integers are written
//! big-endian, signed ones with the sign bit flipped. Floats are flipped so
//! that their bits sort like their values, with `-0.0` written as `0.0` and
//! every NaN as one NaN that sorts after infinity. Decimals are rescaled to
//! the scale of their column first, so `1.0` and `1.00` are the same key.
//! Strings and bytes escape every zero byte and end with a terminator, which
//! keeps a composite key prefix-free: `("a", "b")` and `("ab", "")` neither
//! collide nor sort out of order. A descending column inverts every byte of
//! its encoding, the marker and the terminator included.

use std::sync::Arc;

use sonic_core::error::QueryError;
use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};

const NULL: u8 = 0x00;
const PRESENT: u8 = 0x01;

/// The markers inside the key of an array: the one that ends it, the one that
/// starts a value, and the one that stands for a null element.
///
/// Their order is the order of the array: an array ends before a longer array
/// that starts with it continues, a value sorts before a null, and a null
/// element sorts after every value of the element type.
const ARRAY_END: u8 = 0x00;
const ARRAY_ELEMENT: u8 = 0x01;
const ARRAY_NULL: u8 = 0x02;

/// A zero byte inside a string is written as `ESCAPE ESCAPED_ZERO`, and the
/// string ends with `ESCAPE TERMINATOR`. The terminator sorts below every
/// escaped byte, so a string sorts before every longer string that it starts.
const ESCAPE: u8 = 0x00;
const TERMINATOR: u8 = 0x01;
const ESCAPED_ZERO: u8 = 0xFF;

/// The order of a column of a key.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    #[default]
    Ascending,
    Descending,
}

impl Direction {
    fn mask(self) -> u8 {
        match self {
            Direction::Ascending => 0x00,
            Direction::Descending => 0xFF,
        }
    }
}

fn mismatch(value: &Value, data_type: &DataType) -> SonicError {
    QueryError::TypeError(format!(
        "a value of type {} cannot be stored in a key column of type {data_type}",
        value_type_name(value)
    ))
    .into()
}

fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Composite(_) => "composite",
        Value::Bool(_) => "bool",
        Value::U8(_) => "u8",
        Value::U16(_) => "u16",
        Value::U32(_) => "u32",
        Value::U64(_) => "u64",
        Value::I8(_) => "i8",
        Value::I16(_) => "i16",
        Value::I32(_) => "i32",
        Value::I64(_) => "i64",
        Value::F32(_) => "f32",
        Value::F64(_) => "f64",
        Value::Decimal { .. } => "decimal",
        Value::String(_) => "string",
        Value::Text(_) => "text",
        Value::Bytes(_) => "bytes",
        Value::Timestamp(_) => "timestamp",
        Value::Date(_) => "date",
        Value::Uuid(_) => "uuid",
        Value::Json(_) => "json",
        Value::Vector(_) => "vector",
        Value::GeoPoint { .. } => "geo_point",
        Value::Enum(_) => "enum",
        Value::Inet(_) => "inet",
        Value::Cidr(_) => "cidr",
        Value::Macaddr(_) => "macaddr",
        Value::Bit(_) => "bit",
        Value::Xml(_) => "xml",
        Value::Range(_) => "range",
        Value::Array(_) => "array",
    }
}

/// Append the key encoding of `value`, a value of a column of `data_type`,
/// to `out`.
///
/// The value has to be of the type of the column, or null; the analyzer
/// converts every value to the type of its column before it is stored.
pub fn encode_value(
    out: &mut Vec<u8>,
    value: &Value,
    data_type: &DataType,
    direction: Direction,
) -> SonicResult<()> {
    let start = out.len();
    encode_ascending(out, value, data_type)?;
    if direction == Direction::Descending {
        for byte in &mut out[start..] {
            *byte = !*byte;
        }
    }
    Ok(())
}

/// Whether values of `data_type` compare in an order that a range of keys
/// follows, so that a field of the type can say how far a build has come.
///
/// A type whose values sort by their bytes and grow as the rows arrive is
/// what a watermark needs: an integer, a decimal, a timestamp, or a date.
pub fn is_orderable_key(data_type: &DataType) -> bool {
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
            | DataType::Decimal { .. }
            | DataType::Timestamp
            | DataType::Date
    )
}

fn encode_ascending(out: &mut Vec<u8>, value: &Value, data_type: &DataType) -> SonicResult<()> {
    if let Value::Null = value {
        out.push(NULL);
        return Ok(());
    }
    out.push(PRESENT);
    encode_present(out, value, data_type)
}

/// Append the bytes of a value that is not null, after its marker.
fn encode_present(out: &mut Vec<u8>, value: &Value, data_type: &DataType) -> SonicResult<()> {
    match (data_type, value) {
        (DataType::Bool, Value::Bool(value)) => out.push(u8::from(*value)),
        (DataType::U8, Value::U8(value)) => out.push(*value),
        (DataType::U16, Value::U16(value)) => out.extend_from_slice(&value.to_be_bytes()),
        (DataType::U32, Value::U32(value)) => out.extend_from_slice(&value.to_be_bytes()),
        (DataType::U64, Value::U64(value)) => out.extend_from_slice(&value.to_be_bytes()),
        (DataType::I8, Value::I8(value)) => out.push((*value as u8) ^ 0x80),
        (DataType::I16, Value::I16(value)) => {
            out.extend_from_slice(&((*value as u16) ^ (1 << 15)).to_be_bytes());
        }
        (DataType::I32, Value::I32(value)) | (DataType::Date, Value::Date(value)) => {
            out.extend_from_slice(&((*value as u32) ^ (1 << 31)).to_be_bytes());
        }
        (DataType::I64, Value::I64(value)) | (DataType::Timestamp, Value::Timestamp(value)) => {
            out.extend_from_slice(&((*value as u64) ^ (1 << 63)).to_be_bytes());
        }
        (DataType::F32, Value::F32(value)) => {
            out.extend_from_slice(&order_f32(*value).to_be_bytes());
        }
        (DataType::F64, Value::F64(value)) => {
            out.extend_from_slice(&order_f64(*value).to_be_bytes());
        }
        (
            DataType::Decimal { precision, scale },
            Value::Decimal {
                mantissa,
                scale: from,
            },
        ) => {
            let mantissa = rescale(*mantissa, *from, *scale, *precision)?;
            out.extend_from_slice(&((mantissa as u128) ^ (1 << 127)).to_be_bytes());
        }
        (DataType::String { .. }, Value::String(text) | Value::Text(text))
        | (DataType::Text, Value::Text(text) | Value::String(text)) => {
            encode_bytes(out, text.as_bytes());
        }
        (DataType::Bytes, Value::Bytes(bytes)) => encode_bytes(out, bytes),
        // The bytes of a uuid are the value, and their order is the order of
        // the type, so the key is the value itself.
        (DataType::Uuid, Value::Uuid(bytes)) => out.extend_from_slice(bytes),
        // An address is its family, its bytes, and its prefix, and that is the
        // order of the type as well. The length is fixed for a family, so no
        // terminator is needed to keep a key from being the prefix of another.
        (DataType::Inet, Value::Inet(address)) => encode_network(out, &address.network()),
        (DataType::Cidr, Value::Cidr(network)) => {
            // A cidr is a network by construction; a value that is not one
            // cannot be stored under a key.
            if !network.network().is_network() {
                return Err(QueryError::TypeError(
                    "a cidr value has a bit set beyond its prefix".to_owned(),
                )
                .into());
            }
            encode_network(out, &network.network());
        }
        (DataType::Macaddr, Value::Macaddr(address)) => out.extend_from_slice(address.bytes()),
        // Bits sort by their bits, and a prefix sorts before the longer string
        // that starts with it. The packed bytes carry the first rule; the
        // escaping keeps the packed bytes of one value from being a prefix of
        // another, and the length that follows decides the second.
        (DataType::Bit { .. } | DataType::VarBit { .. }, Value::Bit(bits)) => {
            encode_bytes(out, bits.bytes());
            out.extend_from_slice(&bits.len().to_be_bytes());
        }
        // A document is a text subtype, so it keys as its text.
        (DataType::Xml, Value::Xml(document)) => encode_bytes(out, document.as_str().as_bytes()),
        // A range keys as its canonical form, which is the order that
        // [`crate::types::compare`] uses, so a scan of an index over a range
        // column answers in the order of the values themselves.
        (DataType::Range { kind }, Value::Range(range)) => {
            if range.kind() != *kind {
                return Err(mismatch(value, data_type));
            }
            range.write_canonical(out);
        }
        (DataType::Enum { variants }, Value::Enum(index)) => {
            if usize::from(*index) >= variants.len() {
                return Err(QueryError::TypeError(format!(
                    "variant {index} is not one of the {} variants of {data_type}",
                    variants.len()
                ))
                .into());
            }
            out.extend_from_slice(&index.to_be_bytes());
        }
        (
            DataType::Json | DataType::Vector { .. } | DataType::GeoPoint | DataType::GeoPolygon,
            _,
        ) => {
            return Err(QueryError::TypeError(format!(
                "a column of type {data_type} has no order and cannot be part of a key"
            ))
            .into());
        }
        // An array keys as a marker for each element, then its end. The
        // markers are what make the key of an array prefix-free, so that a
        // unique index of an array column tells two arrays apart, and they
        // order the elements and the end of the array as the values do.
        (DataType::Array { element }, Value::Array(items)) => {
            for item in items.iter() {
                match item {
                    Value::Null => out.push(ARRAY_NULL),
                    other => {
                        out.push(ARRAY_ELEMENT);
                        encode_present(out, other, element)?;
                    }
                }
            }
            out.push(ARRAY_END);
        }
        _ => return Err(mismatch(value, data_type)),
    }
    Ok(())
}

fn encode_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    encode_bytes_prefix(out, bytes);
    out.extend_from_slice(&[ESCAPE, TERMINATOR]);
}

/// Append an address as its family, its bytes, and its prefix.
fn encode_network(out: &mut Vec<u8>, network: &sonic_core::types::network::Network) {
    out.push(network.family().tag());
    out.extend_from_slice(network.address());
    out.push(network.prefix());
}

/// Read an address, and the prefix that follows it.
fn decode_network(reader: &mut Reader<'_, '_>) -> SonicResult<sonic_core::types::network::Network> {
    use sonic_core::types::network::{Family, Network};
    let tag = reader.byte()?;
    let family = Family::from_tag(tag)
        .ok_or_else(|| corrupt("an address names a family that does not exist"))?;
    let address = reader.bytes(family.bytes())?;
    let prefix = reader.byte()?;
    Network::new(family, &address, prefix)
        .ok_or_else(|| corrupt("an address has a prefix longer than its family allows"))
}

fn encode_bytes_prefix(out: &mut Vec<u8>, bytes: &[u8]) {
    out.reserve(bytes.len() + 2);
    for &byte in bytes {
        if byte == 0 {
            out.extend_from_slice(&[ESCAPE, ESCAPED_ZERO]);
        } else {
            out.push(byte);
        }
    }
}

/// Append the key prefix that covers every text value with `prefix`.
///
/// A text value is written as the present marker, its escaped bytes, and a
/// terminator. The prefix stops before the terminator, so every longer value
/// that starts with the prefix sorts between the prefix and the first key that
/// follows all of them.
pub fn encode_text_prefix(out: &mut Vec<u8>, prefix: &str) {
    out.push(PRESENT);
    encode_bytes_prefix(out, prefix.as_bytes());
}

/// The bits of `value`, arranged so that they sort as the value does.
fn order_f64(value: f64) -> u64 {
    let value = canonical_f64(value);
    let bits = value.to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits ^ (1 << 63)
    }
}

fn order_f32(value: f32) -> u32 {
    let value = canonical_f32(value);
    let bits = value.to_bits();
    if bits >> 31 == 1 {
        !bits
    } else {
        bits ^ (1 << 31)
    }
}

/// `0.0` for `-0.0`, and one positive NaN for every NaN.
fn canonical_f64(value: f64) -> f64 {
    if value.is_nan() {
        f64::NAN.copysign(1.0)
    } else if value == 0.0 {
        0.0
    } else {
        value
    }
}

fn canonical_f32(value: f32) -> f32 {
    if value.is_nan() {
        f32::NAN.copysign(1.0)
    } else if value == 0.0 {
        0.0
    } else {
        value
    }
}

/// `mantissa × 10^-from` as a mantissa of scale `to`, refusing a value that
/// loses digits or does not fit `precision` digits.
pub fn rescale(mantissa: i128, from: u8, to: u8, precision: u8) -> SonicResult<i128> {
    let out_of_range = || -> SonicError {
        QueryError::TypeError(format!(
            "the decimal does not fit decimal({precision}, {to})"
        ))
        .into()
    };
    let scaled = if to >= from {
        10i128
            .checked_pow(u32::from(to - from))
            .and_then(|factor| mantissa.checked_mul(factor))
            .ok_or_else(out_of_range)?
    } else {
        let factor = 10i128
            .checked_pow(u32::from(from - to))
            .ok_or_else(out_of_range)?;
        if mantissa % factor != 0 {
            return Err(QueryError::TypeError(format!(
                "the decimal has more than the {to} digits after the point that decimal({precision}, {to}) keeps"
            ))
            .into());
        }
        mantissa / factor
    };
    let limit = 10i128
        .checked_pow(u32::from(precision))
        .ok_or_else(out_of_range)?;
    if scaled.unsigned_abs() >= limit.unsigned_abs() {
        return Err(out_of_range());
    }
    Ok(scaled)
}

/// Read back one value of a column of `data_type` from the front of `input`,
/// and advance `input` past it.
pub fn decode_value(
    input: &mut &[u8],
    data_type: &DataType,
    direction: Direction,
) -> SonicResult<Value> {
    let mut reader = Reader {
        input,
        mask: direction.mask(),
    };
    if reader.byte()? == NULL {
        return Ok(Value::Null);
    }
    decode_present(&mut reader, data_type)
}

/// Read the bytes of a value that is not null, after its marker.
fn decode_present(reader: &mut Reader<'_, '_>, data_type: &DataType) -> SonicResult<Value> {
    let value = match data_type {
        DataType::Bool => match reader.byte()? {
            0 => Value::Bool(false),
            1 => Value::Bool(true),
            _ => return Err(corrupt("a boolean is neither 0 nor 1")),
        },
        DataType::U8 => Value::U8(reader.byte()?),
        DataType::U16 => Value::U16(u16::from_be_bytes(reader.array()?)),
        DataType::U32 => Value::U32(u32::from_be_bytes(reader.array()?)),
        DataType::U64 => Value::U64(u64::from_be_bytes(reader.array()?)),
        DataType::I8 => Value::I8((reader.byte()? ^ 0x80) as i8),
        DataType::I16 => Value::I16((u16::from_be_bytes(reader.array()?) ^ (1 << 15)) as i16),
        DataType::I32 => Value::I32((u32::from_be_bytes(reader.array()?) ^ (1 << 31)) as i32),
        DataType::Date => Value::Date((u32::from_be_bytes(reader.array()?) ^ (1 << 31)) as i32),
        DataType::I64 => Value::I64((u64::from_be_bytes(reader.array()?) ^ (1 << 63)) as i64),
        DataType::Timestamp => {
            Value::Timestamp((u64::from_be_bytes(reader.array()?) ^ (1 << 63)) as i64)
        }
        DataType::F32 => {
            let bits = u32::from_be_bytes(reader.array()?);
            let bits = if bits >> 31 == 1 {
                bits ^ (1 << 31)
            } else {
                !bits
            };
            Value::F32(f32::from_bits(bits))
        }
        DataType::F64 => {
            let bits = u64::from_be_bytes(reader.array()?);
            let bits = if bits >> 63 == 1 {
                bits ^ (1 << 63)
            } else {
                !bits
            };
            Value::F64(f64::from_bits(bits))
        }
        DataType::Decimal { scale, .. } => Value::Decimal {
            mantissa: (u128::from_be_bytes(reader.array()?) ^ (1 << 127)) as i128,
            scale: *scale,
        },
        DataType::String { .. } => {
            let bytes = reader.escaped()?;
            Value::String(Arc::from(
                String::from_utf8(bytes).map_err(|_| corrupt("a string is not UTF-8"))?,
            ))
        }
        DataType::Text => {
            let bytes = reader.escaped()?;
            Value::Text(Arc::from(
                String::from_utf8(bytes).map_err(|_| corrupt("a string is not UTF-8"))?,
            ))
        }
        DataType::Bytes => Value::Bytes(Arc::from(reader.escaped()?)),
        DataType::Uuid => Value::Uuid(reader.array()?),
        DataType::Inet | DataType::Cidr => {
            let network = decode_network(reader)?;
            if matches!(data_type, DataType::Cidr) {
                Value::Cidr(
                    sonic_core::types::network::Cidr::from_network(network)
                        .ok_or_else(|| corrupt("a cidr key has a bit set beyond its prefix"))?,
                )
            } else {
                Value::Inet(sonic_core::types::network::Inet::from_network(network))
            }
        }
        DataType::Macaddr => Value::Macaddr(sonic_core::types::network::Macaddr::from_bytes(
            reader.array()?,
        )),
        DataType::Bit { .. } | DataType::VarBit { .. } => {
            let packed = reader.escaped()?;
            let len = u32::from_be_bytes(reader.array()?);
            Value::Bit(
                sonic_core::types::bits::BitString::from_packed(packed, len)
                    .ok_or_else(|| corrupt("a bit string key holds a length that does not fit"))?,
            )
        }
        DataType::Xml => {
            let text = String::from_utf8(reader.escaped()?)
                .map_err(|_| corrupt("a document is not UTF-8"))?;
            Value::Xml(
                sonic_core::types::xml::Xml::parse(&text)
                    .map_err(|error| corrupt(&format!("a document is not well formed: {error}")))?,
            )
        }
        DataType::Range { kind } => Value::Range(Arc::new(
            sonic_core::types::range::RangeValue::read_canonical_from(*kind, reader)?,
        )),
        DataType::Enum { variants } => {
            let index = u16::from_be_bytes(reader.array()?);
            if usize::from(index) >= variants.len() {
                return Err(corrupt("an enum variant is out of range"));
            }
            Value::Enum(index)
        }
        DataType::Json
        | DataType::Hstore
        | DataType::Vector { .. }
        | DataType::GeoPoint
        | DataType::GeoPolygon => {
            return Err(corrupt("a key holds a column that has no order"));
        }
        DataType::Composite { .. } => {
            return Err(corrupt("a key holds an unsupported composite value"));
        }
        DataType::Array { element } => {
            let mut items = Vec::new();
            loop {
                match reader.byte()? {
                    ARRAY_END => break,
                    ARRAY_NULL => items.push(Value::Null),
                    ARRAY_ELEMENT => items.push(decode_present(reader, element)?),
                    _ => return Err(corrupt("an array key holds an unknown element marker")),
                }
            }
            Value::Array(items.into())
        }
    };
    Ok(value)
}

fn corrupt(what: &str) -> SonicError {
    SonicError::Corruption(format!("key: {what}"))
}

struct Reader<'a, 'b> {
    input: &'a mut &'b [u8],
    mask: u8,
}

impl Reader<'_, '_> {
    fn byte(&mut self) -> SonicResult<u8> {
        let (&first, rest) = self
            .input
            .split_first()
            .ok_or_else(|| corrupt("the key ends inside a value"))?;
        *self.input = rest;
        Ok(first ^ self.mask)
    }

    fn array<const N: usize>(&mut self) -> SonicResult<[u8; N]> {
        if self.input.len() < N {
            return Err(corrupt("the key ends inside a value"));
        }
        let (head, rest) = self.input.split_at(N);
        let mut bytes: [u8; N] = head.try_into().expect("split at N");
        for byte in &mut bytes {
            *byte ^= self.mask;
        }
        *self.input = rest;
        Ok(bytes)
    }

    /// Read `length` bytes whose count is only known at run time, as the four
    /// or sixteen bytes of an address are.
    fn bytes(&mut self, length: usize) -> SonicResult<Vec<u8>> {
        if self.input.len() < length {
            return Err(corrupt("the key ends inside a value"));
        }
        let (head, rest) = self.input.split_at(length);
        let bytes = head.iter().map(|byte| byte ^ self.mask).collect();
        *self.input = rest;
        Ok(bytes)
    }

    fn escaped(&mut self) -> SonicResult<Vec<u8>> {
        let mut bytes = Vec::new();
        loop {
            match self.byte()? {
                ESCAPE => match self.byte()? {
                    TERMINATOR => return Ok(bytes),
                    ESCAPED_ZERO => bytes.push(0),
                    _ => return Err(corrupt("a string holds an invalid escape")),
                },
                byte => bytes.push(byte),
            }
        }
    }
}

/// A key holds the bytes of a range in the order of the column, so the range
/// reads them through the reader of the key rather than from a slice.
impl sonic_core::types::range::CanonicalReader for Reader<'_, '_> {
    fn next_byte(&mut self) -> SonicResult<u8> {
        self.byte()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(values: &[(Value, DataType, Direction)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (value, data_type, direction) in values {
            encode_value(&mut out, value, data_type, *direction).unwrap();
        }
        out
    }

    fn single(value: Value, data_type: &DataType, direction: Direction) -> Vec<u8> {
        key(&[(value, data_type.clone(), direction)])
    }

    /// Values of every orderable type, each list in ascending order.
    fn ordered_samples() -> Vec<(DataType, Vec<Value>)> {
        let text = |items: &[&str]| -> Vec<Value> {
            items
                .iter()
                .map(|item| Value::String(Arc::from(*item)))
                .collect()
        };
        vec![
            (
                DataType::Bool,
                vec![Value::Null, Value::Bool(false), Value::Bool(true)],
            ),
            (
                DataType::I64,
                [i64::MIN, -1_000_000, -1, 0, 1, 255, 256, i64::MAX]
                    .map(Value::I64)
                    .into_iter()
                    .collect(),
            ),
            (
                DataType::I8,
                [i8::MIN, -1, 0, 1, i8::MAX]
                    .map(Value::I8)
                    .into_iter()
                    .collect(),
            ),
            (
                DataType::U64,
                [0, 1, 255, 256, u64::MAX]
                    .map(Value::U64)
                    .into_iter()
                    .collect(),
            ),
            (
                DataType::F64,
                [
                    f64::NEG_INFINITY,
                    -1e300,
                    -1.5,
                    -f64::MIN_POSITIVE,
                    0.0,
                    f64::MIN_POSITIVE,
                    1.5,
                    1e300,
                    f64::INFINITY,
                    f64::NAN,
                ]
                .map(Value::F64)
                .into_iter()
                .collect(),
            ),
            (
                DataType::F32,
                [f32::NEG_INFINITY, -2.0, 0.0, 2.0, f32::INFINITY]
                    .map(Value::F32)
                    .into_iter()
                    .collect(),
            ),
            (
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                [-12_345i128, -1, 0, 1, 100, 99_999]
                    .map(|mantissa| Value::Decimal { mantissa, scale: 2 })
                    .into_iter()
                    .collect(),
            ),
            (
                DataType::String { max_len: None },
                text(&[
                    "", "\0", "\0\0", "\0a", "a", "a\0", "a\0b", "aa", "ab", "b", "é",
                ]),
            ),
            (
                DataType::Timestamp,
                [i64::MIN, -1, 0, 1_700_000_000_000_000]
                    .map(Value::Timestamp)
                    .into_iter()
                    .collect(),
            ),
            (DataType::Uuid, {
                // Canonical text sorts as the bytes do, so the values are
                // listed in the order of their canonical text.
                let mut samples = Vec::new();
                for text in [
                    "00000000-0000-0000-0000-000000000000",
                    "00000000-0000-0000-0000-000000000001",
                    "00000000-0000-0000-0000-0000000000ff",
                    "550e8400-e29b-41d4-a716-446655440000",
                    "ffffffff-ffff-ffff-ffff-ffffffffffff",
                ] {
                    samples.push(Value::Uuid(
                        sonic_core::types::uuid::parse(text).expect("a uuid"),
                    ));
                }
                samples
            }),
            // Arrays sort element by element, an array that is a prefix of
            // another sorts first, and a null element sorts last.
            (
                DataType::Array {
                    element: Box::new(DataType::I64),
                },
                vec![
                    array(&[]),
                    array(&[Value::I64(-1)]),
                    array(&[Value::I64(-1), Value::I64(0)]),
                    array(&[Value::I64(-1), Value::I64(2)]),
                    array(&[Value::I64(-1), Value::Null]),
                    array(&[Value::I64(0)]),
                    array(&[Value::Null]),
                    array(&[Value::Null, Value::Null]),
                ],
            ),
            (
                DataType::Array {
                    element: Box::new(DataType::Text),
                },
                vec![
                    array(&[]),
                    array(&[Value::Text(Arc::from(""))]),
                    array(&[Value::Text(Arc::from("\0"))]),
                    array(&[Value::Text(Arc::from("a")), Value::Text(Arc::from("b"))]),
                    array(&[Value::Text(Arc::from("aa"))]),
                    array(&[Value::Null]),
                ],
            ),
        ]
    }

    fn array(items: &[Value]) -> Value {
        Value::Array(items.to_vec().into())
    }

    #[test]
    fn keys_sort_as_their_values_in_both_directions() {
        for (data_type, values) in ordered_samples() {
            for direction in [Direction::Ascending, Direction::Descending] {
                let keys: Vec<_> = values
                    .iter()
                    .map(|value| single(value.clone(), &data_type, direction))
                    .collect();
                for pair in keys.windows(2) {
                    let expected = match direction {
                        Direction::Ascending => std::cmp::Ordering::Less,
                        Direction::Descending => std::cmp::Ordering::Greater,
                    };
                    assert_eq!(pair[0].cmp(&pair[1]), expected, "{data_type} {direction:?}");
                }
            }
        }
    }

    #[test]
    fn every_value_reads_back_and_consumes_exactly_its_bytes() {
        for (data_type, values) in ordered_samples() {
            for direction in [Direction::Ascending, Direction::Descending] {
                for value in &values {
                    let mut bytes = single(value.clone(), &data_type, direction);
                    bytes.extend_from_slice(b"rest");
                    let mut input = bytes.as_slice();
                    let decoded = decode_value(&mut input, &data_type, direction).unwrap();
                    assert_eq!(input, b"rest");
                    match (value, &decoded) {
                        (Value::F64(a), Value::F64(b)) if a.is_nan() => assert!(b.is_nan()),
                        _ => assert_eq!(&decoded, value, "{data_type} {direction:?}"),
                    }
                }
            }
        }
    }

    #[test]
    fn composite_keys_are_prefix_free_and_ordered_column_by_column() {
        let string = DataType::String { max_len: None };
        let pair = |a: &str, b: &str| {
            key(&[
                (
                    Value::String(Arc::from(a)),
                    string.clone(),
                    Direction::Ascending,
                ),
                (
                    Value::String(Arc::from(b)),
                    string.clone(),
                    Direction::Ascending,
                ),
            ])
        };
        assert_ne!(pair("a", "b"), pair("ab", ""));
        assert!(pair("a", "b") < pair("ab", ""));
        assert!(pair("a", "zzz") < pair("aa", ""));
        assert!(pair("", "b") < pair("\0", ""));

        // A key never starts another key of the same column types unless
        // their values are equal, which is what lets a unique index find a
        // value by the prefix of its entries.
        let values = ["", "\0", "a", "a\0", "ab"];
        for a in values {
            for b in values {
                for c in values {
                    for d in values {
                        let (left, right) = (pair(a, b), pair(c, d));
                        if (a, b) != (c, d) {
                            assert!(!right.starts_with(&left), "{a:?},{b:?} vs {c:?},{d:?}");
                        }
                        assert_eq!(left.cmp(&right), (a, b).cmp(&(c, d)));
                    }
                }
            }
        }
    }

    #[test]
    fn equal_values_share_one_key() {
        let decimal = DataType::Decimal {
            precision: 10,
            scale: 2,
        };
        assert_eq!(
            single(
                Value::Decimal {
                    mantissa: 10,
                    scale: 1
                },
                &decimal,
                Direction::Ascending
            ),
            single(
                Value::Decimal {
                    mantissa: 100,
                    scale: 2
                },
                &decimal,
                Direction::Ascending
            ),
        );
        assert_eq!(
            single(Value::F64(-0.0), &DataType::F64, Direction::Ascending),
            single(Value::F64(0.0), &DataType::F64, Direction::Ascending),
        );
        let nan = f64::from_bits(0x7FF8_0000_DEAD_BEEF);
        assert_eq!(
            single(Value::F64(-nan), &DataType::F64, Direction::Ascending),
            single(Value::F64(f64::NAN), &DataType::F64, Direction::Ascending),
        );
    }

    #[test]
    fn an_array_key_of_one_value_is_never_the_prefix_of_another() {
        let data_type = DataType::Array {
            element: Box::new(DataType::Text),
        };
        let values = [
            array(&[]),
            array(&[Value::Text(Arc::from(""))]),
            array(&[Value::Text(Arc::from("\0"))]),
            array(&[Value::Text(Arc::from("a"))]),
            array(&[Value::Text(Arc::from("a")), Value::Text(Arc::from(""))]),
            array(&[Value::Text(Arc::from("a")), Value::Null]),
            array(&[Value::Text(Arc::from("ab"))]),
            array(&[Value::Null]),
        ];
        for (index, a) in values.iter().enumerate() {
            let left = single(a.clone(), &data_type, Direction::Ascending);
            for (other, b) in values.iter().enumerate() {
                let right = single(b.clone(), &data_type, Direction::Ascending);
                if index == other {
                    assert_eq!(left, right);
                } else {
                    assert!(
                        !right.starts_with(&left) && !left.starts_with(&right),
                        "the keys of {a:?} and {b:?} are prefixes of each other"
                    );
                    assert_eq!(left.cmp(&right), index.cmp(&other), "{a:?} vs {b:?}");
                }
            }
        }
    }

    #[test]
    fn an_array_of_arrays_has_a_key_of_its_own() {
        let nested = DataType::Array {
            element: Box::new(DataType::Array {
                element: Box::new(DataType::I64),
            }),
        };
        let value = array(&[array(&[Value::I64(1)])]);
        let mut out = Vec::new();
        encode_value(&mut out, &value, &nested, Direction::Ascending).unwrap();
        let decoded = decode_value(&mut out.as_slice(), &nested, Direction::Ascending).unwrap();
        assert_eq!(decoded, value);

        let lower = single(
            array(&[array(&[Value::I64(1)])]),
            &nested,
            Direction::Ascending,
        );
        let upper = single(
            array(&[array(&[Value::I64(2)])]),
            &nested,
            Direction::Ascending,
        );
        assert!(lower < upper);
    }

    #[test]
    fn a_decimal_that_does_not_fit_its_column_is_refused() {
        let decimal = DataType::Decimal {
            precision: 4,
            scale: 2,
        };
        let mut out = Vec::new();
        for value in [
            Value::Decimal {
                mantissa: 123,
                scale: 3,
            },
            Value::Decimal {
                mantissa: 10_000,
                scale: 2,
            },
            Value::Decimal {
                mantissa: i128::MAX,
                scale: 0,
            },
        ] {
            assert!(encode_value(&mut out, &value, &decimal, Direction::Ascending).is_err());
        }
    }

    #[test]
    fn a_value_of_another_type_or_without_an_order_is_refused() {
        let mut out = Vec::new();
        assert!(
            encode_value(
                &mut out,
                &Value::I32(1),
                &DataType::I64,
                Direction::Ascending
            )
            .is_err()
        );
        assert!(
            encode_value(
                &mut out,
                &Value::Json(serde_json::json!({})),
                &DataType::Json,
                Direction::Ascending
            )
            .is_err()
        );
        let colours = DataType::Enum {
            variants: vec![Arc::from("red")],
        };
        assert!(encode_value(&mut out, &Value::Enum(1), &colours, Direction::Ascending).is_err());
    }

    #[test]
    fn random_integers_and_strings_keep_their_order() {
        let mut state: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let string = DataType::String { max_len: None };
        for _ in 0..20_000 {
            let (a, b) = (next() as i64, next() as i64);
            let ka = single(Value::I64(a), &DataType::I64, Direction::Ascending);
            let kb = single(Value::I64(b), &DataType::I64, Direction::Ascending);
            assert_eq!(ka.cmp(&kb), a.cmp(&b));

            let (x, y) = (f64::from_bits(next()), f64::from_bits(next()));
            if !x.is_nan() && !y.is_nan() {
                let kx = single(Value::F64(x), &DataType::F64, Direction::Ascending);
                let ky = single(Value::F64(y), &DataType::F64, Direction::Ascending);
                let expected = if x == y {
                    std::cmp::Ordering::Equal
                } else {
                    x.partial_cmp(&y).unwrap()
                };
                assert_eq!(kx.cmp(&ky), expected, "{x} {y}");
            }

            let length = (next() % 6) as usize;
            let s: Vec<u8> = (0..length).map(|_| (next() % 3) as u8).collect();
            let t: Vec<u8> = (0..(next() % 6) as usize)
                .map(|_| (next() % 3) as u8)
                .collect();
            let (s, t) = (String::from_utf8(s).unwrap(), String::from_utf8(t).unwrap());
            let ks = single(
                Value::String(Arc::from(s.as_str())),
                &string,
                Direction::Descending,
            );
            let kt = single(
                Value::String(Arc::from(t.as_str())),
                &string,
                Direction::Descending,
            );
            assert_eq!(ks.cmp(&kt), t.cmp(&s));
        }
    }

    #[test]
    fn damaged_keys_are_refused_and_never_panic() {
        let string = DataType::String { max_len: None };
        let bytes = single(
            Value::String(Arc::from("a\0b")),
            &string,
            Direction::Ascending,
        );
        for length in 0..bytes.len() {
            let mut input = &bytes[..length];
            assert!(decode_value(&mut input, &string, Direction::Ascending).is_err());
        }
        for (data_type, _) in ordered_samples() {
            for first in 0..=255u8 {
                for second in [0u8, 1, 0x7F, 0xFF] {
                    let bytes = [first, second, 0, 1, 2];
                    let mut input = &bytes[..];
                    let _ = decode_value(&mut input, &data_type, Direction::Descending);
                }
            }
        }
    }
}
