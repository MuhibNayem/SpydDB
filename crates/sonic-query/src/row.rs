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
pub const ROW_FORMAT: u8 = 1;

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
    let (&format, mut input) = bytes
        .split_first()
        .ok_or_else(|| corrupt("the row is empty"))?;
    if format != ROW_FORMAT {
        return Err(corrupt(&format!(
            "the row has format {format}, this build reads {ROW_FORMAT}"
        )));
    }
    let mut fields = Vec::new();
    let mut previous: Option<u16> = None;
    while !input.is_empty() {
        let tag = read_varint(&mut input)?;
        let id =
            u16::try_from(tag >> 1).map_err(|_| corrupt("a field identifier is out of range"))?;
        if previous.is_some_and(|previous| previous >= id) {
            return Err(corrupt("the fields are out of order"));
        }
        previous = Some(id);
        let data_type = types.type_of(id).ok_or_else(|| {
            corrupt(&format!(
                "the row holds field {id}, which the catalog never had"
            ))
        })?;
        let value = if tag & 1 == 1 {
            Value::Null
        } else {
            decode_field(&mut input, data_type)?
        };
        fields.push((id, value));
    }
    Ok(fields)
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

fn encode_field(out: &mut Vec<u8>, value: &Value, data_type: &DataType) -> SonicResult<()> {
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
        (DataType::Json, Value::Json(document)) => {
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

fn decode_field(input: &mut &[u8], data_type: &DataType) -> SonicResult<Value> {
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
        DataType::Json => Value::Json(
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
        DataType::Enum { variants } => {
            let index = u16::from_le_bytes(take(input)?);
            if usize::from(index) >= variants.len() {
                return Err(corrupt("an enum variant is out of range"));
            }
            Value::Enum(index)
        }
        DataType::GeoPolygon => return Err(corrupt("a polygon cannot be stored yet")),
    })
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
                300,
                DataType::Text,
                Value::Text(Arc::from("a long field id")),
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
        assert!(decode_row(&[2], &types).is_err());
        // A field that the catalog never had cannot be stepped over.
        assert!(decode_row(&[ROW_FORMAT, 99 << 1, 0], &types).is_err());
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
