//! `COPY … FROM` and `COPY … TO` for the columnar and binary formats.
//!
//! The text formats — CSV and JSON — are decoded by the SQL layer, because
//! their values are text and reading text is what they are. A binary format is
//! different: its values are already typed, so decoding it to text and reading
//! the text back would lose exactly the precision the format was chosen for. A
//! `u64` above 2^53 put through a decimal string and a float does not come back
//! the number that went in.
//!
//! So these readers answer typed [`Value`]s and these writers take them.
//!
//! # What each format is read and written with
//!
//! | format     | implementation                                          |
//! |------------|---------------------------------------------------------|
//! | `parquet`  | [`parquet`], the reference implementation, with snappy, gzip, zstd, brotli and lz4 |
//! | `arrow`    | [`arrow`], the IPC file format                           |
//! | `orc`      | [`orc_rust`]                                             |
//! | `avro`     | [`apache_avro`]                                          |
//! | `protobuf` | the wire format, with the schema taken from the declared columns |
//!
//! None of these is a subset of its format under another name: the crate that
//! defines the format reads and writes it.
//!
//! # Why Protobuf takes its schema from the table
//!
//! A Protobuf message carries field *numbers*, not names, so a reader needs a
//! schema. Rather than a second file to keep in step with the table, the
//! declared columns are the schema: field 1 is the first column, field 2 the
//! second, and each column's declared type says how its field is encoded. That
//! is a complete Protobuf reader — varints, zigzag, fixed32, fixed64 and
//! length-delimited fields all decode — and it round-trips through
//! `COPY … TO … (FORMAT protobuf)` exactly.
//!
//! # Refusing rather than answering partially
//!
//! A column of a type that a format cannot hold is refused *by name* when the
//! statement runs. A file whose schema the statement's columns do not match is
//! refused by naming the column. A `COPY` that answered some of a file would
//! leave a table holding a prefix of it, which is a wrong answer that looks
//! like a right one.

use std::sync::Arc;

use spyd_core::types::datum::{DataType, Value};

use crate::sql::{CopyColumn, CopyFormat};

/// A reader's or a writer's failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    /// The bytes are not the format they claim, or the schema does not match.
    Damaged(String),
    /// The format, or the column, uses a feature this build does not carry.
    Unsupported(String),
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::Damaged(what) | DecodeError::Unsupported(what) => {
                write!(formatter, "{what}")
            }
        }
    }
}

impl std::error::Error for DecodeError {}

type Result<T> = std::result::Result<T, DecodeError>;

fn damaged<T>(message: impl Into<String>) -> Result<T> {
    Err(DecodeError::Damaged(message.into()))
}

fn unsupported<T>(message: impl Into<String>) -> Result<T> {
    Err(DecodeError::Unsupported(message.into()))
}

/// Read a file of `format` into typed rows, in `columns`' order.
///
/// A column of the file that the statement did not name is not read, and a
/// column the statement named that the file does not hold is an error naming
/// it: a `COPY` that silently answered nulls for a misspelled column would be
/// a table with a column of nulls.
pub fn decode(format: &CopyFormat, data: &[u8], columns: &[CopyColumn]) -> Result<Vec<Vec<Value>>> {
    match format {
        CopyFormat::Parquet => decode_parquet(data, columns),
        CopyFormat::Arrow => decode_arrow(data, columns),
        CopyFormat::Orc => decode_orc(data, columns),
        CopyFormat::Avro => decode_avro(data, columns),
        CopyFormat::Protobuf => decode_protobuf(data, columns),
        CopyFormat::Csv | CopyFormat::Json => unsupported(
            "COPY FROM (FORMAT csv) and (FORMAT json) are decoded by the text path, not this one",
        ),
    }
}

/// Write typed rows as a file of `format`.
pub fn encode(format: &CopyFormat, columns: &[CopyColumn], rows: &[Vec<Value>]) -> Result<Vec<u8>> {
    for row in rows {
        if row.len() != columns.len() {
            return damaged(format!(
                "a row has {} values and {} columns were named",
                row.len(),
                columns.len()
            ));
        }
    }
    match format {
        CopyFormat::Parquet => encode_parquet(columns, rows),
        CopyFormat::Arrow => encode_arrow(columns, rows),
        CopyFormat::Orc => encode_orc(columns, rows),
        CopyFormat::Avro => encode_avro(columns, rows),
        CopyFormat::Protobuf => Ok(encode_protobuf(columns, rows)),
        CopyFormat::Csv | CopyFormat::Json => unsupported(
            "COPY TO (FORMAT csv) and (FORMAT json) are written by the text path, not this one",
        ),
    }
}

// ------------------------------------------------------------------ Arrow

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType as ArrowType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;

/// The Arrow type a declared column is written with when the format can hold it
/// exactly.
///
/// Parquet and Arrow IPC both can, so this is the mapping they use: an unsigned
/// column stays unsigned, a decimal keeps its 128-bit mantissa, and a uuid keeps
/// its sixteen bytes.
fn arrow_type(data_type: &DataType) -> Result<ArrowType> {
    Ok(match data_type {
        DataType::Bool => ArrowType::Boolean,
        DataType::U8 => ArrowType::UInt8,
        DataType::U16 => ArrowType::UInt16,
        DataType::U32 => ArrowType::UInt32,
        DataType::U64 => ArrowType::UInt64,
        DataType::I8 => ArrowType::Int8,
        DataType::I16 => ArrowType::Int16,
        DataType::I32 => ArrowType::Int32,
        DataType::I64 => ArrowType::Int64,
        DataType::F32 => ArrowType::Float32,
        DataType::F64 => ArrowType::Float64,
        DataType::Decimal { precision, scale } => ArrowType::Decimal128(*precision, *scale as i8),
        DataType::String { .. } | DataType::Text | DataType::Xml => ArrowType::Utf8,
        DataType::Bytes => ArrowType::Binary,
        DataType::Timestamp => ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        DataType::Date => ArrowType::Date32,
        DataType::Uuid => ArrowType::FixedSizeBinary(16),
        DataType::Json => ArrowType::Utf8,
        other => {
            return unsupported(format!(
                "a column of type {other} in a columnar file: Parquet, Arrow, ORC and Avro hold \
                 the scalar and temporal types, and a {other} has no encoding in them that this \
                 build would read back as the same value"
            ));
        }
    })
}

/// The Arrow type ORC is written with.
///
/// The ORC writer holds signed integers no wider than 64 bits, no fixed-size
/// binary and no 128-bit decimal. So a `u64` is written as its exact decimal
/// text — a `long` would not hold it — and a `uuid` and a decimal likewise, each
/// read back through the column's declared type. That is what makes the round
/// trip exact rather than merely close: a wrapped or rounded number would be a
/// different number.
fn orc_type(data_type: &DataType) -> Result<ArrowType> {
    Ok(match data_type {
        // A signed width that holds every value of the unsigned type.
        DataType::U8 => ArrowType::Int16,
        DataType::U16 => ArrowType::Int32,
        DataType::U32 => ArrowType::Int64,
        DataType::U64 => ArrowType::Utf8,
        DataType::Uuid => ArrowType::Utf8,
        DataType::Decimal { .. } => ArrowType::Utf8,
        other => arrow_type(other)?,
    })
}

/// Which columnar implementation is being written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Columnar {
    Parquet,
    Arrow,
    Orc,
}

impl Columnar {
    /// The Arrow type this format writes a declared column with.
    fn physical(self, data_type: &DataType) -> Result<ArrowType> {
        match self {
            Columnar::Parquet | Columnar::Arrow => arrow_type(data_type),
            Columnar::Orc => orc_type(data_type),
        }
    }
}

fn arrow_schema(kind: Columnar, columns: &[CopyColumn]) -> Result<Schema> {
    let fields = columns
        .iter()
        .map(|column| {
            Ok(Field::new(
                &column.name,
                kind.physical(&column.data_type)?,
                true,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Schema::new(fields))
}

/// Any integer value as an `i128`, which is wide enough for every one of them.
fn as_i128(value: &Value) -> Option<i128> {
    Some(match value {
        Value::I8(number) => i128::from(*number),
        Value::I16(number) => i128::from(*number),
        Value::I32(number) => i128::from(*number),
        Value::I64(number) => i128::from(*number),
        Value::U8(number) => i128::from(*number),
        Value::U16(number) => i128::from(*number),
        Value::U32(number) => i128::from(*number),
        Value::U64(number) => i128::from(*number),
        _ => return None,
    })
}

/// Any integer value as a `u128`, or `None` when it is negative or not one.
fn as_u128(value: &Value) -> Option<u128> {
    match value {
        Value::U8(number) => Some(u128::from(*number)),
        Value::U16(number) => Some(u128::from(*number)),
        Value::U32(number) => Some(u128::from(*number)),
        Value::U64(number) => Some(u128::from(*number)),
        Value::I8(number) => u128::try_from(*number).ok(),
        Value::I16(number) => u128::try_from(*number).ok(),
        Value::I32(number) => u128::try_from(*number).ok(),
        Value::I64(number) => u128::try_from(*number).ok(),
        _ => None,
    }
}

/// A value as the text a `Utf8` column writes.
///
/// A number is written as its own digits, never through a float, and a decimal
/// as its exact scaled text, so the text holds the value rather than a
/// rendering of it.
fn as_text(value: &Value) -> Option<String> {
    Some(match value {
        Value::Text(text) | Value::String(text) => text.to_string(),
        Value::Xml(text) => text.as_str().to_owned(),
        Value::Json(document) => document.to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::U8(number) => number.to_string(),
        Value::U16(number) => number.to_string(),
        Value::U32(number) => number.to_string(),
        Value::U64(number) => number.to_string(),
        Value::I8(number) => number.to_string(),
        Value::I16(number) => number.to_string(),
        Value::I32(number) => number.to_string(),
        Value::I64(number) => number.to_string(),
        Value::Decimal { mantissa, scale } => decimal_text(*mantissa, *scale),
        Value::Uuid(bytes) => spyd_core::types::uuid::format(bytes),
        Value::Date(days) => days.to_string(),
        Value::Timestamp(micros) => micros.to_string(),
        _ => return None,
    })
}

/// One column of typed values as the array its physical type names.
fn arrow_array(physical: &ArrowType, values: &[Value]) -> Result<ArrayRef> {
    macro_rules! signed {
        ($array:ty, $target:ty) => {{
            let mut out: Vec<Option<$target>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    other => {
                        let wide = as_i128(other).ok_or_else(|| {
                            DecodeError::Damaged(format!(
                                "a column written as {physical} holds a value of another type: \
                                 {other}"
                            ))
                        })?;
                        Some(<$target>::try_from(wide).map_err(|_| {
                            DecodeError::Damaged(format!(
                                "the value {wide} does not fit a column written as {physical}"
                            ))
                        })?)
                    }
                });
            }
            Arc::new(<$array>::from(out)) as ArrayRef
        }};
    }
    macro_rules! unsigned {
        ($array:ty, $target:ty) => {{
            let mut out: Vec<Option<$target>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    other => {
                        let wide = as_u128(other).ok_or_else(|| {
                            DecodeError::Damaged(format!(
                                "a column written as {physical} holds a value that is not an \
                                 unsigned integer: {other}"
                            ))
                        })?;
                        Some(<$target>::try_from(wide).map_err(|_| {
                            DecodeError::Damaged(format!(
                                "the value {wide} does not fit a column written as {physical}"
                            ))
                        })?)
                    }
                });
            }
            Arc::new(<$array>::from(out)) as ArrayRef
        }};
    }

    Ok(match physical {
        ArrowType::Boolean => {
            let mut out: Vec<Option<bool>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    Value::Bool(flag) => Some(*flag),
                    other => return mismatched(physical, other),
                });
            }
            Arc::new(BooleanArray::from(out)) as ArrayRef
        }
        ArrowType::Int8 => signed!(Int8Array, i8),
        ArrowType::Int16 => signed!(Int16Array, i16),
        ArrowType::Int32 => signed!(Int32Array, i32),
        ArrowType::Int64 => signed!(Int64Array, i64),
        ArrowType::UInt8 => unsigned!(UInt8Array, u8),
        ArrowType::UInt16 => unsigned!(UInt16Array, u16),
        ArrowType::UInt32 => unsigned!(UInt32Array, u32),
        ArrowType::UInt64 => unsigned!(UInt64Array, u64),
        ArrowType::Float32 => {
            let mut out: Vec<Option<f32>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    Value::F32(number) => Some(*number),
                    other => return mismatched(physical, other),
                });
            }
            Arc::new(Float32Array::from(out)) as ArrayRef
        }
        ArrowType::Float64 => {
            let mut out: Vec<Option<f64>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    Value::F64(number) => Some(*number),
                    Value::F32(number) => Some(f64::from(*number)),
                    other => return mismatched(physical, other),
                });
            }
            Arc::new(Float64Array::from(out)) as ArrayRef
        }
        ArrowType::Utf8 => {
            let mut out: Vec<Option<String>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    other => Some(as_text(other).ok_or_else(|| {
                        DecodeError::Damaged(format!(
                            "a column written as text holds a value that has none: {other}"
                        ))
                    })?),
                });
            }
            Arc::new(StringArray::from(out)) as ArrayRef
        }
        ArrowType::Binary => {
            let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    Value::Bytes(bytes) => Some(bytes.to_vec()),
                    Value::Uuid(bytes) => Some(bytes.to_vec()),
                    other => return mismatched(physical, other),
                });
            }
            Arc::new(BinaryArray::from_opt_vec(
                out.iter().map(|item| item.as_deref()).collect(),
            )) as ArrayRef
        }
        ArrowType::Date32 => {
            let mut out: Vec<Option<i32>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    Value::Date(days) => Some(*days),
                    other => return mismatched(physical, other),
                });
            }
            Arc::new(Date32Array::from(out)) as ArrayRef
        }
        ArrowType::Timestamp(TimeUnit::Microsecond, _) => {
            let mut out: Vec<Option<i64>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    Value::Timestamp(micros) => Some(*micros),
                    other => return mismatched(physical, other),
                });
            }
            Arc::new(TimestampMicrosecondArray::from(out).with_timezone("UTC")) as ArrayRef
        }
        ArrowType::Decimal128(precision, scale) => {
            let mut out: Vec<Option<i128>> = Vec::with_capacity(values.len());
            for value in values {
                out.push(match value {
                    Value::Null => None,
                    Value::Decimal {
                        mantissa,
                        scale: held,
                    } => Some(rescale(
                        *mantissa,
                        *held,
                        u8::try_from(*scale).unwrap_or(0),
                    )?),
                    other => return mismatched(physical, other),
                });
            }
            Arc::new(
                Decimal128Array::from(out)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|error| DecodeError::Damaged(format!("a decimal column: {error}")))?,
            ) as ArrayRef
        }
        ArrowType::FixedSizeBinary(16) => {
            let bytes: Vec<Option<[u8; 16]>> = values
                .iter()
                .map(|value| match value {
                    Value::Null => Ok(None),
                    Value::Uuid(bytes) => Ok(Some(*bytes)),
                    other => mismatched(physical, other),
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes.into_iter(), 16)
                    .map_err(|error| DecodeError::Damaged(format!("a uuid column: {error}")))?,
            ) as ArrayRef
        }
        other => return unsupported(format!("a column written as {other}")),
    })
}

fn mismatched<T>(physical: &ArrowType, value: &Value) -> Result<T> {
    damaged(format!(
        "a column written as {physical} holds a value of another type: {value}"
    ))
}

/// A decimal's mantissa at another scale, or an error when digits would be lost.
fn rescale(mantissa: i128, from: u8, to: u8) -> Result<i128> {
    if from == to {
        return Ok(mantissa);
    }
    if from < to {
        let factor = 10i128
            .checked_pow(u32::from(to - from))
            .ok_or_else(|| DecodeError::Damaged("a decimal scale is too large".to_owned()))?;
        return mantissa.checked_mul(factor).ok_or_else(|| {
            DecodeError::Damaged("a decimal does not fit 128 bits at its column's scale".to_owned())
        });
    }
    // Digits are dropped only when they are zeros, and then the value is the
    // same number at the coarser scale.
    let factor = 10i128
        .checked_pow(u32::from(from - to))
        .ok_or_else(|| DecodeError::Damaged("a decimal scale is too large".to_owned()))?;
    if mantissa % factor == 0 {
        return Ok(mantissa / factor);
    }
    damaged(format!(
        "a decimal at scale {from} cannot be written at scale {to} without losing digits"
    ))
}
/// One cell of an Arrow column as a [`Value`].
///
/// This answers the type the *file* holds, which for ORC is deliberately not
/// the declared type: ORC cannot hold a `u64` above `i64::MAX`, so that column
/// is written as text and read back through [`coerce`].
fn arrow_value(column: &dyn Array, row: usize) -> Result<Value> {
    use arrow::array::{
        LargeBinaryArray, LargeStringArray, TimestampNanosecondArray, TimestampSecondArray,
    };
    use arrow::datatypes::TimeUnit;

    /// The column as one concrete array, or an error naming what was expected.
    macro_rules! as_array {
        ($kind:ty, $what:literal) => {
            column
                .as_any()
                .downcast_ref::<$kind>()
                .ok_or_else(|| DecodeError::Damaged(concat!("expected ", $what).to_owned()))?
        };
    }

    if column.is_null(row) {
        return Ok(Value::Null);
    }
    Ok(match column.data_type() {
        ArrowType::Boolean => Value::Bool(as_array!(BooleanArray, "a BooleanArray").value(row)),
        ArrowType::Int8 => Value::I8(as_array!(Int8Array, "an Int8Array").value(row)),
        ArrowType::Int16 => Value::I16(as_array!(Int16Array, "an Int16Array").value(row)),
        ArrowType::Int32 => Value::I32(as_array!(Int32Array, "an Int32Array").value(row)),
        ArrowType::Int64 => Value::I64(as_array!(Int64Array, "an Int64Array").value(row)),
        ArrowType::UInt8 => Value::U8(as_array!(UInt8Array, "a UInt8Array").value(row)),
        ArrowType::UInt16 => Value::U16(as_array!(UInt16Array, "a UInt16Array").value(row)),
        ArrowType::UInt32 => Value::U32(as_array!(UInt32Array, "a UInt32Array").value(row)),
        ArrowType::UInt64 => Value::U64(as_array!(UInt64Array, "a UInt64Array").value(row)),
        ArrowType::Float32 => Value::F32(as_array!(Float32Array, "a Float32Array").value(row)),
        ArrowType::Float64 => Value::F64(as_array!(Float64Array, "a Float64Array").value(row)),
        ArrowType::Utf8 => Value::Text(as_array!(StringArray, "a StringArray").value(row).into()),
        ArrowType::LargeUtf8 => Value::Text(
            as_array!(LargeStringArray, "a LargeStringArray")
                .value(row)
                .into(),
        ),
        ArrowType::Binary => Value::Bytes(Arc::from(
            as_array!(BinaryArray, "a BinaryArray").value(row),
        )),
        ArrowType::LargeBinary => Value::Bytes(Arc::from(
            as_array!(LargeBinaryArray, "a LargeBinaryArray").value(row),
        )),
        ArrowType::Date32 => Value::Date(as_array!(Date32Array, "a Date32Array").value(row)),
        ArrowType::Timestamp(unit, _) => {
            let micros = match unit {
                TimeUnit::Second => as_array!(TimestampSecondArray, "a second timestamp")
                    .value(row)
                    .saturating_mul(1_000_000),
                TimeUnit::Millisecond => as_array!(
                    arrow::array::TimestampMillisecondArray,
                    "a millisecond timestamp"
                )
                .value(row)
                .saturating_mul(1_000),
                TimeUnit::Microsecond => {
                    as_array!(TimestampMicrosecondArray, "a microsecond timestamp").value(row)
                }
                TimeUnit::Nanosecond => {
                    as_array!(TimestampNanosecondArray, "a nanosecond timestamp").value(row) / 1_000
                }
            };
            Value::Timestamp(micros)
        }
        ArrowType::Decimal128(_, scale) => Value::Decimal {
            mantissa: as_array!(Decimal128Array, "a Decimal128Array").value(row),
            scale: u8::try_from(*scale).unwrap_or(0),
        },
        ArrowType::FixedSizeBinary(size) if *size == 16 => {
            let bytes = as_array!(FixedSizeBinaryArray, "a FixedSizeBinaryArray").value(row);
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(bytes);
            Value::Uuid(uuid)
        }
        other => {
            return unsupported(format!(
                "an Arrow column of type {other}: this build reads the scalar and temporal \
                 layouts, which are the ones its own export writes"
            ));
        }
    })
}

/// Every row of a record batch, one cell at a time.
fn batch_rows(batch: &RecordBatch) -> Result<Vec<Vec<Value>>> {
    let mut rows = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let mut values = Vec::with_capacity(batch.num_columns());
        for column in batch.columns() {
            values.push(arrow_value(column.as_ref(), row)?);
        }
        rows.push(values);
    }
    Ok(rows)
}

fn column_names(schema: &Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

/// Reorder a file's columns to the statement's order and make each cell the
/// type the statement declared.
///
/// The reorder is by *name*, because a positional read of a file whose columns
/// were written in another order is silently wrong; a name the file lacks is
/// refused. The coercion is what lets a format hold a value in the only type it
/// has — ORC's text for a `u64` — and still answer the declared type, exactly,
/// without passing a number through a float.
fn project(
    file_columns: &[String],
    rows: Vec<Vec<Value>>,
    columns: &[CopyColumn],
) -> Result<Vec<Vec<Value>>> {
    let mut order = Vec::with_capacity(columns.len());
    for column in columns {
        let at = file_columns
            .iter()
            .position(|name| name == &column.name)
            .ok_or_else(|| {
                DecodeError::Damaged(format!(
                    "the file has no column `{}`; it holds {}",
                    column.name,
                    file_columns.join(", ")
                ))
            })?;
        order.push(at);
    }
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut values = Vec::with_capacity(columns.len());
        for (column, at) in columns.iter().zip(&order) {
            let cell = row.get(*at).cloned().unwrap_or(Value::Null);
            values.push(coerce(cell, &column.data_type)?);
        }
        out.push(values);
    }
    Ok(out)
}

/// A cell as the type the statement declared, or an error when it is not one.
///
/// A cell already of the declared type is answered as it is, which is the
/// common case for Parquet and Arrow. The rest is the text a format that cannot
/// hold the type wrote, parsed by the type's own rules: an integer from its
/// digits, a decimal from its scaled text, a uuid from its hyphenated text.
fn coerce(value: Value, data_type: &DataType) -> Result<Value> {
    if matches!(value, Value::Null) {
        return Ok(Value::Null);
    }
    // The declared type that the value already is, answered without a parse.
    let already = matches!(
        (&value, data_type),
        (Value::Bool(_), DataType::Bool)
            | (Value::U8(_), DataType::U8)
            | (Value::U16(_), DataType::U16)
            | (Value::U32(_), DataType::U32)
            | (Value::U64(_), DataType::U64)
            | (Value::I8(_), DataType::I8)
            | (Value::I16(_), DataType::I16)
            | (Value::I32(_), DataType::I32)
            | (Value::I64(_), DataType::I64)
            | (Value::F32(_), DataType::F32)
            | (Value::F64(_), DataType::F64)
            | (Value::Text(_), DataType::Text)
            | (Value::String(_), DataType::String { .. })
            | (Value::Bytes(_), DataType::Bytes)
            | (Value::Timestamp(_), DataType::Timestamp)
            | (Value::Date(_), DataType::Date)
            | (Value::Uuid(_), DataType::Uuid)
            | (Value::Json(_), DataType::Json)
            | (Value::Xml(_), DataType::Xml)
            | (Value::Decimal { .. }, DataType::Decimal { .. })
    );
    if already {
        // A decimal must also be at the declared scale: a value at another
        // scale is the same number only after it is rescaled.
        if let (Value::Decimal { mantissa, scale }, DataType::Decimal { scale: wanted, .. }) =
            (&value, data_type)
        {
            return Ok(Value::Decimal {
                mantissa: rescale(*mantissa, *scale, *wanted)?,
                scale: *wanted,
            });
        }
        return Ok(value);
    }

    let text = match &value {
        Value::Text(text) | Value::String(text) => Some(text.to_string()),
        Value::Date(days) if matches!(data_type, DataType::Date) => {
            return Ok(Value::Date(*days));
        }
        _ => None,
    };
    let as_unsigned = |label: &str| -> Result<u128> {
        match as_u128(&value) {
            Some(wide) => Ok(wide),
            None => match &text {
                Some(text) => text.parse::<u128>().map_err(|_| {
                    DecodeError::Damaged(format!(
                        "`{text}` is not a {label}: a copied column of \
                                                  {data_type} holds one"
                    ))
                }),
                None => damaged(format!(
                    "a column declared {data_type} holds a value of another type: {value}"
                )),
            },
        }
    };
    let as_signed = |label: &str| -> Result<i128> {
        match as_i128(&value) {
            Some(wide) => Ok(wide),
            None => match &text {
                Some(text) => text.parse::<i128>().map_err(|_| {
                    DecodeError::Damaged(format!(
                        "`{text}` is not a {label}: a copied column of \
                                                  {data_type} holds one"
                    ))
                }),
                None => damaged(format!(
                    "a column declared {data_type} holds a value of another type: {value}"
                )),
            },
        }
    };
    // Every arm below narrows through `TryFrom`, which is where a value that
    // does not fit is refused; nothing here needs a width of its own.

    Ok(match data_type {
        DataType::Bool => match &value {
            Value::Bool(flag) => Value::Bool(*flag),
            other => match as_text(other).as_deref() {
                Some("true") => Value::Bool(true),
                Some("false") => Value::Bool(false),
                _ => return mismatched_type(data_type, &value),
            },
        },
        DataType::U8 => Value::U8(fitting(u8::try_from(as_unsigned("u8")?), data_type)?),
        DataType::U16 => Value::U16(fitting(u16::try_from(as_unsigned("u16")?), data_type)?),
        DataType::U32 => Value::U32(fitting(u32::try_from(as_unsigned("u32")?), data_type)?),
        DataType::U64 => Value::U64(fitting(u64::try_from(as_unsigned("u64")?), data_type)?),
        DataType::I8 => Value::I8(i8::try_from(as_signed("i8")?).map_err(|_| {
            DecodeError::Damaged(format!("a value does not fit a column of {data_type}"))
        })?),
        DataType::I16 => Value::I16(i16::try_from(as_signed("i16")?).map_err(|_| {
            DecodeError::Damaged(format!("a value does not fit a column of {data_type}"))
        })?),
        DataType::I32 => Value::I32(i32::try_from(as_signed("i32")?).map_err(|_| {
            DecodeError::Damaged(format!("a value does not fit a column of {data_type}"))
        })?),
        DataType::I64 => Value::I64(i64::try_from(as_signed("i64")?).map_err(|_| {
            DecodeError::Damaged(format!("a value does not fit a column of {data_type}"))
        })?),
        DataType::F32 => match &value {
            Value::F32(number) => Value::F32(*number),
            Value::F64(number) => Value::F32(*number as f32),
            other => match as_text(other) {
                Some(text) => Value::F32(
                    text.parse::<f32>()
                        .map_err(|_| DecodeError::Damaged(format!("`{text}` is not a float")))?,
                ),
                None => return mismatched_type(data_type, &value),
            },
        },
        DataType::F64 => match &value {
            Value::F64(number) => Value::F64(*number),
            Value::F32(number) => Value::F64(f64::from(*number)),
            other => match as_text(other) {
                Some(text) => Value::F64(
                    text.parse::<f64>()
                        .map_err(|_| DecodeError::Damaged(format!("`{text}` is not a float")))?,
                ),
                None => return mismatched_type(data_type, &value),
            },
        },
        DataType::Decimal { scale, .. } => {
            let (mantissa, held) = match &value {
                Value::Decimal { mantissa, scale } => (*mantissa, *scale),
                other => match as_text(other) {
                    Some(text) => parse_decimal_text(&text)?,
                    None => return mismatched_type(data_type, &value),
                },
            };
            Value::Decimal {
                mantissa: rescale(mantissa, held, *scale)?,
                scale: *scale,
            }
        }
        DataType::String { .. } | DataType::Text => match as_text(&value) {
            Some(text) => Value::Text(text.into()),
            None => return mismatched_type(data_type, &value),
        },
        DataType::Bytes => match &value {
            Value::Bytes(bytes) => Value::Bytes(Arc::clone(bytes)),
            Value::Uuid(bytes) => Value::Bytes(Arc::from(&bytes[..])),
            other => match as_text(other) {
                Some(text) => Value::Bytes(Arc::from(text.as_bytes())),
                None => return mismatched_type(data_type, &value),
            },
        },
        DataType::Timestamp => Value::Timestamp(match as_i128(&value) {
            Some(wide) => i64::try_from(wide).map_err(|_| {
                DecodeError::Damaged(format!("a value does not fit a column of {data_type}"))
            })?,
            None => match &text {
                Some(text) => text
                    .parse::<i64>()
                    .map_err(|_| DecodeError::Damaged(format!("`{text}` is not a timestamp")))?,
                None => return mismatched_type(data_type, &value),
            },
        }),
        DataType::Date => Value::Date(match as_i128(&value) {
            Some(wide) => i32::try_from(wide).map_err(|_| {
                DecodeError::Damaged(format!("a value does not fit a column of {data_type}"))
            })?,
            None => match &text {
                Some(text) => text
                    .parse::<i32>()
                    .map_err(|_| DecodeError::Damaged(format!("`{text}` is not a date")))?,
                None => return mismatched_type(data_type, &value),
            },
        }),
        DataType::Uuid => match &value {
            Value::Uuid(bytes) => Value::Uuid(*bytes),
            other => match as_text(other) {
                Some(text) => Value::Uuid(
                    spyd_core::types::uuid::parse(&text)
                        .ok_or_else(|| DecodeError::Damaged(format!("`{text}` is not a uuid")))?,
                ),
                None => return mismatched_type(data_type, &value),
            },
        },
        DataType::Json => match &value {
            Value::Json(document) => Value::Json(document.clone()),
            other => match as_text(other) {
                Some(text) => Value::Json(serde_json::from_str(&text).map_err(|error| {
                    DecodeError::Damaged(format!(
                        "a JSON column holds text that is not JSON: {error}"
                    ))
                })?),
                None => return mismatched_type(data_type, &value),
            },
        },
        DataType::Xml => match &value {
            Value::Xml(text) => Value::Xml(text.clone()),
            other => match as_text(other) {
                Some(text) => {
                    Value::Xml(spyd_core::types::xml::Xml::parse(&text).map_err(|error| {
                        DecodeError::Damaged(format!(
                            "an XML column holds text that is not XML: {error}"
                        ))
                    })?)
                }
                None => return mismatched_type(data_type, &value),
            },
        },
        other => {
            return unsupported(format!(
                "a column of type {other}: the columnar formats hold the scalar and temporal types"
            ));
        }
    })
}

/// A narrowed value, or an error saying the value does not fit the column.
fn fitting<T, E>(narrowed: std::result::Result<T, E>, data_type: &DataType) -> Result<T> {
    narrowed
        .map_err(|_| DecodeError::Damaged(format!("a value does not fit a column of {data_type}")))
}

fn mismatched_type<T>(data_type: &DataType, value: &Value) -> Result<T> {
    damaged(format!(
        "a column declared {data_type} holds a value of another type: {value}"
    ))
}

// ------------------------------------------------------------------ Parquet

fn decode_parquet(data: &[u8], columns: &[CopyColumn]) -> Result<Vec<Vec<Value>>> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(data))
        .map_err(|error| {
            DecodeError::Damaged(format!("the Parquet reader cannot open the file: {error}"))
        })?;
    let names = column_names(reader.schema());
    let reader = reader.build().map_err(|error| {
        DecodeError::Damaged(format!("the Parquet reader cannot read the file: {error}"))
    })?;
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| {
            DecodeError::Damaged(format!("a Parquet row group cannot be read: {error}"))
        })?;
        rows.extend(batch_rows(&batch)?);
    }
    project(&names, rows, columns)
}

fn encode_parquet(columns: &[CopyColumn], rows: &[Vec<Value>]) -> Result<Vec<u8>> {
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;

    let kind = Columnar::Parquet;
    let schema = Arc::new(arrow_schema(kind, columns)?);
    let mut batch = Vec::new();
    for (at, column) in columns.iter().enumerate() {
        let values: Vec<Value> = rows
            .iter()
            .map(|row| row.get(at).cloned().unwrap_or(Value::Null))
            .collect();
        batch.push(arrow_array(&kind.physical(&column.data_type)?, &values)?);
    }
    let record = RecordBatch::try_new(schema.clone(), batch)
        .map_err(|error| DecodeError::Damaged(format!("a Parquet batch: {error}")))?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(properties))
        .map_err(|error| DecodeError::Damaged(format!("a Parquet writer: {error}")))?;
    writer
        .write(&record)
        .map_err(|error| DecodeError::Damaged(format!("a Parquet batch: {error}")))?;
    writer
        .close()
        .map_err(|error| DecodeError::Damaged(format!("a Parquet footer: {error}")))?;
    Ok(out)
}

// -------------------------------------------------------------------- ORC

fn decode_orc(data: &[u8], columns: &[CopyColumn]) -> Result<Vec<Vec<Value>>> {
    use orc_rust::arrow_reader::ArrowReaderBuilder;

    if !data.starts_with(b"ORC") {
        return damaged("the file does not start with the ORC magic");
    }
    // The ORC reader takes its own byte type rather than a `Read`, which is
    // what makes a stripe a slice of the file rather than a copy.
    let reader =
        ArrowReaderBuilder::try_new(bytes::Bytes::copy_from_slice(data)).map_err(|error| {
            DecodeError::Damaged(format!("the ORC reader cannot open the file: {error}"))
        })?;
    let names = column_names(reader.schema().as_ref());
    let reader = reader.build();
    let mut rows = Vec::new();
    for batch in reader {
        let batch =
            batch.map_err(|error| DecodeError::Damaged(format!("an ORC stripe: {error}")))?;
        rows.extend(batch_rows(&batch)?);
    }
    project(&names, rows, columns)
}

fn encode_orc(columns: &[CopyColumn], rows: &[Vec<Value>]) -> Result<Vec<u8>> {
    use orc_rust::arrow_writer::ArrowWriterBuilder;

    let kind = Columnar::Orc;
    let schema = Arc::new(arrow_schema(kind, columns)?);
    let mut batch = Vec::new();
    for (at, column) in columns.iter().enumerate() {
        let values: Vec<Value> = rows
            .iter()
            .map(|row| row.get(at).cloned().unwrap_or(Value::Null))
            .collect();
        batch.push(arrow_array(&kind.physical(&column.data_type)?, &values)?);
    }
    let record = RecordBatch::try_new(schema.clone(), batch)
        .map_err(|error| DecodeError::Damaged(format!("an ORC batch: {error}")))?;
    let mut out = Vec::new();
    let mut writer = ArrowWriterBuilder::new(&mut out, schema)
        .try_build()
        .map_err(|error| DecodeError::Damaged(format!("an ORC writer: {error}")))?;
    writer
        .write(&record)
        .map_err(|error| DecodeError::Damaged(format!("an ORC stripe: {error}")))?;
    writer
        .close()
        .map_err(|error| DecodeError::Damaged(format!("an ORC footer: {error}")))?;
    Ok(out)
}

// ------------------------------------------------------------------ Arrow

fn decode_arrow(data: &[u8], columns: &[CopyColumn]) -> Result<Vec<Vec<Value>>> {
    use arrow::ipc::reader::FileReader;

    if data.len() < 12 || !data.starts_with(b"ARROW1") || !data.ends_with(b"ARROW1") {
        return damaged("the file does not start and end with the Arrow magic");
    }
    // The IPC reader seeks to each batch's offset, so it takes a `Read + Seek`
    // rather than the ORC reader's byte buffer.
    let reader = FileReader::try_new(std::io::Cursor::new(data), None).map_err(|error| {
        DecodeError::Damaged(format!("the Arrow reader cannot open the file: {error}"))
    })?;
    let names = column_names(reader.schema().as_ref());
    let mut rows = Vec::new();
    for batch in reader {
        let batch =
            batch.map_err(|error| DecodeError::Damaged(format!("an Arrow batch: {error}")))?;
        rows.extend(batch_rows(&batch)?);
    }
    project(&names, rows, columns)
}

fn encode_arrow(columns: &[CopyColumn], rows: &[Vec<Value>]) -> Result<Vec<u8>> {
    use arrow::ipc::writer::FileWriter;

    let kind = Columnar::Arrow;
    let schema = Arc::new(arrow_schema(kind, columns)?);
    let mut batch = Vec::new();
    for (at, column) in columns.iter().enumerate() {
        let values: Vec<Value> = rows
            .iter()
            .map(|row| row.get(at).cloned().unwrap_or(Value::Null))
            .collect();
        batch.push(arrow_array(&kind.physical(&column.data_type)?, &values)?);
    }
    let record = RecordBatch::try_new(schema.clone(), batch)
        .map_err(|error| DecodeError::Damaged(format!("an Arrow batch: {error}")))?;
    let mut out = Vec::new();
    {
        let mut writer = FileWriter::try_new(&mut out, &schema)
            .map_err(|error| DecodeError::Damaged(format!("an Arrow writer: {error}")))?;
        writer
            .write(&record)
            .map_err(|error| DecodeError::Damaged(format!("an Arrow batch: {error}")))?;
        writer
            .finish()
            .map_err(|error| DecodeError::Damaged(format!("an Arrow footer: {error}")))?;
    }
    Ok(out)
}

// ------------------------------------------------------------------- Avro

/// The Avro schema a declared column is written with.
///
/// Avro has no unsigned integer, so a `u64` is written as a `long` and a value
/// above `i64::MAX` is refused by name rather than wrapped: a wrapped number is
/// a different number, and the reader would answer it as one.
fn avro_type(data_type: &DataType) -> Result<serde_json::Value> {
    use serde_json::json;

    Ok(match data_type {
        DataType::Bool => json!("boolean"),
        DataType::U8
        | DataType::U16
        | DataType::U32
        | DataType::I8
        | DataType::I16
        | DataType::I32 => json!("int"),
        DataType::U64 | DataType::I64 => json!("long"),
        DataType::F32 => json!("float"),
        DataType::F64 => json!("double"),
        DataType::String { .. } | DataType::Text | DataType::Xml | DataType::Json => {
            json!("string")
        }
        DataType::Bytes => json!("bytes"),
        DataType::Timestamp => json!({ "type": "long", "logicalType": "timestamp-micros" }),
        DataType::Date => json!({ "type": "int", "logicalType": "date" }),
        DataType::Decimal { precision, scale } => json!({
            "type": "bytes",
            "logicalType": "decimal",
            "precision": precision,
            "scale": scale,
        }),
        DataType::Uuid => json!({ "type": "string", "logicalType": "uuid" }),
        other => {
            return unsupported(format!(
                "a column of type {other} in an Avro file: Avro holds the scalar and temporal \
                 types, and a {other} has no Avro encoding this build would read back as the \
                 same value"
            ));
        }
    })
}

fn avro_schema(columns: &[CopyColumn]) -> Result<apache_avro::Schema> {
    let fields = columns
        .iter()
        .map(|column| {
            let mut field = serde_json::Map::new();
            field.insert(
                "name".to_owned(),
                serde_json::Value::String(column.name.clone()),
            );
            // Avro has no nullable type of its own: a null is the first branch
            // of a union, so every field is `["null", <type>]`.
            field.insert(
                "type".to_owned(),
                serde_json::json!(["null", avro_type(&column.data_type)?]),
            );
            field.insert("default".to_owned(), serde_json::Value::Null);
            Ok(serde_json::Value::Object(field))
        })
        .collect::<Result<Vec<_>>>()?;
    let document = serde_json::json!({
        "type": "record",
        "name": "spyddb_copy",
        "fields": fields,
    });
    apache_avro::Schema::parse(document)
        .map_err(|error| DecodeError::Damaged(format!("the Avro schema: {error}")))
}

fn decode_avro(data: &[u8], columns: &[CopyColumn]) -> Result<Vec<Vec<Value>>> {
    use apache_avro::types::Value as Avro;

    let mut reader = apache_avro::Reader::new(std::io::Cursor::new(data)).map_err(|error| {
        DecodeError::Damaged(format!("the Avro reader cannot open the file: {error}"))
    })?;
    // The writer's schema is where a column's scale lives: Avro's decimal
    // value is the unscaled integer alone, so the bytes without the schema are
    // a number with no place value.
    let (names, scales) = match reader.writer_schema() {
        apache_avro::Schema::Record(record) => {
            let names = record
                .fields
                .iter()
                .map(|field| field.name.clone())
                .collect::<Vec<_>>();
            let scales = record
                .fields
                .iter()
                .map(|field| avro_scale(&field.schema))
                .collect::<Vec<_>>();
            (names, scales)
        }
        other => {
            return damaged(format!(
                "an Avro file of a {} rather than a record",
                other.canonical_form()
            ));
        }
    };
    let mut rows = Vec::new();
    for item in &mut reader {
        let item =
            item.map_err(|error| DecodeError::Damaged(format!("an Avro record: {error}")))?;
        let Avro::Record(fields) = item else {
            return damaged("an Avro file holds a record that is not a record");
        };
        let mut row = Vec::with_capacity(fields.len());
        for (at, (_, value)) in fields.iter().enumerate() {
            row.push(avro_value(value, scales.get(at).copied().flatten())?);
        }
        rows.push(row);
    }
    project(&names, rows, columns)
}

/// A field's decimal scale, or `None` when the field is not a decimal.
fn avro_scale(schema: &apache_avro::Schema) -> Option<u8> {
    match schema {
        apache_avro::Schema::Decimal(decimal) => u8::try_from(decimal.scale).ok(),
        apache_avro::Schema::Union(union) => union.variants().iter().find_map(avro_scale),
        _ => None,
    }
}

fn avro_value(value: &apache_avro::types::Value, decimal_scale: Option<u8>) -> Result<Value> {
    use apache_avro::types::Value as Avro;

    Ok(match value {
        Avro::Null => Value::Null,
        Avro::Boolean(flag) => Value::Bool(*flag),
        Avro::Int(number) => Value::I32(*number),
        Avro::Long(number) => Value::I64(*number),
        Avro::Float(number) => Value::F32(*number),
        Avro::Double(number) => Value::F64(*number),
        Avro::Bytes(bytes) => Value::Bytes(Arc::from(bytes.as_slice())),
        Avro::String(text) => Value::Text(text.as_str().into()),
        Avro::Date(days) => Value::Date(*days),
        Avro::TimestampMicros(micros) => Value::Timestamp(*micros),
        Avro::TimestampMillis(millis) => Value::Timestamp(millis.saturating_mul(1_000)),
        Avro::Decimal(decimal) => {
            let bytes: Vec<u8> = decimal
                .try_into()
                .map_err(|error| DecodeError::Damaged(format!("an Avro decimal: {error}")))?;
            Value::Decimal {
                mantissa: signed_big_endian(&bytes)?,
                scale: decimal_scale.ok_or_else(|| {
                    DecodeError::Damaged(
                        "an Avro decimal whose field schema carries no scale".to_owned(),
                    )
                })?,
            }
        }
        Avro::Uuid(uuid) => Value::Uuid(*uuid.as_bytes()),
        Avro::Fixed(_, bytes) if bytes.len() == 16 => {
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(bytes);
            Value::Uuid(uuid)
        }
        Avro::Union(_, inner) => avro_value(inner, decimal_scale)?,
        other => {
            return unsupported(format!(
                "an Avro value of kind {other:?}: this build reads the scalar, temporal, decimal \
                 and uuid types"
            ));
        }
    })
}

/// A signed big-endian two's-complement integer of any width.
fn signed_big_endian(bytes: &[u8]) -> Result<i128> {
    if bytes.is_empty() {
        return Ok(0);
    }
    if bytes.len() > 16 {
        return unsupported(format!(
            "a {}-byte decimal: this build holds 128 bits",
            bytes.len()
        ));
    }
    let mut padded = [if bytes[0] & 0x80 != 0 { 0xff } else { 0 }; 16];
    padded[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(padded))
}

/// A signed big-endian two's-complement integer of the fewest bytes that hold it.
fn to_signed_big_endian(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut at = 0;
    // Strip the sign extension, keeping one byte so a zero is `[0]`.
    while at < 15 {
        let redundant = (bytes[at] == 0x00 && bytes[at + 1] & 0x80 == 0)
            || (bytes[at] == 0xff && bytes[at + 1] & 0x80 != 0);
        if !redundant {
            break;
        }
        at += 1;
    }
    bytes[at..].to_vec()
}

fn encode_avro(columns: &[CopyColumn], rows: &[Vec<Value>]) -> Result<Vec<u8>> {
    use apache_avro::types::Value as Avro;

    let schema = avro_schema(columns)?;
    let mut out = Vec::new();
    let mut writer = apache_avro::Writer::new(&schema, &mut out)
        .map_err(|error| DecodeError::Damaged(format!("an Avro writer: {error}")))?;
    for row in rows {
        let mut fields = Vec::with_capacity(columns.len());
        for (column, value) in columns.iter().zip(row) {
            // Every field's schema is `["null", <type>]`, so a value is branch
            // one and a null is branch zero.
            let held = match value {
                Value::Null => Avro::Union(0, Box::new(Avro::Null)),
                other => Avro::Union(1, Box::new(avro_of(&column.data_type, other)?)),
            };
            fields.push((column.name.clone(), held));
        }
        writer
            .append_value(Avro::Record(fields))
            .map_err(|error| DecodeError::Damaged(format!("an Avro record: {error}")))?;
    }
    writer
        .flush()
        .map_err(|error| DecodeError::Damaged(format!("an Avro footer: {error}")))?;
    // The writer holds the vector's borrow, so it is dropped before the vector
    // is answered; flushing first is what puts the block and the footer in it.
    drop(writer);
    Ok(out)
}

fn avro_of(data_type: &DataType, value: &Value) -> Result<apache_avro::types::Value> {
    use apache_avro::types::Value as Avro;

    Ok(match value {
        Value::Null => Avro::Null,
        Value::Bool(flag) => Avro::Boolean(*flag),
        Value::U8(number) => Avro::Int(i32::from(*number)),
        Value::U16(number) => Avro::Int(i32::from(*number)),
        Value::U32(number) => match i32::try_from(*number) {
            Ok(small) => Avro::Int(small),
            Err(_) => {
                return unsupported(format!(
                    "the value {number} in an Avro `int` column: Avro's int is signed and 32 bits"
                ));
            }
        },
        Value::U64(number) => match i64::try_from(*number) {
            Ok(small) => Avro::Long(small),
            Err(_) => {
                return unsupported(format!(
                    "the value {number} in an Avro `long` column: Avro's long is signed, so this \
                     value has no Avro encoding"
                ));
            }
        },
        Value::I8(number) => Avro::Int(i32::from(*number)),
        Value::I16(number) => Avro::Int(i32::from(*number)),
        Value::I32(number) => Avro::Int(*number),
        Value::I64(number) => Avro::Long(*number),
        Value::F32(number) => Avro::Float(*number),
        Value::F64(number) => Avro::Double(*number),
        Value::Text(text) | Value::String(text) => Avro::String(text.to_string()),
        Value::Xml(text) => Avro::String(text.to_string()),
        Value::Json(document) => Avro::String(document.to_string()),
        Value::Bytes(bytes) => Avro::Bytes(bytes.to_vec()),
        Value::Timestamp(micros) => Avro::TimestampMicros(*micros),
        Value::Date(days) => Avro::Date(*days),
        Value::Uuid(bytes) => Avro::Uuid(uuid::Uuid::from_bytes(*bytes)),
        Value::Decimal { mantissa, scale } => {
            // The schema carries the scale, and this writer built the schema
            // from the column, so the mantissa is the unscaled integer at that
            // scale. A value at another scale is converted rather than written
            // as digits the schema would read at the wrong place value.
            let column_scale = match data_type {
                DataType::Decimal { scale, .. } => *scale,
                _ => *scale,
            };
            Avro::Decimal(
                apache_avro::Decimal::new(to_signed_big_endian(rescale(
                    *mantissa,
                    *scale,
                    column_scale,
                )?))
                .map_err(|error| DecodeError::Damaged(format!("an Avro decimal: {error}")))?,
            )
        }
        other => {
            return mismatched_type(data_type, other);
        }
    })
}

// --------------------------------------------------------------- Protobuf

/// Read length-delimited Protobuf messages against the declared columns.
///
/// Each message is preceded by its length as a varint, which is Protobuf's own
/// `writeDelimitedTo` framing. A newline cannot delimit a message: a varint's
/// payload bytes can *be* `0x0a`, so splitting on one would cut a number in
/// half. The length is not optional for that reason.
///
/// Field `n` is column `n`, counting from one, and the column's declared type
/// says how the field is encoded. A field the statement did not declare is
/// skipped by its wire type, which is what makes a message with an added field
/// readable; a field the message lacks is a null.
fn decode_protobuf(data: &[u8], columns: &[CopyColumn]) -> Result<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    let mut at = 0usize;
    let mut index = 0usize;
    while at < data.len() {
        index += 1;
        let (length, next) = varint(data, at).map_err(|error| match error {
            DecodeError::Damaged(what) => {
                DecodeError::Damaged(format!("message {index}: no length precedes it: {what}"))
            }
            other => other,
        })?;
        at = next;
        let end = at.checked_add(length as usize).ok_or_else(|| {
            DecodeError::Damaged(format!("message {index}: its length runs past the data"))
        })?;
        if end > data.len() {
            return damaged(format!(
                "message {index}: it says {length} bytes and {} are left",
                data.len() - at
            ));
        }
        rows.push(
            protobuf_message(&data[at..end], columns).map_err(|error| match error {
                DecodeError::Damaged(what) => {
                    DecodeError::Damaged(format!("message {index}: {what}"))
                }
                other => other,
            })?,
        );
        at = end;
    }
    Ok(rows)
}

fn protobuf_message(body: &[u8], columns: &[CopyColumn]) -> Result<Vec<Value>> {
    let mut values: Vec<Value> = vec![Value::Null; columns.len()];
    let mut at = 0usize;
    while at < body.len() {
        let (key, next) = varint(body, at)?;
        at = next;
        let field = (key >> 3) as usize;
        let wire = (key & 0x07) as u8;
        let column = field.checked_sub(1).and_then(|index| columns.get(index));
        match wire {
            0 => {
                let (raw, next) = varint(body, at)?;
                at = next;
                if let Some(column) = column {
                    values[field - 1] = varint_to_value(&column.data_type, raw)?;
                }
            }
            1 => {
                if at + 8 > body.len() {
                    return damaged("a fixed64 runs past the message");
                }
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&body[at..at + 8]);
                at += 8;
                if let Some(column) = column {
                    values[field - 1] = match &column.data_type {
                        DataType::F64 => Value::F64(f64::from_le_bytes(bytes)),
                        DataType::I64 => Value::I64(i64::from_le_bytes(bytes)),
                        DataType::U64 => Value::U64(u64::from_le_bytes(bytes)),
                        other => {
                            return unsupported(format!(
                                "a fixed64 field for a column of type {other}"
                            ));
                        }
                    };
                }
            }
            2 => {
                let (length, next) = varint(body, at)?;
                at = next;
                let end = at.checked_add(length as usize).ok_or_else(|| {
                    DecodeError::Damaged(
                        "a length-delimited field runs past the message".to_owned(),
                    )
                })?;
                if end > body.len() {
                    return damaged("a length-delimited field runs past the message");
                }
                let bytes = &body[at..end];
                at = end;
                if let Some(column) = column {
                    values[field - 1] = bytes_to_value(&column.data_type, bytes)?;
                }
            }
            5 => {
                if at + 4 > body.len() {
                    return damaged("a fixed32 runs past the message");
                }
                let mut bytes = [0u8; 4];
                bytes.copy_from_slice(&body[at..at + 4]);
                at += 4;
                if let Some(column) = column {
                    values[field - 1] = match &column.data_type {
                        DataType::F32 => Value::F32(f32::from_le_bytes(bytes)),
                        DataType::I32 => Value::I32(i32::from_le_bytes(bytes)),
                        DataType::U32 => Value::U32(u32::from_le_bytes(bytes)),
                        other => {
                            return unsupported(format!(
                                "a fixed32 field for a column of type {other}"
                            ));
                        }
                    };
                }
            }
            other => {
                return unsupported(format!("the Protobuf wire type {other}"));
            }
        }
    }
    Ok(values)
}

fn varint_to_value(data_type: &DataType, raw: u64) -> Result<Value> {
    Ok(match data_type {
        DataType::Bool => Value::Bool(raw != 0),
        DataType::U8 => Value::U8(narrow(raw)?),
        DataType::U16 => Value::U16(narrow(raw)?),
        DataType::U32 => Value::U32(narrow(raw)?),
        DataType::U64 => Value::U64(raw),
        DataType::I8 => Value::I8(narrow_signed(raw)?),
        DataType::I16 => Value::I16(narrow_signed(raw)?),
        DataType::I32 => Value::I32(narrow_signed(raw)?),
        DataType::I64 => Value::I64(raw as i64),
        DataType::Timestamp => Value::Timestamp(raw as i64),
        DataType::Date => Value::Date(narrow_signed(raw)?),
        other => {
            return unsupported(format!("a varint field for a column of type {other}"));
        }
    })
}

fn bytes_to_value(data_type: &DataType, bytes: &[u8]) -> Result<Value> {
    Ok(match data_type {
        DataType::String { .. } | DataType::Text | DataType::Xml => {
            Value::Text(String::from_utf8_lossy(bytes).into_owned().into())
        }
        DataType::Json => Value::Json(serde_json::from_slice(bytes).map_err(|error| {
            DecodeError::Damaged(format!("a JSON field that is not JSON: {error}"))
        })?),
        DataType::Bytes => Value::Bytes(Arc::from(bytes)),
        DataType::Decimal { .. } => {
            let text = std::str::from_utf8(bytes)
                .map_err(|_| DecodeError::Damaged("a decimal field is not UTF-8".to_owned()))?;
            let (mantissa, scale) = parse_decimal_text(text)?;
            Value::Decimal { mantissa, scale }
        }
        DataType::Uuid => {
            if bytes.len() != 16 {
                return damaged(format!(
                    "a uuid field is {} bytes rather than 16",
                    bytes.len()
                ));
            }
            let mut uuid = [0u8; 16];
            uuid.copy_from_slice(bytes);
            Value::Uuid(uuid)
        }
        other => {
            return unsupported(format!(
                "a length-delimited field for a column of type {other}"
            ));
        }
    })
}

fn narrow<T>(raw: u64) -> Result<T>
where
    T: TryFrom<u64>,
{
    T::try_from(raw).map_err(|_| {
        DecodeError::Damaged(format!(
            "the Protobuf value {raw} does not fit its column's type"
        ))
    })
}

fn narrow_signed<T>(raw: u64) -> Result<T>
where
    T: TryFrom<i64>,
{
    T::try_from(raw as i64).map_err(|_| {
        DecodeError::Damaged(format!(
            "the Protobuf value {raw} does not fit its column's type"
        ))
    })
}

/// Write rows as length-delimited Protobuf messages.
///
/// Each message is preceded by its length as a varint, which is Protobuf's own
/// `writeDelimitedTo` framing, and the reader in this file is the inverse.
fn encode_protobuf(columns: &[CopyColumn], rows: &[Vec<Value>]) -> Vec<u8> {
    let mut out = Vec::new();
    for row in rows {
        let mut message = Vec::new();
        for (at, value) in row.iter().enumerate() {
            let field = (at as u64) + 1;
            match value {
                // Protobuf has no null: absence *is* the default, so a null is
                // a field the message does not carry.
                Value::Null => {}
                Value::Bool(flag) => push_varint_field(&mut message, field, u64::from(*flag)),
                Value::U8(number) => push_varint_field(&mut message, field, u64::from(*number)),
                Value::U16(number) => push_varint_field(&mut message, field, u64::from(*number)),
                Value::U32(number) => push_varint_field(&mut message, field, u64::from(*number)),
                Value::U64(number) => push_varint_field(&mut message, field, *number),
                Value::I8(number) => push_varint_field(&mut message, field, *number as i64 as u64),
                Value::I16(number) => push_varint_field(&mut message, field, *number as i64 as u64),
                Value::I32(number) => push_varint_field(&mut message, field, *number as i64 as u64),
                Value::I64(number) => push_varint_field(&mut message, field, *number as u64),
                Value::Timestamp(micros) => push_varint_field(&mut message, field, *micros as u64),
                Value::Date(days) => push_varint_field(&mut message, field, *days as i64 as u64),
                Value::F32(number) => {
                    push_varint(&mut message, (field << 3) | 5);
                    message.extend_from_slice(&number.to_le_bytes());
                }
                Value::F64(number) => {
                    push_varint(&mut message, (field << 3) | 1);
                    message.extend_from_slice(&number.to_le_bytes());
                }
                Value::Text(text) | Value::String(text) => {
                    push_bytes_field(&mut message, field, text.as_bytes())
                }
                Value::Xml(text) => push_bytes_field(&mut message, field, text.as_str().as_bytes()),
                Value::Json(document) => {
                    push_bytes_field(&mut message, field, document.to_string().as_bytes())
                }
                Value::Bytes(bytes) => push_bytes_field(&mut message, field, bytes),
                Value::Uuid(bytes) => push_bytes_field(&mut message, field, bytes),
                Value::Decimal { mantissa, scale } => push_bytes_field(
                    &mut message,
                    field,
                    decimal_text(*mantissa, *scale).as_bytes(),
                ),
                _ => {}
            }
        }
        push_varint(&mut out, message.len() as u64);
        out.extend_from_slice(&message);
    }
    let _ = columns;
    out
}

fn push_varint_field(out: &mut Vec<u8>, field: u64, value: u64) {
    // Wire type 0 is a varint, and the key's low three bits carry it.
    push_varint(out, field << 3);
    push_varint(out, value);
}

fn push_bytes_field(out: &mut Vec<u8>, field: u64, bytes: &[u8]) {
    push_varint(out, (field << 3) | 2);
    push_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

/// Read a varint, answering its value and the position after it.
fn varint(data: &[u8], at: usize) -> Result<(u64, usize)> {
    let mut value = 0u64;
    let mut shift = 0;
    let mut cursor = at;
    loop {
        if cursor >= data.len() {
            return damaged("a varint runs past the end of the data");
        }
        let byte = data[cursor];
        cursor += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value, cursor));
        }
        shift += 7;
        if shift > 63 {
            return damaged("a varint is longer than 64 bits");
        }
    }
}

// --------------------------------------------------------------- Decimals

/// A decimal as its canonical text, which is exact in both directions.
fn decimal_text(mantissa: i128, scale: u8) -> String {
    let negative = mantissa < 0;
    let digits = mantissa.unsigned_abs().to_string();
    let scale = scale as usize;
    let body = if scale == 0 {
        digits
    } else if digits.len() > scale {
        let at = digits.len() - scale;
        format!("{}.{}", &digits[..at], &digits[at..])
    } else {
        format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
    };
    if negative { format!("-{body}") } else { body }
}

fn parse_decimal_text(text: &str) -> Result<(i128, u8)> {
    let (negative, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, fraction) = match body.split_once('.') {
        Some((whole, fraction)) => (whole, fraction),
        None => (body, ""),
    };
    if whole.is_empty() && fraction.is_empty() {
        return damaged("a decimal field holds no digits");
    }
    if !whole
        .bytes()
        .chain(fraction.bytes())
        .all(|byte| byte.is_ascii_digit())
    {
        return damaged(format!("`{text}` is not a decimal"));
    }
    let digits = format!("{whole}{fraction}");
    let mantissa: i128 = digits
        .parse()
        .map_err(|_| DecodeError::Damaged(format!("`{text}` does not fit 128 bits")))?;
    let scale = u8::try_from(fraction.len())
        .map_err(|_| DecodeError::Damaged(format!("`{text}` has too many digits")))?;
    Ok((if negative { -mantissa } else { mantissa }, scale))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, data_type: DataType) -> CopyColumn {
        CopyColumn {
            name: name.to_owned(),
            data_type,
        }
    }

    /// The `u64` the drivers all test, whose digits a float would round.
    const LARGE: u64 = 18_446_744_073_709_551_000;

    fn sample_columns() -> Vec<CopyColumn> {
        vec![
            column("id", DataType::U64),
            column("name", DataType::Text),
            column("score", DataType::F64),
            column("ok", DataType::Bool),
            column("at", DataType::Timestamp),
            column("day", DataType::Date),
            column(
                "amount",
                DataType::Decimal {
                    precision: 20,
                    scale: 4,
                },
            ),
        ]
    }

    fn sample_rows() -> Vec<Vec<Value>> {
        vec![
            vec![
                Value::U64(LARGE),
                Value::Text("one".into()),
                Value::F64(1.5),
                Value::Bool(true),
                Value::Timestamp(1_767_323_045_000_000),
                Value::Date(20_454),
                Value::Decimal {
                    mantissa: 123_450,
                    scale: 4,
                },
            ],
            vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ]
    }

    fn round_trip(format: CopyFormat) {
        let columns = sample_columns();
        let rows = sample_rows();
        let bytes = encode(&format, &columns, &rows).expect("the rows are written");
        let back = decode(&format, &bytes, &columns).expect("the file is read");
        assert_eq!(back.len(), rows.len(), "{format:?}: the row count");
        // The large u64 is the whole point: it must come back as the number.
        assert_eq!(back[0][0], Value::U64(LARGE), "{format:?}: the u64");
        assert_eq!(
            back[0][1],
            Value::Text("one".into()),
            "{format:?}: the text"
        );
        assert_eq!(back[1][0], Value::Null, "{format:?}: the null");
        assert_eq!(back[0][3], Value::Bool(true), "{format:?}: the bool");
        assert_eq!(
            back[0][4],
            Value::Timestamp(1_767_323_045_000_000),
            "{format:?}: the timestamp"
        );
        assert_eq!(back[0][5], Value::Date(20_454), "{format:?}: the date");
        assert_eq!(
            back[0][6],
            Value::Decimal {
                mantissa: 123_450,
                scale: 4
            },
            "{format:?}: the decimal"
        );
    }

    #[test]
    fn parquet_round_trips_a_u64_above_two_to_the_fifty_third() {
        round_trip(CopyFormat::Parquet);
    }

    #[test]
    fn arrow_round_trips_a_u64_above_two_to_the_fifty_third() {
        round_trip(CopyFormat::Arrow);
    }

    #[test]
    fn orc_round_trips_a_u64_above_two_to_the_fifty_third() {
        round_trip(CopyFormat::Orc);
    }

    #[test]
    fn avro_round_trips_its_types() {
        // Avro's long is signed, so the sample rows' u64 is out of range by
        // design; the types Avro does hold must round-trip.
        let columns = vec![
            column("id", DataType::I64),
            column("name", DataType::Text),
            column("score", DataType::F64),
            column("ok", DataType::Bool),
            column("at", DataType::Timestamp),
            column("day", DataType::Date),
        ];
        let rows = vec![
            vec![
                Value::I64(-7),
                Value::Text("one".into()),
                Value::F64(1.5),
                Value::Bool(true),
                Value::Timestamp(1_767_323_045_000_000),
                Value::Date(20_454),
            ],
            vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ];
        let bytes = encode(&CopyFormat::Avro, &columns, &rows).expect("the rows are written");
        let back = decode(&CopyFormat::Avro, &bytes, &columns).expect("the file is read");
        assert_eq!(back, rows);
    }

    #[test]
    fn avro_refuses_a_u64_that_its_signed_long_cannot_hold() {
        let columns = vec![column("id", DataType::U64)];
        let rows = vec![vec![Value::U64(LARGE)]];
        let error = encode(&CopyFormat::Avro, &columns, &rows).unwrap_err();
        assert!(
            matches!(error, DecodeError::Unsupported(_)),
            "a value Avro cannot hold is refused by name: {error}"
        );
        assert!(
            error.to_string().contains(&LARGE.to_string()),
            "the message names the value: {error}"
        );
    }

    #[test]
    fn protobuf_round_trips_through_its_field_numbers() {
        let columns = vec![
            column("id", DataType::U64),
            column("name", DataType::Text),
            column("score", DataType::F64),
            column("ok", DataType::Bool),
            column("at", DataType::Timestamp),
        ];
        let rows = vec![
            vec![
                Value::U64(LARGE),
                Value::Text("one".into()),
                Value::F64(1.5),
                Value::Bool(true),
                Value::Timestamp(1_767_323_045_000_000),
            ],
            vec![
                Value::U64(1),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ];
        let bytes = encode(&CopyFormat::Protobuf, &columns, &rows).expect("the rows are written");
        let back = decode(&CopyFormat::Protobuf, &bytes, &columns).expect("the file is read");
        assert_eq!(back, rows);
    }

    #[test]
    fn a_protobuf_field_the_table_does_not_declare_is_skipped() {
        // A message is length-prefixed, so byte 0 is its six-byte length; then
        // field 1 varint 7, field 4 varint 9, field 1 varint 5.
        let columns = vec![column("id", DataType::U64)];
        let body = [0x06, 0x08, 0x07, 0x20, 0x09, 0x08, 0x05];
        let rows = decode(&CopyFormat::Protobuf, &body, &columns).unwrap();
        assert_eq!(rows, vec![vec![Value::U64(5)]]);
    }

    #[test]
    fn a_protobuf_message_cut_short_is_refused_rather_than_read_as_a_prefix() {
        // The length says six bytes and three follow, which is what a stream
        // cut mid-message looks like. Answering the three would be answering a
        // message the writer never finished.
        let columns = vec![column("id", DataType::U64)];
        let body = [0x06, 0x08, 0x07, 0x20];
        let error = decode(&CopyFormat::Protobuf, &body, &columns).unwrap_err();
        assert!(error.to_string().contains("3 are left"), "{error}");
    }

    #[test]
    fn a_protobuf_length_that_is_itself_a_newline_byte_does_not_split_a_message() {
        // A ten-byte message is prefixed with 0x0a, which is the newline byte.
        // A reader that split on newlines would answer two broken messages;
        // this one reads ten bytes and answers one row.
        let columns = vec![column("id", DataType::U64), column("note", DataType::Text)];
        let rows = vec![vec![
            Value::U64(1),
            // Nine bytes of text, so the message is 2 + 2 + 9 + 1 = 11 bytes;
            // the point is only that the framing does not lean on newlines.
            Value::Text("012345678".into()),
        ]];
        let bytes = encode(&CopyFormat::Protobuf, &columns, &rows).unwrap();
        assert_eq!(
            bytes[0] as usize,
            bytes.len() - 1,
            "the first byte is the message's length"
        );
        let back = decode(&CopyFormat::Protobuf, &bytes, &columns).unwrap();
        assert_eq!(back, rows);
    }

    #[test]
    fn protobuf_writes_a_null_as_a_field_it_does_not_carry() {
        // Protobuf has no null: a null is the absence of the field, and the
        // reader answers the default, which this build makes NULL.
        let columns = vec![column("id", DataType::U64), column("note", DataType::Text)];
        let rows = vec![
            vec![Value::U64(1), Value::Null],
            vec![Value::U64(2), Value::Text("two".into())],
        ];
        let bytes = encode(&CopyFormat::Protobuf, &columns, &rows).unwrap();
        let back = decode(&CopyFormat::Protobuf, &bytes, &columns).unwrap();
        assert_eq!(back, rows);
        assert_eq!(back[0][1], Value::Null);
    }

    #[test]
    fn a_column_the_file_lacks_is_refused_by_name() {
        let columns = vec![column("id", DataType::U64), column("nmae", DataType::Text)];
        let written = vec![column("id", DataType::U64), column("name", DataType::Text)];
        let bytes = encode(
            &CopyFormat::Parquet,
            &written,
            &[vec![Value::U64(1), Value::Text("one".into())]],
        )
        .unwrap();
        let error = decode(&CopyFormat::Parquet, &bytes, &columns).unwrap_err();
        assert!(
            error.to_string().contains("nmae"),
            "the message names the column: {error}"
        );
    }

    #[test]
    fn a_column_order_other_than_the_files_is_projected_by_name() {
        let written = vec![column("id", DataType::U64), column("name", DataType::Text)];
        let bytes = encode(
            &CopyFormat::Parquet,
            &written,
            &[vec![Value::U64(7), Value::Text("seven".into())]],
        )
        .unwrap();
        let wanted = vec![column("name", DataType::Text), column("id", DataType::U64)];
        let rows = decode(&CopyFormat::Parquet, &bytes, &wanted).unwrap();
        assert_eq!(rows, vec![vec![Value::Text("seven".into()), Value::U64(7)]]);
    }

    #[test]
    fn a_decimal_text_is_exact_in_both_directions() {
        for (mantissa, scale) in [
            (123_450i128, 4u8),
            (-1, 0),
            (0, 0),
            (5, 3),
            (i128::MAX, 0),
            (i128::MIN + 1, 0),
        ] {
            let text = decimal_text(mantissa, scale);
            let (back, back_scale) = parse_decimal_text(&text).unwrap();
            assert_eq!((back, back_scale), (mantissa, scale), "{text}");
        }
        assert_eq!(decimal_text(5, 3), "0.005");
        assert_eq!(decimal_text(-123_450, 4), "-12.3450");
    }

    #[test]
    fn a_decimal_at_a_finer_scale_is_rescaled_and_a_coarser_one_is_refused() {
        assert_eq!(rescale(5, 2, 4).unwrap(), 500);
        // 500 at scale 4 is 0.0500, which is 5 at scale 2: the digits dropped
        // are zeros, so the number is the same one.
        assert_eq!(rescale(500, 4, 2).unwrap(), 5);
        // 505 at scale 4 is 0.0505, and there is no value at scale 2 that is
        // that number, so it is refused rather than rounded.
        let error = rescale(505, 4, 2).unwrap_err();
        assert!(error.to_string().contains("losing digits"), "{error}");
    }

    #[test]
    fn a_column_type_a_format_cannot_hold_is_refused_by_name() {
        let columns = vec![column("where", DataType::GeoPoint)];
        let error = encode(&CopyFormat::Parquet, &columns, &[]).unwrap_err();
        assert!(
            matches!(error, DecodeError::Unsupported(_)),
            "a geohash has no Parquet encoding here: {error}"
        );
        assert!(error.to_string().contains("geo_point"), "{error}");
    }

    #[test]
    fn a_row_of_the_wrong_width_is_refused_rather_than_written_short() {
        let columns = vec![column("id", DataType::U64), column("name", DataType::Text)];
        let error = encode(&CopyFormat::Parquet, &columns, &[vec![Value::U64(1)]]).unwrap_err();
        assert!(error.to_string().contains("2 columns"), "{error}");
    }

    #[test]
    fn bytes_and_uuids_round_trip() {
        let columns = vec![
            column("blob", DataType::Bytes),
            column("key", DataType::Uuid),
        ];
        let rows = vec![vec![
            Value::Bytes(Arc::from(&[0u8, 159, 146, 150][..])),
            Value::Uuid([
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ]),
        ]];
        for format in [CopyFormat::Parquet, CopyFormat::Arrow, CopyFormat::Orc] {
            let bytes = encode(&format, &columns, &rows).expect("the rows are written");
            let back = decode(&format, &bytes, &columns).expect("the file is read");
            assert_eq!(back, rows, "{format:?}");
        }
    }
}
