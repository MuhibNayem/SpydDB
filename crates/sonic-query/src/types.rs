//! The meaning of values: how they compare, how they combine into group
//! keys, and how a value becomes a value of a column's type.
//!
//! Comparison follows the order of the keys exactly, so that reading through
//! an index and reading the rows one by one always agree: `-0.0` equals
//! `0.0`, NaN equals NaN and sorts above every other number, strings compare
//! by their bytes whether they are `string` or `text`, an enum compares by
//! the position of its variant, and numbers compare by value across every
//! numeric type, exactly, without passing through a float where an integer
//! or a decimal would lose digits.

use std::cmp::Ordering;
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, NaiveDateTime};
use sonic_core::error::QueryError;
use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};

use crate::keys::rescale;

/// The static type of an expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Type {
    /// The type of the literal `null`, which fits every column.
    Null,
    /// A span of time, held as microseconds in an `i64`.
    Interval,
    /// A value of a column type.
    Data(DataType),
}

impl Type {
    pub fn bool() -> Type {
        Type::Data(DataType::Bool)
    }

    /// The column type that a result of this type has; an interval is
    /// reported as its microseconds, and a bare `null` as a nullable `bool`.
    pub fn data_type(&self) -> DataType {
        match self {
            Type::Null => DataType::Bool,
            Type::Interval => DataType::I64,
            Type::Data(data_type) => data_type.clone(),
        }
    }

    pub fn is_numeric(&self) -> bool {
        matches!(self, Type::Data(data_type) if is_numeric_type(data_type))
    }

    pub fn is_textual(&self) -> bool {
        matches!(self, Type::Data(DataType::String { .. } | DataType::Text))
    }

    pub fn name(&self) -> String {
        match self {
            Type::Null => "null".to_owned(),
            Type::Interval => "interval".to_owned(),
            Type::Data(data_type) => data_type.to_string(),
        }
    }
}

pub fn is_numeric_type(data_type: &DataType) -> bool {
    is_integer_type(data_type)
        || matches!(
            data_type,
            DataType::F32 | DataType::F64 | DataType::Decimal { .. }
        )
}

pub fn is_integer_type(data_type: &DataType) -> bool {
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

pub fn is_float_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::F32 | DataType::F64)
}

pub fn is_decimal_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Decimal { .. })
}

/// Whether two numeric types may be compared without losing information.
///
/// An integer and a decimal compare exactly, and an integer and a float compare
/// exactly, because the integer is placed on the number line rather than
/// converted to a float. A decimal and a float have no exact common
/// representation: the float is a binary fraction and the decimal is a
/// decimal one, so a comparison would have to round one of them. Implicit
/// comparison is therefore refused, and a caller who wants it writes a cast
/// and owns the rounding.
fn numeric_comparable(left: &DataType, right: &DataType) -> bool {
    if !is_numeric_type(left) || !is_numeric_type(right) {
        return false;
    }
    !((is_decimal_type(left) && is_float_type(right))
        || (is_float_type(left) && is_decimal_type(right)))
}

/// The type that holds both `left` and `right` without losing an integer.
///
/// Decimal and float do not mix implicitly, for the reason in
/// [`numeric_comparable`]. A mixed signed and unsigned integer takes a decimal
/// with no fractional digits, which holds every `u64` and every `i64` exactly.
pub(crate) fn common_numeric_type(left: &DataType, right: &DataType) -> Option<DataType> {
    if !numeric_comparable(left, right) {
        return None;
    }
    if is_float_type(left) || is_float_type(right) {
        return Some(DataType::F64);
    }
    if is_decimal_type(left) || is_decimal_type(right) {
        let scale = |data_type: &DataType| match data_type {
            DataType::Decimal { scale, .. } => *scale,
            _ => 0,
        };
        return Some(DataType::Decimal {
            precision: 38,
            scale: scale(left).max(scale(right)),
        });
    }
    let unsigned = |data_type: &DataType| {
        matches!(
            data_type,
            DataType::U8 | DataType::U16 | DataType::U32 | DataType::U64
        )
    };
    Some(if unsigned(left) == unsigned(right) {
        if unsigned(left) {
            DataType::U64
        } else {
            DataType::I64
        }
    } else {
        DataType::Decimal {
            precision: 38,
            scale: 0,
        }
    })
}

/// Whether values of `left` and `right` can be compared with each other.
pub fn comparable(left: &Type, right: &Type) -> bool {
    match (left, right) {
        (Type::Null, _) | (_, Type::Null) => true,
        (Type::Interval, Type::Interval) => true,
        (Type::Interval, other) | (other, Type::Interval) => {
            matches!(other, Type::Data(data_type) if is_integer_type(data_type))
        }
        (Type::Data(a), Type::Data(b)) => {
            numeric_comparable(a, b)
                || matches!(
                    (a, b),
                    (
                        DataType::String { .. } | DataType::Text,
                        DataType::String { .. } | DataType::Text
                    ) | (DataType::Bool, DataType::Bool)
                        | (DataType::Bytes, DataType::Bytes)
                        | (
                            DataType::Timestamp | DataType::Date,
                            DataType::Timestamp | DataType::Date
                        )
                        | (DataType::Json, DataType::Json)
                        | (DataType::GeoPoint, DataType::GeoPoint)
                        | (DataType::Vector { .. }, DataType::Vector { .. })
                )
                || matches!((a, b), (DataType::Enum { variants: x }, DataType::Enum { variants: y }) if x == y)
        }
    }
}

// ---------------------------------------------------------------- numbers

/// A number of any numeric type, for exact comparison and arithmetic.
#[derive(Debug, Clone, Copy)]
pub enum Number {
    Integer(i128),
    Float(f64),
    Decimal { mantissa: i128, scale: u8 },
}

impl Number {
    pub fn of(value: &Value) -> Option<Number> {
        Some(match value {
            Value::U8(v) => Number::Integer(i128::from(*v)),
            Value::U16(v) => Number::Integer(i128::from(*v)),
            Value::U32(v) => Number::Integer(i128::from(*v)),
            Value::U64(v) => Number::Integer(i128::from(*v)),
            Value::I8(v) => Number::Integer(i128::from(*v)),
            Value::I16(v) => Number::Integer(i128::from(*v)),
            Value::I32(v) => Number::Integer(i128::from(*v)),
            Value::I64(v) => Number::Integer(i128::from(*v)),
            Value::F32(v) => Number::Float(f64::from(*v)),
            Value::F64(v) => Number::Float(*v),
            Value::Decimal { mantissa, scale } => Number::Decimal {
                mantissa: *mantissa,
                scale: *scale,
            },
            _ => return None,
        })
    }

    pub fn to_f64(self) -> f64 {
        match self {
            Number::Integer(value) => value as f64,
            Number::Float(value) => value,
            Number::Decimal { mantissa, scale } => mantissa as f64 / 10f64.powi(i32::from(scale)),
        }
    }
}

/// Compare an integer with a float exactly.
fn compare_integer_float(integer: i128, float: f64) -> Ordering {
    if float.is_nan() {
        return Ordering::Less;
    }
    // Every i128 lies strictly between these two floats.
    if float >= 1.7e38 {
        return Ordering::Less;
    }
    if float <= -1.7e38 {
        return Ordering::Greater;
    }
    let floor = float.floor();
    let whole = floor as i128;
    match integer.cmp(&whole) {
        Ordering::Equal if float > floor => Ordering::Less,
        order => order,
    }
}

/// Compare two decimals, rescaled to the larger scale; one too large to
/// rescale is compared through its sign and magnitude.
fn compare_decimals(a: i128, a_scale: u8, b: i128, b_scale: u8) -> Ordering {
    let scale = a_scale.max(b_scale);
    let lift = |mantissa: i128, from: u8| {
        10i128
            .checked_pow(u32::from(scale - from))
            .and_then(|factor| mantissa.checked_mul(factor))
    };
    match (lift(a, a_scale), lift(b, b_scale)) {
        (Some(a), Some(b)) => a.cmp(&b),
        // Only a value of enormous magnitude fails to rescale, so the one
        // that failed is the larger in magnitude.
        (None, Some(_)) => {
            if a < 0 {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if b < 0 {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (None, None) => (a as f64 / 10f64.powi(i32::from(a_scale)))
            .total_cmp(&(b as f64 / 10f64.powi(i32::from(b_scale)))),
    }
}

/// Compare two floats in the order of the keys: `-0.0` equals `0.0`, and NaN
/// equals NaN and sorts above every other number.
pub fn compare_floats(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).expect("neither is NaN"),
    }
}

pub fn compare_numbers(a: Number, b: Number) -> Ordering {
    match (a, b) {
        (Number::Integer(a), Number::Integer(b)) => a.cmp(&b),
        (Number::Float(a), Number::Float(b)) => compare_floats(a, b),
        (Number::Integer(a), Number::Float(b)) => compare_integer_float(a, b),
        (Number::Float(a), Number::Integer(b)) => compare_integer_float(b, a).reverse(),
        (
            Number::Decimal {
                mantissa: a,
                scale: sa,
            },
            Number::Decimal {
                mantissa: b,
                scale: sb,
            },
        ) => compare_decimals(a, sa, b, sb),
        (Number::Decimal { mantissa, scale }, Number::Integer(b)) => {
            compare_decimals(mantissa, scale, b, 0)
        }
        (Number::Integer(a), Number::Decimal { mantissa, scale }) => {
            compare_decimals(a, 0, mantissa, scale)
        }
        (decimal @ Number::Decimal { .. }, Number::Float(b)) => compare_floats(decimal.to_f64(), b),
        (Number::Float(a), decimal @ Number::Decimal { .. }) => compare_floats(a, decimal.to_f64()),
    }
}

// ------------------------------------------------------------- comparison

const MICROSECONDS_PER_DAY: i64 = 86_400_000_000;

fn as_text(value: &Value) -> Option<&str> {
    match value {
        Value::String(text) | Value::Text(text) => Some(text),
        _ => None,
    }
}

fn as_instant(value: &Value) -> Option<i64> {
    match value {
        Value::Timestamp(micros) => Some(*micros),
        Value::Date(days) => Some(i64::from(*days).saturating_mul(MICROSECONDS_PER_DAY)),
        _ => None,
    }
}

/// Compare two values, or `None` when either is null or the two cannot be
/// compared. Ordering comparisons on documents, vectors and points are
/// refused by the analyzer; here they compare equal or not.
pub fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return None;
    }
    // A decimal and a float have no exact common representation, so comparing
    // them would round one of the two. The analyzer refuses the comparison;
    // the value-level function reports it as incomparable for the same reason.
    if matches!(
        (a, b),
        (Value::Decimal { .. }, Value::F32(_) | Value::F64(_))
            | (Value::F32(_) | Value::F64(_), Value::Decimal { .. })
    ) {
        return None;
    }
    if let (Some(x), Some(y)) = (Number::of(a), Number::of(b)) {
        return Some(compare_numbers(x, y));
    }
    if let (Some(x), Some(y)) = (as_text(a), as_text(b)) {
        return Some(x.as_bytes().cmp(y.as_bytes()));
    }
    if let (Some(x), Some(y)) = (as_instant(a), as_instant(b)) {
        return Some(x.cmp(&y));
    }
    match (a, b) {
        (Value::Bool(x), Value::Bool(y)) => Some(x.cmp(y)),
        (Value::Bytes(x), Value::Bytes(y)) => Some(x.cmp(y)),
        (Value::Enum(x), Value::Enum(y)) => Some(x.cmp(y)),
        (Value::Json(x), Value::Json(y)) => {
            // Documents are compared by their canonical text, which is the
            // same form that a group key uses. The comparison is therefore a
            // total order and agrees with equality.
            let (x, y) = (x.to_string(), y.to_string());
            Some(x.as_bytes().cmp(y.as_bytes()))
        }
        (Value::Vector(x), Value::Vector(y)) => {
            // The bits of every float are compared in order, exactly as the
            // group key writes them. Two vectors that are equal compare equal,
            // and two that differ are ordered rather than both sorting below
            // each other.
            Some(x.len().cmp(&y.len()).then_with(|| {
                x.iter()
                    .zip(y.iter())
                    .map(|(p, q)| p.to_bits().cmp(&q.to_bits()))
                    .find(|order| *order != Ordering::Equal)
                    .unwrap_or(Ordering::Equal)
            }))
        }
        (Value::GeoPoint { lat: a, lng: b }, Value::GeoPoint { lat: c, lng: d }) => {
            Some(compare_floats(*a, *c).then(compare_floats(*b, *d)))
        }
        _ => None,
    }
}

/// Whether two values are equal, `None` when either is null.
pub fn equals(a: &Value, b: &Value) -> Option<bool> {
    compare(a, b).map(|order| order == Ordering::Equal)
}

/// The order of two values in a sort: nulls first, and values that cannot be
/// compared in a fixed order of their kinds, so that every sort is total.
pub fn sort_order(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        _ => compare(a, b).unwrap_or_else(|| kind_rank(a).cmp(&kind_rank(b))),
    }
}

fn kind_rank(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::U8(_)
        | Value::U16(_)
        | Value::U32(_)
        | Value::U64(_)
        | Value::I8(_)
        | Value::I16(_)
        | Value::I32(_)
        | Value::I64(_) => 2,
        Value::Decimal { .. } => 3,
        Value::F32(_) | Value::F64(_) => 4,
        Value::String(_) | Value::Text(_) => 5,
        Value::Bytes(_) => 6,
        Value::Timestamp(_) | Value::Date(_) => 7,
        Value::Enum(_) => 8,
        Value::Json(_) => 9,
        Value::Vector(_) => 10,
        Value::GeoPoint { .. } => 11,
    }
}

/// Append bytes to `out` that are equal for two values exactly when
/// [`equals`] says so, or both are null: the key of a group or of a distinct
/// row.
pub fn group_key(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => out.push(0),
        Value::Bool(value) => out.extend_from_slice(&[1, u8::from(*value)]),
        Value::String(text) | Value::Text(text) => {
            out.push(3);
            out.extend_from_slice(&(text.len() as u64).to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        Value::Bytes(bytes) => {
            out.push(4);
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        Value::Timestamp(_) | Value::Date(_) => {
            out.push(5);
            out.extend_from_slice(&as_instant(value).expect("an instant").to_le_bytes());
        }
        Value::Enum(index) => {
            out.push(6);
            out.extend_from_slice(&index.to_le_bytes());
        }
        Value::Json(document) => {
            out.push(7);
            let text = document.to_string();
            out.extend_from_slice(&(text.len() as u64).to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        Value::Vector(items) => {
            out.push(8);
            out.extend_from_slice(&(items.len() as u64).to_le_bytes());
            for item in items.iter() {
                out.extend_from_slice(&item.to_bits().to_le_bytes());
            }
        }
        Value::GeoPoint { lat, lng } => {
            out.push(9);
            for part in [lat, lng] {
                out.extend_from_slice(&canonical_float(*part).to_bits().to_le_bytes());
            }
        }
        _ => {
            // Every number is written as the decimal it equals, with the
            // trailing zeros of its fraction removed, so that equal numbers
            // of different types share a key. A float that is not a whole
            // number of a decimal keeps its own encoding.
            let number = Number::of(value).expect("a number");
            out.push(2);
            match number {
                Number::Integer(integer) => write_decimal(out, integer, 0),
                Number::Decimal { mantissa, scale } => write_decimal(out, mantissa, scale),
                Number::Float(float) => {
                    let float = canonical_float(float);
                    if float.is_finite() && float.fract() == 0.0 && float.abs() < 1.7e38 {
                        write_decimal(out, float as i128, 0);
                    } else {
                        out.push(1);
                        out.extend_from_slice(&float.to_bits().to_le_bytes());
                    }
                }
            }
        }
    }
}

fn write_decimal(out: &mut Vec<u8>, mut mantissa: i128, mut scale: u8) {
    while scale > 0 && mantissa % 10 == 0 {
        mantissa /= 10;
        scale -= 1;
    }
    out.push(0);
    out.push(scale);
    out.extend_from_slice(&mantissa.to_le_bytes());
}

fn canonical_float(value: f64) -> f64 {
    if value.is_nan() {
        f64::NAN
    } else if value == 0.0 {
        0.0
    } else {
        value
    }
}

// --------------------------------------------------------------- coercion

fn type_error(message: String) -> SonicError {
    QueryError::TypeError(message).into()
}

/// The value of type `target` that `value` stands for, as a write stores
/// it: integers must fit, a float must be finite to become a decimal, a
/// decimal keeps every digit, a string must fit its length, an enum takes a
/// variant by name, and a timestamp or a date may be written as an ISO 8601
/// string.
pub fn coerce(value: &Value, target: &DataType) -> SonicResult<Value> {
    if let Value::Null = value {
        return Ok(Value::Null);
    }
    let refuse = || {
        type_error(format!(
            "a value of type {} cannot be used as {target}",
            value_type(value)
        ))
    };
    let out_of_range = |shown: String| type_error(format!("{shown} does not fit {target}"));

    if is_integer_type(target) {
        let integer = match Number::of(value) {
            Some(Number::Integer(integer)) => integer,
            Some(Number::Decimal { mantissa, scale }) => {
                rescale(mantissa, scale, 0, 38).map_err(|_| refuse_fraction(value, target))?
            }
            Some(Number::Float(float)) => {
                if !float.is_finite() || float.fract() != 0.0 || float.abs() >= 1.7e38 {
                    return Err(refuse_fraction(value, target));
                }
                float as i128
            }
            None => return Err(refuse()),
        };
        let fits = |low: i128, high: i128| (low..=high).contains(&integer);
        return Ok(match target {
            DataType::U8 if fits(0, i128::from(u8::MAX)) => Value::U8(integer as u8),
            DataType::U16 if fits(0, i128::from(u16::MAX)) => Value::U16(integer as u16),
            DataType::U32 if fits(0, i128::from(u32::MAX)) => Value::U32(integer as u32),
            DataType::U64 if fits(0, i128::from(u64::MAX)) => Value::U64(integer as u64),
            DataType::I8 if fits(i128::from(i8::MIN), i128::from(i8::MAX)) => {
                Value::I8(integer as i8)
            }
            DataType::I16 if fits(i128::from(i16::MIN), i128::from(i16::MAX)) => {
                Value::I16(integer as i16)
            }
            DataType::I32 if fits(i128::from(i32::MIN), i128::from(i32::MAX)) => {
                Value::I32(integer as i32)
            }
            DataType::I64 if fits(i128::from(i64::MIN), i128::from(i64::MAX)) => {
                Value::I64(integer as i64)
            }
            _ => return Err(out_of_range(integer.to_string())),
        });
    }

    match target {
        DataType::F64 | DataType::F32 => {
            let float = Number::of(value).ok_or_else(refuse)?.to_f64();
            Ok(if *target == DataType::F32 {
                let narrow = float as f32;
                if float.is_finite() && !narrow.is_finite() {
                    return Err(out_of_range(float.to_string()));
                }
                Value::F32(narrow)
            } else {
                Value::F64(float)
            })
        }
        DataType::Decimal { precision, scale } => {
            let (mantissa, from) = match Number::of(value).ok_or_else(refuse)? {
                Number::Integer(integer) => (integer, 0),
                Number::Decimal { mantissa, scale } => (mantissa, scale),
                Number::Float(float) => {
                    if !float.is_finite() {
                        return Err(out_of_range(float.to_string()));
                    }
                    decimal_of_float(float, *scale)
                        .ok_or_else(|| out_of_range(float.to_string()))?
                }
            };
            Ok(Value::Decimal {
                mantissa: rescale(mantissa, from, *scale, *precision)?,
                scale: *scale,
            })
        }
        DataType::Bool => match value {
            Value::Bool(value) => Ok(Value::Bool(*value)),
            _ => Err(refuse()),
        },
        DataType::String { max_len } => {
            let text = as_text(value).ok_or_else(refuse)?;
            if let Some(max_len) = max_len
                && text.len() > *max_len as usize
            {
                return Err(type_error(format!(
                    "a string of {} bytes does not fit {target}",
                    text.len()
                )));
            }
            Ok(Value::String(Arc::from(text)))
        }
        DataType::Text => Ok(Value::Text(Arc::from(as_text(value).ok_or_else(refuse)?))),
        DataType::Bytes => match value {
            Value::Bytes(bytes) => Ok(Value::Bytes(Arc::clone(bytes))),
            Value::String(text) | Value::Text(text) => Ok(Value::Bytes(Arc::from(text.as_bytes()))),
            _ => Err(refuse()),
        },
        DataType::Timestamp => match value {
            Value::Timestamp(micros) => Ok(Value::Timestamp(*micros)),
            Value::Date(_) => Ok(Value::Timestamp(as_instant(value).expect("an instant"))),
            Value::String(text) | Value::Text(text) => parse_timestamp(text).map(Value::Timestamp),
            _ => Err(refuse()),
        },
        DataType::Date => match value {
            Value::Date(days) => Ok(Value::Date(*days)),
            Value::Timestamp(micros) => i32::try_from(micros.div_euclid(MICROSECONDS_PER_DAY))
                .map(Value::Date)
                .map_err(|_| out_of_range(micros.to_string())),
            Value::String(text) | Value::Text(text) => parse_date(text).map(Value::Date),
            _ => Err(refuse()),
        },
        DataType::Json => Ok(Value::Json(to_json(value))),
        DataType::Enum { variants } => match value {
            Value::Enum(index) if usize::from(*index) < variants.len() => Ok(Value::Enum(*index)),
            Value::String(text) | Value::Text(text) => variants
                .iter()
                .position(|variant| variant.as_ref() == text.as_ref())
                .map(|index| Value::Enum(index as u16))
                .ok_or_else(|| {
                    type_error(format!("\"{text}\" is not one of the variants of {target}"))
                }),
            _ => Err(refuse()),
        },
        DataType::Vector { dimensions } => match value {
            Value::Vector(items) if items.len() == *dimensions as usize => {
                Ok(Value::Vector(Arc::clone(items)))
            }
            Value::Json(serde_json::Value::Array(items)) if items.len() == *dimensions as usize => {
                let floats: Option<Vec<f32>> = items
                    .iter()
                    .map(|item| item.as_f64().map(|f| f as f32))
                    .collect();
                floats
                    .map(|floats| Value::Vector(Arc::from(floats)))
                    .ok_or_else(refuse)
            }
            _ => Err(type_error(format!(
                "the value is not a vector of {dimensions} numbers"
            ))),
        },
        DataType::GeoPoint => match value {
            Value::GeoPoint { lat, lng } => Ok(Value::GeoPoint {
                lat: *lat,
                lng: *lng,
            }),
            _ => Err(refuse()),
        },
        _ => Err(refuse()),
    }
}

fn refuse_fraction(value: &Value, target: &DataType) -> SonicError {
    type_error(format!(
        "{} has a fraction and cannot be stored as {target}",
        display(value)
    ))
}

/// The decimal of scale `scale` nearest to `float`.
fn decimal_of_float(float: f64, scale: u8) -> Option<(i128, u8)> {
    let scaled = (float * 10f64.powi(i32::from(scale))).round();
    (scaled.abs() < 1.7e38).then_some((scaled as i128, scale))
}

/// The microseconds since the epoch of an ISO 8601 timestamp, such as
/// `2026-10-27`, `2026-10-27T08:30:00`, or `2026-10-27T08:30:00.5+06:00`.
pub fn parse_timestamp(text: &str) -> SonicResult<i64> {
    if let Ok(instant) = DateTime::parse_from_rfc3339(text) {
        return Ok(instant.timestamp_micros());
    }
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(instant) = NaiveDateTime::parse_from_str(text, format) {
            return Ok(instant.and_utc().timestamp_micros());
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        return Ok(date
            .and_hms_opt(0, 0, 0)
            .expect("midnight")
            .and_utc()
            .timestamp_micros());
    }
    Err(type_error(format!(
        "\"{text}\" is not a timestamp; write one as 2026-10-27, 2026-10-27T08:30:00, or \
         2026-10-27T08:30:00Z"
    )))
}

/// The days since the epoch of an ISO 8601 date such as `2026-10-27`.
pub fn parse_date(text: &str) -> SonicResult<i32> {
    let date = NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .map_err(|_| type_error(format!("\"{text}\" is not a date; write one as 2026-10-27")))?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("the epoch");
    i32::try_from((date - epoch).num_days())
        .map_err(|_| type_error(format!("\"{text}\" is out of range")))
}

/// The JSON document that `value` stands for.
pub fn to_json(value: &Value) -> serde_json::Value {
    use serde_json::Value as Json;
    match value {
        Value::Null => Json::Null,
        Value::Bool(value) => Json::Bool(*value),
        Value::Json(document) => document.clone(),
        Value::String(text) | Value::Text(text) => Json::String(text.to_string()),
        Value::F32(_) | Value::F64(_) | Value::Decimal { .. } => {
            let float = Number::of(value).expect("a number").to_f64();
            serde_json::Number::from_f64(float).map_or(Json::Null, Json::Number)
        }
        Value::U8(_) | Value::U16(_) | Value::U32(_) | Value::U64(_) => match Number::of(value) {
            Some(Number::Integer(integer)) => {
                Json::Number(serde_json::Number::from(integer as u64))
            }
            _ => Json::Null,
        },
        Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) => match Number::of(value) {
            Some(Number::Integer(integer)) => {
                Json::Number(serde_json::Number::from(integer as i64))
            }
            _ => Json::Null,
        },
        Value::Vector(items) => Json::Array(
            items
                .iter()
                .map(|item| {
                    serde_json::Number::from_f64(f64::from(*item)).map_or(Json::Null, Json::Number)
                })
                .collect(),
        ),
        other => Json::String(display(other)),
    }
}

/// The name of the type of a value, for messages.
pub fn value_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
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
        Value::Json(_) => "json",
        Value::Vector(_) => "vector",
        Value::GeoPoint { .. } => "geo_point",
        Value::Enum(_) => "enum",
    }
}

/// A value as a person reads it.
pub fn display(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => value.to_string(),
        Value::String(text) | Value::Text(text) => text.to_string(),
        Value::Decimal { mantissa, scale } => format_decimal(*mantissa, *scale),
        Value::Timestamp(micros) => DateTime::from_timestamp_micros(*micros).map_or_else(
            || micros.to_string(),
            |instant| instant.format("%Y-%m-%dT%H:%M:%S%.fZ").to_string(),
        ),
        Value::Date(days) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(chrono::Duration::days(i64::from(*days))))
            .map_or_else(|| days.to_string(), |date| date.to_string()),
        Value::Json(document) => document.to_string(),
        Value::Bytes(bytes) => bytes.iter().map(|byte| format!("{byte:02x}")).collect(),
        Value::Enum(index) => format!("#{index}"),
        Value::GeoPoint { lat, lng } => format!("({lat}, {lng})"),
        Value::Vector(items) => format!("{items:?}"),
        other => match Number::of(other) {
            Some(Number::Integer(integer)) => integer.to_string(),
            Some(Number::Float(float)) => float.to_string(),
            _ => String::new(),
        },
    }
}

pub fn format_decimal(mantissa: i128, scale: u8) -> String {
    if scale == 0 {
        return mantissa.to_string();
    }
    let digits = mantissa.unsigned_abs().to_string();
    let scale = usize::from(scale);
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{}{whole}.{fraction}", if mantissa < 0 { "-" } else { "" })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::{Direction, encode_value};

    #[test]
    fn numbers_compare_by_value_across_types() {
        let cases = [
            (Value::U8(1), Value::I64(1), Ordering::Equal),
            (Value::U64(u64::MAX), Value::I64(-1), Ordering::Greater),
            (Value::I64(2), Value::F64(1.5), Ordering::Greater),
            (Value::I64(1), Value::F64(1.5), Ordering::Less),
            (Value::I64(-2), Value::F64(-1.5), Ordering::Less),
            (Value::I64(i64::MAX), Value::F64(9.3e18), Ordering::Less),
            (
                Value::U64(u64::MAX),
                Value::F64(f64::INFINITY),
                Ordering::Less,
            ),
            (Value::I64(5), Value::F64(f64::NAN), Ordering::Less),
            (Value::F64(f64::NAN), Value::F64(f64::NAN), Ordering::Equal),
            (Value::F64(-0.0), Value::F64(0.0), Ordering::Equal),
            (
                Value::Decimal {
                    mantissa: 150,
                    scale: 2,
                },
                Value::I64(1),
                Ordering::Greater,
            ),
            (
                Value::Decimal {
                    mantissa: 10,
                    scale: 1,
                },
                Value::Decimal {
                    mantissa: 100,
                    scale: 2,
                },
                Ordering::Equal,
            ),
            (
                Value::Decimal {
                    mantissa: i128::MAX,
                    scale: 0,
                },
                Value::Decimal {
                    mantissa: 1,
                    scale: 30,
                },
                Ordering::Greater,
            ),
        ];
        for (a, b, expected) in cases {
            assert_eq!(compare(&a, &b), Some(expected), "{a:?} vs {b:?}");
            assert_eq!(compare(&b, &a), Some(expected.reverse()), "{b:?} vs {a:?}");
        }
        // Nothing equals null, kinds that cannot be compared are not, and a
        // decimal and a float have no exact common representation.
        assert_eq!(compare(&Value::Null, &Value::Null), None);
        assert_eq!(compare(&Value::I64(1), &Value::Bool(true)), None);
        assert_eq!(
            compare(
                &Value::Decimal {
                    mantissa: 25,
                    scale: 1
                },
                &Value::F64(2.5)
            ),
            None
        );
        assert_eq!(
            compare(
                &Value::F64(2.5),
                &Value::Decimal {
                    mantissa: 25,
                    scale: 1
                }
            ),
            None
        );
    }

    #[test]
    fn comparison_agrees_with_the_order_of_the_keys() {
        let samples = [
            (
                DataType::F64,
                vec![
                    Value::F64(f64::NEG_INFINITY),
                    Value::F64(-1.0),
                    Value::F64(-0.0),
                    Value::F64(0.0),
                    Value::F64(2.5),
                    Value::F64(f64::NAN),
                ],
            ),
            (
                DataType::I64,
                vec![
                    Value::I64(i64::MIN),
                    Value::I64(-1),
                    Value::I64(0),
                    Value::I64(7),
                ],
            ),
            (
                DataType::String { max_len: None },
                vec![
                    Value::String(Arc::from("")),
                    Value::String(Arc::from("\0")),
                    Value::String(Arc::from("a")),
                    Value::String(Arc::from("é")),
                ],
            ),
            (
                DataType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                vec![
                    Value::Decimal {
                        mantissa: -5,
                        scale: 2,
                    },
                    Value::Decimal {
                        mantissa: 0,
                        scale: 2,
                    },
                    Value::Decimal {
                        mantissa: 199,
                        scale: 2,
                    },
                ],
            ),
        ];
        for (data_type, values) in samples {
            for a in &values {
                for b in &values {
                    let key = |value: &Value| {
                        let mut out = Vec::new();
                        encode_value(&mut out, value, &data_type, Direction::Ascending).unwrap();
                        out
                    };
                    assert_eq!(compare(a, b).unwrap(), key(a).cmp(&key(b)), "{a:?} {b:?}");
                }
            }
        }
        assert_eq!(
            compare(&Value::String(Arc::from("a")), &Value::Text(Arc::from("a"))),
            Some(Ordering::Equal)
        );
    }

    #[test]
    fn group_keys_are_equal_exactly_when_values_are() {
        let values = [
            Value::Null,
            Value::U8(1),
            Value::I64(1),
            Value::F64(1.0),
            Value::Decimal {
                mantissa: 100,
                scale: 2,
            },
            Value::F64(1.5),
            Value::Decimal {
                mantissa: 15,
                scale: 1,
            },
            Value::F64(-0.0),
            Value::I32(0),
            Value::F64(f64::NAN),
            Value::String(Arc::from("1")),
            Value::Text(Arc::from("1")),
            Value::Bool(true),
        ];
        for a in &values {
            for b in &values {
                let (mut x, mut y) = (Vec::new(), Vec::new());
                group_key(&mut x, a);
                group_key(&mut y, b);
                let same = match (a, b) {
                    (Value::Null, Value::Null) => true,
                    _ => equals(a, b) == Some(true),
                };
                // A key is shared exactly by the values that equality joins,
                // for every pair that may appear together. A decimal and a
                // float are never placed in one expression without a cast, so
                // their incomparable pair carries no grouping guarantee.
                let decimal_and_float = matches!(
                    (a, b),
                    (Value::Decimal { .. }, Value::F32(_) | Value::F64(_))
                        | (Value::F32(_) | Value::F64(_), Value::Decimal { .. })
                );
                if !decimal_and_float {
                    assert_eq!(x == y, same, "{a:?} {b:?}");
                }
            }
        }
    }

    #[test]
    fn documents_and_vectors_are_totally_ordered() {
        let first = Value::Json(serde_json::json!({"a": 1}));
        let second = Value::Json(serde_json::json!({"a": 2}));
        assert_eq!(compare(&first, &second), Some(Ordering::Less));
        assert_eq!(compare(&second, &first), Some(Ordering::Greater));

        let left = Value::Vector(vec![1.0f32, 2.0].into());
        let right = Value::Vector(vec![1.0f32, 3.0].into());
        assert_eq!(compare(&left, &right), Some(Ordering::Less));
        assert_eq!(compare(&right, &left), Some(Ordering::Greater));
        assert_eq!(compare(&left, &left), Some(Ordering::Equal));
        assert_eq!(
            sort_order(&first, &second),
            Ordering::Less,
            "a sort of documents is not total"
        );
        assert_eq!(sort_order(&second, &first), Ordering::Greater);
    }

    #[test]
    fn coercion_keeps_every_digit_or_refuses() {
        assert_eq!(
            coerce(&Value::I64(25), &DataType::U16).unwrap(),
            Value::U16(25)
        );
        assert!(coerce(&Value::I64(70_000), &DataType::U16).is_err());
        assert!(coerce(&Value::I64(-1), &DataType::U64).is_err());
        assert!(coerce(&Value::F64(2.5), &DataType::I32).is_err());
        assert_eq!(
            coerce(&Value::F64(3.0), &DataType::I32).unwrap(),
            Value::I32(3)
        );
        let money = DataType::Decimal {
            precision: 10,
            scale: 2,
        };
        assert_eq!(
            coerce(&Value::I64(5), &money).unwrap(),
            Value::Decimal {
                mantissa: 500,
                scale: 2
            }
        );
        assert!(
            coerce(
                &Value::Decimal {
                    mantissa: 1234,
                    scale: 3
                },
                &money
            )
            .is_err()
        );
        let status = DataType::Enum {
            variants: vec![Arc::from("active"), Arc::from("inactive")],
        };
        assert_eq!(
            coerce(&Value::String(Arc::from("inactive")), &status).unwrap(),
            Value::Enum(1)
        );
        assert!(coerce(&Value::String(Arc::from("gone")), &status).is_err());
        assert!(
            coerce(
                &Value::String(Arc::from("toolong")),
                &DataType::String { max_len: Some(3) }
            )
            .is_err()
        );
        assert_eq!(
            coerce(
                &Value::String(Arc::from("2026-10-27T00:00:01Z")),
                &DataType::Timestamp
            )
            .unwrap(),
            Value::Timestamp(1_793_059_201_000_000)
        );
        assert_eq!(
            coerce(&Value::String(Arc::from("1970-01-02")), &DataType::Date).unwrap(),
            Value::Date(1)
        );
        assert!(coerce(&Value::String(Arc::from("yesterday")), &DataType::Timestamp).is_err());
        assert!(coerce(&Value::Bool(true), &DataType::I64).is_err());
    }

    #[test]
    fn decimals_print_with_their_scale() {
        assert_eq!(format_decimal(12_345, 2), "123.45");
        assert_eq!(format_decimal(-5, 2), "-0.05");
        assert_eq!(format_decimal(7, 0), "7");
    }
}
