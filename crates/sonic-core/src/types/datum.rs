//! Canonical data type and runtime value representations for SonicDB.
//!
//! [`DataType`] describes the *schema-level* type of a column (used in DDL,
//! catalog metadata, and type-checking). [`Value`] is the *runtime* scalar
//! representation used during query execution and serialization.
//!
//! # Design Decisions
//!
//! - **`Arc<str>` / `Arc<[u8]>` for heap data**: enables zero-copy sharing
//!   across pipeline operators without lifetime gymnastics.
//! - **Timestamps as microseconds since Unix epoch**: matches Arrow's timestamp
//!   representation and avoids floating-point precision loss.
//! - **Separate `String` vs `Text`**: `String` has a max-length constraint
//!   enforced at write time; `Text` is unbounded.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

/// Schema-level data type describing the kind and constraints of a column.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataType {
    /// Boolean (`true` / `false`).
    Bool,

    /// Unsigned 8-bit integer.
    U8,
    /// Unsigned 16-bit integer.
    U16,
    /// Unsigned 32-bit integer.
    U32,
    /// Unsigned 64-bit integer.
    U64,

    /// Signed 8-bit integer.
    I8,
    /// Signed 16-bit integer.
    I16,
    /// Signed 32-bit integer.
    I32,
    /// Signed 64-bit integer.
    I64,

    /// 32-bit IEEE 754 floating point.
    F32,
    /// 64-bit IEEE 754 floating point.
    F64,

    /// Fixed-precision decimal with explicit `precision` and `scale`.
    ///
    /// Stored as a 128-bit integer internally, supporting up to 38 digits.
    Decimal {
        /// Total number of significant digits (1..=38).
        precision: u8,
        /// Number of digits after the decimal point (0..=precision).
        scale: u8,
    },

    /// Variable-length UTF-8 string with optional maximum byte length.
    String {
        /// Maximum byte length. `None` means engine default (65535).
        max_len: Option<u32>,
    },

    /// Unbounded UTF-8 text. Stored out-of-line for large values.
    Text,

    /// Variable-length binary data.
    Bytes,

    /// Microsecond-precision timestamp (UTC).
    Timestamp,

    /// Calendar date (days since Unix epoch).
    Date,

    /// Semi-structured JSON document.
    Json,

    /// Fixed-dimension floating-point vector for embedding similarity search.
    Vector {
        /// Number of dimensions (e.g., 1536 for OpenAI ada-002).
        dimensions: u32,
    },

    /// Geographic point (latitude, longitude) in WGS-84.
    GeoPoint,

    /// Geographic polygon defined by a ring of points.
    GeoPolygon,

    /// Enumeration with a fixed set of string variants.
    Enum {
        /// Allowed variant values, stored in definition order.
        variants: Vec<Arc<str>>,
    },
}

impl DataType {
    /// Returns `true` if this type has a fixed on-disk byte width.
    #[inline]
    pub fn is_fixed_width(&self) -> bool {
        matches!(
            self,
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
                | DataType::Timestamp
                | DataType::Date
                | DataType::GeoPoint
        )
    }

    /// Returns the fixed byte width of this type, or `None` if variable-width.
    #[inline]
    pub fn fixed_size(&self) -> Option<usize> {
        match self {
            DataType::Bool => Some(1),
            DataType::U8 | DataType::I8 => Some(1),
            DataType::U16 | DataType::I16 => Some(2),
            DataType::U32 | DataType::I32 | DataType::F32 | DataType::Date => Some(4),
            DataType::U64 | DataType::I64 | DataType::F64 | DataType::Timestamp => Some(8),
            DataType::GeoPoint => Some(16),
            DataType::Decimal { .. } => Some(16), // i128
            _ => None,
        }
    }

    /// Returns `true` if this type supports ordered comparison (< > <= >=).
    #[inline]
    pub fn is_orderable(&self) -> bool {
        !matches!(
            self,
            DataType::Json | DataType::Vector { .. } | DataType::GeoPolygon
        )
    }

    /// Returns `true` if this type can be used in a B+ tree index.
    #[inline]
    pub fn is_indexable(&self) -> bool {
        self.is_orderable() && !matches!(self, DataType::Text | DataType::Bytes)
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataType::Bool => write!(f, "bool"),
            DataType::U8 => write!(f, "u8"),
            DataType::U16 => write!(f, "u16"),
            DataType::U32 => write!(f, "u32"),
            DataType::U64 => write!(f, "u64"),
            DataType::I8 => write!(f, "i8"),
            DataType::I16 => write!(f, "i16"),
            DataType::I32 => write!(f, "i32"),
            DataType::I64 => write!(f, "i64"),
            DataType::F32 => write!(f, "f32"),
            DataType::F64 => write!(f, "f64"),
            DataType::Decimal {
                precision, scale, ..
            } => write!(f, "decimal({precision},{scale})"),
            DataType::String { max_len: Some(n) } => write!(f, "string({n})"),
            DataType::String { max_len: None } => write!(f, "string"),
            DataType::Text => write!(f, "text"),
            DataType::Bytes => write!(f, "bytes"),
            DataType::Timestamp => write!(f, "timestamp"),
            DataType::Date => write!(f, "date"),
            DataType::Json => write!(f, "json"),
            DataType::Vector { dimensions } => write!(f, "vector({dimensions})"),
            DataType::GeoPoint => write!(f, "geo_point"),
            DataType::GeoPolygon => write!(f, "geo_polygon"),
            DataType::Enum { variants } => {
                write!(f, "enum(")?;
                for (i, v) in variants.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "\"{v}\"")?;
                }
                write!(f, ")")
            }
        }
    }
}

/// Runtime scalar value. Each variant corresponds to a [`DataType`].
///
/// This is the fundamental unit of data flowing through the execution engine.
/// Heap-allocated variants use `Arc` for cheap cloning across pipeline stages.
///
/// The `Debug` output of a value is deliberately not the value itself. It ends
/// up in log lines, error messages, and panic payloads, and a database that
/// prints user data there hands it to every system that collects the log. The
/// bulk payloads are therefore replaced by their length; the scalars stay
/// readable because a single number identifies a row far less than a name,
/// an address, or a document does.
#[derive(Clone, Serialize, Deserialize)]
pub enum Value {
    /// SQL NULL — absence of a value.
    Null,

    /// Boolean value.
    Bool(bool),

    /// Unsigned integers.
    U8(u8),
    U16(u16),
    U32(u32),
    U64(u64),

    /// Signed integers.
    I8(i8),
    I16(i16),
    I32(i32),
    I64(i64),

    /// Floating-point values.
    F32(f32),
    F64(f64),

    /// Fixed-precision decimal stored as a scaled 128-bit integer.
    ///
    /// The actual value is `mantissa * 10^(-scale)`.
    Decimal {
        mantissa: i128,
        scale: u8,
    },

    /// UTF-8 string (length-bounded at schema level).
    String(Arc<str>),

    /// Unbounded UTF-8 text.
    Text(Arc<str>),

    /// Binary data.
    Bytes(Arc<[u8]>),

    /// Microseconds since Unix epoch (UTC).
    Timestamp(i64),

    /// Days since Unix epoch.
    Date(i32),

    /// Semi-structured JSON document.
    Json(serde_json::Value),

    /// Dense floating-point vector for embedding search.
    Vector(Arc<[f32]>),

    /// Geographic point in WGS-84.
    GeoPoint {
        /// Latitude in degrees (-90.0..=90.0).
        lat: f64,
        /// Longitude in degrees (-180.0..=180.0).
        lng: f64,
    },

    /// Enumeration variant index (0-based, resolved via schema).
    Enum(u16),
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => f.write_str("Null"),
            Value::Bool(value) => f.debug_tuple("Bool").field(value).finish(),
            Value::U8(value) => f.debug_tuple("U8").field(value).finish(),
            Value::U16(value) => f.debug_tuple("U16").field(value).finish(),
            Value::U32(value) => f.debug_tuple("U32").field(value).finish(),
            Value::U64(value) => f.debug_tuple("U64").field(value).finish(),
            Value::I8(value) => f.debug_tuple("I8").field(value).finish(),
            Value::I16(value) => f.debug_tuple("I16").field(value).finish(),
            Value::I32(value) => f.debug_tuple("I32").field(value).finish(),
            Value::I64(value) => f.debug_tuple("I64").field(value).finish(),
            Value::F32(value) => f.debug_tuple("F32").field(value).finish(),
            Value::F64(value) => f.debug_tuple("F64").field(value).finish(),
            Value::Decimal { mantissa, scale } => f
                .debug_struct("Decimal")
                .field("mantissa", mantissa)
                .field("scale", scale)
                .finish(),
            Value::String(value) => f
                .debug_tuple("String")
                .field(&Redacted(value.len()))
                .finish(),
            Value::Text(value) => f.debug_tuple("Text").field(&Redacted(value.len())).finish(),
            Value::Bytes(value) => f
                .debug_tuple("Bytes")
                .field(&Redacted(value.len()))
                .finish(),
            Value::Timestamp(value) => f.debug_tuple("Timestamp").field(value).finish(),
            Value::Date(value) => f.debug_tuple("Date").field(value).finish(),
            Value::Json(value) => f
                .debug_tuple("Json")
                .field(&Redacted(payload_length(value)))
                .finish(),
            Value::Vector(value) => f
                .debug_tuple("Vector")
                .field(&Redacted(value.len()))
                .finish(),
            Value::GeoPoint { lat, lng } => f
                .debug_struct("GeoPoint")
                .field("lat", lat)
                .field("lng", lng)
                .finish(),
            Value::Enum(value) => f.debug_tuple("Enum").field(value).finish(),
        }
    }
}

/// The length of a JSON payload, used to describe a redacted value.
fn payload_length(value: &serde_json::Value) -> usize {
    value.to_string().len()
}

/// Stands in for a payload in the `Debug` output of a value.
struct Redacted(usize);

impl fmt::Debug for Redacted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} bytes redacted>", self.0)
    }
}

impl Value {
    /// Returns `true` if this value is `Null`.
    #[inline]
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Returns the [`DataType`] that describes this value.
    pub fn data_type(&self) -> DataType {
        match self {
            Value::Null => DataType::Bool, // NULL is typeless; default to Bool
            Value::Bool(_) => DataType::Bool,
            Value::U8(_) => DataType::U8,
            Value::U16(_) => DataType::U16,
            Value::U32(_) => DataType::U32,
            Value::U64(_) => DataType::U64,
            Value::I8(_) => DataType::I8,
            Value::I16(_) => DataType::I16,
            Value::I32(_) => DataType::I32,
            Value::I64(_) => DataType::I64,
            Value::F32(_) => DataType::F32,
            Value::F64(_) => DataType::F64,
            Value::Decimal { scale, .. } => DataType::Decimal {
                precision: 38,
                scale: *scale,
            },
            Value::String(_) => DataType::String { max_len: None },
            Value::Text(_) => DataType::Text,
            Value::Bytes(_) => DataType::Bytes,
            Value::Timestamp(_) => DataType::Timestamp,
            Value::Date(_) => DataType::Date,
            Value::Json(_) => DataType::Json,
            Value::Vector(v) => DataType::Vector {
                dimensions: v.len() as u32,
            },
            Value::GeoPoint { .. } => DataType::GeoPoint,
            Value::Enum(_) => DataType::Enum {
                variants: Vec::new(),
            },
        }
    }

    /// Reduce a decimal to its canonical representation.
    ///
    /// Trailing zeros in the mantissa are removed together with the matching
    /// scale, so values that are numerically equal but stored at different
    /// scales compare and hash identically.
    #[inline]
    fn canonical_decimal(mantissa: i128, scale: u8) -> (i128, u8) {
        let mut mantissa = mantissa;
        let mut scale = scale;
        while scale > 0 && mantissa % 10 == 0 {
            mantissa /= 10;
            scale -= 1;
        }
        (mantissa, scale)
    }

    /// Encode this value into a byte buffer for on-disk storage.
    ///
    /// The encoding is deterministic: identical values always produce identical
    /// byte sequences, enabling binary comparison for indexing.
    pub fn encode(&self, buf: &mut Vec<u8>) {
        match self {
            Value::Null => buf.push(0x00),
            Value::Bool(b) => {
                buf.push(0x01);
                buf.push(u8::from(*b));
            }
            Value::U8(v) => {
                buf.push(0x02);
                buf.push(*v);
            }
            Value::U16(v) => {
                buf.push(0x03);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::U32(v) => {
                buf.push(0x04);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::U64(v) => {
                buf.push(0x05);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::I8(v) => {
                buf.push(0x06);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::I16(v) => {
                buf.push(0x07);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::I32(v) => {
                buf.push(0x08);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::I64(v) => {
                buf.push(0x09);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::F32(v) => {
                buf.push(0x0A);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::F64(v) => {
                buf.push(0x0B);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::Decimal { mantissa, scale } => {
                buf.push(0x0C);
                buf.extend_from_slice(&mantissa.to_le_bytes());
                buf.push(*scale);
            }
            Value::String(s) | Value::Text(s) => {
                buf.push(if matches!(self, Value::String(_)) {
                    0x0D
                } else {
                    0x0E
                });
                let bytes = s.as_bytes();
                buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(bytes);
            }
            Value::Bytes(b) => {
                buf.push(0x0F);
                buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
                buf.extend_from_slice(b);
            }
            Value::Timestamp(v) => {
                buf.push(0x10);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::Date(v) => {
                buf.push(0x11);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            Value::Json(v) => {
                buf.push(0x12);
                let json_bytes = serde_json::to_vec(v).unwrap_or_default();
                buf.extend_from_slice(&(json_bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(&json_bytes);
            }
            Value::Vector(v) => {
                buf.push(0x13);
                buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
                for f in v.iter() {
                    buf.extend_from_slice(&f.to_le_bytes());
                }
            }
            Value::GeoPoint { lat, lng } => {
                buf.push(0x14);
                buf.extend_from_slice(&lat.to_le_bytes());
                buf.extend_from_slice(&lng.to_le_bytes());
            }
            Value::Enum(idx) => {
                buf.push(0x15);
                buf.extend_from_slice(&idx.to_le_bytes());
            }
        }
    }

    /// Decode a value from a byte slice produced by [`Value::encode`].
    ///
    /// Returns the decoded value and the number of bytes consumed.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), crate::SonicError> {
        if buf.is_empty() {
            return Err(crate::SonicError::Corruption(
                "empty buffer in Value::decode".into(),
            ));
        }

        let tag = buf[0];
        let rest = &buf[1..];

        match tag {
            0x00 => Ok((Value::Null, 1)),
            0x01 => {
                ensure_len(rest, 1)?;
                Ok((Value::Bool(rest[0] != 0), 2))
            }
            0x02 => {
                ensure_len(rest, 1)?;
                Ok((Value::U8(rest[0]), 2))
            }
            0x03 => {
                ensure_len(rest, 2)?;
                Ok((Value::U16(u16::from_le_bytes([rest[0], rest[1]])), 3))
            }
            0x04 => {
                ensure_len(rest, 4)?;
                Ok((
                    Value::U32(u32::from_le_bytes(rest[..4].try_into().unwrap())),
                    5,
                ))
            }
            0x05 => {
                ensure_len(rest, 8)?;
                Ok((
                    Value::U64(u64::from_le_bytes(rest[..8].try_into().unwrap())),
                    9,
                ))
            }
            0x06 => {
                ensure_len(rest, 1)?;
                Ok((Value::I8(rest[0] as i8), 2))
            }
            0x07 => {
                ensure_len(rest, 2)?;
                Ok((
                    Value::I16(i16::from_le_bytes(rest[..2].try_into().unwrap())),
                    3,
                ))
            }
            0x08 => {
                ensure_len(rest, 4)?;
                Ok((
                    Value::I32(i32::from_le_bytes(rest[..4].try_into().unwrap())),
                    5,
                ))
            }
            0x09 => {
                ensure_len(rest, 8)?;
                Ok((
                    Value::I64(i64::from_le_bytes(rest[..8].try_into().unwrap())),
                    9,
                ))
            }
            0x0A => {
                ensure_len(rest, 4)?;
                Ok((
                    Value::F32(f32::from_le_bytes(rest[..4].try_into().unwrap())),
                    5,
                ))
            }
            0x0B => {
                ensure_len(rest, 8)?;
                Ok((
                    Value::F64(f64::from_le_bytes(rest[..8].try_into().unwrap())),
                    9,
                ))
            }
            0x0C => {
                ensure_len(rest, 17)?;
                let mantissa = i128::from_le_bytes(rest[..16].try_into().unwrap());
                let scale = rest[16];
                Ok((Value::Decimal { mantissa, scale }, 18))
            }
            0x0D | 0x0E => {
                ensure_len(rest, 4)?;
                let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
                ensure_len(&rest[4..], len)?;
                let s: Arc<str> = std::str::from_utf8(&rest[4..4 + len])
                    .map_err(|e| crate::SonicError::Corruption(format!("invalid UTF-8: {e}")))?
                    .into();
                let val = if tag == 0x0D {
                    Value::String(s)
                } else {
                    Value::Text(s)
                };
                Ok((val, 1 + 4 + len))
            }
            0x0F => {
                ensure_len(rest, 4)?;
                let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
                ensure_len(&rest[4..], len)?;
                Ok((Value::Bytes(rest[4..4 + len].into()), 1 + 4 + len))
            }
            0x10 => {
                ensure_len(rest, 8)?;
                Ok((
                    Value::Timestamp(i64::from_le_bytes(rest[..8].try_into().unwrap())),
                    9,
                ))
            }
            0x11 => {
                ensure_len(rest, 4)?;
                Ok((
                    Value::Date(i32::from_le_bytes(rest[..4].try_into().unwrap())),
                    5,
                ))
            }
            0x12 => {
                ensure_len(rest, 4)?;
                let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
                ensure_len(&rest[4..], len)?;
                let json_val: serde_json::Value = serde_json::from_slice(&rest[4..4 + len])
                    .map_err(|e| crate::SonicError::Corruption(format!("invalid JSON: {e}")))?;
                Ok((Value::Json(json_val), 1 + 4 + len))
            }
            0x13 => {
                ensure_len(rest, 4)?;
                let count = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
                let float_bytes = count * 4;
                ensure_len(&rest[4..], float_bytes)?;
                let mut vec = Vec::with_capacity(count);
                for i in 0..count {
                    let offset = 4 + i * 4;
                    vec.push(f32::from_le_bytes(
                        rest[offset..offset + 4].try_into().unwrap(),
                    ));
                }
                Ok((Value::Vector(vec.into()), 1 + 4 + float_bytes))
            }
            0x14 => {
                ensure_len(rest, 16)?;
                let lat = f64::from_le_bytes(rest[..8].try_into().unwrap());
                let lng = f64::from_le_bytes(rest[8..16].try_into().unwrap());
                Ok((Value::GeoPoint { lat, lng }, 17))
            }
            0x15 => {
                ensure_len(rest, 2)?;
                Ok((
                    Value::Enum(u16::from_le_bytes(rest[..2].try_into().unwrap())),
                    3,
                ))
            }
            other => Err(crate::SonicError::Corruption(format!(
                "unknown value tag: 0x{other:02X}"
            ))),
        }
    }

    /// Returns `true` if the value can be compared for ordering.
    #[inline]
    pub fn is_orderable(&self) -> bool {
        !matches!(self, Value::Json(_) | Value::Vector(_))
    }

    /// Attempt a partial ordering comparison with another value.
    ///
    /// Returns `None` if the types are incompatible or either value is `Null`.
    pub fn partial_cmp_values(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Value::Null, _) | (_, Value::Null) => None,
            (Value::Bool(a), Value::Bool(b)) => a.partial_cmp(b),
            (Value::U8(a), Value::U8(b)) => a.partial_cmp(b),
            (Value::U16(a), Value::U16(b)) => a.partial_cmp(b),
            (Value::U32(a), Value::U32(b)) => a.partial_cmp(b),
            (Value::U64(a), Value::U64(b)) => a.partial_cmp(b),
            (Value::I8(a), Value::I8(b)) => a.partial_cmp(b),
            (Value::I16(a), Value::I16(b)) => a.partial_cmp(b),
            (Value::I32(a), Value::I32(b)) => a.partial_cmp(b),
            (Value::I64(a), Value::I64(b)) => a.partial_cmp(b),
            (Value::F32(a), Value::F32(b)) => a.partial_cmp(b),
            (Value::F64(a), Value::F64(b)) => a.partial_cmp(b),
            (
                Value::Decimal {
                    mantissa: a,
                    scale: sa,
                },
                Value::Decimal {
                    mantissa: b,
                    scale: sb,
                },
            ) => {
                // Normalize to same scale for comparison.
                if sa == sb {
                    a.partial_cmp(b)
                } else if sa > sb {
                    let factor = 10i128.pow((*sa - *sb) as u32);
                    a.partial_cmp(&(b.checked_mul(factor)?))
                } else {
                    let factor = 10i128.pow((*sb - *sa) as u32);
                    (a.checked_mul(factor)?).partial_cmp(b)
                }
            }
            (Value::String(a), Value::String(b)) | (Value::Text(a), Value::Text(b)) => {
                a.partial_cmp(b)
            }
            (Value::Bytes(a), Value::Bytes(b)) => a.partial_cmp(b),
            (Value::Timestamp(a), Value::Timestamp(b)) => a.partial_cmp(b),
            (Value::Date(a), Value::Date(b)) => a.partial_cmp(b),
            (Value::Enum(a), Value::Enum(b)) => a.partial_cmp(b),
            (Value::GeoPoint { lat: la, lng: lo }, Value::GeoPoint { lat: lb, lng: lob }) => {
                la.partial_cmp(lb).and_then(|o| {
                    if o == Ordering::Equal {
                        lo.partial_cmp(lob)
                    } else {
                        Some(o)
                    }
                })
            }
            _ => None,
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Null, Value::Null) => true,
            (Value::Bool(a), Value::Bool(b)) => a == b,
            (Value::U8(a), Value::U8(b)) => a == b,
            (Value::U16(a), Value::U16(b)) => a == b,
            (Value::U32(a), Value::U32(b)) => a == b,
            (Value::U64(a), Value::U64(b)) => a == b,
            (Value::I8(a), Value::I8(b)) => a == b,
            (Value::I16(a), Value::I16(b)) => a == b,
            (Value::I32(a), Value::I32(b)) => a == b,
            (Value::I64(a), Value::I64(b)) => a == b,
            (Value::F32(a), Value::F32(b)) => a.to_bits() == b.to_bits(),
            (Value::F64(a), Value::F64(b)) => a.to_bits() == b.to_bits(),
            (
                Value::Decimal {
                    mantissa: a,
                    scale: sa,
                },
                Value::Decimal {
                    mantissa: b,
                    scale: sb,
                },
            ) => Self::canonical_decimal(*a, *sa) == Self::canonical_decimal(*b, *sb),
            (Value::String(a), Value::String(b)) | (Value::Text(a), Value::Text(b)) => a == b,
            (Value::Bytes(a), Value::Bytes(b)) => a == b,
            (Value::Timestamp(a), Value::Timestamp(b)) => a == b,
            (Value::Date(a), Value::Date(b)) => a == b,
            (Value::Json(a), Value::Json(b)) => a == b,
            // Floats compare by their bits, as the scalar floats do, so that
            // equality is reflexive for a vector that holds a NaN and agrees
            // with the hash, which hashes the bits.
            (Value::Vector(a), Value::Vector(b)) => {
                a.len() == b.len()
                    && a.iter()
                        .zip(b.iter())
                        .all(|(x, y)| x.to_bits() == y.to_bits())
            }
            (Value::GeoPoint { lat: la, lng: loa }, Value::GeoPoint { lat: lb, lng: lob }) => {
                la.to_bits() == lb.to_bits() && loa.to_bits() == lob.to_bits()
            }
            (Value::Enum(a), Value::Enum(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Value::Null => {}
            Value::Bool(v) => v.hash(state),
            Value::U8(v) => v.hash(state),
            Value::U16(v) => v.hash(state),
            Value::U32(v) => v.hash(state),
            Value::U64(v) => v.hash(state),
            Value::I8(v) => v.hash(state),
            Value::I16(v) => v.hash(state),
            Value::I32(v) => v.hash(state),
            Value::I64(v) => v.hash(state),
            Value::F32(v) => v.to_bits().hash(state),
            Value::F64(v) => v.to_bits().hash(state),
            Value::Decimal { mantissa, scale } => {
                let (mantissa, scale) = Self::canonical_decimal(*mantissa, *scale);
                mantissa.hash(state);
                scale.hash(state);
            }
            Value::String(v) | Value::Text(v) => v.hash(state),
            Value::Bytes(v) => v.hash(state),
            Value::Timestamp(v) => v.hash(state),
            Value::Date(v) => v.hash(state),
            Value::Json(v) => {
                let s = serde_json::to_string(v).unwrap_or_default();
                s.hash(state);
            }
            Value::Vector(v) => {
                for f in v.iter() {
                    f.to_bits().hash(state);
                }
            }
            Value::GeoPoint { lat, lng } => {
                lat.to_bits().hash(state);
                lng.to_bits().hash(state);
            }
            Value::Enum(v) => v.hash(state),
        }
    }
}

/// Write a decimal without a power of ten that could overflow.
///
/// The digits of the mantissa are placed around the decimal point, so the sign
/// of a value between -1 and 0 is kept and a scale that no power of ten fits
/// into an `i128` still prints.
fn write_decimal(f: &mut fmt::Formatter<'_>, mantissa: i128, scale: u8) -> fmt::Result {
    let digits = mantissa.unsigned_abs().to_string();
    let scale = usize::from(scale);

    if mantissa < 0 {
        f.write_str("-")?;
    }
    if scale == 0 {
        return f.write_str(&digits);
    }
    if digits.len() <= scale {
        f.write_str("0.")?;
        for _ in 0..scale - digits.len() {
            f.write_str("0")?;
        }
        return f.write_str(&digits);
    }

    let split = digits.len() - scale;
    f.write_str(&digits[..split])?;
    f.write_str(".")?;
    f.write_str(&digits[split..])
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => write!(f, "NULL"),
            Value::Bool(v) => write!(f, "{v}"),
            Value::U8(v) => write!(f, "{v}"),
            Value::U16(v) => write!(f, "{v}"),
            Value::U32(v) => write!(f, "{v}"),
            Value::U64(v) => write!(f, "{v}"),
            Value::I8(v) => write!(f, "{v}"),
            Value::I16(v) => write!(f, "{v}"),
            Value::I32(v) => write!(f, "{v}"),
            Value::I64(v) => write!(f, "{v}"),
            Value::F32(v) => write!(f, "{v}"),
            Value::F64(v) => write!(f, "{v}"),
            Value::Decimal { mantissa, scale } => write_decimal(f, *mantissa, *scale),
            Value::String(v) | Value::Text(v) => write!(f, "{v}"),
            Value::Bytes(v) => write!(f, "<{} bytes>", v.len()),
            Value::Timestamp(us) => {
                // The microseconds are signed. Deriving seconds and a
                // nanosecond remainder with division and remainder rounds
                // toward zero, which turns an instant before the epoch into a
                // negative remainder and a nanosecond count that no timestamp
                // accepts. The conversion handles the sign, so every instant
                // that the type can hold is printable.
                if let Some(dt) = chrono::DateTime::from_timestamp_micros(*us) {
                    write!(f, "{}", dt.format("%Y-%m-%dT%H:%M:%S%.6fZ"))
                } else {
                    write!(f, "INVALID_TS({us})")
                }
            }
            Value::Date(days) => {
                // A date before the epoch is a negative number of days. Adding
                // it through `Days`, which counts an unsigned number of days,
                // makes chrono reject the addition and panic; the signed
                // duration is checked so an unrepresentable date is reported
                // instead of aborting the process.
                let date = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).and_then(|epoch| {
                    epoch.checked_add_signed(chrono::Duration::days(i64::from(*days)))
                });
                match date {
                    Some(date) => write!(f, "{date}"),
                    None => write!(f, "INVALID_DATE({days})"),
                }
            }
            Value::Json(v) => write!(f, "{v}"),
            Value::Vector(v) => {
                write!(f, "[")?;
                for (i, x) in v.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{x:.4}")?;
                }
                write!(f, "]")
            }
            Value::GeoPoint { lat, lng } => write!(f, "POINT({lat}, {lng})"),
            Value::Enum(idx) => write!(f, "ENUM({idx})"),
        }
    }
}

/// Helper to verify a buffer has at least `needed` bytes remaining.
#[inline]
fn ensure_len(buf: &[u8], needed: usize) -> Result<(), crate::SonicError> {
    if buf.len() < needed {
        Err(crate::SonicError::Corruption(format!(
            "buffer too short: need {needed} bytes, have {}",
            buf.len()
        )))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_decode_roundtrip() {
        let values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::U8(255),
            Value::U16(65535),
            Value::U32(42),
            Value::U64(u64::MAX),
            Value::I8(-128),
            Value::I16(-1),
            Value::I32(i32::MIN),
            Value::I64(i64::MAX),
            Value::F32(std::f32::consts::PI),
            Value::F64(std::f64::consts::E),
            Value::Decimal {
                mantissa: 12345,
                scale: 2,
            },
            Value::String("hello world".into()),
            Value::Text("long text data".into()),
            Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF].into()),
            Value::Timestamp(1_700_000_000_000_000),
            Value::Date(19723),
            Value::Json(serde_json::json!({"key": "value", "num": 42})),
            Value::Vector(vec![1.0, 2.0, 3.0, 4.0].into()),
            Value::GeoPoint {
                lat: 23.8103,
                lng: 90.4125,
            },
            Value::Enum(7),
        ];

        for original in &values {
            let mut buf = Vec::new();
            original.encode(&mut buf);

            let (decoded, consumed) = Value::decode(&buf).unwrap();
            assert_eq!(consumed, buf.len(), "consumed mismatch for {original:?}");
            assert_eq!(
                original, &decoded,
                "roundtrip failed for {original:?} => {decoded:?}"
            );
        }
    }

    #[test]
    fn test_partial_cmp_values() {
        assert_eq!(
            Value::I64(10).partial_cmp_values(&Value::I64(20)),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::String("abc".into()).partial_cmp_values(&Value::String("abd".into())),
            Some(Ordering::Less)
        );
        assert_eq!(Value::Null.partial_cmp_values(&Value::I64(1)), None);
    }

    #[test]
    fn test_data_type_display() {
        assert_eq!(DataType::Bool.to_string(), "bool");
        assert_eq!(
            DataType::Decimal {
                precision: 10,
                scale: 2
            }
            .to_string(),
            "decimal(10,2)"
        );
        assert_eq!(
            DataType::Vector { dimensions: 1536 }.to_string(),
            "vector(1536)"
        );
    }

    #[test]
    fn test_value_equality_with_nan() {
        let nan1 = Value::F64(f64::NAN);
        let nan2 = Value::F64(f64::NAN);
        // NaN bits are equal, so our bit-based comparison says true.
        assert_eq!(nan1, nan2);
    }

    #[test]
    fn test_decode_empty_buffer() {
        assert!(Value::decode(&[]).is_err());
    }

    #[test]
    fn test_decode_unknown_tag() {
        assert!(Value::decode(&[0xFF]).is_err());
    }

    #[test]
    fn test_a_negative_decimal_keeps_its_sign_below_one() {
        assert_eq!(
            Value::Decimal {
                mantissa: -5,
                scale: 2
            }
            .to_string(),
            "-0.05"
        );
        assert_eq!(
            Value::Decimal {
                mantissa: -105,
                scale: 2
            }
            .to_string(),
            "-1.05"
        );
        assert_eq!(
            Value::Decimal {
                mantissa: 5,
                scale: 3
            }
            .to_string(),
            "0.005"
        );
    }

    #[test]
    fn test_a_decimal_of_any_scale_is_printable() {
        let expected = format!("0.{}5", "0".repeat(39));
        assert_eq!(
            Value::Decimal {
                mantissa: 5,
                scale: 40
            }
            .to_string(),
            expected
        );
    }

    #[test]
    fn test_an_instant_before_the_epoch_is_printable() {
        assert_eq!(
            Value::Timestamp(-1).to_string(),
            "1969-12-31T23:59:59.999999Z"
        );
        assert_eq!(
            Value::Timestamp(-1_500_000).to_string(),
            "1969-12-31T23:59:58.500000Z"
        );
    }

    #[test]
    fn test_a_date_before_the_epoch_is_printable_and_never_panics() {
        assert_eq!(Value::Date(-1).to_string(), "1969-12-31");
        assert!(
            Value::Date(i32::MIN)
                .to_string()
                .starts_with("INVALID_DATE(")
        );
    }
}
