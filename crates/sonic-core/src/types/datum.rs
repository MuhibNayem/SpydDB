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

use crate::types::bits::{BitString, MAX_BITS, packed_len};
use crate::types::network::{Cidr, Family, Inet, Macaddr, Network};
use crate::types::range::{RangeKind, RangeValue};
use crate::types::xml::Xml;

/// The deepest nesting of arrays that a stored value may have.
///
/// Arrays may hold arrays; the limit bounds the recursion of every encoder
/// and decoder that walks a value by its type, and a declaration deeper than
/// this is refused where it is written rather than at a later page read.
pub const MAX_ARRAY_DEPTH: usize = 8;

/// The deepest nesting of named composite values that a database may hold.
///
/// A named type is declared from the types that exist when it is created, so
/// the chain of definitions is acyclic. The limit bounds the recursion of
/// every encoder and decoder that walks a value by its type, and a declaration
/// deeper than this is refused where it is written rather than at a later
/// read.
pub const MAX_COMPOSITE_DEPTH: usize = 32;

/// One field of a named composite type.
///
/// The field carries its name and the type of its values, so a column of the
/// composite type is self-describing: it is stored, compared, and read back
/// without looking the named type up in the catalog again.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CompositeField {
    /// The name of the field.
    pub name: Arc<str>,
    /// The type of the values of the field.
    pub data_type: DataType,
}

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

    /// Universally unique identifier, sixteen bytes with no structure that the
    /// engine interprets.
    ///
    /// It is written and read as the canonical hyphenated lowercase text of RFC
    /// 9562, such as `550e8400-e29b-41d4-a716-446655440000`; see
    /// [`crate::types::uuid`]. Two values compare and sort by their bytes, which
    /// is also the order of the text, so an index over the column orders the
    /// values as the text does.
    Uuid,

    /// Semi-structured JSON document.
    Json,

    /// A map from text keys to text or NULL values.
    Hstore,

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

    /// Internet address of either family, with an optional network prefix.
    ///
    /// It is stored as its family, its four or sixteen bytes, and its prefix,
    /// and it prints as the canonical text of [`crate::types::network`]. Two
    /// values compare and sort by family, then by their bytes, then by their
    /// prefix, so an index over the column orders the values as comparison
    /// does.
    Inet,

    /// Internet network of either family: the bits beyond the prefix are zero.
    Cidr,

    /// 48-bit IEEE 802 MAC address, printed as six lowercase groups divided by
    /// colons.
    Macaddr,

    /// Fixed-length bit string of exactly `length` bits.
    Bit {
        /// The number of bits a value of the column has (1..=8388608).
        length: u32,
    },

    /// Variable-length bit string of at most `max_len` bits.
    VarBit {
        /// The largest number of bits a value may have. `None` means the
        /// engine maximum of [`crate::types::bits::MAX_BITS`].
        max_len: Option<u32>,
    },

    /// Well-formed XML document, held as text.
    ///
    /// A value is checked when it is written, so a stored document is one that
    /// XML allows; see [`crate::types::xml`]. It compares and keys as its
    /// text, like the text subtype it is.
    Xml,

    /// A span of values of one of the subtypes that a range is defined over.
    ///
    /// Four kinds are defined: `int4range`, `int8range`, `daterange`, and
    /// `tsrange`; see [`crate::types::range`]. A range is either empty or a
    /// lower and an upper bound, either of which may be unbounded, and a
    /// discrete range is canonicalized to `[lower, upper)` so that one span of
    /// values has one representation. Ranges order, hash, group, and key as
    /// their canonical form, so an index over a range column answers the same
    /// order that a comparison of two rows does.
    Range {
        /// What the bounds of a value of this type are values of.
        kind: RangeKind,
    },

    /// An array of values of `element`.
    ///
    /// An array has no fixed length: every value of the type holds a count of
    /// elements and, for each, either a value of `element` or a null. An array
    /// is written as `element[]` or `element[][]`, and its elements are read
    /// by a subscript that counts from 1.
    ///
    /// The element type is a type that has an order, because an array is
    /// compared element by element and a column of it can be a key. An array
    /// of arrays is allowed up to [`MAX_ARRAY_DEPTH`]; an array of documents,
    /// vectors, or points is refused when the type is declared; see
    /// [`DataType::is_array_element`].
    Array {
        /// The type of every element of a value of this type.
        element: Box<DataType>,
    },

    /// A value of a named composite type: a fixed list of named fields.
    ///
    /// The type is declared once, with `create type name as { field: type,
    /// ... }`, and a column that names it holds the fields in the order in
    /// which the declaration wrote them. The fields are part of this type, so
    /// a stored value carries everything a reader needs. Every field is
    /// nullable, a field may itself be a named composite, and two values of
    /// the same named type compare field by field.
    ///
    /// The definition is immutable: a type is created and dropped, never
    /// changed, and it cannot be dropped while a column or another type names
    /// it, so no stored value is ever read as a different type.
    Composite {
        /// The name that the type was declared with.
        name: Arc<str>,
        /// The fields of the type, in declaration order.
        fields: Arc<[CompositeField]>,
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
                | DataType::Uuid
                | DataType::GeoPoint
                | DataType::Macaddr
                | DataType::Bit { .. }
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
            DataType::GeoPoint | DataType::Uuid => Some(16),
            DataType::Decimal { .. } => Some(16), // i128
            // Six bytes of address, and a bit string is its length and its
            // packed bits.
            DataType::Macaddr => Some(6),
            DataType::Bit { length } => Some(4 + packed_len(*length)),
            _ => None,
        }
    }

    /// Returns `true` if this type supports ordered comparison (< > <= >=).
    ///
    /// An array is orderable exactly when its elements are: two arrays compare
    /// element by element, a shorter array that is a prefix of a longer one
    /// sorts first, and a null element sorts after every value of the element
    /// type. The key of an array column orders it the same way.
    #[inline]
    pub fn is_orderable(&self) -> bool {
        match self {
            DataType::Array { element } => element.is_orderable(),
            // Two composites compare field by field, so a composite has an
            // order when every field has one.
            DataType::Composite { fields, .. } => {
                fields.iter().all(|field| field.data_type.is_orderable())
            }
            DataType::Json | DataType::Vector { .. } | DataType::GeoPolygon => false,
            _ => true,
        }
    }

    /// Returns `true` if this type can be used in a B+ tree index.
    #[inline]
    pub fn is_indexable(&self) -> bool {
        match self {
            // An array has a key of its own, built from the keys of its
            // elements, so it is indexable whatever the element type is.
            DataType::Array { element } => element.is_orderable(),
            // A composite keys as its fields, so it is indexable when every
            // field is.
            DataType::Composite { fields, .. } => {
                fields.iter().all(|field| field.data_type.is_indexable())
            }
            _ => self.is_orderable() && !matches!(self, DataType::Text | DataType::Bytes),
        }
    }

    /// The element type of an array, or `None` for any other type.
    #[inline]
    pub fn array_element(&self) -> Option<&DataType> {
        match self {
            DataType::Array { element } => Some(element),
            _ => None,
        }
    }

    /// The fields of a named composite type, or `None` for any other type.
    #[inline]
    pub fn composite_fields(&self) -> Option<&[CompositeField]> {
        match self {
            DataType::Composite { fields, .. } => Some(fields),
            _ => None,
        }
    }

    /// The name of a named composite type, or `None` for any other type.
    #[inline]
    pub fn composite_name(&self) -> Option<&str> {
        match self {
            DataType::Composite { name, .. } => Some(name),
            _ => None,
        }
    }

    /// Whether a value of this type may be an element of an array.
    ///
    /// The element type has an order of its own, which is the same rule that
    /// a primary key column follows: an array is compared and keyed element
    /// by element, so an element without an order would leave the array
    /// without one. Arrays may hold arrays, up to [`MAX_ARRAY_DEPTH`].
    #[inline]
    pub fn is_array_element(&self) -> bool {
        self.is_orderable() && !matches!(self, DataType::GeoPoint)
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
            DataType::Uuid => write!(f, "uuid"),
            DataType::Json => write!(f, "json"),
            DataType::Hstore => write!(f, "hstore"),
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
            DataType::Inet => write!(f, "inet"),
            DataType::Cidr => write!(f, "cidr"),
            DataType::Macaddr => write!(f, "macaddr"),
            DataType::Bit { length } => write!(f, "bit({length})"),
            DataType::VarBit {
                max_len: Some(max_len),
            } => write!(f, "varbit({max_len})"),
            DataType::VarBit { max_len: None } => write!(f, "varbit"),
            DataType::Xml => write!(f, "xml"),
            DataType::Range { kind } => write!(f, "{}", kind.name()),
            DataType::Array { element } => write!(f, "{element}[]"),
            // A composite is named by its type, the way a column and an error
            // message name it; its fields are part of the definition, not of
            // the way the type is written.
            DataType::Composite { name, .. } => write!(f, "{name}"),
        }
    }
}

/// The value of a named composite type: its name and its fields, in order.
///
/// The names are part of the value so that a document, a log line, and a
/// protocol message can describe it without the catalog. Every field is
/// either a value of the field type or a null.
#[derive(Clone, Serialize, Deserialize)]
pub struct CompositeValue {
    /// The name of the type that the value belongs to.
    pub name: Arc<str>,
    /// The values of the fields, in the order of the type definition.
    pub fields: Vec<(Arc<str>, Value)>,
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

    /// Universally unique identifier, sixteen bytes.
    ///
    /// The bytes are the value. It prints as the canonical hyphenated lowercase
    /// text of [`crate::types::uuid::format`] and is written and read as that
    /// text; two values compare and sort byte by byte.
    #[serde(with = "crate::types::uuid::serde_bytes")]
    Uuid([u8; 16]),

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

    /// Internet address, four or sixteen bytes with a prefix.
    Inet(Inet),

    /// Internet network, whose bits beyond the prefix are zero.
    Cidr(Cidr),

    /// 48-bit IEEE 802 MAC address.
    Macaddr(Macaddr),

    /// Bit string, packed most significant bit first.
    Bit(BitString),

    /// Well-formed XML document.
    Xml(Xml),

    /// A span of values of a range type: a lower and an upper bound, either
    /// of which may be absent, or an empty range.
    ///
    /// The value is canonical, so two ranges that hold the same values are
    /// equal and hash alike; see [`crate::types::range`]. It is shared, like
    /// the other compound values, so that reading a row and filtering it costs
    /// no copy.
    Range(Arc<RangeValue>),

    /// One level of values of one type, in order.
    ///
    /// Every element is either a value of the element type of the column or a
    /// null, and a subscript reads an element by a number that counts from 1.
    /// The array is shared, like the other bulk payloads, so that reading a
    /// row and filtering it costs no copy.
    Array(Arc<[Value]>),

    /// A value of a named composite type, with its field names.
    Composite(Arc<CompositeValue>),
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
            Value::Uuid(bytes) => f
                .debug_tuple("Uuid")
                .field(&crate::types::uuid::format(bytes))
                .finish(),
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
            // An address, a network, and a MAC address identify a host rather
            // than describe a person, so they stay readable; a document is
            // redacted like the text it is.
            Value::Inet(value) => f.debug_tuple("Inet").field(&value.text()).finish(),
            Value::Cidr(value) => f.debug_tuple("Cidr").field(&value.text()).finish(),
            Value::Macaddr(value) => f.debug_tuple("Macaddr").field(&value.text()).finish(),
            Value::Bit(value) => f.debug_tuple("Bit").field(value).finish(),
            Value::Xml(value) => f
                .debug_tuple("Xml")
                .field(&Redacted(value.as_str().len()))
                .finish(),
            // A range is a span of numbers or instants, and its text is how a
            // person and a client describe it, so it stays readable.
            Value::Range(value) => f.debug_tuple("Range").field(&value.to_string()).finish(),
            // The elements are user data, so only their number is printed.
            Value::Array(items) => f
                .debug_tuple("Array")
                .field(&RedactedElements(items.len()))
                .finish(),
            // The field names describe the shape of a row, not the person it
            // belongs to, so the type name stays; the values do not.
            Value::Composite(value) => f
                .debug_struct("Composite")
                .field("name", &value.name)
                .field("fields", &RedactedElements(value.fields.len()))
                .finish(),
        }
    }
}

/// Stands in for the elements of an array in the `Debug` output of a value.
struct RedactedElements(usize);

impl fmt::Debug for RedactedElements {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} elements redacted>", self.0)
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
            Value::Uuid(_) => DataType::Uuid,
            Value::Json(_) => DataType::Json,
            Value::Vector(v) => DataType::Vector {
                dimensions: v.len() as u32,
            },
            Value::GeoPoint { .. } => DataType::GeoPoint,
            Value::Enum(_) => DataType::Enum {
                variants: Vec::new(),
            },
            Value::Inet(_) => DataType::Inet,
            Value::Cidr(_) => DataType::Cidr,
            Value::Macaddr(_) => DataType::Macaddr,
            Value::Bit(bits) => DataType::Bit { length: bits.len() },
            Value::Xml(_) => DataType::Xml,
            Value::Range(range) => DataType::Range { kind: range.kind() },
            // A value does not carry the type of its column, so the element
            // type is the one of the first element that is not null. An array
            // of nothing but nulls has no element to name, and reports `bool`
            // for the same reason a bare null does.
            Value::Array(items) => DataType::Array {
                element: Box::new(
                    items
                        .iter()
                        .find(|item| !item.is_null())
                        .map_or(DataType::Bool, Value::data_type),
                ),
            },
            // Like an array, a value does not carry the declared type of its
            // column, so each field reports the type of its first non-null
            // value. A composite that holds only nulls therefore describes
            // its fields as `bool`, the same way a bare null does; the type of
            // a field comes from the catalog, not from the value.
            Value::Composite(value) => DataType::Composite {
                name: Arc::clone(&value.name),
                fields: value
                    .fields
                    .iter()
                    .map(|(name, item)| CompositeField {
                        name: Arc::clone(name),
                        data_type: item.data_type(),
                    })
                    .collect::<Vec<_>>()
                    .into(),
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
            Value::Uuid(bytes) => {
                buf.push(0x16);
                buf.extend_from_slice(bytes);
            }
            Value::Inet(value) => {
                buf.push(0x17);
                encode_network(buf, &value.network());
            }
            Value::Cidr(value) => {
                buf.push(0x18);
                encode_network(buf, &value.network());
            }
            Value::Macaddr(value) => {
                buf.push(0x19);
                buf.extend_from_slice(value.bytes());
            }
            Value::Bit(value) => {
                buf.push(0x1A);
                buf.extend_from_slice(&value.len().to_le_bytes());
                buf.extend_from_slice(value.bytes());
            }
            Value::Xml(value) => {
                buf.push(0x1B);
                let bytes = value.as_str().as_bytes();
                buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(bytes);
            }
            // A range is its kind, then either a marker for an empty range or
            // the markers and values of its two bounds. A bound that is not
            // there is a marker rather than a value, so no byte that could be
            // a bound is ever mistaken for one.
            Value::Range(range) => {
                buf.push(0x1E);
                buf.push(range.kind().tag());
                if range.is_empty() {
                    buf.push(0x00);
                } else {
                    buf.push(0x01);
                    for bound in [range.lower(), range.upper()] {
                        match bound {
                            None => buf.push(0x00),
                            Some(bound) => {
                                buf.push(0x01);
                                buf.extend_from_slice(&bound.value.to_le_bytes());
                                buf.push(u8::from(bound.inclusive));
                            }
                        }
                    }
                }
            }
            Value::Array(items) => {
                buf.push(0x1C);
                buf.extend_from_slice(&(items.len() as u32).to_le_bytes());
                for item in items.iter() {
                    match item {
                        // A null element has no bytes of its own, so it takes
                        // a marker rather than the encoding of the null value.
                        Value::Null => buf.push(0x00),
                        other => {
                            buf.push(0x01);
                            other.encode(buf);
                        }
                    }
                }
            }
            // A composite is its type name and its fields, each with its name
            // and its value. The names make the encoding self-describing, so
            // a value read back from a log or a spill is complete without the
            // catalog.
            Value::Composite(value) => {
                buf.push(0x1D);
                let name = value.name.as_bytes();
                buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
                buf.extend_from_slice(name);
                buf.extend_from_slice(&(value.fields.len() as u32).to_le_bytes());
                for (field, item) in &value.fields {
                    let field = field.as_bytes();
                    buf.extend_from_slice(&(field.len() as u32).to_le_bytes());
                    buf.extend_from_slice(field);
                    item.encode(buf);
                }
            }
        }
    }

    /// Decode a value from a byte slice produced by [`Value::encode`].
    ///
    /// Returns the decoded value and the number of bytes consumed.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), crate::SonicError> {
        Self::decode_at(buf, 0, 0)
    }

    /// Decode one value, `array_depth` arrays and `composite_depth`
    /// composites deep.
    ///
    /// An array is written once, so a stored value cannot nest one inside
    /// another; a buffer that does is damage, and is refused before the
    /// decoder recurses into it. A composite may hold composites up to
    /// [`MAX_COMPOSITE_DEPTH`], which bounds the recursion on a buffer that a
    /// crafted page wrote.
    fn decode_at(
        buf: &[u8],
        array_depth: usize,
        composite_depth: usize,
    ) -> Result<(Self, usize), crate::SonicError> {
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
            0x16 => {
                // Sixteen bytes or nothing: a UUID with fewer bytes is a
                // damaged value, not a value to be padded or guessed at.
                ensure_len(rest, 16)?;
                Ok((
                    Value::Uuid(rest[..16].try_into().expect("sixteen bytes")),
                    17,
                ))
            }
            0x17 | 0x18 => {
                let (network, consumed) = decode_network(rest)?;
                let value = if tag == 0x17 {
                    Value::Inet(Inet::from_network(network))
                } else {
                    Value::Cidr(Cidr::from_network(network).ok_or_else(|| {
                        crate::SonicError::Corruption(
                            "a cidr value has a bit set beyond its prefix".into(),
                        )
                    })?)
                };
                Ok((value, 1 + consumed))
            }
            0x19 => {
                ensure_len(rest, 6)?;
                Ok((
                    Value::Macaddr(Macaddr::from_bytes(
                        rest[..6].try_into().expect("six bytes"),
                    )),
                    7,
                ))
            }
            0x1A => {
                ensure_len(rest, 4)?;
                let len = u32::from_le_bytes(rest[..4].try_into().expect("four bytes"));
                if len > MAX_BITS {
                    return Err(crate::SonicError::Corruption(format!(
                        "a bit string of {len} bits is longer than the {MAX_BITS} that a value may hold"
                    )));
                }
                let byte_len = packed_len(len);
                ensure_len(&rest[4..], byte_len)?;
                let bits = BitString::from_packed(rest[4..4 + byte_len].to_vec(), len).ok_or_else(
                    || {
                        crate::SonicError::Corruption(
                            "a bit string has a bit set beyond its length".into(),
                        )
                    },
                )?;
                Ok((Value::Bit(bits), 1 + 4 + byte_len))
            }
            0x1B => {
                ensure_len(rest, 4)?;
                let len = u32::from_le_bytes(rest[..4].try_into().expect("four bytes")) as usize;
                ensure_len(&rest[4..], len)?;
                let text = std::str::from_utf8(&rest[4..4 + len])
                    .map_err(|e| crate::SonicError::Corruption(format!("invalid UTF-8: {e}")))?;
                let document = Xml::parse(text).map_err(|e| {
                    crate::SonicError::Corruption(format!(
                        "a stored xml value is not well formed: {e}"
                    ))
                })?;
                Ok((Value::Xml(document), 1 + 4 + len))
            }
            0x1E => {
                ensure_len(rest, 2)?;
                let kind = RangeKind::from_tag(rest[0]).ok_or_else(|| {
                    crate::SonicError::Corruption(format!(
                        "a stored range names the unknown kind {}",
                        rest[0]
                    ))
                })?;
                let mut offset = 1;
                let marker = rest[offset];
                offset += 1;
                let range = match marker {
                    0x00 => RangeValue::empty(kind),
                    0x01 => {
                        let mut bounds = [None, None];
                        for slot in &mut bounds {
                            match rest.get(offset) {
                                Some(0x00) => offset += 1,
                                Some(0x01) => {
                                    offset += 1;
                                    ensure_len(&rest[offset..], 17)?;
                                    let value = i128::from_le_bytes(
                                        rest[offset..offset + 16]
                                            .try_into()
                                            .expect("sixteen bytes"),
                                    );
                                    let inclusive = rest[offset + 16] != 0;
                                    offset += 17;
                                    *slot =
                                        Some(crate::types::range::RangeBound { value, inclusive });
                                }
                                Some(other) => {
                                    return Err(crate::SonicError::Corruption(format!(
                                        "a stored range has the bound marker 0x{other:02X}"
                                    )));
                                }
                                None => {
                                    return Err(crate::SonicError::Corruption(
                                        "a stored range ends inside its bounds".into(),
                                    ));
                                }
                            }
                        }
                        RangeValue::new(kind, bounds[0], bounds[1]).map_err(|error| {
                            crate::SonicError::Corruption(format!(
                                "a stored range is not valid: {error}"
                            ))
                        })?
                    }
                    other => {
                        return Err(crate::SonicError::Corruption(format!(
                            "a stored range has the marker 0x{other:02X}"
                        )));
                    }
                };
                Ok((Value::Range(Arc::new(range)), 1 + offset))
            }
            0x1C => {
                if array_depth >= MAX_ARRAY_DEPTH {
                    return Err(crate::SonicError::Corruption(format!(
                        "an array nests deeper than the {MAX_ARRAY_DEPTH} levels that a value may \
                         hold"
                    )));
                }
                ensure_len(rest, 4)?;
                let count = u32::from_le_bytes(rest[..4].try_into().expect("four bytes")) as usize;
                // Every element takes at least its marker, so a count larger
                // than the bytes that are left is damage, not a large array.
                if count > rest.len() - 4 {
                    return Err(crate::SonicError::Corruption(
                        "an array declares more elements than its bytes hold".into(),
                    ));
                }
                let mut items = Vec::with_capacity(count.min(1024));
                let mut offset = 4;
                for _ in 0..count {
                    let (item, used) = match rest.get(offset) {
                        Some(0x00) => (Value::Null, 1),
                        Some(0x01) => {
                            let (item, used) = Self::decode_at(
                                &rest[offset + 1..],
                                array_depth + 1,
                                composite_depth,
                            )?;
                            (item, 1 + used)
                        }
                        Some(marker) => {
                            return Err(crate::SonicError::Corruption(format!(
                                "an array element has the marker 0x{marker:02X}"
                            )));
                        }
                        None => {
                            return Err(crate::SonicError::Corruption(
                                "an array ends inside its elements".into(),
                            ));
                        }
                    };
                    offset += used;
                    items.push(item);
                }
                Ok((Value::Array(items.into()), 1 + offset))
            }
            0x1D => {
                if composite_depth >= MAX_COMPOSITE_DEPTH {
                    return Err(crate::SonicError::Corruption(format!(
                        "a composite nests deeper than the {MAX_COMPOSITE_DEPTH} levels that a \
                         value may hold"
                    )));
                }
                ensure_len(rest, 4)?;
                let name_len =
                    u32::from_le_bytes(rest[..4].try_into().expect("four bytes")) as usize;
                ensure_len(&rest[4..], name_len)?;
                let name: Arc<str> = std::str::from_utf8(&rest[4..4 + name_len])
                    .map_err(|e| {
                        crate::SonicError::Corruption(format!(
                            "the name of a composite is not UTF-8: {e}"
                        ))
                    })?
                    .into();
                let mut offset = 4 + name_len;
                ensure_len(&rest[offset..], 4)?;
                let count =
                    u32::from_le_bytes(rest[offset..offset + 4].try_into().expect("four bytes"))
                        as usize;
                offset += 4;
                // Every field takes at least its four-byte name length and
                // one byte of value, so a count larger than the bytes that
                // are left is damage, not a large composite.
                if count > (rest.len() - offset) / 5 {
                    return Err(crate::SonicError::Corruption(
                        "a composite declares more fields than its bytes hold".into(),
                    ));
                }
                let mut fields = Vec::with_capacity(count.min(64));
                for _ in 0..count {
                    ensure_len(&rest[offset..], 4)?;
                    let field_len = u32::from_le_bytes(
                        rest[offset..offset + 4].try_into().expect("four bytes"),
                    ) as usize;
                    offset += 4;
                    ensure_len(&rest[offset..], field_len)?;
                    let field: Arc<str> = std::str::from_utf8(&rest[offset..offset + field_len])
                        .map_err(|e| {
                            crate::SonicError::Corruption(format!(
                                "the name of a composite field is not UTF-8: {e}"
                            ))
                        })?
                        .into();
                    offset += field_len;
                    if fields
                        .iter()
                        .any(|(existing, _): &(Arc<str>, Value)| existing == &field)
                    {
                        return Err(crate::SonicError::Corruption(format!(
                            "the composite `{name}` names the field `{field}` twice"
                        )));
                    }
                    let (value, used) =
                        Self::decode_at(&rest[offset..], array_depth, composite_depth + 1)?;
                    offset += used;
                    fields.push((field, value));
                }
                Ok((
                    Value::Composite(Arc::new(CompositeValue { name, fields })),
                    1 + offset,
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
            (Value::Uuid(a), Value::Uuid(b)) => a.partial_cmp(b),
            (Value::Enum(a), Value::Enum(b)) => a.partial_cmp(b),
            (Value::Inet(a), Value::Inet(b)) => a.partial_cmp(b),
            (Value::Cidr(a), Value::Cidr(b)) => a.partial_cmp(b),
            (Value::Macaddr(a), Value::Macaddr(b)) => a.partial_cmp(b),
            (Value::Bit(a), Value::Bit(b)) => a.partial_cmp(b),
            (Value::Xml(a), Value::Xml(b)) => a.as_str().partial_cmp(b.as_str()),
            (Value::Range(a), Value::Range(b)) => a.compare(b),
            (Value::GeoPoint { lat: la, lng: lo }, Value::GeoPoint { lat: lb, lng: lob }) => {
                la.partial_cmp(lb).and_then(|o| {
                    if o == Ordering::Equal {
                        lo.partial_cmp(lob)
                    } else {
                        Some(o)
                    }
                })
            }
            // Two arrays compare element by element. A null element is
            // greater than every value of the element type and equal to
            // another null element, and an array that is a prefix of another
            // sorts before it. This is the order of the array key, so that a
            // range scan and a row-by-row comparison agree.
            (Value::Array(a), Value::Array(b)) => {
                for (x, y) in a.iter().zip(b.iter()) {
                    let order = match (x, y) {
                        (Value::Null, Value::Null) => Ordering::Equal,
                        (Value::Null, _) => Ordering::Greater,
                        (_, Value::Null) => Ordering::Less,
                        (x, y) => x.partial_cmp_values(y)?,
                    };
                    if order != Ordering::Equal {
                        return Some(order);
                    }
                }
                Some(a.len().cmp(&b.len()))
            }
            // Two composites compare field by field, in the order of the
            // declaration, and only when they belong to the same named type.
            // A null field sorts before every value of its field type, which
            // is the order of a composite key.
            (Value::Composite(a), Value::Composite(b)) => {
                if a.name != b.name || a.fields.len() != b.fields.len() {
                    return None;
                }
                for ((name, x), (other, y)) in a.fields.iter().zip(b.fields.iter()) {
                    if name != other {
                        return None;
                    }
                    let order = match (x, y) {
                        (Value::Null, Value::Null) => Ordering::Equal,
                        (Value::Null, _) => Ordering::Less,
                        (_, Value::Null) => Ordering::Greater,
                        (x, y) => x.partial_cmp_values(y)?,
                    };
                    if order != Ordering::Equal {
                        return Some(order);
                    }
                }
                Some(Ordering::Equal)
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
            (Value::Uuid(a), Value::Uuid(b)) => a == b,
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
            (Value::Inet(a), Value::Inet(b)) => a == b,
            (Value::Cidr(a), Value::Cidr(b)) => a == b,
            (Value::Macaddr(a), Value::Macaddr(b)) => a == b,
            (Value::Bit(a), Value::Bit(b)) => a == b,
            (Value::Xml(a), Value::Xml(b)) => a == b,
            (Value::Range(a), Value::Range(b)) => a == b,
            (Value::Array(a), Value::Array(b)) => a == b,
            (Value::Composite(a), Value::Composite(b)) => {
                a.name == b.name
                    && a.fields.len() == b.fields.len()
                    && a.fields
                        .iter()
                        .zip(b.fields.iter())
                        .all(|((name, x), (other, y))| name == other && x == y)
            }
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
            Value::Uuid(v) => v.hash(state),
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
            Value::Inet(v) => v.hash(state),
            Value::Cidr(v) => v.hash(state),
            Value::Macaddr(v) => v.hash(state),
            Value::Bit(v) => v.hash(state),
            Value::Xml(v) => v.hash(state),
            Value::Range(v) => v.hash(state),
            Value::Array(items) => {
                items.len().hash(state);
                for item in items.iter() {
                    item.hash(state);
                }
            }
            Value::Composite(value) => {
                value.name.hash(state);
                value.fields.len().hash(state);
                for (name, item) in &value.fields {
                    name.hash(state);
                    item.hash(state);
                }
            }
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
            Value::Uuid(bytes) => write!(f, "{}", crate::types::uuid::format(bytes)),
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
            Value::Inet(value) => write!(f, "{value}"),
            Value::Cidr(value) => write!(f, "{value}"),
            Value::Macaddr(value) => write!(f, "{value}"),
            Value::Bit(value) => write!(f, "{value}"),
            Value::Xml(value) => write!(f, "{value}"),
            Value::Range(value) => write!(f, "{value}"),
            Value::Array(items) => {
                write!(f, "[")?;
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, "]")
            }
            // A composite prints its field names with their values, so the
            // text of a value says which field each value belongs to.
            Value::Composite(value) => {
                write!(f, "{{")?;
                for (index, (name, item)) in value.fields.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{name}: {item}")?;
                }
                write!(f, "}}")
            }
        }
    }
}

/// Write a network as its family, its address, and its prefix.
fn encode_network(buf: &mut Vec<u8>, network: &Network) {
    buf.push(network.family().tag());
    buf.extend_from_slice(network.address());
    buf.push(network.prefix());
}

/// Read the network at the front of `buf`, and the number of bytes it took.
fn decode_network(buf: &[u8]) -> Result<(Network, usize), crate::SonicError> {
    let (&tag, rest) = buf
        .split_first()
        .ok_or_else(|| crate::SonicError::Corruption("a network value is truncated".into()))?;
    let family = Family::from_tag(tag).ok_or_else(|| {
        crate::SonicError::Corruption(format!("a network value names the unknown family {tag}"))
    })?;
    ensure_len(rest, family.bytes() + 1)?;
    let address = &rest[..family.bytes()];
    let prefix = rest[family.bytes()];
    let network = Network::new(family, address, prefix).ok_or_else(|| {
        crate::SonicError::Corruption(format!(
            "a network value has the prefix {prefix}, which is not one of {} bits",
            family.bits()
        ))
    })?;
    Ok((network, 2 + family.bytes()))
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
            Value::Uuid([
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00,
            ]),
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
    fn a_uuid_prints_as_canonical_text_and_orders_by_its_bytes() {
        let low = Value::Uuid([0u8; 16]);
        let mut higher = [0u8; 16];
        higher[15] = 1;
        let high = Value::Uuid(higher);
        assert_eq!(low.to_string(), "00000000-0000-0000-0000-000000000000");
        assert_eq!(high.to_string(), "00000000-0000-0000-0000-000000000001");
        assert_eq!(
            format!("{low:?}"),
            "Uuid(\"00000000-0000-0000-0000-000000000000\")"
        );
        assert_eq!(low.data_type(), DataType::Uuid);
        assert_eq!(DataType::Uuid.to_string(), "uuid");
        assert_eq!(DataType::Uuid.fixed_size(), Some(16));
        assert!(DataType::Uuid.is_fixed_width());
        assert!(DataType::Uuid.is_orderable());
        assert!(DataType::Uuid.is_indexable());
        assert_eq!(low.partial_cmp_values(&high), Some(Ordering::Less));
        assert_eq!(high.partial_cmp_values(&low), Some(Ordering::Greater));
        assert_eq!(low.partial_cmp_values(&low), Some(Ordering::Equal));
        assert_ne!(low, high);
        assert_eq!(low, Value::Uuid([0u8; 16]));
        assert_eq!(low.partial_cmp_values(&Value::I64(0)), None);
    }

    #[test]
    fn a_truncated_uuid_is_refused() {
        let value = Value::Uuid([0xAB; 16]);
        let mut buf = Vec::new();
        value.encode(&mut buf);
        assert_eq!(buf.len(), 17);
        for length in 0..buf.len() {
            assert!(
                Value::decode(&buf[..length]).is_err(),
                "{length} bytes of a uuid were decoded"
            );
        }
        assert_eq!(Value::decode(&buf).unwrap(), (value, 17));
    }

    #[test]
    fn a_uuid_keeps_its_value_through_json() {
        let value = Value::Uuid([0x2Au8; 16]);
        let text = serde_json::to_string(&value).unwrap();
        assert_eq!(text, "{\"Uuid\":\"2a2a2a2a-2a2a-2a2a-2a2a-2a2a2a2a2a2a\"}");
        assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), value);
        assert!(serde_json::from_str::<Value>("{\"Uuid\":\"2a2a\"}").is_err());
        assert!(serde_json::from_str::<Value>("{\"Uuid\":\"zzzz\"}").is_err());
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
    fn a_date_before_the_epoch_is_printable_and_never_panics() {
        assert_eq!(Value::Date(-1).to_string(), "1969-12-31");
        assert!(
            Value::Date(i32::MIN)
                .to_string()
                .starts_with("INVALID_DATE(")
        );
    }

    fn scalar_samples() -> Vec<Value> {
        vec![
            Value::Inet(Inet::parse("192.168.0.1/24").expect("an address")),
            Value::Inet(Inet::parse("::1").expect("an address")),
            Value::Cidr(Cidr::parse("10.0.0.0/8").expect("a network")),
            Value::Macaddr(Macaddr::parse("08:00:2b:01:02:03").expect("a mac address")),
            Value::Bit(BitString::parse("1010").expect("bits")),
            Value::Bit(BitString::parse("").expect("bits")),
            Value::Xml(Xml::parse("<a x=\"1\">text</a>").expect("a document")),
        ]
    }

    #[test]
    fn the_scalar_types_encode_and_decode_unchanged() {
        for original in scalar_samples() {
            let mut buf = Vec::new();
            original.encode(&mut buf);
            let (decoded, consumed) = Value::decode(&buf).unwrap();
            assert_eq!(consumed, buf.len(), "consumed mismatch for {original:?}");
            assert_eq!(decoded, original, "{original:?} did not read back");
        }
    }

    #[test]
    fn a_truncated_scalar_value_is_refused() {
        for value in scalar_samples() {
            let mut buf = Vec::new();
            value.encode(&mut buf);
            for length in 0..buf.len() {
                assert!(
                    Value::decode(&buf[..length]).is_err(),
                    "{length} of {} bytes of {value:?} were decoded",
                    buf.len()
                );
            }
            assert!(Value::decode(&buf).is_ok());
        }
    }

    #[test]
    fn a_damaged_scalar_value_is_refused_and_never_panics() {
        for value in scalar_samples() {
            let mut buf = Vec::new();
            value.encode(&mut buf);
            for index in 0..buf.len() {
                for flip in [0x01u8, 0x80, 0xFF] {
                    let mut damaged = buf.clone();
                    damaged[index] ^= flip;
                    let _ = Value::decode(&damaged);
                }
            }
        }
    }

    #[test]
    fn the_scalar_types_print_as_their_canonical_text_and_order_by_their_bytes() {
        let low = Value::Inet(Inet::parse("10.0.0.1").expect("an address"));
        let high = Value::Inet(Inet::parse("10.0.0.2").expect("an address"));
        assert_eq!(low.to_string(), "10.0.0.1");
        assert_eq!(format!("{low:?}"), "Inet(\"10.0.0.1\")");
        assert_eq!(low.data_type(), DataType::Inet);
        assert_eq!(DataType::Inet.to_string(), "inet");
        assert!(!DataType::Inet.is_fixed_width());
        assert!(DataType::Inet.is_orderable());
        assert!(DataType::Inet.is_indexable());
        assert_eq!(low.partial_cmp_values(&high), Some(Ordering::Less));
        assert_eq!(high.partial_cmp_values(&low), Some(Ordering::Greater));
        assert_eq!(low.partial_cmp_values(&low), Some(Ordering::Equal));
        assert_eq!(low.partial_cmp_values(&Value::I64(0)), None);

        let cidr = Value::Cidr(Cidr::parse("10.0.0.0/8").expect("a network"));
        assert_eq!(cidr.to_string(), "10.0.0.0/8");
        assert_eq!(format!("{cidr:?}"), "Cidr(\"10.0.0.0/8\")");
        assert_eq!(cidr.data_type(), DataType::Cidr);
        assert_eq!(DataType::Cidr.to_string(), "cidr");

        let mac = Value::Macaddr(Macaddr::parse("08:00:2B:01:02:03").expect("a mac address"));
        assert_eq!(mac.to_string(), "08:00:2b:01:02:03");
        assert_eq!(mac.data_type(), DataType::Macaddr);
        assert_eq!(DataType::Macaddr.to_string(), "macaddr");
        assert_eq!(DataType::Macaddr.fixed_size(), Some(6));
        assert!(DataType::Macaddr.is_fixed_width());

        let bits = Value::Bit(BitString::parse("0110").expect("bits"));
        assert_eq!(bits.to_string(), "0110");
        assert_eq!(format!("{bits:?}"), "Bit(BitString(0110))");
        assert_eq!(bits.data_type(), DataType::Bit { length: 4 });
        assert_eq!(DataType::Bit { length: 4 }.to_string(), "bit(4)");
        assert_eq!(DataType::Bit { length: 4 }.fixed_size(), Some(5));
        assert_eq!(DataType::VarBit { max_len: None }.to_string(), "varbit");
        assert_eq!(
            DataType::VarBit { max_len: Some(8) }.to_string(),
            "varbit(8)"
        );
        assert!(BitString::parse("011").unwrap() < BitString::parse("0110").unwrap());

        let document = Value::Xml(Xml::parse("<a/>").expect("a document"));
        assert_eq!(document.to_string(), "<a/>");
        assert_eq!(format!("{document:?}"), "Xml(<4 bytes redacted>)");
        assert_eq!(document.data_type(), DataType::Xml);
        assert_eq!(DataType::Xml.to_string(), "xml");
        assert!(DataType::Xml.is_orderable());
        assert!(DataType::Xml.is_indexable());
    }

    #[test]
    fn the_scalar_types_keep_their_value_through_json() {
        for value in scalar_samples() {
            let text = serde_json::to_string(&value).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&text).unwrap(),
                value,
                "{text}"
            );
        }
        // A document that is not well formed cannot be read back as one.
        assert!(serde_json::from_str::<Value>("{\"Xml\":\"<a>\"}").is_err());
        assert!(serde_json::from_str::<Value>("{\"Inet\":\"1.2.3.4/33\"}").is_err());
        assert!(serde_json::from_str::<Value>("{\"Cidr\":\"1.2.3.4/8\"}").is_err());
        assert!(serde_json::from_str::<Value>("{\"Bit\":\"012\"}").is_err());
    }

    fn array_of(items: Vec<Value>) -> Value {
        Value::Array(items.into())
    }

    #[test]
    fn an_array_type_names_its_element_and_nests() {
        let numbers = DataType::Array {
            element: Box::new(DataType::I64),
        };
        assert_eq!(numbers.to_string(), "i64[]");
        assert_eq!(
            DataType::Array {
                element: Box::new(DataType::String { max_len: Some(8) })
            }
            .to_string(),
            "string(8)[]"
        );
        assert_eq!(
            DataType::Array {
                element: Box::new(DataType::Decimal {
                    precision: 10,
                    scale: 2
                })
            }
            .to_string(),
            "decimal(10,2)[]"
        );
        assert_eq!(numbers.array_element(), Some(&DataType::I64));
        assert_eq!(DataType::I64.array_element(), None);
        assert!(!numbers.is_fixed_width());
        assert_eq!(numbers.fixed_size(), None);
        assert!(numbers.is_orderable());
        assert!(numbers.is_indexable());
        // A type that has an order may be an element; a document, a vector,
        // or a point may not, and another array may.
        assert!(DataType::I64.is_array_element());
        assert!(DataType::Text.is_array_element());
        assert!(!DataType::Json.is_array_element());
        assert!(!DataType::Vector { dimensions: 3 }.is_array_element());
        assert!(!DataType::GeoPoint.is_array_element());
        assert!(numbers.is_array_element());
    }

    #[test]
    fn an_array_encodes_every_element_and_a_null_element() {
        let value = array_of(vec![
            Value::I64(1),
            Value::Null,
            Value::I64(3),
            Value::I64(-4),
        ]);
        let mut buf = Vec::new();
        value.encode(&mut buf);
        let (decoded, consumed) = Value::decode(&buf).unwrap();
        assert_eq!(consumed, buf.len());
        assert_eq!(decoded, value);
        // An empty array is a tag and a count of zero.
        let empty = array_of(Vec::new());
        let mut buf = Vec::new();
        empty.encode(&mut buf);
        assert_eq!(buf, [0x1C, 0, 0, 0, 0]);
        assert_eq!(Value::decode(&buf).unwrap(), (empty, 5));
    }

    #[test]
    fn an_array_prints_its_elements_and_its_debug_redacts_them() {
        let value = array_of(vec![Value::I64(1), Value::Null, Value::I64(3)]);
        assert_eq!(value.to_string(), "[1, NULL, 3]");
        assert_eq!(format!("{value:?}"), "Array(<3 elements redacted>)");
        assert_eq!(
            value.data_type(),
            DataType::Array {
                element: Box::new(DataType::I64)
            }
        );
        assert_eq!(
            array_of(vec![Value::Null]).data_type(),
            DataType::Array {
                element: Box::new(DataType::Bool)
            }
        );
    }

    #[test]
    fn arrays_compare_element_by_element_with_a_null_element_last() {
        let arrays = [
            array_of(vec![]),
            array_of(vec![Value::I64(1)]),
            array_of(vec![Value::I64(1), Value::I64(2)]),
            array_of(vec![Value::I64(1), Value::I64(3)]),
            // A null element sorts after every value of the element type.
            array_of(vec![Value::I64(1), Value::Null]),
            array_of(vec![Value::I64(2)]),
            array_of(vec![Value::Null]),
        ];
        for (index, a) in arrays.iter().enumerate() {
            for (other, b) in arrays.iter().enumerate() {
                assert_eq!(
                    a.partial_cmp_values(b),
                    Some(index.cmp(&other)),
                    "{a} vs {b}"
                );
            }
        }
        // A null array is not comparable with anything, and equality agrees
        // with the comparison.
        assert_eq!(Value::Null.partial_cmp_values(&arrays[1]), None);
        assert_eq!(
            array_of(vec![Value::I64(1), Value::Null]),
            array_of(vec![Value::I64(1), Value::Null])
        );
        assert_ne!(
            array_of(vec![Value::I64(1)]),
            array_of(vec![Value::I64(1), Value::I64(2)])
        );
        assert_ne!(array_of(vec![Value::Null]), array_of(vec![]));
    }

    #[test]
    fn arrays_hash_like_they_compare() {
        use std::collections::hash_map::DefaultHasher;
        let hash = |value: &Value| {
            let mut hasher = DefaultHasher::new();
            value.hash(&mut hasher);
            hasher.finish()
        };
        let a = array_of(vec![Value::I64(1), Value::Null]);
        let b = array_of(vec![Value::I64(1), Value::Null]);
        let c = array_of(vec![Value::Null, Value::I64(1)]);
        assert_eq!(hash(&a), hash(&b));
        assert_ne!(hash(&a), hash(&c));
        assert_ne!(hash(&a), hash(&array_of(vec![Value::I64(1)])));
    }

    #[test]
    fn a_stored_array_round_trips_nested_arrays_and_refuses_bad_markers() {
        let inner = array_of(vec![Value::I64(1)]);
        let nested = array_of(vec![inner.clone()]);
        let mut buf = Vec::new();
        nested.encode(&mut buf);
        assert_eq!(Value::decode(&buf).unwrap().0, nested);
        // A marker that is neither a null nor a value is damage.
        let mut damaged = Vec::new();
        array_of(vec![Value::I64(1)]).encode(&mut damaged);
        damaged[5] = 0x07;
        assert!(Value::decode(&damaged).is_err());
        // A count that no bytes can hold is damage rather than a huge array.
        let too_many = [0x1C, 0xFF, 0xFF, 0xFF, 0xFF, 0x00];
        assert!(Value::decode(&too_many).is_err());
    }

    #[test]
    fn an_array_of_scalars_reads_back_unchanged_and_refuses_a_truncation() {
        let value = array_of(vec![
            Value::Text("a\0b".into()),
            Value::Null,
            Value::Timestamp(1_700_000_000_000_000),
            Value::Uuid([7u8; 16]),
        ]);
        let mut buf = Vec::new();
        value.encode(&mut buf);
        for length in 0..buf.len() {
            assert!(Value::decode(&buf[..length]).is_err(), "{length}");
        }
        assert_eq!(Value::decode(&buf).unwrap(), (value, buf.len()));
        for index in 0..buf.len() {
            for flip in [0x01u8, 0x80, 0xFF] {
                let mut damaged = buf.clone();
                damaged[index] ^= flip;
                let _ = Value::decode(&damaged);
            }
        }
    }

    #[test]
    fn an_array_keeps_its_elements_through_json() {
        let value = array_of(vec![Value::I64(1), Value::Null, Value::I64(3)]);
        let text = serde_json::to_string(&value).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), value);
    }
}
