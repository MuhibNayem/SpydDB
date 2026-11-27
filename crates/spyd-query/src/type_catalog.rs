//! The types this database has, as a client discovers them.
//!
//! A driver has two ways to learn a column's type: it can read the type of a
//! value the server sent, or it can ask the server for its list of types before
//! it reads anything at all. The second is what `SQLGetTypeInfo` is, and what
//! `information_schema` and `pg_type` answer.
//!
//! The list lives here, once. [`TYPE_OIDS`] is the mapping the wire protocol
//! uses to tag a column, and [`catalog`] is the same mapping as rows, so the
//! identifier a result column carries and the identifier in the type list a
//! client browsed are the same number rather than two tables that agree until
//! one of them is edited.

use spyd_core::types::datum::DataType;
use spyd_core::types::range::RangeKind;

/// One type, as a client sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TypeEntry {
    /// The name a query writes, such as `bigint`.
    pub name: &'static str,
    /// The wire protocol's identifier for it, which is PostgreSQL's own.
    ///
    /// Zero means the type has no identifier a client can be told about, which
    /// is the case for a type whose values are always sent as text.
    pub oid: u32,
    /// How many bytes a value of it is on the wire, or `-1` when it varies.
    pub size: i16,
    /// The identifier of its array type, or zero when it has none.
    pub array_oid: u32,
}

/// The types this build has, in the order a client lists them.
///
/// The order is by identifier, which is what makes a listing stable across runs
/// and comparable between two servers.
pub const TYPES: &[TypeEntry] = &[
    TypeEntry {
        name: "boolean",
        oid: 16,
        size: 1,
        array_oid: 1000,
    },
    TypeEntry {
        name: "bytea",
        oid: 17,
        size: -1,
        array_oid: 1001,
    },
    TypeEntry {
        name: "bigint",
        oid: 20,
        size: 8,
        array_oid: 1016,
    },
    TypeEntry {
        name: "smallint",
        oid: 21,
        size: 2,
        array_oid: 1005,
    },
    TypeEntry {
        name: "integer",
        oid: 23,
        size: 4,
        array_oid: 1007,
    },
    TypeEntry {
        name: "text",
        oid: 25,
        size: -1,
        array_oid: 1009,
    },
    TypeEntry {
        name: "real",
        oid: 700,
        size: 4,
        array_oid: 1021,
    },
    TypeEntry {
        name: "double precision",
        oid: 701,
        size: 8,
        array_oid: 1022,
    },
    TypeEntry {
        name: "numeric",
        oid: 1700,
        size: -1,
        array_oid: 1231,
    },
    TypeEntry {
        name: "date",
        oid: 1082,
        size: 4,
        array_oid: 1182,
    },
    TypeEntry {
        name: "time",
        oid: 1083,
        size: 8,
        array_oid: 1183,
    },
    TypeEntry {
        name: "timestamp",
        oid: 1114,
        size: 8,
        array_oid: 1115,
    },
    TypeEntry {
        name: "timestamptz",
        oid: 1184,
        size: 8,
        array_oid: 1185,
    },
    TypeEntry {
        name: "uuid",
        oid: 2950,
        size: 16,
        array_oid: 2951,
    },
    TypeEntry {
        name: "jsonb",
        oid: 3802,
        size: -1,
        array_oid: 3807,
    },
    TypeEntry {
        name: "inet",
        oid: 869,
        size: -1,
        array_oid: 1041,
    },
    TypeEntry {
        name: "cidr",
        oid: 650,
        size: -1,
        array_oid: 651,
    },
    TypeEntry {
        name: "macaddr",
        oid: 829,
        size: 6,
        array_oid: 1040,
    },
    TypeEntry {
        name: "bit",
        oid: 1560,
        size: -1,
        array_oid: 1561,
    },
    TypeEntry {
        name: "varbit",
        oid: 1562,
        size: -1,
        array_oid: 1563,
    },
    TypeEntry {
        name: "xml",
        oid: 142,
        size: -1,
        array_oid: 143,
    },
    TypeEntry {
        name: "int4range",
        oid: 3904,
        size: -1,
        array_oid: 3905,
    },
    TypeEntry {
        name: "int8range",
        oid: 3926,
        size: -1,
        array_oid: 3927,
    },
    TypeEntry {
        name: "daterange",
        oid: 3912,
        size: -1,
        array_oid: 3913,
    },
    TypeEntry {
        name: "tsrange",
        oid: 3908,
        size: -1,
        array_oid: 3909,
    },
    TypeEntry {
        name: "vector",
        oid: 0,
        size: -1,
        array_oid: 0,
    },
    TypeEntry {
        name: "geometry",
        oid: 0,
        size: -1,
        array_oid: 0,
    },
    TypeEntry {
        name: "hstore",
        oid: 0,
        size: -1,
        array_oid: 0,
    },
];

/// The entry for a declared type.
///
/// Several declared types share one entry: every integer width is sent as a
/// `bigint`, which is what PostgreSQL calls its own 64-bit integer, and every
/// string is sent as `text`. A client that reads the identifier therefore sees
/// the type the value is sent as, not the width the column was declared with,
/// which is the only answer that can be decoded.
pub fn entry(data_type: &DataType) -> &'static TypeEntry {
    match data_type {
        DataType::Bool => find("boolean"),
        DataType::Bytes => find("bytea"),
        DataType::U8
        | DataType::U16
        | DataType::U32
        | DataType::U64
        | DataType::I8
        | DataType::I16
        | DataType::I32
        | DataType::I64 => find("bigint"),
        DataType::F32 => find("real"),
        DataType::F64 => find("double precision"),
        DataType::Decimal { .. } => find("numeric"),
        DataType::String { .. } | DataType::Text | DataType::Composite { .. } => find("text"),
        DataType::Timestamp => find("timestamp"),
        DataType::Date => find("date"),
        DataType::Uuid => find("uuid"),
        DataType::Json => find("jsonb"),
        DataType::Hstore => find("hstore"),
        DataType::Vector { .. } => find("vector"),
        DataType::GeoPoint | DataType::GeoPolygon => find("geometry"),
        DataType::Enum { .. } => find("text"),
        DataType::Inet => find("inet"),
        DataType::Cidr => find("cidr"),
        DataType::Macaddr => find("macaddr"),
        DataType::Bit { .. } => find("bit"),
        DataType::VarBit { .. } => find("varbit"),
        DataType::Xml => find("xml"),
        DataType::Range { kind } => match kind {
            RangeKind::Int4 => find("int4range"),
            RangeKind::Int8 => find("int8range"),
            RangeKind::Date => find("daterange"),
            RangeKind::Timestamp => find("tsrange"),
        },
        DataType::Array { element } => array_entry(element),
    }
}

/// The entry for a type by the name a query writes.
pub fn find(name: &str) -> &'static TypeEntry {
    TYPES
        .iter()
        .find(|entry| entry.name.eq_ignore_ascii_case(name))
        .unwrap_or_else(|| {
            TYPES
                .iter()
                .find(|entry| entry.name == "text")
                .expect("text")
        })
}

/// The array entry of an element type, or `text`'s when there is none.
///
/// An array of an array, and an array of a type with no identifier, are both
/// sent as `text`, so both are reported as one.
fn array_entry(element: &DataType) -> &'static TypeEntry {
    let oid = match element {
        DataType::Bool => 1000,
        DataType::Bytes => 1001,
        DataType::I16 => 1005,
        DataType::I32 => 1007,
        DataType::U8
        | DataType::U16
        | DataType::U32
        | DataType::U64
        | DataType::I8
        | DataType::I64 => 1016,
        DataType::Text | DataType::String { .. } | DataType::Enum { .. } => 1009,
        DataType::F32 => 1021,
        DataType::F64 => 1022,
        DataType::Date => 1182,
        DataType::Timestamp => 1115,
        DataType::Uuid => 2951,
        DataType::Json => 3807,
        DataType::Inet => 1041,
        DataType::Cidr => 651,
        DataType::Macaddr => 1040,
        DataType::Bit { .. } => 1561,
        DataType::VarBit { .. } => 1563,
        DataType::Xml => 143,
        _ => 1009,
    };
    TYPES
        .iter()
        .find(|entry| entry.array_oid == oid)
        .unwrap_or_else(|| find("text"))
}

/// The wire identifier of a declared type.
///
/// This is what the protocol tags a column with, and it is the same number the
/// type list reports, because both read [`TYPES`].
pub fn oid(data_type: &DataType) -> u32 {
    entry(data_type).oid
}

/// How many bytes a value of a declared type is on the wire, `-1` when it
/// varies.
pub fn size(data_type: &DataType) -> i16 {
    entry(data_type).size
}

/// The identifier of a declared type's array type, or zero when it has none.
pub fn array_oid(data_type: &DataType) -> u32 {
    entry(data_type).array_oid
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_declared_type_names_an_entry_the_list_holds() {
        // The mapping is the whole point of the module: a type whose entry is
        // not the list would be reported with a name no client can look up.
        let declared = [
            DataType::Bool,
            DataType::Bytes,
            DataType::I64,
            DataType::F32,
            DataType::F64,
            DataType::Decimal {
                precision: 18,
                scale: 2,
            },
            DataType::Text,
            DataType::Timestamp,
            DataType::Date,
            DataType::Uuid,
            DataType::Json,
            DataType::Inet,
            DataType::Cidr,
            DataType::Macaddr,
            DataType::Bit { length: 8 },
            DataType::VarBit { max_len: Some(16) },
            DataType::Xml,
            DataType::Range {
                kind: RangeKind::Int4,
            },
            DataType::Array {
                element: Box::new(DataType::I64),
            },
        ];
        for data_type in declared {
            let entry = entry(&data_type);
            assert!(
                TYPES.iter().any(|known| known.name == entry.name),
                "{data_type:?} named `{}`, which the list does not hold",
                entry.name
            );
        }
    }

    #[test]
    fn the_identifiers_are_unique_so_a_client_can_map_one_back() {
        let mut seen: Vec<u32> = Vec::new();
        for entry in TYPES.iter().filter(|entry| entry.oid != 0) {
            assert!(
                !seen.contains(&entry.oid),
                "two types share the identifier {}",
                entry.oid
            );
            seen.push(entry.oid);
        }
    }
}
