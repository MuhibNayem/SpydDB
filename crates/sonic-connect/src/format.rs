//! The formats an external table can be written in.

use sonic_core::types::datum::DataType;

use crate::error::{ConnectError, ConnectResult};

/// A file format this build reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Comma-separated values with a header row.
    Csv,
    /// One JSON array of objects, or one object per line.
    Json,
    /// Parquet.
    Parquet,
    /// Newline-delimited JSON records (JSON Lines), which a stream commonly
    /// carries and which large JSON exports usually are.
    JsonLines,
}

impl Format {
    /// The format a declaration named, or an error naming the ones it could
    /// have.
    pub fn parse(name: &str) -> ConnectResult<Format> {
        match name.trim().to_ascii_lowercase().as_str() {
            "csv" | "text/csv" => Ok(Format::Csv),
            "json" | "application/json" => Ok(Format::Json),
            "ndjson" | "jsonl" | "json-lines" => Ok(Format::JsonLines),
            "parquet" | "application/vnd.apache.parquet" => Ok(Format::Parquet),
            other => Err(ConnectError::permanent(format!(
                "`{other}` is not a format this build reads (csv, json, ndjson, parquet)"
            ))),
        }
    }

    /// The format implied by a path's extension.
    ///
    /// A declaration may omit the format, and a file named `.parquet` is not
    /// read as CSV by accident.
    pub fn from_extension(path: &str) -> Option<Format> {
        let path = path.split('?').next().unwrap_or(path);
        let extension = path.rsplit('.').next()?.to_ascii_lowercase();
        match extension.as_str() {
            "csv" | "tsv" => Some(Format::Csv),
            "json" => Some(Format::Json),
            "ndjson" | "jsonl" => Some(Format::JsonLines),
            "parquet" | "parq" => Some(Format::Parquet),
            _ => None,
        }
    }

    /// Whether a header row names the columns.
    pub fn has_header(&self) -> bool {
        matches!(self, Format::Csv)
    }
}

/// How a body is compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    /// Not compressed.
    None,
    /// Gzip, recognised by its two-byte magic.
    Gzip,
    /// Zstandard, recognised by its four-byte magic.
    Zstd,
    /// LZ4 frame.
    Lz4,
}

impl Compression {
    /// What the first bytes of a body say it is.
    ///
    /// A file named `.csv` that is really gzip is common and must not be read as
    /// text, so the bytes decide rather than the name.
    pub fn detect(body: &[u8]) -> Compression {
        if body.starts_with(&[0x1f, 0x8b]) {
            return Compression::Gzip;
        }
        if body.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            return Compression::Zstd;
        }
        if body.starts_with(&[0x04, 0x22, 0x4d, 0x18]) {
            return Compression::Lz4;
        }
        Compression::None
    }

    /// The compression a declaration named.
    pub fn parse(name: &str) -> ConnectResult<Compression> {
        match name.trim().to_ascii_lowercase().as_str() {
            "none" | "" => Ok(Compression::None),
            "gzip" | "gz" => Ok(Compression::Gzip),
            "zstd" | "zst" => Ok(Compression::Zstd),
            "lz4" => Ok(Compression::Lz4),
            other => Err(ConnectError::permanent(format!(
                "`{other}` is not a compression this build reads (none, gzip, zstd, lz4)"
            ))),
        }
    }
}

/// One column a reader inferred from the data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InferredColumn {
    /// The name, from a header or a JSON key.
    pub name: String,
    /// The narrowest type every value in the sample parsed as.
    pub data_type: DataType,
}

/// Whether every value of a sample fits a type, so a column can be typed
/// without being told.
///
/// A column that is empty throughout stays text: a type inferred from no value
/// would be a guess, and a guess that later fails to parse is worse than text.
pub fn narrow(types: &[DataType]) -> DataType {
    let mut seen: Option<DataType> = None;
    for data_type in types {
        match (&seen, data_type) {
            (None, value) => seen = Some(value.clone()),
            (Some(current), value) if current == value => {}
            // An integer column with a float in it is a float column.
            (Some(DataType::I64), DataType::F64) => seen = Some(DataType::F64),
            (Some(DataType::F64), DataType::I64) => {}
            // Anything else mixed is text, which always parses.
            _ => return DataType::Text,
        }
    }
    seen.unwrap_or(DataType::Text)
}
