//! Rich value formatting, typed parameter parsing, and result export (CSV/JSON/NDJSON).

use std::io::Write;
use std::sync::Arc;

use chrono::{DateTime, NaiveDate};
use spyd_core::types::datum::Value;
use spyd_wire::Column;

/// Semantic category for visual styling in the data grid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueKind {
    Null,
    Bool,
    Number,
    Text,
    Temporal,
    Json,
    Vector,
    Geo,
    Binary,
    Network,
    Complex,
}

/// Classify a [`Value`] for cell coloring and alignment.
pub fn value_kind(value: &Value) -> ValueKind {
    match value {
        Value::Null => ValueKind::Null,
        Value::Bool(_) => ValueKind::Bool,
        Value::U8(_)
        | Value::U16(_)
        | Value::U32(_)
        | Value::U64(_)
        | Value::I8(_)
        | Value::I16(_)
        | Value::I32(_)
        | Value::I64(_)
        | Value::F32(_)
        | Value::F64(_)
        | Value::Decimal { .. } => ValueKind::Number,
        Value::String(_) | Value::Text(_) | Value::Xml(_) | Value::Enum(_) => ValueKind::Text,
        Value::Timestamp(_) | Value::Date(_) => ValueKind::Temporal,
        Value::Json(_) => ValueKind::Json,
        Value::Vector(_) => ValueKind::Vector,
        Value::GeoPoint { .. } => ValueKind::Geo,
        Value::Bytes(_) | Value::Bit(_) | Value::Uuid(_) => ValueKind::Binary,
        Value::Inet(_) | Value::Cidr(_) | Value::Macaddr(_) => ValueKind::Network,
        Value::Range(_) | Value::Array(_) | Value::Composite(_) => ValueKind::Complex,
    }
}

/// Short human-readable type label for a [`Value`].
pub fn value_type_badge(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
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
        Value::Composite(_) => "composite",
    }
}

/// Compact single-line cell representation for high-throughput virtualized grids.
pub fn format_cell_compact(value: &Value, max_chars: usize) -> String {
    let raw = match value {
        Value::Null => "NULL".to_owned(),
        Value::Bool(v) => v.to_string(),
        Value::U8(v) => v.to_string(),
        Value::U16(v) => v.to_string(),
        Value::U32(v) => v.to_string(),
        Value::U64(v) => v.to_string(),
        Value::I8(v) => v.to_string(),
        Value::I16(v) => v.to_string(),
        Value::I32(v) => v.to_string(),
        Value::I64(v) => v.to_string(),
        Value::F32(v) => format!("{v}"),
        Value::F64(v) => format!("{v}"),
        Value::Decimal { mantissa, scale } => format_decimal(*mantissa, *scale),
        Value::String(s) | Value::Text(s) => s.replace('\n', " ↵ "),
        Value::Bytes(bytes) => {
            let preview_len = bytes.len().min(12);
            let hex: String = bytes[..preview_len]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            if bytes.len() > preview_len {
                format!("0x{hex}… ({} B)", bytes.len())
            } else {
                format!("0x{hex}")
            }
        }
        Value::Timestamp(micros) => format_timestamp(*micros),
        Value::Date(days) => format_date(*days),
        Value::Uuid(_) => value.to_string(),
        Value::Json(doc) => doc.to_string(),
        Value::Vector(vec) => {
            let preview: Vec<String> = vec.iter().take(3).map(|v| format!("{v:.3}")).collect();
            if vec.len() > 3 {
                format!("vec[{}]: [{}, …]", vec.len(), preview.join(", "))
            } else {
                format!("vec[{}]: [{}]", vec.len(), preview.join(", "))
            }
        }
        Value::GeoPoint { lat, lng } => format!("({lat:.5}, {lng:.5})"),
        Value::Array(items) => {
            let preview: Vec<String> = items
                .iter()
                .take(4)
                .map(|v| format_cell_compact(v, 24))
                .collect();
            if items.len() > 4 {
                format!("[{}, … ({})]", preview.join(", "), items.len())
            } else {
                format!("[{}]", preview.join(", "))
            }
        }
        other => other.to_string(),
    };

    truncate_chars(&raw, max_chars)
}

/// Full multi-line representation for the cell inspector panel.
pub fn format_cell_pretty(value: &Value) -> String {
    match value {
        Value::Json(doc) => serde_json::to_string_pretty(doc).unwrap_or_else(|_| doc.to_string()),
        Value::Timestamp(micros) => format!("{} ({} µs)", format_timestamp(*micros), micros),
        Value::Date(days) => format!("{} (day {})", format_date(*days), days),
        Value::Decimal { mantissa, scale } => format_decimal(*mantissa, *scale),
        Value::Bytes(bytes) => format_hex_dump(bytes),
        Value::Vector(vec) => {
            let norm: f64 = vec
                .iter()
                .map(|v| (*v as f64) * (*v as f64))
                .sum::<f64>()
                .sqrt();
            let elems: Vec<String> = vec.iter().map(|v| format!("{v:.6}")).collect();
            format!(
                "Dimensions: {}\nL2 Norm:    {norm:.6}\n\n[{}]",
                vec.len(),
                elems.join(", ")
            )
        }
        Value::GeoPoint { lat, lng } => {
            format!(
                "Latitude:  {lat:.6}°\nLongitude: {lng:.6}°\nWGS-84:    POINT({lng:.6} {lat:.6})"
            )
        }
        Value::String(s) | Value::Text(s) => s.to_string(),
        Value::Null => "NULL".to_owned(),
        other => other.to_string(),
    }
}

/// Format a fixed-scale 128-bit decimal cleanly.
pub fn format_decimal(mantissa: i128, scale: u8) -> String {
    if scale == 0 {
        return mantissa.to_string();
    }
    let negative = mantissa < 0;
    let digits = mantissa.unsigned_abs().to_string();
    let scale_usize = scale as usize;
    let formatted = if digits.len() <= scale_usize {
        let zeros = "0".repeat(scale_usize - digits.len());
        format!("0.{zeros}{digits}")
    } else {
        let split = digits.len() - scale_usize;
        format!("{}.{}", &digits[..split], &digits[split..])
    };
    if negative {
        format!("-{formatted}")
    } else {
        formatted
    }
}

/// Format microseconds since Unix epoch as ISO-8601 UTC.
pub fn format_timestamp(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
    DateTime::from_timestamp(secs, nanos)
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%.6f UTC").to_string())
        .unwrap_or_else(|| format!("{micros} µs"))
}

/// Format days since Unix epoch as YYYY-MM-DD.
pub fn format_date(days: i32) -> String {
    NaiveDate::from_num_days_from_ce_opt(days + 719_163)
        .map(|d| d.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| format!("day {days}"))
}

/// Format binary bytes as a classic 16-byte-per-line hex + ASCII dump.
pub fn format_hex_dump(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "(0 bytes)".to_owned();
    }
    let mut out = String::new();
    for (offset, chunk) in bytes.chunks(16).enumerate() {
        out.push_str(&format!("{:08x}  ", offset * 16));
        for (i, b) in chunk.iter().enumerate() {
            out.push_str(&format!("{b:02x} "));
            if i == 7 {
                out.push(' ');
            }
        }
        for i in chunk.len()..16 {
            out.push_str("   ");
            if i == 7 {
                out.push(' ');
            }
        }
        out.push_str(" |");
        for b in chunk {
            let ch = if b.is_ascii_graphic() || *b == b' ' {
                *b as char
            } else {
                '.'
            };
            out.push(ch);
        }
        out.push_str("|\n");
    }
    out
}

/// Format byte sizes in human units (B, KiB, MiB, GiB).
pub fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let mut iter = text.chars();
    let collected: String = iter.by_ref().take(max_chars).collect();
    if iter.next().is_some() {
        format!("{collected}…")
    } else {
        collected
    }
}

/// Supported parameter types in the Query Parameter Binding Drawer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamType {
    Null,
    Bool,
    I64,
    U64,
    F64,
    Text,
    Json,
    Vector,
    GeoPoint,
}

impl ParamType {
    pub const ALL: [ParamType; 9] = [
        ParamType::Text,
        ParamType::I64,
        ParamType::U64,
        ParamType::F64,
        ParamType::Bool,
        ParamType::Json,
        ParamType::Vector,
        ParamType::GeoPoint,
        ParamType::Null,
    ];

    pub fn label(self) -> &'static str {
        match self {
            ParamType::Null => "Null",
            ParamType::Bool => "Bool",
            ParamType::I64 => "I64",
            ParamType::U64 => "U64",
            ParamType::F64 => "F64",
            ParamType::Text => "Text",
            ParamType::Json => "Json",
            ParamType::Vector => "Vector",
            ParamType::GeoPoint => "GeoPoint",
        }
    }
}

/// One bound parameter entry (`$1`, `$2`, ...) in a query tab.
#[derive(Debug, Clone)]
pub struct QueryParam {
    pub kind: ParamType,
    pub raw: String,
}

impl Default for QueryParam {
    fn default() -> Self {
        Self {
            kind: ParamType::Text,
            raw: String::new(),
        }
    }
}

impl QueryParam {
    /// Parse the user's input into a typed SpydDB [`Value`].
    pub fn to_value(&self) -> Result<Value, String> {
        let trimmed = self.raw.trim();
        match self.kind {
            ParamType::Null => Ok(Value::Null),
            ParamType::Bool => match trimmed.to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => Ok(Value::Bool(true)),
                "false" | "0" | "no" => Ok(Value::Bool(false)),
                _ => Err(format!(
                    "`{trimmed}` is not a valid boolean (use true/false)"
                )),
            },
            ParamType::I64 => trimmed
                .parse::<i64>()
                .map(Value::I64)
                .map_err(|_| format!("`{trimmed}` is not a valid i64")),
            ParamType::U64 => trimmed
                .parse::<u64>()
                .map(Value::U64)
                .map_err(|_| format!("`{trimmed}` is not a valid u64")),
            ParamType::F64 => trimmed
                .parse::<f64>()
                .map(Value::F64)
                .map_err(|_| format!("`{trimmed}` is not a valid f64")),
            ParamType::Text => Ok(Value::Text(Arc::from(self.raw.as_str()))),
            ParamType::Json => serde_json::from_str::<serde_json::Value>(trimmed)
                .map(Value::Json)
                .map_err(|err| format!("Invalid JSON: {err}")),
            ParamType::Vector => {
                let inner = trimmed
                    .strip_prefix('[')
                    .and_then(|s| s.strip_suffix(']'))
                    .unwrap_or(trimmed);
                let mut vals = Vec::new();
                for part in inner.split(',').filter(|p| !p.trim().is_empty()) {
                    let f = part
                        .trim()
                        .parse::<f32>()
                        .map_err(|_| format!("`{}` is not a valid f32", part.trim()))?;
                    vals.push(f);
                }
                Ok(Value::Vector(Arc::from(vals)))
            }
            ParamType::GeoPoint => {
                let parts: Vec<&str> = trimmed.split(',').map(str::trim).collect();
                if parts.len() != 2 {
                    return Err("GeoPoint expects `lat, lng` (e.g. 51.5074, -0.1278)".to_owned());
                }
                let lat = parts[0]
                    .parse::<f64>()
                    .map_err(|_| format!("Invalid latitude `{}`", parts[0]))?;
                let lng = parts[1]
                    .parse::<f64>()
                    .map_err(|_| format!("Invalid longitude `{}`", parts[1]))?;
                Ok(Value::GeoPoint { lat, lng })
            }
        }
    }
}

/// Convert a [`Value`] to a clean untagged JSON representation for exports.
pub fn value_to_plain_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(v) => serde_json::Value::Bool(*v),
        Value::U8(v) => serde_json::json!(v),
        Value::U16(v) => serde_json::json!(v),
        Value::U32(v) => serde_json::json!(v),
        Value::U64(v) => serde_json::json!(v),
        Value::I8(v) => serde_json::json!(v),
        Value::I16(v) => serde_json::json!(v),
        Value::I32(v) => serde_json::json!(v),
        Value::I64(v) => serde_json::json!(v),
        Value::F32(v) => serde_json::json!(v),
        Value::F64(v) => serde_json::json!(v),
        Value::Decimal { mantissa, scale } => {
            serde_json::Value::String(format_decimal(*mantissa, *scale))
        }
        Value::String(s) | Value::Text(s) => serde_json::Value::String(s.to_string()),
        Value::Timestamp(micros) => serde_json::Value::String(format_timestamp(*micros)),
        Value::Date(days) => serde_json::Value::String(format_date(*days)),
        Value::Json(doc) => doc.clone(),
        Value::Vector(vec) => serde_json::json!(vec.as_ref()),
        Value::GeoPoint { lat, lng } => serde_json::json!({"lat": lat, "lng": lng}),
        Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(value_to_plain_json).collect())
        }
        other => serde_json::Value::String(other.to_string()),
    }
}

/// Export format for query results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportKind {
    Csv,
    Json,
    Ndjson,
}

/// Write query results to any writer in CSV, JSON, or NDJSON format.
pub fn export_results<W: Write>(
    writer: &mut W,
    columns: &[Column],
    rows: &[Vec<Value>],
    kind: ExportKind,
) -> Result<(), String> {
    match kind {
        ExportKind::Csv => {
            let header: Vec<String> = columns.iter().map(|c| csv_escape(&c.name)).collect();
            writeln!(writer, "{}", header.join(","))
                .map_err(|err| format!("Failed to write CSV header: {err}"))?;
            for row in rows {
                let cells: Vec<String> = row
                    .iter()
                    .map(|val| match val {
                        Value::Null => String::new(),
                        Value::String(s) | Value::Text(s) => csv_escape(s),
                        Value::Json(doc) => csv_escape(&doc.to_string()),
                        other => csv_escape(&format_cell_compact(other, 4096)),
                    })
                    .collect();
                writeln!(writer, "{}", cells.join(","))
                    .map_err(|err| format!("Failed to write CSV row: {err}"))?;
            }
            Ok(())
        }
        ExportKind::Json => {
            let mut objects = Vec::with_capacity(rows.len());
            for row in rows {
                let mut map = serde_json::Map::with_capacity(columns.len());
                for (idx, col) in columns.iter().enumerate() {
                    let val = row
                        .get(idx)
                        .map(value_to_plain_json)
                        .unwrap_or(serde_json::Value::Null);
                    map.insert(col.name.clone(), val);
                }
                objects.push(serde_json::Value::Object(map));
            }
            serde_json::to_writer_pretty(writer, &objects)
                .map_err(|err| format!("Failed to write JSON: {err}"))
        }
        ExportKind::Ndjson => {
            for row in rows {
                let mut map = serde_json::Map::with_capacity(columns.len());
                for (idx, col) in columns.iter().enumerate() {
                    let val = row
                        .get(idx)
                        .map(value_to_plain_json)
                        .unwrap_or(serde_json::Value::Null);
                    map.insert(col.name.clone(), val);
                }
                serde_json::to_writer(&mut *writer, &serde_json::Value::Object(map))
                    .map_err(|err| format!("Failed to write NDJSON row: {err}"))?;
                writeln!(writer).map_err(|err| format!("Failed to write newline: {err}"))?;
            }
            Ok(())
        }
    }
}

fn csv_escape(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_owned()
    }
}

/// Compare two [`Value`]s for client-side column sorting in the result grid.
pub fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Greater,
        (_, Value::Null) => Ordering::Less,
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::U64(x), Value::U64(y)) => x.cmp(y),
        (Value::I64(x), Value::I64(y)) => x.cmp(y),
        (Value::U32(x), Value::U32(y)) => x.cmp(y),
        (Value::I32(x), Value::I32(y)) => x.cmp(y),
        (Value::F64(x), Value::F64(y)) => x.total_cmp(y),
        (Value::F32(x), Value::F32(y)) => x.total_cmp(y),
        (Value::Timestamp(x), Value::Timestamp(y)) => x.cmp(y),
        (Value::Date(x), Value::Date(y)) => x.cmp(y),
        _ => format_cell_compact(a, 128).cmp(&format_cell_compact(b, 128)),
    }
}
