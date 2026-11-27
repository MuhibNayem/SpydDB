//! One result model for every transport.

use serde_json::Value as JsonValue;
use spyd_core::types::datum::Value;

/// One cell of a result.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Null,
    Bool(bool),
    Int(i128),
    Float(f64),
    Text(String),
    Json(JsonValue),
}

impl Cell {
    /// A cell from an engine value.
    pub fn from_value(value: &Value) -> Cell {
        match value {
            Value::Null => Cell::Null,
            Value::Bool(value) => Cell::Bool(*value),
            Value::U8(value) => Cell::Int(i128::from(*value)),
            Value::U16(value) => Cell::Int(i128::from(*value)),
            Value::U32(value) => Cell::Int(i128::from(*value)),
            Value::U64(value) => Cell::Int(i128::from(*value)),
            Value::I8(value) => Cell::Int(i128::from(*value)),
            Value::I16(value) => Cell::Int(i128::from(*value)),
            Value::I32(value) => Cell::Int(i128::from(*value)),
            Value::I64(value) => Cell::Int(i128::from(*value)),
            Value::F32(value) => Cell::Float(f64::from(*value)),
            Value::F64(value) => Cell::Float(*value),
            Value::Json(value) => Cell::Json(value.clone()),
            other => Cell::Text(other.to_string()),
        }
    }

    /// A cell from a JSON answer (HTTP).
    pub fn from_json(value: &JsonValue) -> Cell {
        match value {
            JsonValue::Null => Cell::Null,
            JsonValue::Bool(value) => Cell::Bool(*value),
            JsonValue::Number(number) => {
                if let Some(value) = number.as_i64() {
                    Cell::Int(i128::from(value))
                } else if let Some(value) = number.as_u64() {
                    Cell::Int(i128::from(value))
                } else {
                    Cell::Float(number.as_f64().unwrap_or(f64::NAN))
                }
            }
            JsonValue::String(text) => Cell::Text(text.clone()),
            other => Cell::Json(other.clone()),
        }
    }

    /// The cell as JSON, for the structured output formats.
    pub fn to_json(&self) -> JsonValue {
        match self {
            Cell::Null => JsonValue::Null,
            Cell::Bool(value) => JsonValue::Bool(*value),
            Cell::Int(value) => i64::try_from(*value)
                .map(JsonValue::from)
                .or_else(|_| u64::try_from(*value).map(JsonValue::from))
                .unwrap_or_else(|_| JsonValue::String(value.to_string())),
            Cell::Float(value) => serde_json::Number::from_f64(*value)
                .map(JsonValue::Number)
                .unwrap_or_else(|| JsonValue::String(value.to_string())),
            Cell::Text(text) => JsonValue::String(text.clone()),
            Cell::Json(value) => value.clone(),
        }
    }

    /// The cell as display text (`null` is empty in tables).
    pub fn display(&self, null: &str) -> String {
        match self {
            Cell::Null => null.to_owned(),
            Cell::Bool(value) => value.to_string(),
            Cell::Int(value) => value.to_string(),
            Cell::Float(value) => value.to_string(),
            Cell::Text(text) => text.clone(),
            Cell::Json(value) => value.to_string(),
        }
    }

    /// Whether the cell is a number, for right alignment.
    pub fn is_numeric(&self) -> bool {
        matches!(self, Cell::Int(_) | Cell::Float(_))
    }
}

/// The answer to one statement.
#[derive(Debug, Clone, Default)]
pub struct ResultSet {
    /// Column names and types (the type may be empty when unknown).
    pub columns: Vec<(String, String)>,
    pub rows: Vec<Vec<Cell>>,
    pub affected: u64,
    pub message: Option<String>,
    /// Server-reported execution time, when the transport reports one.
    pub elapsed_micros: Option<u64>,
}

impl ResultSet {
    /// Whether the statement returned rows (a query) rather than a status.
    pub fn has_rows(&self) -> bool {
        !self.columns.is_empty()
    }
}
