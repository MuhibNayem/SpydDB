//! Reading JSON: an array of objects, or one object per line.

use sonic_core::types::datum::{DataType, Value};

use crate::error::{ConnectError, ConnectResult};
use crate::format::narrow;
use crate::source::{Column, SourceSchema};

/// One parsed JSON table.
#[derive(Debug, Clone, PartialEq)]
pub struct JsonTable {
    /// The columns, in the order the first object introduced them.
    pub schema: SourceSchema,
    /// The rows.
    pub rows: Vec<Vec<Value>>,
}

/// Read a JSON body into typed rows.
///
/// Two shapes are accepted, because both are what a real export produces: a
/// single array of objects, and one object per line with no enclosing array. The
/// columns are the union of the keys of the first record seen, in that order; a
/// later record that adds a key is refused rather than silently truncated,
/// because dropping a field changes an answer.
pub fn read(body: &[u8], lines: bool) -> ConnectResult<JsonTable> {
    let text = std::str::from_utf8(body)
        .map_err(|error| ConnectError::corrupt(format!("a JSON body is not UTF-8: {error}")))?;
    let objects: Vec<serde_json::Map<String, serde_json::Value>> = if lines {
        let mut objects = Vec::new();
        for (index, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let value: serde_json::Value = serde_json::from_str(line).map_err(|error| {
                ConnectError::corrupt(format!("JSON line {}: {error}", index + 1))
            })?;
            match value {
                serde_json::Value::Object(object) => objects.push(object),
                other => {
                    return Err(ConnectError::corrupt(format!(
                        "JSON line {} is a {}, not an object",
                        index + 1,
                        kind(&other)
                    )));
                }
            }
        }
        objects
    } else {
        let value: serde_json::Value = serde_json::from_str(text)
            .map_err(|error| ConnectError::corrupt(format!("a JSON body: {error}")))?;
        match value {
            serde_json::Value::Array(items) => {
                let mut objects = Vec::with_capacity(items.len());
                for (index, item) in items.into_iter().enumerate() {
                    match item {
                        serde_json::Value::Object(object) => objects.push(object),
                        other => {
                            return Err(ConnectError::corrupt(format!(
                                "element {index} of a JSON array is a {}, not an object",
                                kind(&other)
                            )));
                        }
                    }
                }
                objects
            }
            // A body of one object is one row, which is what a `curl` returns.
            serde_json::Value::Object(object) => vec![object],
            other => {
                return Err(ConnectError::corrupt(format!(
                    "a JSON body is a {}, and a table is an array of objects",
                    kind(&other)
                )));
            }
        }
    };
    if objects.is_empty() {
        return Ok(JsonTable {
            schema: SourceSchema::default(),
            rows: Vec::new(),
        });
    }
    // The columns are the first object's keys; every later object must be a
    // subset, which is what keeps a row the same width as its schema.
    let names: Vec<String> = objects[0].keys().cloned().collect();
    let width = names.len();
    let mut samples: Vec<Vec<DataType>> = vec![Vec::new(); width];
    let mut rows = Vec::with_capacity(objects.len());
    for (index, object) in objects.iter().enumerate() {
        if object.len() != width {
            let unknown: Vec<&String> = object
                .keys()
                .filter(|key| !names.iter().any(|name| name == *key))
                .collect();
            return Err(ConnectError::corrupt(if unknown.is_empty() {
                format!(
                    "JSON record {index} has {} of the {width} columns",
                    object.len()
                )
            } else {
                format!(
                    "JSON record {index} has the column `{}`, which the first record does not",
                    unknown[0]
                )
            }));
        }
        let mut row = Vec::with_capacity(width);
        for (position, name) in names.iter().enumerate() {
            let value = object.get(name).cloned().unwrap_or(serde_json::Value::Null);
            if index == 0 {
                samples[position].push(type_of(&value));
            }
            row.push(value_of(&value)?);
        }
        rows.push(row);
    }
    let columns: Vec<Column> = names
        .iter()
        .zip(&samples)
        .map(|(name, sample)| Column::new(name.clone(), narrow(sample)))
        .collect();
    // A column whose sample said text but whose values are numbers stays text:
    // the coercion already happened, and `Value::Text` is what it holds.
    Ok(JsonTable {
        schema: SourceSchema::new(columns),
        rows,
    })
}

fn kind(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

fn type_of(value: &serde_json::Value) -> DataType {
    match value {
        serde_json::Value::Null => DataType::Text,
        serde_json::Value::Bool(_) => DataType::Bool,
        serde_json::Value::Number(number) => {
            if number.is_i64() {
                DataType::I64
            } else {
                DataType::F64
            }
        }
        serde_json::Value::String(_) => DataType::Text,
        // A nested array or object is kept as its JSON text, which is what a
        // caller can read, rather than refused.
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => DataType::Text,
    }
}

fn value_of(value: &serde_json::Value) -> ConnectResult<Value> {
    Ok(match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(value) => Value::Bool(*value),
        serde_json::Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                Value::I64(value)
            } else if let Some(value) = number.as_u64() {
                Value::U64(value)
            } else {
                Value::F64(number.as_f64().unwrap_or(f64::NAN))
            }
        }
        serde_json::Value::String(text) => Value::Text(text.clone().into()),
        other => Value::Text(other.to_string().into()),
    })
}
