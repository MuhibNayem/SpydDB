//! Reaching a remote database or API over HTTP.
//!
//! The transport itself is installed by a deployment (see
//! [`Transport`](crate::Transport)), so this module holds what does not depend
//! on one: the request a federation connector makes, how its answer is turned
//! into rows, and the retry rule.

use crate::error::{ConnectError, ConnectResult};
use sonic_core::types::datum::Value;

/// A remote endpoint a federation connector reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    /// The base URL, with no trailing slash.
    pub base: String,
    /// Extra headers, such as an authorization token.
    pub headers: std::collections::BTreeMap<String, String>,
    /// How many times to retry a retryable failure.
    pub retries: u32,
}

impl Endpoint {
    /// An endpoint at a URL.
    pub fn new(base: impl Into<String>) -> Endpoint {
        Endpoint {
            base: base.into().trim_end_matches('/').to_owned(),
            headers: std::collections::BTreeMap::new(),
            retries: 2,
        }
    }

    /// The same endpoint with a header.
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Endpoint {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// How many times to try before giving up.
    pub fn with_retries(mut self, retries: u32) -> Endpoint {
        self.retries = retries;
        self
    }

    /// The URL of a query, with the statement as a parameter.
    ///
    /// A federation connector sends SQL to a system that speaks SQL, because
    /// that is the only interface every one of them has in common. The
    /// statement is percent-encoded so a `&` or a `#` in it cannot break the
    /// request.
    pub fn query_url(&self, statement: &str) -> String {
        format!("{}/?query={}", self.base, percent_encode(statement))
    }
}

/// Percent-encode a query parameter.
fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b' ' => {
                if byte == b' ' {
                    out.push_str("%20");
                } else {
                    out.push(byte as char);
                }
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

/// How a remote answer is shaped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wire {
    /// The JSON this database's own API answers.
    SonicJson,
    /// ClickHouse's `JSONCompact` result.
    ClickHouseJson,
    /// A JSON array of objects.
    JsonRows,
}

impl Wire {
    /// The wire format a declaration named.
    pub fn parse(name: &str) -> ConnectResult<Wire> {
        match name.trim().to_ascii_lowercase().as_str() {
            "sonic" | "sonicdb" => Ok(Wire::SonicJson),
            "clickhouse" => Ok(Wire::ClickHouseJson),
            "json" | "json-rows" => Ok(Wire::JsonRows),
            other => Err(ConnectError::permanent(format!(
                "`{other}` is not a federation wire format (sonic, clickhouse, json-rows)"
            ))),
        }
    }
}

/// One column of a remote answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteColumn {
    /// Its name.
    pub name: String,
    /// Its type name, as the remote system spelled it.
    pub type_name: String,
}

/// A remote answer, turned into rows.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RemoteTable {
    /// The columns.
    pub columns: Vec<RemoteColumn>,
    /// The rows.
    pub rows: Vec<Vec<Value>>,
}

/// Parse a remote answer.
pub fn parse(body: &[u8], wire: Wire) -> ConnectResult<RemoteTable> {
    let value: serde_json::Value = serde_json::from_slice(body)
        .map_err(|error| ConnectError::corrupt(format!("a remote answer is not JSON: {error}")))?;
    match wire {
        Wire::SonicJson => parse_sonic(&value),
        Wire::ClickHouseJson => parse_clickhouse(&value),
        Wire::JsonRows => parse_rows(&value),
    }
}

/// This database's own `QueryResult`.
fn parse_sonic(value: &serde_json::Value) -> ConnectResult<RemoteTable> {
    let Some(object) = value.as_object() else {
        return Err(ConnectError::corrupt("a SonicDB answer is not an object"));
    };
    if let Some(error) = object.get("error") {
        return Err(ConnectError::permanent(format!("the remote answered {error}")));
    }
    let columns = object
        .get("columns")
        .and_then(|columns| columns.as_array())
        .map(|columns| {
            columns
                .iter()
                .map(|column| RemoteColumn {
                    name: column
                        .get("name")
                        .and_then(|name| name.as_str())
                        .unwrap_or("?")
                        .to_owned(),
                    type_name: column
                        .get("type")
                        .and_then(|kind| kind.as_str())
                        .unwrap_or("text")
                        .to_owned(),
                })
                .collect()
        })
        .unwrap_or_default();
    let rows = object
        .get("rows")
        .and_then(|rows| rows.as_array())
        .map(|rows| rows.iter().map(row_values).collect())
        .unwrap_or_default();
    Ok(RemoteTable { columns, rows })
}

/// ClickHouse's `JSONCompact`, whose rows are arrays and whose types are a
/// parallel `meta` list.
fn parse_clickhouse(value: &serde_json::Value) -> ConnectResult<RemoteTable> {
    let columns = value
        .get("meta")
        .and_then(|meta| meta.as_array())
        .map(|meta| {
            meta.iter()
                .map(|column| RemoteColumn {
                    name: column
                        .get("name")
                        .and_then(|name| name.as_str())
                        .unwrap_or("?")
                        .to_owned(),
                    type_name: column
                        .get("type")
                        .and_then(|kind| kind.as_str())
                        .unwrap_or("String")
                        .to_owned(),
                })
                .collect()
        })
        .unwrap_or_default();
    let rows = value
        .get("data")
        .and_then(|data| data.as_array())
        .map(|data| data.iter().map(row_values).collect())
        .unwrap_or_default();
    Ok(RemoteTable { columns, rows })
}

/// A plain array of objects.
fn parse_rows(value: &serde_json::Value) -> ConnectResult<RemoteTable> {
    let Some(items) = value.as_array() else {
        return Err(ConnectError::corrupt("a JSON answer is not an array"));
    };
    let mut columns: Vec<RemoteColumn> = Vec::new();
    let mut rows = Vec::with_capacity(items.len());
    for item in items {
        let Some(object) = item.as_object() else {
            return Err(ConnectError::corrupt("a JSON row is not an object"));
        };
        if columns.is_empty() {
            for key in object.keys() {
                columns.push(RemoteColumn {
                    name: key.clone(),
                    type_name: "text".to_owned(),
                });
            }
        }
        let mut row = Vec::with_capacity(columns.len());
        for column in &columns {
            row.push(
                object
                    .get(&column.name)
                    .map(scalar)
                    .unwrap_or(Value::Null),
            );
        }
        rows.push(row);
    }
    Ok(RemoteTable { columns, rows })
}

/// One row, whose cells are either tagged values or plain scalars.
fn row_values(row: &serde_json::Value) -> Vec<Value> {
    match row {
        serde_json::Value::Array(cells) => cells.iter().map(scalar).collect(),
        serde_json::Value::Object(_) => Vec::new(),
        _ => Vec::new(),
    }
}

/// One cell.
///
/// A tagged value (`{"U64": 2}`) is what this database's own encoder writes for
/// a non-scalar; a plain scalar is what every other system writes. Both are
/// accepted so a remote answer does not depend on which wrote it.
fn scalar(value: &serde_json::Value) -> Value {
    match value {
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
        serde_json::Value::Object(object) => {
            if let Some(tagged) = object.iter().next()
                && object.len() == 1
            {
                return match tagged.0.as_str() {
                    "U64" => tagged.1.as_u64().map(Value::U64).unwrap_or(Value::Null),
                    "I64" => tagged.1.as_i64().map(Value::I64).unwrap_or(Value::Null),
                    "F64" => tagged.1.as_f64().map(Value::F64).unwrap_or(Value::Null),
                    "Bool" => tagged.1.as_bool().map(Value::Bool).unwrap_or(Value::Null),
                    "Null" => Value::Null,
                    "Text" | "String" => tagged
                        .1
                        .as_str()
                        .map(|text| Value::Text(text.to_owned().into()))
                        .unwrap_or(Value::Null),
                    _ => Value::Text(serde_json::Value::Object(object.clone()).to_string().into()),
                };
            }
            Value::Text(serde_json::Value::Object(object.clone()).to_string().into())
        }
        other => Value::Text(other.to_string().into()),
    }
}
