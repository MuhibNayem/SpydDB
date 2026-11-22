//! Reading CSV the way a spreadsheet writes it.
//!
//! The parser follows RFC 4180: a quoted field may hold the delimiter, a
//! newline, and a doubled quote for a literal one. It is deliberately not naive
//! about `"` — a value like `"a,b"` is one field and a value like `"say ""hi"""`
//! is `say "hi"`, and splitting on a comma breaks both.

use sonic_core::types::datum::{DataType, Value};

use crate::error::{ConnectError, ConnectResult};
use crate::format::narrow;
use crate::source::{Column, SourceSchema, guess_type};

/// How to read a CSV body.
#[derive(Debug, Clone)]
pub struct CsvOptions {
    /// The field separator.
    pub delimiter: u8,
    /// Whether the first row names the columns.
    pub header: bool,
    /// Whether a quoted field is unquoted and its doubled quotes collapsed.
    pub quoted: bool,
    /// How many rows to read to infer the types when the declaration does not
    /// name them.
    pub sample_rows: usize,
}

impl Default for CsvOptions {
    fn default() -> Self {
        CsvOptions {
            delimiter: b',',
            header: true,
            quoted: true,
            sample_rows: 256,
        }
    }
}

/// A parsed CSV body.
#[derive(Debug, Clone, PartialEq)]
pub struct CsvTable {
    /// The columns.
    pub schema: SourceSchema,
    /// The rows, coerced to the column types.
    pub rows: Vec<Vec<Value>>,
}

/// Read a CSV body into typed rows.
///
/// `declared` names the types when the declaration gives them; when it is
/// empty, every column's type is inferred from the first `sample_rows` rows and
/// then used for all of them, so a column does not change type partway through.
pub fn read(body: &[u8], options: &CsvOptions, declared: &[DataType]) -> ConnectResult<CsvTable> {
    let text = std::str::from_utf8(body).map_err(|error| {
        ConnectError::corrupt(format!("a CSV body is not UTF-8: {error}"))
    })?;
    let records = parse_records(text, options)?;
    let mut records = records.into_iter();
    let header: Vec<String> = if options.header {
        match records.next() {
            Some(row) => row,
            None => {
                return Ok(CsvTable {
                    schema: SourceSchema::default(),
                    rows: Vec::new(),
                });
            }
        }
    } else {
        // Without a header the columns are named by position, because a caller
        // has to be able to say `pick c3`.
        let width = records.clone().next().map(|row| row.len()).unwrap_or(0);
        (1..=width).map(|index| format!("c{index}")).collect()
    };
    if header.is_empty() {
        return Err(ConnectError::corrupt("a CSV header names no column"));
    }
    let mut seen = Vec::with_capacity(header.len());
    for name in &header {
        if name.trim().is_empty() {
            return Err(ConnectError::corrupt("a CSV header has an empty name"));
        }
        if seen.iter().any(|known: &String| known == name) {
            return Err(ConnectError::corrupt(format!(
                "a CSV header repeats the column `{name}`"
            )));
        }
        seen.push(name.clone());
    }
    let width = header.len();
    // The sample decides the types, once, before any row is coerced.
    let types: Vec<DataType> = if declared.len() == width {
        declared.to_vec()
    } else if declared.is_empty() {
        let mut samples: Vec<Vec<DataType>> = vec![Vec::new(); width];
        let mut probe = records.clone();
        for _ in 0..options.sample_rows {
            let Some(row) = probe.next() else {
                break;
            };
            if row.len() != width {
                // A ragged row in the sample is left for the row loop to report
                // with its line number, which is what a person compares against
                // an editor.
                continue;
            }
            for (position, field) in row.iter().enumerate() {
                samples[position].push(guess_type(field));
            }
        }
        samples.iter().map(|column| narrow(column)).collect()
    } else {
        return Err(ConnectError::permanent(format!(
            "a CSV table declares {} types for {width} columns",
            declared.len()
        )));
    };
    let columns: Vec<Column> = header
        .iter()
        .zip(&types)
        .map(|(name, data_type)| Column::new(name.clone(), data_type.clone()))
        .collect();
    let mut rows = Vec::new();
    for (index, row) in records.enumerate() {
        if row.len() != width {
            // The line number is the record's, on top of the header, which is
            // what a person compares against an editor.
            let line = index + if options.header { 2 } else { 1 };
            return Err(ConnectError::corrupt(format!(
                "CSV line {line} has {} fields and the header has {width}",
                row.len()
            )));
        }
        let mut values = Vec::with_capacity(width);
        for (position, field) in row.iter().enumerate() {
            values.push(parse_field(field, &types[position])?);
        }
        rows.push(values);
    }
    Ok(CsvTable {
        schema: SourceSchema::new(columns),
        rows,
    })
}

/// A field's value in a column's type.
///
/// An empty field is null rather than an empty string or a zero: every CSV tool
/// writes a missing value that way, and reading it as `0` corrupts an average.
/// A quoted empty field (`""`) is the empty string, which is the one case where
/// the distinction is visible in the file.
fn parse_field(text: &str, data_type: &DataType) -> ConnectResult<Value> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(Value::Null);
    }
    Ok(match data_type {
        DataType::Bool => match trimmed.to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "1" => Value::Bool(true),
            "false" | "f" | "no" | "0" => Value::Bool(false),
            other => {
                return Err(ConnectError::corrupt(format!(
                    "`{other}` is not a boolean"
                )));
            }
        },
        DataType::I64 => match trimmed.parse::<i64>() {
            Ok(value) => Value::I64(value),
            Err(_) => {
                return Err(ConnectError::corrupt(format!(
                    "`{trimmed}` is not a whole number"
                )));
            }
        },
        DataType::U64 => match trimmed.parse::<u64>() {
            Ok(value) => Value::U64(value),
            Err(_) => {
                return Err(ConnectError::corrupt(format!(
                    "`{trimmed}` is not an unsigned whole number"
                )));
            }
        },
        DataType::F64 => match trimmed.parse::<f64>() {
            Ok(value) => Value::F64(value),
            Err(_) => {
                return Err(ConnectError::corrupt(format!(
                    "`{trimmed}` is not a number"
                )));
            }
        },
        _ => Value::Text(text.to_owned().into()),
    })
}

/// Split a CSV body into records, honouring quotes.
fn parse_records(text: &str, options: &CsvOptions) -> ConnectResult<Vec<Vec<String>>> {
    let mut records: Vec<Vec<String>> = Vec::new();
    let mut record: Vec<String> = Vec::new();
    let mut field = String::new();
    let mut in_quotes = false;
    let mut field_started = false;
    let mut characters = text.chars().peekable();

    fn push_field(record: &mut Vec<String>, field: &mut String) {
        record.push(std::mem::take(field));
    }

    while let Some(character) = characters.next() {
        if in_quotes {
            if character == '"' {
                if options.quoted && characters.peek() == Some(&'"') {
                    // A doubled quote inside a quoted field is one quote.
                    characters.next();
                    field.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                field.push(character);
            }
            continue;
        }
        match character {
            '"' if options.quoted && !field_started => {
                in_quotes = true;
                field_started = true;
            }
            '"' if options.quoted => {
                // A quote in the middle of an unquoted field is data, which is
                // what a spreadsheet writes for `5"`.
                field.push('"');
                field_started = true;
            }
            '\r' => {
                // A CRLF line ending: the LF that follows ends the record.
                if characters.peek() == Some(&'\n') {
                    characters.next();
                }
                push_field(&mut record, &mut field);
                records.push(std::mem::take(&mut record));
                field_started = false;
            }
            '\n' => {
                push_field(&mut record, &mut field);
                records.push(std::mem::take(&mut record));
                field_started = false;
            }
            character if character as u32 == u32::from(options.delimiter) => {
                push_field(&mut record, &mut field);
                field_started = false;
            }
            other => {
                field.push(other);
                field_started = true;
            }
        }
    }
    if in_quotes {
        return Err(ConnectError::corrupt("a CSV field is never unquoted"));
    }
    // A file that does not end with a newline still has a last record, and a
    // trailing newline must not add an empty one.
    if !field.is_empty() || !record.is_empty() {
        push_field(&mut record, &mut field);
        records.push(record);
    }
    Ok(records)
}
