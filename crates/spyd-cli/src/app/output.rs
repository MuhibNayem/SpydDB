//! Rendering results and API answers in every output format.

use std::io::Write;

use comfy_table::{CellAlignment, ContentArrangement, Table, presets};
use serde_json::{Map, Value as JsonValue};

use super::error::{CliError, CliResult};
use super::result::ResultSet;

/// How results are printed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, Default)]
pub enum Format {
    /// Aligned columns (the default on a terminal).
    #[default]
    Table,
    /// One `column | value` block per row.
    Expanded,
    /// A JSON array of objects (or the API answer as returned).
    Json,
    /// One JSON object per line.
    Ndjson,
    /// RFC 4180 CSV with a header row.
    Csv,
    /// Tab-separated values with a header row.
    Tsv,
    /// YAML.
    Yaml,
}

impl Format {
    /// Parse a format name from a profile.
    pub fn from_name(name: &str) -> Option<Format> {
        <Format as clap::ValueEnum>::from_str(name, true).ok()
    }
}

/// Printing options shared by every command.
#[derive(Debug, Clone)]
pub struct Printer {
    pub format: Format,
    /// Text shown for null in tables.
    pub null: String,
    /// Print the header row (tables, CSV, TSV).
    pub header: bool,
    /// Print row counts and timings.
    pub footer: bool,
}

impl Default for Printer {
    fn default() -> Self {
        Printer {
            format: Format::Table,
            null: String::new(),
            header: true,
            footer: true,
        }
    }
}

fn terminal_width() -> Option<u16> {
    // SAFETY: TIOCGWINSZ fills a winsize; a failing call leaves it zeroed.
    unsafe {
        let mut size: libc::winsize = std::mem::zeroed();
        if libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, &mut size) == 0 && size.ws_col > 0 {
            return Some(size.ws_col);
        }
    }
    None
}

/// Whether standard output is a terminal.
pub fn stdout_is_terminal() -> bool {
    // SAFETY: isatty only inspects the descriptor.
    unsafe { libc::isatty(libc::STDOUT_FILENO) == 1 }
}

fn csv_field(text: &str, separator: char) -> String {
    if text.contains(separator) || text.contains('"') || text.contains('\n') || text.contains('\r')
    {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_owned()
    }
}

impl Printer {
    /// Render a statement result.
    pub fn result(&self, result: &ResultSet) -> String {
        let mut out = String::new();
        if !result.has_rows() {
            match &result.message {
                Some(message) => out.push_str(message),
                None => out.push_str(&format!("OK, {} affected", result.affected)),
            }
            out.push('\n');
            return out;
        }
        let names: Vec<&str> = result
            .columns
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        match self.format {
            Format::Table => {
                let mut table = Table::new();
                table
                    .load_preset(presets::UTF8_HORIZONTAL_ONLY)
                    .set_content_arrangement(ContentArrangement::Dynamic);
                if let Some(width) = terminal_width() {
                    table.set_width(width);
                }
                if self.header {
                    table.set_header(names.iter().copied());
                }
                for row in &result.rows {
                    table.add_row(row.iter().map(|cell| {
                        let mut text = comfy_table::Cell::new(cell.display(&self.null));
                        if cell.is_numeric() {
                            text = text.set_alignment(CellAlignment::Right);
                        }
                        text
                    }));
                }
                out.push_str(&table.to_string());
                out.push('\n');
            }
            Format::Expanded => {
                let width = names
                    .iter()
                    .map(|name| name.chars().count())
                    .max()
                    .unwrap_or(0);
                for (index, row) in result.rows.iter().enumerate() {
                    out.push_str(&format!(
                        "-[ row {} ]{}\n",
                        index + 1,
                        "-".repeat(width.saturating_sub(4).max(4))
                    ));
                    for (name, cell) in names.iter().zip(row) {
                        out.push_str(&format!("{name:<width$} | {}\n", cell.display(&self.null)));
                    }
                }
            }
            Format::Json => {
                let rows: Vec<JsonValue> = result
                    .rows
                    .iter()
                    .map(|row| row_object(&names, row))
                    .collect();
                out.push_str(&serde_json::to_string_pretty(&rows).unwrap_or_default());
                out.push('\n');
            }
            Format::Ndjson => {
                for row in &result.rows {
                    out.push_str(&row_object(&names, row).to_string());
                    out.push('\n');
                }
            }
            Format::Csv | Format::Tsv => {
                let separator = if self.format == Format::Csv {
                    ','
                } else {
                    '\t'
                };
                if self.header {
                    out.push_str(
                        &names
                            .iter()
                            .map(|name| csv_field(name, separator))
                            .collect::<Vec<_>>()
                            .join(&separator.to_string()),
                    );
                    out.push('\n');
                }
                for row in &result.rows {
                    out.push_str(
                        &row.iter()
                            .map(|cell| csv_field(&cell.display(""), separator))
                            .collect::<Vec<_>>()
                            .join(&separator.to_string()),
                    );
                    out.push('\n');
                }
            }
            Format::Yaml => {
                let rows: Vec<JsonValue> = result
                    .rows
                    .iter()
                    .map(|row| row_object(&names, row))
                    .collect();
                out.push_str(&yaml(&JsonValue::Array(rows)));
            }
        }
        if self.footer && matches!(self.format, Format::Table | Format::Expanded) {
            let count = result.rows.len();
            out.push_str(&format!(
                "({count} row{})\n",
                if count == 1 { "" } else { "s" }
            ));
        }
        out
    }

    /// Render an API answer.
    pub fn json(&self, value: &JsonValue) -> String {
        match self.format {
            Format::Json => format!(
                "{}\n",
                serde_json::to_string_pretty(value).unwrap_or_default()
            ),
            Format::Ndjson => match value {
                JsonValue::Array(items) => items.iter().map(|item| format!("{item}\n")).collect(),
                other => format!("{other}\n"),
            },
            Format::Yaml => yaml(value),
            Format::Table | Format::Expanded | Format::Csv | Format::Tsv => match tabular(value) {
                Some(result) => self.result(&result),
                None => format!(
                    "{}\n",
                    serde_json::to_string_pretty(value).unwrap_or_default()
                ),
            },
        }
    }
}

fn row_object(names: &[&str], row: &[super::result::Cell]) -> JsonValue {
    let mut object = Map::new();
    for (name, cell) in names.iter().zip(row) {
        object.insert((*name).to_owned(), cell.to_json());
    }
    JsonValue::Object(object)
}

/// An array of objects, or an object holding exactly one, as a result set;
/// any other object as a two-column property list.
fn tabular(value: &JsonValue) -> Option<ResultSet> {
    use super::result::Cell;
    let rows_of = |items: &Vec<JsonValue>| -> Option<ResultSet> {
        if items.is_empty() || !items.iter().all(JsonValue::is_object) {
            return None;
        }
        let mut columns: Vec<String> = Vec::new();
        for item in items {
            for key in item
                .as_object()
                .into_iter()
                .flat_map(|object| object.keys())
            {
                if !columns.contains(key) {
                    columns.push(key.clone());
                }
            }
        }
        Some(ResultSet {
            columns: columns
                .iter()
                .map(|name| (name.clone(), String::new()))
                .collect(),
            rows: items
                .iter()
                .map(|item| {
                    columns
                        .iter()
                        .map(|name| Cell::from_json(&item[name]))
                        .collect()
                })
                .collect(),
            ..ResultSet::default()
        })
    };
    match value {
        JsonValue::Array(items) => rows_of(items),
        JsonValue::Object(object) => {
            let arrays: Vec<&Vec<JsonValue>> =
                object.values().filter_map(JsonValue::as_array).collect();
            if arrays.len() == 1
                && object.len() <= 3
                && let Some(result) = rows_of(arrays[0])
            {
                return Some(result);
            }
            Some(ResultSet {
                columns: vec![
                    ("key".to_owned(), String::new()),
                    ("value".to_owned(), String::new()),
                ],
                rows: object
                    .iter()
                    .map(|(key, value)| vec![Cell::Text(key.clone()), Cell::from_json(value)])
                    .collect(),
                ..ResultSet::default()
            })
        }
        _ => None,
    }
}

fn yaml_scalar(text: &str) -> String {
    let plain = !text.is_empty()
        && !text.starts_with(|c: char| c.is_whitespace() || "-?:,[]{}#&*!|>'\"%@`".contains(c))
        && !text.ends_with(char::is_whitespace)
        && !text.contains(": ")
        && !text.contains(" #")
        && !text.contains('\n')
        && !matches!(
            text.to_ascii_lowercase().as_str(),
            "true" | "false" | "null" | "yes" | "no" | "on" | "off" | "~"
        )
        && text.parse::<f64>().is_err();
    if plain {
        text.to_owned()
    } else {
        serde_json::to_string(text).unwrap_or_default()
    }
}

/// YAML for a JSON value (block style, strings quoted when ambiguous).
pub fn yaml(value: &JsonValue) -> String {
    fn write(value: &JsonValue, indent: usize, out: &mut String) {
        let pad = "  ".repeat(indent);
        match value {
            JsonValue::Object(object) if !object.is_empty() => {
                for (key, child) in object {
                    match child {
                        JsonValue::Object(inner) if !inner.is_empty() => {
                            out.push_str(&format!("{pad}{}:\n", yaml_scalar(key)));
                            write(child, indent + 1, out);
                        }
                        JsonValue::Array(items) if !items.is_empty() => {
                            out.push_str(&format!("{pad}{}:\n", yaml_scalar(key)));
                            write(child, indent, out);
                        }
                        _ => {
                            out.push_str(&format!("{pad}{}: {}\n", yaml_scalar(key), inline(child)))
                        }
                    }
                }
            }
            JsonValue::Array(items) if !items.is_empty() => {
                for item in items {
                    match item {
                        JsonValue::Object(inner) if !inner.is_empty() => {
                            let mut nested = String::new();
                            write(item, indent + 1, &mut nested);
                            let trimmed = nested.trim_start_matches(' ');
                            out.push_str(&format!("{pad}- {trimmed}"));
                        }
                        JsonValue::Array(inner) if !inner.is_empty() => {
                            out.push_str(&format!("{pad}-\n"));
                            write(item, indent + 1, out);
                        }
                        _ => out.push_str(&format!("{pad}- {}\n", inline(item))),
                    }
                }
            }
            other => out.push_str(&format!("{pad}{}\n", inline(other))),
        }
    }
    fn inline(value: &JsonValue) -> String {
        match value {
            JsonValue::Null => "null".to_owned(),
            JsonValue::Bool(value) => value.to_string(),
            JsonValue::Number(number) => number.to_string(),
            JsonValue::String(text) => yaml_scalar(text),
            JsonValue::Array(_) => "[]".to_owned(),
            JsonValue::Object(_) => "{}".to_owned(),
        }
    }
    let mut out = String::new();
    write(value, 0, &mut out);
    out
}

/// Print `text`, through `$PAGER` (default `less -FRX`) when it is taller than
/// the terminal and `page` is on.
pub fn emit(text: &str, page: bool) -> CliResult<()> {
    let lines = text.lines().count();
    let height = {
        // SAFETY: see terminal_width.
        unsafe {
            let mut size: libc::winsize = std::mem::zeroed();
            if libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, &mut size) == 0 {
                usize::from(size.ws_row)
            } else {
                0
            }
        }
    };
    if page && stdout_is_terminal() && height > 0 && lines + 2 > height {
        let pager = std::env::var("PAGER").unwrap_or_else(|_| "less -FRX".to_owned());
        let mut parts = pager.split_whitespace();
        if let Some(program) = parts.next()
            && let Ok(mut child) = std::process::Command::new(program)
                .args(parts)
                .stdin(std::process::Stdio::piped())
                .spawn()
        {
            if let Some(stdin) = child.stdin.as_mut() {
                let _ = stdin.write_all(text.as_bytes());
            }
            let _ = child.wait();
            return Ok(());
        }
    }
    let mut stdout = std::io::stdout().lock();
    match stdout
        .write_all(text.as_bytes())
        .and_then(|()| stdout.flush())
    {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        Err(error) => Err(CliError::Other(error.to_string())),
    }
}
