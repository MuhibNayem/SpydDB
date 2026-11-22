//! Bulk export of a query result to CSV, JSON, or newline-delimited JSON.
//!
//! The native `--dump` image is the full-fidelity backup format: it rebuilds a
//! database exactly. This module is the other half of the story, an
//! interchange format that ordinary tools can read. It writes the rows of one
//! read-only query and nothing else, so it never claims to be a backup.
//!
//! Three formats are defined:
//!
//! - **csv** — RFC 4180 quoting with the PostgreSQL `COPY ... CSV` conventions.
//!   A record is one header line (unless `--export-no-header`) followed by one
//!   line per row, in the order the query returned the columns. `NULL` is an
//!   unquoted empty field and an empty string is `""`, so the two stay
//!   distinguishable. A field is quoted when it is empty or holds a comma, a
//!   double quote, a line feed, or a carriage return; a double quote inside a
//!   quoted field is doubled.
//! - **json** — one array holding one object per row. The keys are the column
//!   names in query order, and a value keeps its JSON type: an integer is a
//!   number, a boolean is `true` or `false`, and `NULL` is `null`.
//! - **ndjson** — the same object per row, one document per line, which a
//!   reader can consume without holding the whole file.
//!
//! CSV has no type system, so values are written as the canonical text of the
//! engine ([`sonic_query::types::display`]) with decimals spelled exactly;
//! [`write_columns`] writes the column names and declared types beside the
//! file for a reader that needs them. JSON carries the common scalar types
//! natively and uses the documented extended forms for the rest: a timestamp
//! is an ISO-8601 UTC string, a date is `YYYY-MM-DD`, a uuid is its canonical
//! text, `bytes` is lowercase hexadecimal, a vector is an array of numbers, an
//! array is an array, a geo point is `{"lat": …, "lng": …}`, and an enum is
//! its variant text.
//!
//! A value that the chosen format cannot represent faithfully is refused with
//! an error that names the column, and the export writes no file: an array in
//! CSV (its text is ambiguous), a composite in CSV, a non-finite float in
//! either format, an enum without its type, or two columns with the same name
//! in JSON.
//!
//! Rows are streamed from the executor into the writer, so the memory a
//! statement holds does not grow with the number of exported rows. The target
//! is written to a temporary file in the same directory and renamed into place
//! only after every row has been written, so an interrupted export leaves the
//! previous file untouched and never a half-written one.

use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use flate2::Compression;
use flate2::write::GzEncoder;
use serde::Serialize;
use sonic_core::types::datum::{DataType, MAX_ARRAY_DEPTH, Value};
use sonic_core::{SonicError, SonicResult};
use sonic_query::security::Session;
use sonic_query::types::{display, format_decimal};
use sonic_query::{Database, QueryStreamSink, ResultColumn};

/// The size of the write buffer in front of the target file.
const BUFFER_BYTES: usize = 64 * 1024;

/// The `format` field of the column description that [`write_columns`] writes.
pub const COLUMNS_FORMAT: &str = "sonicdb-export-columns";
/// The version of the column description that [`write_columns`] writes.
pub const COLUMNS_VERSION: u32 = 1;

static TEMPORARY_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// The formats that a bulk export can write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportFormat {
    /// Comma-separated values with a header line.
    Csv,
    /// One JSON array holding one object per row.
    Json,
    /// One JSON object per line.
    Ndjson,
}

impl ExportFormat {
    /// Read a format name from a command line.
    pub fn parse(text: &str) -> SonicResult<ExportFormat> {
        match text.to_ascii_lowercase().as_str() {
            "csv" => Ok(ExportFormat::Csv),
            "json" => Ok(ExportFormat::Json),
            "ndjson" | "jsonl" => Ok(ExportFormat::Ndjson),
            other => Err(invalid(format!(
                "`{other}` is not an export format; use one of csv, json, ndjson"
            ))),
        }
    }

    /// The name of the format.
    pub fn as_str(self) -> &'static str {
        match self {
            ExportFormat::Csv => "csv",
            ExportFormat::Json => "json",
            ExportFormat::Ndjson => "ndjson",
        }
    }

    /// Guess a format from the extension of a target path.
    ///
    /// A trailing `.gz` is ignored, so `rows.csv.gz` is CSV. A name with no
    /// extension, or with one that is not a format, yields `None`.
    pub fn from_path(path: &Path) -> Option<ExportFormat> {
        let name = path.file_name()?.to_string_lossy().to_ascii_lowercase();
        let name = name.strip_suffix(".gz").unwrap_or(&name);
        let extension = name.rsplit_once('.')?.1;
        match extension {
            "csv" => Some(ExportFormat::Csv),
            "json" => Some(ExportFormat::Json),
            "ndjson" | "jsonl" => Some(ExportFormat::Ndjson),
            _ => None,
        }
    }
}

/// The optional compression of an export file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportCompression {
    /// No compression.
    None,
    /// A gzip stream with a zero modification time, so the same rows produce
    /// the same bytes.
    Gzip,
}

impl ExportCompression {
    /// Read a compression name from a command line.
    pub fn parse(text: &str) -> SonicResult<ExportCompression> {
        match text.to_ascii_lowercase().as_str() {
            "none" | "plain" => Ok(ExportCompression::None),
            "gzip" | "gz" => Ok(ExportCompression::Gzip),
            other => Err(invalid(format!(
                "`{other}` is not an export compression; use none or gzip"
            ))),
        }
    }

    /// The name of the compression.
    pub fn as_str(self) -> &'static str {
        match self {
            ExportCompression::None => "none",
            ExportCompression::Gzip => "gzip",
        }
    }
}

/// What to write and how, for one [`export_query`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportOptions {
    /// The file format.
    pub format: ExportFormat,
    /// The compression of the file.
    pub compression: ExportCompression,
    /// Whether a CSV export writes its header line. It has no effect on the
    /// JSON formats, which name every value in each row.
    pub header: bool,
    /// Whether an existing target may be replaced. A target that exists and is
    /// not a regular file is refused either way.
    pub overwrite: bool,
}

impl Default for ExportOptions {
    fn default() -> ExportOptions {
        ExportOptions {
            format: ExportFormat::Csv,
            compression: ExportCompression::None,
            header: true,
            overwrite: false,
        }
    }
}

/// One column of an export, in the order the query returned it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportColumn {
    /// The column name as the engine reports it.
    pub name: String,
    /// The declared type of the column.
    pub data_type: DataType,
}

/// What an export wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportSummary {
    /// The number of rows written.
    pub rows: u64,
    /// The size of the written file in bytes.
    pub bytes: u64,
    /// The format that was written.
    pub format: ExportFormat,
    /// The compression that was applied.
    pub compression: ExportCompression,
    /// The columns, in the order they were written.
    pub columns: Vec<ExportColumn>,
}

impl ExportSummary {
    /// A one-line description for an operator log.
    pub fn describe(&self, path: &Path) -> String {
        let compression = match self.compression {
            ExportCompression::None => String::new(),
            other => format!(", {}", other.as_str()),
        };
        format!(
            "exported {} rows in {} columns to {} ({}{compression}, {} bytes)",
            self.rows,
            self.columns.len(),
            path.display(),
            self.format.as_str(),
            self.bytes
        )
    }
}

/// Write the rows of `source` to `path`.
///
/// `source` must be a read-only query; a write, a procedure call, and a
/// `system` command are refused before any file is created. Rows are streamed
/// from the executor, so the memory the statement uses does not grow with the
/// number of exported rows.
///
/// The file appears at `path` only when every row has been written. An
/// existing file is replaced only when [`ExportOptions::overwrite`] is set, and
/// a symbolic link at the target is always refused.
pub fn export_query(
    database: &Database,
    session: &Session,
    source: &str,
    path: &Path,
    options: &ExportOptions,
) -> SonicResult<ExportSummary> {
    let prepared = database.prepare_as(session, source)?;
    if !prepared.is_query() {
        return Err(invalid(
            "the export source must be a read-only query; a write, a procedure call, or a \
             `system` command cannot be exported",
        ));
    }
    let (mut target, file) = TemporaryFile::create(path, options.overwrite)?;
    let mut out =
        BufWriter::with_capacity(BUFFER_BYTES, CompressedFile::new(file, options.compression));
    let mut sink = ExportSink::new(&mut out, options);
    let executed = database.execute_prepared_query_stream_as(
        session,
        &prepared,
        &[],
        &HashMap::new(),
        None,
        &mut sink,
    )?;
    let columns = sink.column_list().to_vec();
    sink.finish()?;
    let rows = sink.rows();
    debug_assert_eq!(rows, executed.affected);
    drop(sink);
    out.flush()?;
    let encoder = out
        .into_inner()
        .map_err(|error| SonicError::Io(error.into_error()))?;
    let file = encoder.finish()?;
    let bytes = file.metadata()?.len();
    drop(file);
    target.commit()?;
    Ok(ExportSummary {
        rows,
        bytes,
        format: options.format,
        compression: options.compression,
        columns,
    })
}

/// Write the name and declared type of every exported column to `path`.
///
/// This is the companion of a CSV export, which has no room for types. The
/// document is a JSON object with a `format`, a `version`, and a `columns`
/// array in query order. It is written the same way as an export: to a
/// temporary file that is renamed into place, and only when every byte has
/// been written.
pub fn write_columns(path: &Path, columns: &[ExportColumn], overwrite: bool) -> SonicResult<()> {
    #[derive(Serialize)]
    struct Entry<'a> {
        name: &'a str,
        #[serde(rename = "type")]
        data_type: String,
    }

    #[derive(Serialize)]
    struct Document<'a> {
        format: &'static str,
        version: u32,
        columns: Vec<Entry<'a>>,
    }

    let document = Document {
        format: COLUMNS_FORMAT,
        version: COLUMNS_VERSION,
        columns: columns
            .iter()
            .map(|column| Entry {
                name: &column.name,
                data_type: column.data_type.to_string(),
            })
            .collect(),
    };
    let bytes = serde_json::to_vec_pretty(&document)
        .map_err(|error| invalid(format!("the column description cannot be encoded: {error}")))?;
    let (mut target, mut file) = TemporaryFile::create(path, overwrite)?;
    file.write_all(&bytes)?;
    file.flush()?;
    drop(file);
    target.commit()
}

/// A file that appears at its final path only after [`TemporaryFile::commit`].
struct TemporaryFile {
    target: PathBuf,
    temporary: PathBuf,
    committed: bool,
}

impl TemporaryFile {
    /// Validate the target and create a private temporary file beside it.
    fn create(path: &Path, overwrite: bool) -> SonicResult<(TemporaryFile, File)> {
        validate_target(path, overwrite)?;
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
            _ => PathBuf::from("."),
        };
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .ok_or_else(|| invalid(format!("`{}` does not name a file", path.display())))?;
        for _ in 0..64 {
            let sequence = TEMPORARY_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let temporary = parent.join(format!(
                ".{name}.sonic-export-{}-{sequence}",
                std::process::id()
            ));
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)
            {
                Ok(file) => {
                    return Ok((
                        TemporaryFile {
                            target: path.to_path_buf(),
                            temporary,
                            committed: false,
                        },
                        file,
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(invalid(format!(
                        "the export target `{}` cannot be created: {error}",
                        path.display()
                    )));
                }
            }
        }
        Err(invalid(
            "a temporary file name beside the export target cannot be allocated",
        ))
    }

    /// Publish the temporary file at the target path.
    fn commit(&mut self) -> SonicResult<()> {
        fs::rename(&self.temporary, &self.target).map_err(|error| {
            invalid(format!(
                "the export target `{}` cannot be renamed into place: {error}",
                self.target.display()
            ))
        })?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        if !self.committed {
            let _ = fs::remove_file(&self.temporary);
        }
    }
}

/// Refuse a target that is not a plain, writable file path.
fn validate_target(path: &Path, overwrite: bool) -> SonicResult<()> {
    if path.as_os_str().is_empty() {
        return Err(invalid("the export target is empty"));
    }
    if path.file_name().is_none_or(|name| name.is_empty()) {
        return Err(invalid(format!(
            "`{}` does not name an export file",
            path.display()
        )));
    }
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let metadata = fs::metadata(parent).map_err(|error| {
        invalid(format!(
            "the export directory `{}` cannot be read: {error}",
            parent.display()
        ))
    })?;
    if !metadata.is_dir() {
        return Err(invalid(format!(
            "`{}` is not a directory",
            parent.display()
        )));
    }
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            let kind = metadata.file_type();
            if kind.is_symlink() {
                return Err(invalid(format!(
                    "the export target `{}` is a symbolic link; export to a regular file",
                    path.display()
                )));
            }
            if kind.is_dir() {
                return Err(invalid(format!(
                    "the export target `{}` is a directory",
                    path.display()
                )));
            }
            if !overwrite {
                return Err(invalid(format!(
                    "the export target `{}` already exists; pass --export-overwrite to replace it",
                    path.display()
                )));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(invalid(format!(
                "the export target `{}` cannot be inspected: {error}",
                path.display()
            )));
        }
    }
    Ok(())
}

/// The target file, optionally wrapped in a gzip stream.
enum CompressedFile {
    Plain(File),
    Gzip(Box<GzEncoder<File>>),
}

impl CompressedFile {
    fn new(file: File, compression: ExportCompression) -> CompressedFile {
        match compression {
            ExportCompression::None => CompressedFile::Plain(file),
            ExportCompression::Gzip => {
                CompressedFile::Gzip(Box::new(GzEncoder::new(file, Compression::default())))
            }
        }
    }

    /// Close the stream and return the file. A gzip stream writes its trailer
    /// here; a plain file is simply handed back.
    fn finish(self) -> SonicResult<File> {
        match self {
            CompressedFile::Plain(file) => Ok(file),
            CompressedFile::Gzip(encoder) => encoder.finish().map_err(SonicError::Io),
        }
    }
}

impl Write for CompressedFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            CompressedFile::Plain(file) => file.write(buffer),
            CompressedFile::Gzip(encoder) => encoder.write(buffer),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            CompressedFile::Plain(file) => file.flush(),
            CompressedFile::Gzip(encoder) => encoder.flush(),
        }
    }
}

/// The streaming sink that encodes one row at a time.
struct ExportSink<'a, W: Write> {
    writer: &'a mut W,
    format: ExportFormat,
    header: bool,
    columns: Vec<ExportColumn>,
    rows: u64,
    described: bool,
    first_row: bool,
    finished: bool,
    field: String,
}

impl<'a, W: Write> ExportSink<'a, W> {
    fn new(writer: &'a mut W, options: &ExportOptions) -> ExportSink<'a, W> {
        ExportSink {
            writer,
            format: options.format,
            header: options.header,
            columns: Vec::new(),
            rows: 0,
            described: false,
            first_row: true,
            finished: false,
            field: String::new(),
        }
    }

    fn column_list(&self) -> &[ExportColumn] {
        &self.columns
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    /// Close the encoding. A JSON array gets its closing bracket; the other
    /// formats end with the last row.
    fn finish(&mut self) -> SonicResult<()> {
        if self.finished {
            return Ok(());
        }
        if self.format == ExportFormat::Json && self.described {
            self.writer
                .write_all(if self.first_row { b"]\n" } else { b"\n]\n" })?;
        }
        self.writer.flush()?;
        self.finished = true;
        Ok(())
    }

    fn write_header(&mut self) -> SonicResult<()> {
        for (index, column) in self.columns.iter().enumerate() {
            if index > 0 {
                self.writer.write_all(b",")?;
            }
            write_csv_field(&mut *self.writer, &column.name)?;
        }
        self.writer.write_all(b"\n")?;
        Ok(())
    }

    fn write_csv_row(&mut self, row: &[Value]) -> SonicResult<()> {
        for (index, (value, column)) in row.iter().zip(&self.columns).enumerate() {
            if index > 0 {
                self.writer.write_all(b",")?;
            }
            if matches!(value, Value::Null) {
                continue;
            }
            self.field.clear();
            write_text(&mut self.field, value, &column.data_type)
                .map_err(|error| column_error(error, &column.name))?;
            write_csv_field(&mut *self.writer, &self.field)?;
        }
        self.writer.write_all(b"\n")?;
        Ok(())
    }

    fn write_json_row(&mut self, row: &[Value]) -> SonicResult<()> {
        if self.format == ExportFormat::Json {
            if self.first_row {
                self.first_row = false;
                self.writer.write_all(b"\n")?;
            } else {
                self.writer.write_all(b",\n")?;
            }
        }
        self.writer.write_all(b"{")?;
        for (index, (value, column)) in row.iter().zip(&self.columns).enumerate() {
            if index > 0 {
                self.writer.write_all(b",")?;
            }
            write_json_string(&mut *self.writer, &column.name)?;
            self.writer.write_all(b":")?;
            write_json_value(&mut *self.writer, value, Some(&column.data_type), 0)
                .map_err(|error| column_error(error, &column.name))?;
        }
        self.writer.write_all(b"}")?;
        if self.format == ExportFormat::Ndjson {
            self.writer.write_all(b"\n")?;
        }
        Ok(())
    }
}

impl<W: Write> QueryStreamSink for ExportSink<'_, W> {
    fn columns(&mut self, columns: &[ResultColumn]) -> SonicResult<()> {
        if self.described {
            return Err(invalid("the export received a second column description"));
        }
        self.described = true;
        self.columns = columns
            .iter()
            .map(|column| ExportColumn {
                name: column.name.clone(),
                data_type: column.data_type.clone(),
            })
            .collect();
        match self.format {
            ExportFormat::Csv => {
                if self.header {
                    self.write_header()?;
                }
            }
            ExportFormat::Json | ExportFormat::Ndjson => {
                if let Some(name) = duplicate_name(&self.columns) {
                    return Err(invalid(format!(
                        "a JSON object cannot hold two columns named `{name}`; give one an alias"
                    )));
                }
                if self.format == ExportFormat::Json {
                    self.writer.write_all(b"[")?;
                }
            }
        }
        Ok(())
    }

    fn row(&mut self, row: &[Value]) -> SonicResult<()> {
        if row.len() != self.columns.len() {
            return Err(invalid(format!(
                "the export received a row of {} values, but {} columns were described",
                row.len(),
                self.columns.len()
            )));
        }
        match self.format {
            ExportFormat::Csv => self.write_csv_row(row)?,
            ExportFormat::Json | ExportFormat::Ndjson => self.write_json_row(row)?,
        }
        self.rows += 1;
        Ok(())
    }
}

/// The first name that appears twice, if any.
fn duplicate_name(columns: &[ExportColumn]) -> Option<&str> {
    let mut seen = BTreeSet::new();
    for column in columns {
        if !seen.insert(column.name.as_str()) {
            return Some(&column.name);
        }
    }
    None
}

/// Attach the column name to a refusal raised while writing one value.
fn column_error(error: SonicError, name: &str) -> SonicError {
    match error {
        SonicError::InvalidArgument(message) => {
            invalid(format!("column `{name}` cannot be exported: {message}"))
        }
        other => other,
    }
}

/// Write one CSV field, quoting it when the conventions require it.
fn write_csv_field<W: Write>(writer: &mut W, text: &str) -> SonicResult<()> {
    let needs_quotes = text.is_empty()
        || text
            .as_bytes()
            .iter()
            .any(|byte| matches!(byte, b',' | b'"' | b'\n' | b'\r'));
    if !needs_quotes {
        writer.write_all(text.as_bytes())?;
        return Ok(());
    }
    let bytes = text.as_bytes();
    writer.write_all(b"\"")?;
    let mut start = 0;
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b'"' {
            writer.write_all(&bytes[start..=index])?;
            writer.write_all(b"\"")?;
            start = index + 1;
        }
    }
    writer.write_all(&bytes[start..])?;
    writer.write_all(b"\"")?;
    Ok(())
}

/// Write one JSON string, escaping the characters that JSON reserves.
fn write_json_string<W: Write>(writer: &mut W, text: &str) -> SonicResult<()> {
    let bytes = text.as_bytes();
    writer.write_all(b"\"")?;
    let mut start = 0;
    for (index, byte) in bytes.iter().enumerate() {
        let replacement: &[u8] = match byte {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x08 => b"\\b",
            0x0c => b"\\f",
            0x00..=0x1f => {
                writer.write_all(&bytes[start..index])?;
                write!(writer, "\\u{byte:04x}")?;
                start = index + 1;
                continue;
            }
            _ => continue,
        };
        writer.write_all(&bytes[start..index])?;
        writer.write_all(replacement)?;
        start = index + 1;
    }
    writer.write_all(&bytes[start..])?;
    writer.write_all(b"\"")?;
    Ok(())
}

/// Write one value as JSON, using the declared type for the types JSON lacks.
///
/// `depth` counts the arrays that enclose this value, so a value that nests
/// deeper than a stored array may is refused rather than written forever.
fn write_json_value<W: Write>(
    writer: &mut W,
    value: &Value,
    data_type: Option<&DataType>,
    depth: usize,
) -> SonicResult<()> {
    match value {
        Value::Null => writer.write_all(b"null")?,
        Value::Bool(value) => writer.write_all(if *value { b"true" } else { b"false" })?,
        Value::U8(value) => write!(writer, "{value}")?,
        Value::U16(value) => write!(writer, "{value}")?,
        Value::U32(value) => write!(writer, "{value}")?,
        Value::U64(value) => write!(writer, "{value}")?,
        Value::I8(value) => write!(writer, "{value}")?,
        Value::I16(value) => write!(writer, "{value}")?,
        Value::I32(value) => write!(writer, "{value}")?,
        Value::I64(value) => write!(writer, "{value}")?,
        // The shortest text that reads back as the same float: for `f32` that
        // is the shortest `f32` form, which an `f64` reader narrows back to
        // the same bits.
        Value::F32(value) => {
            if !value.is_finite() {
                return Err(non_finite(f64::from(*value)));
            }
            write!(writer, "{value}")?;
        }
        Value::F64(value) => {
            if !value.is_finite() {
                return Err(non_finite(*value));
            }
            write!(writer, "{value}")?;
        }
        // A decimal is written from its exact mantissa and scale, never
        // through a float.
        Value::Decimal { mantissa, scale } => {
            writer.write_all(format_decimal(*mantissa, *scale).as_bytes())?;
        }
        Value::String(text) | Value::Text(text) => write_json_string(writer, text)?,
        Value::Bytes(bytes) => write_json_string(writer, &hexadecimal(bytes))?,
        Value::Json(document) => serde_json::to_writer(&mut *writer, document)
            .map_err(|error| invalid(format!("a JSON document cannot be encoded: {error}")))?,
        Value::Vector(items) => {
            if let Some(item) = items.iter().find(|item| !item.is_finite()) {
                return Err(non_finite(f64::from(*item)));
            }
            writer.write_all(b"[")?;
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    writer.write_all(b",")?;
                }
                write!(writer, "{item}")?;
            }
            writer.write_all(b"]")?;
        }
        Value::GeoPoint { lat, lng } => {
            if !lat.is_finite() || !lng.is_finite() {
                return Err(invalid(format!(
                    "JSON has no representation for the non-finite geo point ({lat}, {lng})"
                )));
            }
            write!(writer, "{{\"lat\":{lat},\"lng\":{lng}}}")?;
        }
        Value::Enum(index) => {
            let label = match data_type {
                Some(DataType::Enum { variants }) => variants.get(usize::from(*index)),
                _ => None,
            };
            let Some(label) = label else {
                return Err(invalid(format!(
                    "the enum value #{index} has no variant in the declared column type"
                )));
            };
            write_json_string(writer, label)?;
        }
        Value::Array(items) => {
            if depth >= MAX_ARRAY_DEPTH {
                return Err(invalid(
                    "the array is nested more deeply than a stored array may be",
                ));
            }
            let element = data_type.and_then(DataType::array_element);
            writer.write_all(b"[")?;
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    writer.write_all(b",")?;
                }
                write_json_value(writer, item, element, depth + 1)?;
            }
            writer.write_all(b"]")?;
        }
        Value::Composite(composite) => {
            writer.write_all(b"{")?;
            for (index, (name, item)) in composite.fields.iter().enumerate() {
                if index > 0 {
                    writer.write_all(b",")?;
                }
                write_json_string(writer, name)?;
                writer.write_all(b":")?;
                write_json_value(writer, item, None, depth + 1)?;
            }
            writer.write_all(b"}")?;
        }
        Value::Timestamp(_)
        | Value::Date(_)
        | Value::Uuid(_)
        | Value::Inet(_)
        | Value::Cidr(_)
        | Value::Macaddr(_)
        | Value::Bit(_)
        | Value::Xml(_)
        | Value::Range(_) => write_json_string(writer, &display(value))?,
    }
    Ok(())
}

/// Write one value as canonical CSV text into `out`.
fn write_text(out: &mut String, value: &Value, data_type: &DataType) -> SonicResult<()> {
    match value {
        Value::Null => {}
        Value::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        Value::U8(value) => out.push_str(&value.to_string()),
        Value::U16(value) => out.push_str(&value.to_string()),
        Value::U32(value) => out.push_str(&value.to_string()),
        Value::U64(value) => out.push_str(&value.to_string()),
        Value::I8(value) => out.push_str(&value.to_string()),
        Value::I16(value) => out.push_str(&value.to_string()),
        Value::I32(value) => out.push_str(&value.to_string()),
        Value::I64(value) => out.push_str(&value.to_string()),
        Value::F32(value) => {
            if !value.is_finite() {
                return Err(non_finite(f64::from(*value)));
            }
            out.push_str(&value.to_string());
        }
        Value::F64(value) => {
            if !value.is_finite() {
                return Err(non_finite(*value));
            }
            out.push_str(&value.to_string());
        }
        Value::Decimal { mantissa, scale } => out.push_str(&format_decimal(*mantissa, *scale)),
        Value::String(text) | Value::Text(text) => out.push_str(text),
        Value::Bytes(bytes) => out.push_str(&hexadecimal(bytes)),
        Value::Json(document) => out.push_str(&document.to_string()),
        Value::Vector(items) => {
            if let Some(item) = items.iter().find(|item| !item.is_finite()) {
                return Err(non_finite(f64::from(*item)));
            }
            out.push_str(&display(value));
        }
        Value::Enum(index) => {
            let label = match data_type {
                DataType::Enum { variants } => variants.get(usize::from(*index)),
                _ => None,
            };
            let Some(label) = label else {
                return Err(invalid(format!(
                    "the enum value #{index} has no variant in the declared column type"
                )));
            };
            out.push_str(label);
        }
        Value::Array(_) => {
            return Err(invalid(
                "a CSV field cannot represent an array without losing its element boundaries; \
                 export it as json",
            ));
        }
        Value::Composite(composite) => {
            return Err(invalid(format!(
                "a CSV field cannot represent the composite `{}`; export it as json",
                composite.name
            )));
        }
        Value::Timestamp(_)
        | Value::Date(_)
        | Value::Uuid(_)
        | Value::Inet(_)
        | Value::Cidr(_)
        | Value::Macaddr(_)
        | Value::Bit(_)
        | Value::Xml(_)
        | Value::Range(_)
        | Value::GeoPoint { .. } => out.push_str(&display(value)),
    }
    Ok(())
}

/// The refusal for a float that JSON cannot hold.
fn non_finite(value: f64) -> SonicError {
    invalid(format!(
        "JSON has no representation for the non-finite number `{value}`; export csv, or replace \
         the value"
    ))
}

/// Lowercase hexadecimal, the text form of a `bytes` value.
fn hexadecimal(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(hex_digit(byte >> 4));
        text.push(hex_digit(byte & 0x0f));
    }
    text
}

fn hex_digit(nibble: u8) -> char {
    char::from(match nibble {
        0..=9 => b'0' + nibble,
        _ => b'a' + (nibble - 10),
    })
}

fn invalid(message: impl Into<String>) -> SonicError {
    SonicError::InvalidArgument(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    fn described(columns: &[(&str, DataType)]) -> Vec<ResultColumn> {
        columns
            .iter()
            .map(|(name, data_type)| ResultColumn {
                name: (*name).to_owned(),
                data_type: data_type.clone(),
            })
            .collect()
    }

    fn render(
        format: ExportFormat,
        header: bool,
        columns: &[(&str, DataType)],
        rows: &[Vec<Value>],
    ) -> SonicResult<String> {
        let options = ExportOptions {
            format,
            header,
            ..ExportOptions::default()
        };
        let mut out = Vec::new();
        let mut sink = ExportSink::new(&mut out, &options);
        sink.columns(&described(columns))?;
        for row in rows {
            sink.row(row)?;
        }
        sink.finish()?;
        Ok(String::from_utf8(out).expect("an export is UTF-8"))
    }

    #[test]
    fn csv_quotes_empty_strings_and_leaves_nulls_empty() {
        let text = render(
            ExportFormat::Csv,
            true,
            &[("id", DataType::U64), ("name", DataType::Text)],
            &[
                vec![Value::U64(1), Value::Null],
                vec![Value::U64(2), Value::Text("".into())],
                vec![Value::U64(3), Value::Text("a,b".into())],
                vec![Value::U64(4), Value::Text("say \"hi\"".into())],
                vec![Value::U64(5), Value::Text("two\nlines".into())],
                vec![Value::U64(6), Value::Text("carriage\rreturn".into())],
            ],
        )
        .unwrap();
        assert_eq!(
            text,
            "id,name\n1,\n2,\"\"\n3,\"a,b\"\n4,\"say \"\"hi\"\"\"\n5,\"two\nlines\"\n\
             6,\"carriage\rreturn\"\n"
        );
    }

    #[test]
    fn json_escapes_every_character_that_json_reserves() {
        let text = render(
            ExportFormat::Json,
            true,
            &[("text", DataType::Text)],
            &[vec![Value::Text(
                "quote \" backslash \\ tab\t newline\n control\u{1}".into(),
            )]],
        )
        .unwrap();
        assert_eq!(
            text,
            "[\n{\"text\":\"quote \\\" backslash \\\\ tab\\t newline\\n control\\u0001\"}\n]\n"
        );
    }

    #[test]
    fn json_refuses_a_value_it_cannot_represent() {
        let error = render(
            ExportFormat::Json,
            true,
            &[("ratio", DataType::F64)],
            &[vec![Value::F64(f64::NAN)]],
        )
        .unwrap_err();
        assert!(error.to_string().contains("non-finite"), "{error}");
        let error = render(
            ExportFormat::Csv,
            true,
            &[("ratio", DataType::F64)],
            &[vec![Value::F64(f64::INFINITY)]],
        )
        .unwrap_err();
        assert!(error.to_string().contains("non-finite"), "{error}");
        let error = render(
            ExportFormat::Csv,
            true,
            &[(
                "tags",
                DataType::Array {
                    element: Box::new(DataType::U64),
                },
            )],
            &[vec![Value::Array(vec![Value::U64(1)].into())]],
        )
        .unwrap_err();
        assert!(error.to_string().contains("export it as json"), "{error}");
    }

    #[test]
    fn json_refuses_two_columns_with_one_name() {
        let error = render(
            ExportFormat::Json,
            true,
            &[("id", DataType::U64), ("id", DataType::U64)],
            &[],
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("two columns named `id`"),
            "{error}"
        );
        // CSV is positional, so the same columns are exported as they are.
        let text = render(
            ExportFormat::Csv,
            true,
            &[("id", DataType::U64), ("id", DataType::U64)],
            &[vec![Value::U64(1), Value::U64(2)]],
        )
        .unwrap();
        assert_eq!(text, "id,id\n1,2\n");
    }

    #[test]
    fn ndjson_writes_one_object_per_line() {
        let text = render(
            ExportFormat::Ndjson,
            true,
            &[("id", DataType::U64), ("flag", DataType::Bool)],
            &[
                vec![Value::U64(1), Value::Bool(true)],
                vec![Value::U64(2), Value::Bool(false)],
            ],
        )
        .unwrap();
        assert_eq!(
            text,
            "{\"id\":1,\"flag\":true}\n{\"id\":2,\"flag\":false}\n"
        );
    }

    #[test]
    fn an_empty_json_export_is_an_empty_array() {
        assert_eq!(
            render(ExportFormat::Json, true, &[("id", DataType::U64)], &[]).unwrap(),
            "[]\n"
        );
        assert_eq!(
            render(ExportFormat::Ndjson, true, &[("id", DataType::U64)], &[]).unwrap(),
            ""
        );
    }

    #[test]
    fn enums_are_written_as_their_variant_text() {
        let variants: Vec<std::sync::Arc<str>> = vec!["red".into(), "green".into()];
        let data_type = DataType::Enum { variants };
        let text = render(
            ExportFormat::Csv,
            false,
            &[("shade", data_type.clone())],
            &[vec![Value::Enum(1)]],
        )
        .unwrap();
        assert_eq!(text, "green\n");
        let text = render(
            ExportFormat::Json,
            true,
            &[("shade", data_type)],
            &[vec![Value::Enum(0)]],
        )
        .unwrap();
        assert_eq!(text, "[\n{\"shade\":\"red\"}\n]\n");
        // Without the declared type there is no variant text to write.
        let error = render(
            ExportFormat::Csv,
            false,
            &[("shade", DataType::Text)],
            &[vec![Value::Enum(0)]],
        )
        .unwrap_err();
        assert!(error.to_string().contains("no variant"), "{error}");
    }

    #[test]
    fn formats_and_compressions_parse_and_are_guessed_from_names() {
        assert_eq!(ExportFormat::parse("CSV").unwrap(), ExportFormat::Csv);
        assert_eq!(ExportFormat::parse("jsonl").unwrap(), ExportFormat::Ndjson);
        assert!(ExportFormat::parse("parquet").is_err());
        assert_eq!(
            ExportFormat::from_path(Path::new("rows.csv.gz")),
            Some(ExportFormat::Csv)
        );
        assert_eq!(
            ExportFormat::from_path(Path::new("rows.NDJSON")),
            Some(ExportFormat::Ndjson)
        );
        assert_eq!(ExportFormat::from_path(Path::new("rows.data")), None);
        assert_eq!(
            ExportCompression::parse("gzip").unwrap(),
            ExportCompression::Gzip
        );
        assert!(ExportCompression::parse("brotli").is_err());
    }

    #[test]
    fn a_gzip_stream_is_complete_and_reproducible() {
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("rows.csv.gz");
        let write = || {
            let file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)
                .unwrap();
            let mut encoder = CompressedFile::new(file, ExportCompression::Gzip);
            encoder.write_all(b"id\n1\n").unwrap();
            let file = encoder.finish().unwrap();
            drop(file);
            std::fs::read(&path).unwrap()
        };
        let first = write();
        let second = write();
        assert_eq!(first, second, "a gzip export has no timestamp");
        let mut decoded = String::new();
        flate2::read::GzDecoder::new(std::io::Cursor::new(&first))
            .read_to_string(&mut decoded)
            .unwrap();
        assert_eq!(decoded, "id\n1\n");
    }

    #[test]
    fn a_temporary_file_is_removed_when_the_export_is_refused() {
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("rows.csv");
        {
            let (_temporary, file) = TemporaryFile::create(&path, false).unwrap();
            drop(file);
            assert!(!path.exists(), "nothing is visible before the commit");
        }
        assert!(
            std::fs::read_dir(directory.path())
                .unwrap()
                .filter_map(Result::ok)
                .all(|entry| !entry.file_name().to_string_lossy().contains("sonic-export")),
            "an abandoned export leaves no temporary file"
        );
    }
}
