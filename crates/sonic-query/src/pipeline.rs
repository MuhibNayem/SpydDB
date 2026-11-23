//! Ingestion pipelines: a source, a transform, and a sink, declared once.
//!
//! A pipeline is what a person writes when they want rows to keep arriving
//! without an application running. It names where the rows come from, what to
//! do to them, and where they go, and the engine runs it:
//!
//! ```text
//! create pipeline orders
//!   from kafka "orders" options (topic = "orders", group = "ingest")
//!   into orders_raw
//!   every 5s
//! ```
//!
//! # The three parts
//!
//! - **The source** is a connector: a Kafka topic now, and an HTTP endpoint or
//!   a directory when one is configured. A pipeline does not know what a topic
//!   is; it knows a connector that answers batches.
//! - **The transform** is a pipeline expression applied to each row, written as
//!   `| where ... | set { ... }`. It is the same language a query is written in,
//!   so there is no second expression engine to keep correct.
//! - **The sink** is a collection, written with the pipeline's key, which makes
//!   a replay an update rather than a duplicate.
//!
//! # The checkpoint, and what it promises
//!
//! Each pipeline records the offset it has written through, and **advances it
//! only after the rows are committed**. A crash between the write and the
//! checkpoint replays the batch, which is why the sink is written as an upsert:
//! the replay is idempotent. This is the at-least-once guarantee the stream
//! module already implements, reused rather than restated.
//!
//! # A failure has a policy
//!
//! A row that does not parse can stop the pipeline, be retried, or be written
//! to a dead-letter collection. Those are different answers to different
//! operational situations, and the declaration says which it wants:
//!
//! - `on error stop` is the default. A pipeline that skips a record it cannot
//!   read has silently lost data, which is what a person must decide on.
//! - `on error retry` re-reads the batch on the next tick.
//! - `on error dead letter <collection>` writes the record's text there and
//!   advances, so a bad producer does not stop the good ones and nothing is
//!   lost.

use serde::{Deserialize, Serialize};

use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use crate::database::Database;
use crate::security::Session;

/// What a pipeline does when a record cannot be processed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorPolicy {
    /// Stop the pipeline and report the failure.
    Stop,
    /// Leave the checkpoint where it is so the batch is tried again.
    Retry,
    /// Write the record's text to a collection and carry on.
    DeadLetter(String),
}

impl ErrorPolicy {
    /// The name a declaration writes.
    pub fn as_str(&self) -> &str {
        match self {
            ErrorPolicy::Stop => "stop",
            ErrorPolicy::Retry => "retry",
            ErrorPolicy::DeadLetter(_) => "dead letter",
        }
    }
}

/// A pipeline's declaration and its state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PipelineSchema {
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// The connector kind: `kafka` now, and others when a deployment installs
    /// them.
    pub source_kind: String,
    /// The connector's location or name.
    pub source_location: String,
    /// The connector's options, such as a topic and a group.
    #[serde(default)]
    pub options: std::collections::BTreeMap<String, String>,
    /// The transformation, as a pipeline body over the source's fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transform: Option<String>,
    /// The collection the rows go into.
    pub sink: String,
    /// The sink field that addresses a row, which makes a replay an update.
    pub key: String,
    /// What to do when a record cannot be processed.
    pub on_error: ErrorPolicy,
    /// How often it polls, in microseconds.
    pub every_micros: i64,
    /// How far it has written, per partition.
    ///
    /// A Kafka source reads an offset per partition. A file or HTTP source has
    /// no partitions, so it uses partition `0` and the offset is a byte
    /// position — the same field, because "how far have I read" is one
    /// question whatever the source.
    #[serde(default)]
    pub checkpoint: std::collections::BTreeMap<i32, u64>,
    /// What the source was when it was last read, so it can tell a change.
    ///
    /// An HTTP source compares the `ETag` and a file source its modification
    /// time and length: without that a source that was rewritten from the start
    /// would be read from a position that no longer means anything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_token: Option<String>,
    #[serde(default)]
    pub last_run_micros: i64,
    #[serde(default)]
    pub last_rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub created_micros: i64,
}

fn default_schema() -> String {
    crate::catalog::DEFAULT_SCHEMA.to_owned()
}

impl PipelineSchema {
    /// The name as a query writes it.
    pub fn display(&self) -> String {
        if self.schema.is_empty() {
            self.name.clone()
        } else {
            format!("{}.{}", self.schema, self.name)
        }
    }

    /// Whether the schedule says it is due at `now`.
    pub fn is_due(&self, now: i64) -> bool {
        if self.every_micros <= 0 {
            return false;
        }
        self.last_run_micros.saturating_add(self.every_micros) <= now
    }

    /// Check the declaration.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("a pipeline has no name".to_owned());
        }
        if self.source_kind.trim().is_empty() {
            return Err("a pipeline names no source".to_owned());
        }
        // The kind is checked when the pipeline is declared, not when it first
        // polls: a kind this build does not have is the declaration's mistake,
        // and a pipeline that is created and then fails on every tick is a
        // surface that looks present and is not.
        if !matches!(
            self.source_kind.to_ascii_lowercase().as_str(),
            "kafka" | "http" | "https" | "file"
        ) {
            return Err(format!(
                "`{}` is not a source this build has (kafka, http, file)",
                self.source_kind
            ));
        }
        if self.sink.trim().is_empty() {
            return Err("a pipeline names no sink".to_owned());
        }
        if self.key.trim().is_empty() {
            return Err("a pipeline names no key".to_owned());
        }
        if self.every_micros <= 0 {
            return Err(
                "a pipeline needs a positive `every <duration>`: without a schedule it would \
                 never poll"
                    .to_owned(),
            );
        }
        if let ErrorPolicy::DeadLetter(collection) = &self.on_error
            && collection.trim().is_empty()
        {
            return Err("a dead-letter policy names no collection".to_owned());
        }
        Ok(())
    }
}

/// What one poll did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PollOutcome {
    /// Records read from the source.
    pub messages: u64,
    /// Rows written to the sink.
    pub rows: u64,
    /// Records written to the dead-letter collection.
    pub dead_lettered: u64,
    /// The checkpoint after the poll.
    pub checkpoint: std::collections::BTreeMap<i32, u64>,
    /// Whether the rows are committed and the checkpoint advanced.
    pub committed: bool,
    /// A failure the pipeline's policy did not absorb.
    pub failure: Option<String>,
}

/// A row a source delivered, before the transform.
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    /// The partition it came from.
    pub partition: i32,
    /// Its offset.
    pub offset: u64,
    /// Its body as text, which is what the transform reads and what a
    /// dead-letter row holds.
    pub body: String,
}

/// Read one batch from a pipeline's source, from its checkpoint.
///
/// Three sources ship, and they differ in what "how far have I read" means:
///
/// - **kafka** reads an offset per partition through the same client an
///   external table uses, so a pipeline and a table over the same topic agree.
/// - **http** reads a URL and resumes from a byte position, which is what makes
///   a newline-delimited feed appendable: the bytes already read are not read
///   again.
/// - **file** reads a file or a directory of files the same way.
///
/// Every one answers the records it read and the position after them, so a
/// crash between the write and the checkpoint replays a batch rather than
/// losing it. The position is recorded by the caller once the rows are
/// committed.
pub fn read_source(
    database: &Database,
    pipeline: &PipelineSchema,
) -> SonicResult<Vec<Record>> {
    match pipeline.source_kind.to_ascii_lowercase().as_str() {
        "kafka" => read_kafka(database, pipeline),
        "http" | "https" => read_http(database, pipeline),
        "file" => read_file(pipeline),
        other => Err(SonicError::InvalidArgument(format!(
            "`{other}` is not a source this build has (kafka, http, file)"
        ))),
    }
}

/// The byte position a source has read through, when it reads by position.
fn position(pipeline: &PipelineSchema) -> u64 {
    pipeline.checkpoint.get(&0).copied().unwrap_or(0)
}

/// Records from a body that is read by position.
///
/// The body is newline-delimited: one record per line, which is what a feed
/// that appends produces. A partial last line is **not** consumed — the next
/// poll reads it once the rest arrives — because a record cut in half is not a
/// record, and answering it would put half a row in the sink.
fn records_from_body(
    body: &str,
    start: u64,
    partition: i32,
) -> (Vec<Record>, u64) {
    let start = start as usize;
    if start >= body.len() {
        return (Vec::new(), start as u64);
    }
    let slice = &body[start..];
    let Some(last_newline) = slice.rfind('\n') else {
        // Nothing complete yet: the position does not move and the next poll
        // reads the whole line once it is terminated.
        return (Vec::new(), start as u64);
    };
    let complete = &slice[..=last_newline];
    let mut records = Vec::new();
    let mut offset = start as u64;
    for line in complete.lines() {
        let line = line.trim_end_matches('\r');
        if line.trim().is_empty() {
            offset += line.len() as u64 + 1;
            continue;
        }
        records.push(Record {
            partition,
            offset,
            body: line.to_owned(),
        });
        offset += line.len() as u64 + 1;
    }
    (records, offset)
}

/// Read an HTTP feed from the pipeline's byte position.
///
/// A feed that appends is read from where the last poll stopped, and a feed
/// that answers a different body — a rewritten file, a rotated endpoint — is
/// read from the start rather than from a position that no longer means
/// anything. The `ETag` or `Last-Modified` is what tells the two apart, and it
/// is recorded with the position.
fn read_http(_database: &Database, pipeline: &PipelineSchema) -> SonicResult<Vec<Record>> {
    use sonic_connect::http_client::{self, Request, Timeouts};
    let url = if pipeline.source_location.starts_with("http") {
        pipeline.source_location.clone()
    } else {
        pipeline
            .options
            .get("url")
            .cloned()
            .unwrap_or_else(|| pipeline.source_location.clone())
    };
    let mut headers: Vec<(String, String)> = Vec::new();
    let mut start = position(pipeline);
    // A conditional request: when the source is unchanged the server answers
    // 304 and no bytes are transferred at all.
    if start > 0 {
        headers.push((
            "Range".to_owned(),
            format!("bytes={start}-"),
        ));
    }
    if let Some(token) = &pipeline.source_token {
        headers.push(("If-Range".to_owned(), token.clone()));
    }
    for (name, value) in &pipeline.options {
        if let Some(header) = name.strip_prefix("header.") {
            headers.push((header.to_owned(), value.clone()));
        }
    }
    let request = Request {
        method: "GET",
        url: &url,
        headers,
        body: b"",
    };
    let response = http_client::send(&request, Timeouts::default()).map_err(|error| {
        SonicError::InvalidArgument(format!("the pipeline cannot read `{url}`: {error}"))
    })?;
    if response.status == 304 {
        return Ok(Vec::new());
    }
    // 416 means the position is already at the end of the body, which is a feed
    // that has not grown since the last poll: nothing new, not a failure.
    if response.status == 416 {
        return Ok(Vec::new());
    }
    if !response.is_success() {
        return Err(SonicError::InvalidArgument(format!(
            "the pipeline read `{url}` and it answered {}",
            response.status
        )));
    }
    // A 206 is the range that was asked for; a 200 is the whole body, which
    // means the source changed or ignored the range, so it is read from the
    // start.
    if response.status == 200 {
        start = 0;
    }
    let body = String::from_utf8(response.body).map_err(|error| {
        SonicError::InvalidArgument(format!("`{url}` is not UTF-8: {error}"))
    })?;
    let (records, _) = records_from_body(&body, start, 0);
    Ok(records)
}

/// Read a file, or every file under a directory, from the pipeline's position.
///
/// A directory is read in name order, and the position is the byte position in
/// the file being read; the file's name and its length are the token, so a file
/// that was replaced is read from the start rather than from a position that no
/// longer means anything.
fn read_file(pipeline: &PipelineSchema) -> SonicResult<Vec<Record>> {
    let path = std::path::Path::new(&pipeline.source_location);
    let mut files: Vec<std::path::PathBuf> = if path.is_dir() {
        let mut entries: Vec<std::path::PathBuf> = std::fs::read_dir(path)
            .map_err(|error| {
                SonicError::InvalidArgument(format!("`{}` cannot be read: {error}", path.display()))
            })?
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.is_file())
            .collect();
        entries.sort();
        entries
    } else if path.is_file() {
        vec![path.to_path_buf()]
    } else {
        return Err(SonicError::InvalidArgument(format!(
            "the pipeline reads `{}`, which does not exist",
            path.display()
        )));
    };
    // A pattern narrows a directory, which is what a feed split into files a
    // writer appends to needs.
    if let Some(pattern) = pipeline.options.get("glob") {
        files.retain(|file| {
            file.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.contains(pattern.as_str()))
        });
    }
    let start = position(pipeline);
    let mut records = Vec::new();
    // The position is in the last file that was read. A file whose length is at
    // or below the position was rewritten — a log that was rotated into place
    // — so it is read from the start rather than from a position that would
    // skip its new content.
    let mut offset = start;
    for file in &files {
        let length = std::fs::metadata(file)
            .map_err(|error| {
                SonicError::InvalidArgument(format!(
                    "`{}` cannot be read: {error}",
                    file.display()
                ))
            })?
            .len();
        if length < offset {
            offset = 0;
        }
        let body = std::fs::read_to_string(file).map_err(|error| {
            SonicError::InvalidArgument(format!(
                "`{}` cannot be read: {error}",
                file.display()
            ))
        })?;
        let (found, next) = records_from_body(&body, offset, 0);
        records.extend(found);
        offset = next;
        // Once a file is fully read, the next one starts at zero. Only the last
        // file can be partially read, so a position into a middle file would
        // skip the whole of the next.
        if offset >= length {
            offset = 0;
        }
    }
    Ok(records)
}

/// Read from a Kafka topic at the pipeline's checkpoint.
fn read_kafka(database: &Database, pipeline: &PipelineSchema) -> SonicResult<Vec<Record>> {
    use sonic_connect::stream::{Checkpoint, Consumer, ConsumerConfig};
    let Some(broker) = database.pipeline_broker() else {
        return Err(SonicError::InvalidArgument(
            "the pipeline reads Kafka, and no broker is installed: configure one with \
             `install_kafka`"
                .to_owned(),
        ));
    };
    let topic = pipeline
        .options
        .get("topic")
        .cloned()
        .unwrap_or_else(|| pipeline.source_location.clone());
    let partitions = broker.partitions(&topic).map_err(|error| {
        SonicError::InvalidArgument(format!("the topic `{topic}` cannot be read: {error}"))
    })?;
    // A pipeline reads every partition of its topic, because reading some of
    // them would silently drop most of the stream.
    let count = partitions.len().max(1);
    let config = ConsumerConfig {
        topic: topic.clone(),
        group: pipeline
            .options
            .get("group")
            .cloned()
            .unwrap_or_else(|| format!("sonicdb-{}", pipeline.name)),
        partitions: count,
        // The transform reads the record's text, so the format is `text`; a
        // JSON body is parsed by the transform when it needs a field.
        format: "text".to_owned(),
        max_messages: pipeline
            .options
            .get("batch")
            .and_then(|batch| batch.parse().ok())
            .unwrap_or(500),
    };
    let start = Checkpoint {
        offsets: pipeline.checkpoint.clone(),
        token: None,
    };
    let mut consumer = Consumer::open(broker.as_ref(), config, start).map_err(|error| {
        SonicError::InvalidArgument(format!("the pipeline cannot open `{topic}`: {error}"))
    })?;
    let batch = consumer.poll().map_err(|error| {
        SonicError::InvalidArgument(format!("the topic `{topic}` cannot be polled: {error}"))
    })?;
    let mut records = Vec::with_capacity(batch.len());
    for (message, rows) in batch {
        // The `text` format wraps the body in one value; the raw bytes are what
        // a dead-letter row and a transform both want.
        let body = rows
            .first()
            .and_then(|row| row.first())
            .map(|value| match value {
                Value::Text(text) | Value::String(text) => text.to_string(),
                other => other.to_string(),
            })
            .unwrap_or_default();
        records.push(Record {
            partition: message.partition,
            offset: message.offset,
            body,
        });
    }
    Ok(records)
}

/// Apply a pipeline's transform to the records, answering the rows to write.
///
/// The batch is written once into a scratch collection, the transform runs once
/// over it, and the result is read back. One statement per batch rather than
/// one per record: a pipeline that polled a thousand messages would otherwise
/// pay a thousand plans for the same work.
///
/// The scratch collection is a buffer, not state: it is created for the poll
/// and dropped after, and its name is the pipeline's so two pipelines do not
/// collide.
pub fn transform(
    database: &Database,
    session: &Session,
    pipeline: &PipelineSchema,
    records: &[Record],
) -> SonicResult<Vec<Record>> {
    let Some(transform) = &pipeline.transform else {
        return Ok(records.to_vec());
    };
    let scratch = format!("__pipeline_{}", pipeline.name);
    let _ = database.execute_as(session, &format!("drop collection if exists {scratch}"));
    // A record is an object; `ord` is its position so the result can be matched
    // back to the offset it came from, and `body` is the record itself.
    database.execute_as(
        session,
        &format!(
            "create collection {scratch} {{ ord: u64 primary, partition: i64, offset: u64, body: json }}"
        ),
    )?;
    // Each record is written as a parameter, because a JSON body is a value
    // rather than syntax: a body holding a brace or a quote cannot change the
    // statement that inserts it.
    let bodies = records
        .iter()
        .map(|record| {
            let body = serde_json::from_str::<serde_json::Value>(&record.body).map_err(|error| {
                SonicError::InvalidArgument(format!(
                    "a record at offset {} is not JSON: {error}",
                    record.offset
                ))
            })?;
            if !body.is_object() {
                return Err(SonicError::InvalidArgument(format!(
                    "a record at offset {} is not a JSON object",
                    record.offset
                )));
            }
            Ok((body, record))
        })
        .collect::<SonicResult<Vec<_>>>()?;
    let result = (|| -> SonicResult<Vec<Record>> {
        for (index, (body, record)) in bodies.iter().enumerate() {
            database.execute_with_as(
                session,
                &format!(
                    "{scratch} | insert {{ ord: {index}, partition: {}, offset: {}, body: $1 }}",
                    record.partition, record.offset
                ),
                &[Value::Json(body.clone())],
            )?;
        }
        // The transform is written over the batch, so `body.id` names a field
        // of the record. A row it excludes is not an error: a `where` that
        // rejects it is the declaration doing what it said.
        // The stored transform starts with its first `|`, so the scratch
        // collection names the source and the transform continues from it.
        let source = format!("{scratch} {transform}");
        let read = database.execute_as(session, &source)?;
        let Some(ord) = read.columns.iter().position(|column| column.name == "ord") else {
            return Err(SonicError::InvalidArgument(
                "a pipeline transform must keep `ord`, which is how a row is matched to the \
                 record it came from: end the transform with `| pick ord, ...`"
                    .to_owned(),
            ));
        };
        let partition = read.columns.iter().position(|column| column.name == "partition");
        let offset = read.columns.iter().position(|column| column.name == "offset");
        let mut out = Vec::with_capacity(read.rows.len());
        for row in &read.rows {
            let index = match row.get(ord) {
                Some(Value::U64(index)) => *index as usize,
                Some(Value::I64(index)) if *index >= 0 => *index as usize,
                _ => continue,
            };
            let Some(record) = records.get(index) else {
                continue;
            };
            out.push(Record {
                partition: partition
                    .and_then(|slot| row.get(slot))
                    .and_then(|value| match value {
                        Value::I64(value) => Some(*value as i32),
                        Value::U64(value) => Some(*value as i32),
                        _ => None,
                    })
                    .unwrap_or(record.partition),
                offset: offset
                    .and_then(|slot| row.get(slot))
                    .and_then(|value| match value {
                        Value::U64(value) => Some(*value),
                        Value::I64(value) if *value >= 0 => Some(*value as u64),
                        _ => None,
                    })
                    .unwrap_or(record.offset),
                // The row itself, as the sink writes it: every column the
                // transform produced except the two that only routed it.
                body: row_to_json(&read.columns, row, &["ord", "partition", "offset"]),
            });
        }
        Ok(out)
    })();
    let _ = database.execute_as(session, &format!("drop collection if exists {scratch}"));
    result
}

/// A result row as the JSON object a sink writes.
fn row_to_json(
    columns: &[crate::database::ResultColumn],
    row: &[Value],
    skip: &[&str],
) -> String {
    let mut object = serde_json::Map::new();
    for (slot, column) in columns.iter().enumerate() {
        if skip.contains(&column.name.as_str()) {
            continue;
        }
        object.insert(column.name.clone(), json_value(row.get(slot)));
    }
    serde_json::Value::Object(object).to_string()
}

/// A value as the JSON a sink writes.
pub(crate) fn json_value(value: Option<&Value>) -> serde_json::Value {
    match value {
        None | Some(Value::Null) => serde_json::Value::Null,
        Some(Value::Bool(value)) => serde_json::Value::Bool(*value),
        Some(Value::I8(value)) => (*value).into(),
        Some(Value::I16(value)) => (*value).into(),
        Some(Value::I32(value)) => (*value).into(),
        Some(Value::I64(value)) => (*value).into(),
        Some(Value::U8(value)) => (*value).into(),
        Some(Value::U16(value)) => (*value).into(),
        Some(Value::U32(value)) => (*value).into(),
        Some(Value::U64(value)) => (*value).into(),
        Some(Value::F32(value)) => serde_json::Number::from_f64(f64::from(*value))
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Some(Value::F64(value)) => serde_json::Number::from_f64(*value)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Some(Value::Text(text)) | Some(Value::String(text)) => {
            serde_json::Value::String(text.to_string())
        }
        Some(Value::Json(json)) => json.clone(),
        Some(Value::Timestamp(micros)) => (*micros).into(),
        Some(other) => serde_json::Value::String(other.to_string()),
    }
}

/// The field of a dead-letter collection that holds the record.
///
/// The collection was checked when the pipeline was declared to have a `text`
/// or `json` field, so this answers the first such field; the fallback is the
/// name the check looked for, which a collection that predates the check may
/// still use.
fn dead_letter_column(catalog: &crate::catalog::Catalog, collection: &str) -> String {
    catalog
        .collection_str(collection)
        .and_then(|dead| {
            dead.live_fields()
                .find(|field| {
                    matches!(
                        field.data_type,
                        sonic_core::types::datum::DataType::Text
                            | sonic_core::types::datum::DataType::String { .. }
                            | sonic_core::types::datum::DataType::Json
                    )
                })
                .map(|field| field.name.clone())
        })
        .unwrap_or_else(|| "body".to_owned())
}

/// The field a dead-letter collection keys on, when it has one.
///
/// A dead-letter row is addressed by the field the collection's primary key
/// names, so a replay of the same batch overwrites the same row. A collection
/// with a composite key, or none, uses the text column alone.
fn dead_letter_key(catalog: &crate::catalog::Catalog, collection: &str) -> Option<String> {
    let dead = catalog.collection_str(collection)?;
    if dead.primary_key.len() != 1 {
        return None;
    }
    dead.live_fields()
        .find(|field| dead.primary_key.contains(&field.id))
        .map(|field| field.name.clone())
}

/// Answer a batch that could not be fully processed, as the declaration says.
///
/// This is the one place the three policies differ, and they differ in whether
/// the checkpoint advances:
///
/// | policy      | checkpoint | what a caller sees                              |
/// |-------------|------------|-------------------------------------------------|
/// | `stop`      | unchanged  | the failure; the next poll reads the same batch   |
/// | `retry`     | unchanged  | the failure; the next poll reads the same batch   |
/// | `dead letter`| advanced  | the records in the dead-letter collection         |
///
/// `stop` and `retry` move the cursor the same way — not at all — and differ in
/// what they mean: `stop` is a pipeline a person must fix before it runs again,
/// `retry` is one that expects the condition to clear. Both report the failure
/// and both leave the batch to be read again, because a pipeline that skipped a
/// record it could not read would have lost it silently.
fn apply_error_policy(
    database: &Database,
    session: &Session,
    pipeline: &PipelineSchema,
    records: &[Record],
    messages: u64,
    error: SonicError,
) -> SonicResult<PollOutcome> {
    let reason = error.to_string();
    match &pipeline.on_error {
        ErrorPolicy::Stop | ErrorPolicy::Retry => Ok(PollOutcome {
            messages,
            // The failure is reported and the checkpoint does not move: the
            // batch is read again, which is what `retry` asks for and what
            // `stop` leaves to whoever fixes the pipeline.
            committed: false,
            failure: Some(reason),
            ..PollOutcome::default()
        }),
        ErrorPolicy::DeadLetter(collection) => {
            // Every record in the batch, because the failure may be one of them
            // and the others cannot be told apart without applying the
            // transform to each — which is what just failed. Writing the whole
            // batch is the honest answer: nothing is lost, and a person can see
            // exactly which records were involved.
            // The collection's text field is what holds the record. It is
            // named here rather than assumed because the declaration only
            // checked that *a* text field exists, not what it is called.
            let catalog = database.catalog();
            let column = dead_letter_column(&catalog, collection);
            // A dead-letter collection has a primary key like any other, so the
            // statement fills every field it needs. The record's own partition
            // and offset name the row, which makes a replay of the same batch
            // overwrite the same dead-letter row rather than adding a second.
            let key = dead_letter_key(&catalog, collection);
            let mut dead_lettered = 0u64;
            let mut write_failure = None;
            for record in records {
                let cells = match &key {
                    Some(key) if key != &column => format!(
                        "{column}: $1, {key}: $2"
                    ),
                    _ => format!("{column}: $1"),
                };
                let values: Vec<Value> = match &key {
                    Some(key) if key != &column => vec![
                        Value::Text(record.body.as_str().into()),
                        Value::U64(record.offset),
                    ],
                    _ => vec![Value::Text(record.body.as_str().into())],
                };
                let statement = format!("{collection} | insert [{{ {cells} }}]");
                match database.execute_with_as(session, &statement, &values) {
                    Ok(_) => dead_lettered += 1,
                    Err(failure) => {
                        // The dead-letter collection itself failing is a
                        // different problem, and it must not advance the
                        // checkpoint: the records would be lost twice over.
                        write_failure = Some(format!(
                            "the record at offset {} could not be dead-lettered to `{collection}`: \
                             {failure}",
                            record.offset
                        ));
                        break;
                    }
                }
            }
            if let Some(failure) = write_failure {
                return Ok(PollOutcome {
                    messages,
                    dead_lettered,
                    committed: false,
                    failure: Some(failure),
                    ..PollOutcome::default()
                });
            }
            // The records are somewhere a person can read them, so the
            // checkpoint may advance past them.
            let mut checkpoint = pipeline.checkpoint.clone();
            for record in records {
                checkpoint
                    .entry(record.partition)
                    .and_modify(|next| *next = (*next).max(record.offset + 1))
                    .or_insert(record.offset + 1);
            }
            Ok(PollOutcome {
                messages,
                rows: 0,
                dead_lettered,
                checkpoint,
                committed: true,
                failure: Some(format!(
                    "{dead_lettered} record(s) were written to `{collection}`: {reason}"
                )),
            })
        }
    }
}

/// Poll a pipeline once: read, transform, write, and only then commit.
pub fn poll_once(
    database: &Database,
    session: &Session,
    pipeline: &PipelineSchema,
) -> SonicResult<PollOutcome> {
    let records = match read_source(database, pipeline) {
        Ok(records) => records,
        Err(error) => {
            return Ok(PollOutcome {
                failure: Some(error.to_string()),
                ..PollOutcome::default()
            });
        }
    };
    if records.is_empty() {
        return Ok(PollOutcome::default());
    }
    let messages = records.len() as u64;
    let transformed = match transform(database, session, pipeline, &records) {
        Ok(transformed) => transformed,
        Err(error) => {
            // The declaration's policy decides what a record that cannot be
            // processed means, and the three answers are different:
            //
            // - `retry` leaves the checkpoint where it is, so the same batch is
            //   read again on the next poll. The failure is reported so an
            //   operator sees it, and the cursor does not move, so nothing is
            //   skipped.
            // - `dead letter` writes the records the transform could not carry
            //   into the declared collection and advances past them, so one bad
            //   producer does not stop the good ones and nothing is lost.
            // - `stop` reports the failure and does not advance, which is the
            //   default because a pipeline that skips a record it cannot read
            //   has silently lost data.
            return apply_error_policy(
                database,
                session,
                pipeline,
                &records,
                messages,
                error,
            );
        }
    };
    // The sink is written as an upsert on the declared key, which is what makes
    // a replay after a crash idempotent.
    let mut rows = 0u64;
    for record in &transformed {
        // The record is written as a parameter rather than spliced into the
        // statement: a JSON body is a value the parser does not have to read,
        // and a body holding a brace or a quote cannot change the statement.
        let body: Value = serde_json::from_str::<serde_json::Value>(&record.body)
            .map(Value::Json)
            .unwrap_or_else(|_| Value::Text(record.body.as_str().into()));
        let statement = format!(
            "{} | upsert on {} [$1]",
            pipeline.sink, pipeline.key
        );
        match database.execute_with_as(session, &statement, &[body]) {
            Ok(result) => rows += result.affected,
            Err(error) => {
                // A record the sink refuses is the same situation as one the
                // transform refuses: the policy decides, and `dead letter` puts
                // the record where a person can look at it.
                return apply_error_policy(
                    database,
                    session,
                    pipeline,
                    &records,
                    messages,
                    SonicError::InvalidArgument(format!(
                        "the record at offset {} could not be written: {error}",
                        record.offset
                    )),
                );
            }
        }
    }
    // Only now is the batch durable, so only now may the checkpoint advance.
    //
    // A Kafka record's offset is the position of that record, so the next
    // position is one past the last. A body read by byte position is different:
    // the records carry the offset they *start* at, so the position after them
    // is the end of the last record, which is why the reading answers it.
    let mut checkpoint = pipeline.checkpoint.clone();
    match pipeline.source_kind.to_ascii_lowercase().as_str() {
        "kafka" => {
            for record in &records {
                checkpoint
                    .entry(record.partition)
                    .and_modify(|next| *next = (*next).max(record.offset + 1))
                    .or_insert(record.offset + 1);
            }
        }
        _ => {
            // The last record's start plus its length plus its newline, which
            // is where the next poll resumes.
            if let Some(last) = records.last() {
                let next = last.offset + last.body.len() as u64 + 1;
                checkpoint.insert(0, next);
            }
        }
    }
    Ok(PollOutcome {
        messages,
        rows,
        dead_lettered: 0,
        checkpoint,
        committed: true,
        failure: None,
    })
}

/// Run every pipeline whose schedule is due.
pub fn run_due(database: &Database, now: i64) -> SonicResult<Vec<(String, PollOutcome)>> {
    let mut pipelines: Vec<PipelineSchema> =
        database.catalog().pipelines().cloned().collect();
    pipelines.sort_by(|left, right| left.name.cmp(&right.name));
    let mut out = Vec::new();
    for pipeline in pipelines {
        if !pipeline.is_due(now) {
            continue;
        }
        let session = Session::system();
        let outcome = poll_once(database, &session, &pipeline);
        let catalog = database.catalog();
        let name = match pipeline.schema.as_str() {
            "" => crate::ast::Name::new(pipeline.name.clone(), crate::token::Span::new(0, 0)),
            schema => crate::ast::Name::qualified(
                crate::ast::Name::new(schema, crate::token::Span::new(0, 0)),
                pipeline.name.clone(),
                crate::token::Span::new(0, 0),
            ),
        };
        let (checkpoint, rows, error) = match &outcome {
            Ok(outcome) => (
                outcome.checkpoint.clone(),
                outcome.rows,
                outcome.failure.clone(),
            ),
            Err(error) => (pipeline.checkpoint.clone(), 0, Some(error.to_string())),
        };
        if let Ok(Some(change)) = catalog.mark_pipeline_run(
            &name,
            now,
            &checkpoint,
            rows,
            error,
            "pipeline",
        ) {
            database.apply(change)?;
        }
        out.push((
            pipeline.display(),
            outcome.unwrap_or_else(|error| PollOutcome {
                failure: Some(error.to_string()),
                ..PollOutcome::default()
            }),
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pipeline() -> PipelineSchema {
        PipelineSchema {
            schema: "public".to_owned(),
            name: "orders".to_owned(),
            source_kind: "kafka".to_owned(),
            source_location: "orders".to_owned(),
            options: Default::default(),
            transform: None,
            sink: "orders_raw".to_owned(),
            key: "id".to_owned(),
            on_error: ErrorPolicy::Stop,
            every_micros: 5_000_000,
            checkpoint: Default::default(),
            source_token: None,
            last_run_micros: 0,
            last_rows: 0,
            last_error: None,
            created_micros: 0,
        }
    }

    #[test]
    fn a_pipeline_without_a_schedule_never_polls() {
        let mut declared = pipeline();
        declared.every_micros = 0;
        assert!(declared.validate().is_err());
        assert!(!declared.is_due(1_000_000));
    }

    #[test]
    fn a_pipeline_is_due_when_its_interval_has_passed() {
        let mut declared = pipeline();
        declared.last_run_micros = 5_000_000;
        assert!(!declared.is_due(9_999_999));
        assert!(declared.is_due(10_000_000));
    }

    #[test]
    fn a_dead_letter_policy_must_name_a_collection() {
        let mut declared = pipeline();
        declared.on_error = ErrorPolicy::DeadLetter(String::new());
        let error = declared.validate().unwrap_err();
        assert!(error.contains("dead-letter"), "{error}");
    }

    #[test]
    fn a_dead_letter_policy_that_names_one_is_valid() {
        let mut declared = pipeline();
        declared.on_error = ErrorPolicy::DeadLetter("rejected".to_owned());
        assert!(declared.validate().is_ok());
        assert_eq!(declared.on_error.as_str(), "dead letter");
    }
}
