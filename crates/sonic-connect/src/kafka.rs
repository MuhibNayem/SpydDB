//! The declarations that name a Kafka pipeline.
//!
//! [`stream`](crate::stream) is the machinery — a consumer, a producer, the
//! guarantees. This is what a statement writes: which topic, which group, which
//! format, and which collection the rows land in or leave from.
//!
//! # The two directions
//!
//! - **In**, a sink table: `CREATE EXTERNAL TABLE events (…) USING kafka` names
//!   a topic and a format, and reading the table consumes the topic. A consumer
//!   is what the engine schedules; the declaration is what a person writes.
//! - **Out**, a changefeed: every committed write to a collection is published.
//!   What is published is the **new** row and the sequence it was committed at,
//!   so a consumer can be idempotent without asking the database again.

use std::collections::BTreeMap;

use sonic_core::types::datum::Value;

use crate::error::{ConnectError, ConnectResult};
use crate::sink::Sink;
use crate::stream::{ConsumerConfig, Message};

/// A Kafka declaration, as `CREATE EXTERNAL TABLE … USING kafka` writes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaTable {
    /// The topic.
    pub topic: String,
    /// The consumer group, which decides the partition assignment.
    pub group: String,
    /// The format of a message body: `json`, `ndjson`, `csv` or `text`.
    pub format: String,
    /// How many messages one batch carries.
    pub batch: usize,
    /// How many partitions the declaration expects, when it says.
    pub partitions: Option<usize>,
    /// The columns, in the order the declaration names them.
    pub columns: Vec<String>,
    /// The key of a message, when the declaration says which column is it.
    ///
    /// A key decides the partition, so a declaration that names one gets
    /// per-key ordering.
    pub key_column: Option<String>,
}

impl KafkaTable {
    /// Read a declaration's options.
    ///
    /// Every option is checked here rather than at the first message, because a
    /// typo in `format` that is discovered after a topic has been consumed is a
    /// pipeline that has already advanced its offsets.
    pub fn from_options(
        options: &BTreeMap<String, String>,
        columns: Vec<String>,
    ) -> ConnectResult<KafkaTable> {
        let topic = options
            .get("topic")
            .map(|topic| topic.trim().to_owned())
            .filter(|topic| !topic.is_empty())
            .ok_or_else(|| ConnectError::permanent("a kafka table needs `topic`"))?;
        let format = options
            .get("format")
            .cloned()
            .unwrap_or_else(|| "json".to_owned());
        if !matches!(
            format.as_str(),
            "json" | "ndjson" | "json-lines" | "csv" | "text"
        ) {
            return Err(ConnectError::permanent(format!(
                "`{format}` is not a message format this build reads (json, ndjson, csv, text)"
            )));
        }
        let batch = match options.get("batch") {
            Some(text) => text.parse::<usize>().map_err(|_| {
                ConnectError::permanent(format!("`batch` is `{text}`, which is not a count"))
            })?,
            None => 500,
        };
        if batch == 0 {
            return Err(ConnectError::permanent(
                "`batch` of zero would never advance the offsets",
            ));
        }
        let partitions = match options.get("partitions") {
            Some(text) => Some(text.parse::<usize>().map_err(|_| {
                ConnectError::permanent(format!("`partitions` is `{text}`, which is not a count"))
            })?),
            None => None,
        };
        let known = ["topic", "group", "format", "batch", "partitions", "key"];
        for name in options.keys() {
            if !known.contains(&name.as_str()) {
                return Err(ConnectError::permanent(format!(
                    "`{name}` is not a kafka table option ({}); \
                     an unheard option is a typo, and a typo here loses data",
                    known.join(", ")
                )));
            }
        }
        let key_column = options.get("key").cloned();
        if let Some(key) = &key_column
            && !columns.iter().any(|column| column == key)
        {
            return Err(ConnectError::permanent(format!(
                "`key` names the column `{key}`, which the table does not declare"
            )));
        }
        Ok(KafkaTable {
            topic,
            group: options
                .get("group")
                .cloned()
                .unwrap_or_else(|| "sonicdb".to_owned()),
            format,
            batch,
            partitions,
            columns,
            key_column,
        })
    }

    /// The consumer configuration it describes.
    pub fn consumer(&self) -> ConsumerConfig {
        ConsumerConfig {
            topic: self.topic.clone(),
            group: self.group.clone(),
            partitions: self.partitions.unwrap_or(1),
            format: match self.format.as_str() {
                "ndjson" | "json-lines" => "json".to_owned(),
                other => other.to_owned(),
            },
            max_messages: self.batch,
        }
    }
}

/// What a changefeed publishes for one committed write.
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    /// The collection it happened to.
    pub collection: String,
    /// `insert`, `update` or `delete`.
    pub action: String,
    /// The rows as they are after the write, which for a delete is the key
    /// alone.
    pub rows: Vec<Vec<Value>>,
    /// The commit sequence, which a consumer uses to drop a replay.
    pub sequence: u64,
}

impl Change {
    /// The JSON body of one change.
    ///
    /// The shape is fixed and documented, because it is a contract with whatever
    /// reads it: `{"collection":…,"action":…,"sequence":…,"rows":[…]}`.
    pub fn body(&self) -> Vec<u8> {
        let rows: Vec<serde_json::Value> = self
            .rows
            .iter()
            .map(|row| serde_json::Value::Array(row.iter().map(scalar).collect()))
            .collect();
        serde_json::json!({
            "collection": self.collection,
            "action": self.action,
            "sequence": self.sequence,
            "rows": rows,
        })
        .to_string()
        .into_bytes()
    }

    /// The message key, so every change to one row lands in one partition and
    /// stays in order.
    pub fn key(&self) -> Vec<u8> {
        match self.rows.first().and_then(|row| row.first()) {
            Some(value) => value.to_string().into_bytes(),
            None => Vec::new(),
        }
    }
}

fn scalar(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(value) => serde_json::Value::Bool(*value),
        Value::I8(value) => (*value).into(),
        Value::I16(value) => (*value).into(),
        Value::I32(value) => (*value).into(),
        Value::I64(value) => (*value).into(),
        Value::U8(value) => (*value).into(),
        Value::U16(value) => (*value).into(),
        Value::U32(value) => (*value).into(),
        Value::U64(value) => (*value).into(),
        Value::F32(value) => serde_json::Number::from_f64(f64::from(*value))
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::F64(value) => serde_json::Number::from_f64(*value)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        other => serde_json::Value::String(other.to_string()),
    }
}

/// A sink that publishes each batch as one changefeed message per row.
///
/// The checkpoint is the commit sequence, so a sink that is retried with the
/// same batch can drop what it already published — which is what makes an
/// at-least-once producer idempotent.
pub struct ChangeSink {
    topic: String,
    published: Vec<(Vec<u8>, Vec<u8>)>,
    /// The sequences already published, so a retry is a no-op.
    seen: std::collections::BTreeSet<u64>,
}

impl ChangeSink {
    /// A sink that publishes to a topic.
    pub fn new(topic: impl Into<String>) -> ChangeSink {
        ChangeSink {
            topic: topic.into(),
            published: Vec::new(),
            seen: std::collections::BTreeSet::new(),
        }
    }

    /// Everything published, as `(key, body)`, which a broker would have.
    pub fn published(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.published
    }

    /// The topic it publishes to.
    pub fn topic(&self) -> &str {
        &self.topic
    }
}

impl Sink for ChangeSink {
    fn columns(&self) -> &[String] {
        &[]
    }

    fn write(&mut self, batch: &crate::sink::SinkBatch) -> ConnectResult<()> {
        let sequence = batch
            .checkpoint
            .as_ref()
            .and_then(|bytes| bytes.get(..8))
            .and_then(|bytes| bytes.try_into().ok())
            .map(u64::from_be_bytes);
        if let Some(sequence) = sequence
            && !self.seen.insert(sequence)
        {
            // A replay of a batch that already arrived. Dropping it is what
            // makes the producer idempotent.
            return Ok(());
        }
        // The action comes from the batch: a sink that wrote `insert` for an
        // update would publish a wrong history.
        let action = batch.action.clone().unwrap_or_else(|| "insert".to_owned());
        for row in &batch.rows {
            let change = Change {
                collection: self.topic.clone(),
                action: action.clone(),
                rows: vec![row.clone()],
                sequence: sequence.unwrap_or(0),
            };
            self.published.push((change.key(), change.body()));
        }
        Ok(())
    }

    fn describe(&self) -> String {
        format!("changefeed to {}", self.topic)
    }
}

/// Turn a batch of consumed messages into the JSON a `text` or `json` table
/// answers.
pub fn messages_to_rows(messages: &[Message]) -> Vec<Vec<Value>> {
    messages
        .iter()
        .map(|message| {
            vec![
                Value::I64(i64::from(message.partition)),
                Value::U64(message.offset),
                Value::Text(String::from_utf8_lossy(&message.body).into_owned().into()),
            ]
        })
        .collect()
}
