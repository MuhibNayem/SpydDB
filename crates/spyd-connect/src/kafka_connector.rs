//! A Kafka external table, read through whatever broker the deployment
//! installed.
//!
//! The declaration is what a person writes: `USING kafka` with a `topic` and a
//! `format`. The broker is what a deployment supplies: an in-process one for a
//! single binary, a wire-protocol client in front of a real cluster, or
//! whatever else sits behind [`Broker`]. This connector is the part between
//! them, and it is the same code whichever broker answers.
//!
//! # What a read does
//!
//! A read opens a consumer from the beginning of the topic, polls until the
//! topic is quiet, and answers what it read. It commits nothing: a query is not
//! a pipeline, and consuming a topic from a table a person queried would move
//! the offsets of a pipeline that is meant to see those messages. A pipeline
//! that must not miss a message schedules an [`Ingestor`], which is where the
//! commit order lives.
//!
//! [`Broker`]: crate::stream::Broker
//! [`Ingestor`]: https://docs.rs/spyd-query

use std::sync::Arc;

use spyd_core::types::datum::Value;

use crate::error::{ConnectError, ConnectResult};
use crate::kafka::KafkaTable;
use crate::registry::{Connector, Declaration};
use crate::source::{Column, SourceSchema};
use crate::stream::{Broker, Checkpoint, Consumer, ConsumerConfig};

/// A connector that reads `USING kafka` declarations through a broker.
pub struct KafkaConnector {
    broker: Arc<dyn Broker>,
}

impl KafkaConnector {
    /// A connector over a broker.
    pub fn new(broker: Arc<dyn Broker>) -> KafkaConnector {
        KafkaConnector { broker }
    }

    /// The declaration, read as a Kafka table.
    ///
    /// The declared column names are the table's columns, which is what lets
    /// `key` name one of them.
    fn table(&self, declaration: &Declaration<'_>) -> ConnectResult<KafkaTable> {
        KafkaTable::from_options(declaration.options, declaration.column_names())
    }
}

impl Connector for KafkaConnector {
    fn kind(&self) -> &str {
        "kafka"
    }

    fn schema(&self, declaration: &Declaration<'_>) -> ConnectResult<SourceSchema> {
        // A topic's messages are not described by the broker in the way a table
        // is, so the declaration is the schema: every column it names, in the
        // order it named them. A message that carries a different number of
        // values is refused by the parse rather than answered as a short row.
        let table = self.table(declaration)?;
        let columns = table
            .columns
            .iter()
            .map(|name| {
                let data_type = declaration
                    .column_type(name)
                    .cloned()
                    .unwrap_or(spyd_core::types::datum::DataType::Text);
                Column::new(name.clone(), data_type)
            })
            .collect();
        Ok(SourceSchema::new(columns))
    }

    fn rows(
        &self,
        declaration: &Declaration<'_>,
    ) -> ConnectResult<Vec<Vec<spyd_core::types::datum::Value>>> {
        let table = self.table(declaration)?;
        // A topic that does not exist is a deployment mistake, and the broker
        // says so by name. A topic that exists and is empty is a read that
        // answers no rows, which is a different answer and the honest one.
        let partitions = self.broker.partitions(&table.topic)?;
        let config = ConsumerConfig {
            // The read starts at the beginning of every partition, because a
            // query over a table answers what the table holds — not what
            // arrived since somebody last looked.
            ..table.consumer()
        };
        let mut consumer = Consumer::open(
            self.broker.as_ref(),
            config,
            Checkpoint::beginning(partitions.len() as i32),
        )?;
        let mut rows = Vec::new();
        loop {
            let batch = consumer.poll()?;
            if batch.is_empty() {
                break;
            }
            for (_message, message_rows) in batch {
                for row in message_rows {
                    if row.len() != table.columns.len() {
                        return Err(ConnectError::corrupt(format!(
                            "a message on the topic `{}` has {} values and the declaration \
                             names {} columns",
                            table.topic,
                            row.len(),
                            table.columns.len()
                        )));
                    }
                    rows.push(row);
                }
            }
        }
        // A message is `json` or `text` by default and the declaration says
        // which; the declared type is honoured where it was given, so a topic
        // of ids is read as the integer column it was declared as.
        for row in &mut rows {
            for (slot, value) in row.iter_mut().enumerate() {
                if let Some(target) = declaration.column_type(&table.columns[slot]) {
                    *value = coerce(value, target)?;
                }
            }
        }
        Ok(rows)
    }

    fn name(&self) -> &str {
        "kafka"
    }
}

/// Coerce a parsed message value to the type the declaration gave the column.
///
/// A JSON message carries its values already typed, so this is usually the
/// value as it arrived; a `text` message carries one string, which the
/// declared type is what turns into a number or a boolean.
fn coerce(value: &Value, target: &spyd_core::types::datum::DataType) -> ConnectResult<Value> {
    use spyd_core::types::datum::DataType;
    let converted = match (target, value) {
        (DataType::Text | DataType::String { .. }, Value::Text(text)) => Value::Text(text.clone()),
        (DataType::Text | DataType::String { .. }, other) => Value::Text(other.to_string().into()),
        (DataType::I64, Value::Text(text)) => Value::I64(
            text.parse()
                .map_err(|_| ConnectError::corrupt(format!("`{text}` is not a number")))?,
        ),
        (DataType::U64, Value::Text(text)) => Value::U64(
            text.parse()
                .map_err(|_| ConnectError::corrupt(format!("`{text}` is not a number")))?,
        ),
        (DataType::F64, Value::Text(text)) => Value::F64(
            text.parse()
                .map_err(|_| ConnectError::corrupt(format!("`{text}` is not a number")))?,
        ),
        (DataType::Bool, Value::Text(text)) => {
            Value::Bool(text.eq_ignore_ascii_case("true") || text.as_ref() == "1")
        }
        (_, value) => value.clone(),
    };
    Ok(converted)
}
