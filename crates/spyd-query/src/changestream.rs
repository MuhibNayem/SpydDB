//! Reading a named change stream.
//!
//! A change stream is a **cursor** over the logical change log, not a copy of
//! it: the log is the durable record of every committed row change, and a
//! stream is a declaration that says which of those changes one consumer wants
//! and how far it has read. Two consumers therefore read the same log without
//! doubling its storage, and a consumer that stops resumes from the position in
//! the catalog rather than replaying the collection.
//!
//! # Why the cursor is in the catalog
//!
//! An acknowledgment is a change to the catalog, written by the same atomic
//! write that would record any other catalog change. That is what makes the
//! position crash-safe: a process that dies either has the old cursor (and its
//! consumer replays the changes it had not acknowledged) or the new one (and
//! nothing is replayed twice by mistake). A cursor kept in a file beside the
//! log would need a second recovery protocol of its own.
//!
//! # What a change looks like as a row
//!
//! A stream answers rows with a fixed shape, because a consumer reads them by
//! name and a shape that shifted with the collection's schema would break it:
//!
//! | column       | type      | meaning                                |
//! |--------------|-----------|----------------------------------------|
//! | `sequence`   | `u64`     | its position in the log                |
//! | `time`       | `timestamp` | when it committed                    |
//! | `kind`       | `text`    | `insert`, `update` or `delete`         |
//! | `collection` | `text`    | the collection that changed            |
//! | `tenant`     | `u64`     | the tenant namespace, when multi-tenant |
//! | `key`        | `bytes`   | the primary key, key-encoded           |
//! | `before`     | `json`    | the row before, when there was one     |
//! | `after`      | `json`    | the row after, when there is one       |
//!
//! `before` and `after` are JSON objects keyed by the field names the
//! collection has *now*. A consumer that applies a change therefore sees the
//! names it will query by, which is what makes a consumer survive a column that
//! was renamed between the change and the read.
//!
//! # A filter is re-evaluated, not stored compiled
//!
//! The declaration's predicate is kept as text and analyzed on every read,
//! against the columns a change carries. That is slower than storing a compiled
//! expression and it is the correct choice: a stored expression would have to
//! be versioned with the analyzer that produced it, and a change stream outlives
//! an upgrade.

use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};

use crate::catalog::{ChangeStreamSchema, CollectionSchema};
use crate::logical::Change;

/// The columns every change stream answers, in order.
///
/// A fixed shape, because a consumer reads these by name and a shape that
/// followed the collection's schema would break it whenever a column changed.
pub fn columns() -> Vec<crate::database::ResultColumn> {
    use spyd_core::types::datum::DataType;
    [
        ("sequence", DataType::U64),
        ("time", DataType::Timestamp),
        ("kind", DataType::Text),
        ("collection", DataType::Text),
        ("tenant", DataType::U64),
        ("key", DataType::Bytes),
        ("before", DataType::Json),
        ("after", DataType::Json),
    ]
    .into_iter()
    .map(|(name, data_type)| crate::database::ResultColumn {
        name: name.to_owned(),
        data_type,
    })
    .collect()
}

/// The column names, in order.
pub const COLUMNS: [&str; 8] = [
    "sequence",
    "time",
    "kind",
    "collection",
    "tenant",
    "key",
    "before",
    "after",
];

/// One change, as the row a stream answers.
///
/// The field names come from `schema` when the collection is still in the
/// catalog. A change to a collection that has since been dropped answers
/// `before` and `after` as objects keyed by position, because there is no
/// schema left to name them with — and answering nothing would lose the
/// change.
pub fn row(change: &Change, schema: Option<&CollectionSchema>) -> Vec<Value> {
    let fields: Option<Vec<String>> = schema.map(|schema| {
        schema
            .live_fields()
            .map(|field| field.name.clone())
            .collect()
    });
    let object = |values: &Option<Vec<Value>>| -> Value {
        let Some(values) = values else {
            return Value::Null;
        };
        let mut entries = std::collections::BTreeMap::new();
        for (slot, value) in values.iter().enumerate() {
            let name = fields
                .as_ref()
                .and_then(|fields| fields.get(slot).cloned())
                .unwrap_or_else(|| format!("field_{slot}"));
            entries.insert(name, value.clone());
        }
        Value::Json(serde_json::Value::Object(
            entries
                .into_iter()
                .map(|(name, value)| (name, json_scalar(&value)))
                .collect(),
        ))
    };
    vec![
        Value::U64(change.sequence),
        Value::Timestamp(change.time),
        Value::Text(change.kind.as_str().into()),
        Value::Text(change.collection.clone().into()),
        change.tenant.map(Value::U64).unwrap_or(Value::Null),
        Value::Bytes(change.key.clone().into()),
        object(&change.before),
        object(&change.after),
    ]
}

/// A value as the JSON a change carries it as.
///
/// A `Value` that JSON cannot hold — a vector, a polygon — is written as its
/// text. A consumer that needs the typed form reads the collection; what a
/// change stream promises is that nothing is silently dropped.
fn json_scalar(value: &Value) -> serde_json::Value {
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
        Value::Text(text) | Value::String(text) => serde_json::Value::String(text.to_string()),
        Value::Bytes(bytes) => serde_json::Value::String(
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>(),
        ),
        Value::Json(json) => json.clone(),
        Value::Array(items) => serde_json::Value::Array(items.iter().map(json_scalar).collect()),
        other => serde_json::Value::String(other.to_string()),
    }
}

/// The predicate a stream's declaration wrote, applied to a change.
///
/// The expression is evaluated with the change's columns bound, so `kind =
/// "insert"` and `after.amount > 100` are both expressible. A change the
/// predicate rejects is skipped rather than answered as a null.
pub struct Filter {
    expression: crate::ast::Expression,
}

impl Filter {
    /// Compile a stream's predicate, when it has one.
    pub fn compile(stream: &ChangeStreamSchema) -> SpydResult<Option<Filter>> {
        let Some(text) = &stream.filter else {
            return Ok(None);
        };
        let expression = crate::parser::parse_expression(text)?;
        Ok(Some(Filter { expression }))
    }

    /// Whether the change passes.
    ///
    /// A predicate that cannot be evaluated — a comparison between a number and
    /// a string, say — rejects the change rather than failing the read: one
    /// malformed row must not stop a consumer that is otherwise keeping up.
    pub fn accepts(&self, change: &Change, schema: Option<&CollectionSchema>) -> bool {
        let _ = schema;
        let row = row(change, schema);
        let Some(boolean) = evaluate(&self.expression, &row) else {
            return false;
        };
        matches!(boolean, Value::Bool(true))
    }
}

/// Evaluate a predicate over a change's row.
///
/// This is a deliberately small evaluator: the three comparisons a change
/// filter needs (`=`, `!=`, `<`, `<=`, `>`, `>=`), `and`, `or`, `not`, and a
/// field or a literal. It is not the query engine's expression evaluator, and
/// it is not meant to be: a filter that needs more is a query over the stream's
/// rows, which the caller can write.
fn evaluate(expression: &crate::ast::Expression, row: &[Value]) -> Option<Value> {
    use crate::ast::{BinaryOperator, ExpressionKind, Literal, UnaryOperator};
    match &expression.kind {
        ExpressionKind::Literal(literal) => match literal {
            Literal::Null => Some(Value::Null),
            Literal::Bool(value) => Some(Value::Bool(*value)),
            Literal::Integer(value) => Some(Value::U64(*value)),
            Literal::Number(text) => text.parse::<f64>().ok().map(Value::F64),
            Literal::String(text) => Some(Value::Text(text.as_str().into())),
            // A duration is nanoseconds, which is what an interval compares as.
            Literal::Duration(nanos) => Some(Value::I64(*nanos as i64)),
        },
        ExpressionKind::Field(parts) => {
            let first = parts.first()?;
            let name = first.value.to_ascii_lowercase();
            let slot = COLUMNS.iter().position(|column| *column == name)?;
            // `after.amount` reaches into the row's JSON.
            let base = row.get(slot)?.clone();
            if parts.len() < 2 {
                return Some(base);
            }
            let mut current = base;
            for part in &parts[1..] {
                let Value::Json(json) = &current else {
                    return None;
                };
                current = json_field(json, &part.value)?;
            }
            Some(current)
        }
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            operand,
        } => match evaluate(operand, row)? {
            Value::Bool(value) => Some(Value::Bool(!value)),
            _ => None,
        },
        ExpressionKind::And(operands) => {
            for operand in operands {
                match evaluate(operand, row)? {
                    Value::Bool(true) => continue,
                    Value::Bool(false) => return Some(Value::Bool(false)),
                    _ => return None,
                }
            }
            Some(Value::Bool(true))
        }
        ExpressionKind::Or(operands) => {
            for operand in operands {
                if matches!(evaluate(operand, row), Some(Value::Bool(true))) {
                    return Some(Value::Bool(true));
                }
            }
            Some(Value::Bool(false))
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            let left = evaluate(left, row)?;
            let right = evaluate(right, row)?;
            match operator {
                BinaryOperator::Equal => Some(Value::Bool(crate::types::equals(&left, &right)?)),
                BinaryOperator::NotEqual => {
                    Some(Value::Bool(!crate::types::equals(&left, &right)?))
                }
                BinaryOperator::Less
                | BinaryOperator::LessEqual
                | BinaryOperator::Greater
                | BinaryOperator::GreaterEqual => {
                    let ordering = crate::types::compare(&left, &right)?;
                    let answer = match operator {
                        BinaryOperator::Less => ordering.is_lt(),
                        BinaryOperator::LessEqual => ordering.is_le(),
                        BinaryOperator::Greater => ordering.is_gt(),
                        _ => ordering.is_ge(),
                    };
                    Some(Value::Bool(answer))
                }
                _ => None,
            }
        }
        ExpressionKind::IsNull { operand, negated } => {
            let value = evaluate(operand, row)?;
            let is_null = matches!(value, Value::Null);
            Some(Value::Bool(if *negated { !is_null } else { is_null }))
        }
        _ => None,
    }
}

/// A field of a JSON object.
fn json_field(json: &serde_json::Value, name: &str) -> Option<Value> {
    let serde_json::Value::Object(entries) = json else {
        return None;
    };
    let value = entries
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))?
        .1
        .clone();
    Some(match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(value) => Value::Bool(value),
        serde_json::Value::Number(value) => Value::F64(value.as_f64()?),
        serde_json::Value::String(text) => Value::Text(text.into()),
        other => Value::Json(other),
    })
}

/// The collection a change stream carries from the catalog, when it still
/// exists.
pub fn schema_of<'a>(
    collection: &str,
    lookup: impl Fn(&str) -> Option<&'a std::sync::Arc<CollectionSchema>>,
) -> Option<&'a std::sync::Arc<CollectionSchema>> {
    lookup(collection)
}

/// A change stream's declaration, checked against the log's retention.
///
/// A stream whose cursor is older than the log still keeps can never answer the
/// changes it missed, and reporting that when the consumer reads is kinder than
/// answering a gap silently. This is the check a caller runs before it reads.
pub fn check_retention(stream: &ChangeStreamSchema, first_sequence: u64) -> SpydResult<()> {
    if stream.cursor != 0 && stream.cursor + 1 < first_sequence {
        return Err(SpydError::InvalidArgument(format!(
            "the change stream `{}` has read through {} and the log now starts at {}; the changes \
             in between were removed by retention, so the stream must be re-created from the \
             current position",
            stream.display(),
            stream.cursor,
            first_sequence
        )));
    }
    Ok(())
}
