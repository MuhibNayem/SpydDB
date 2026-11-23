//! Transforms: a pipeline that runs on a schedule and writes its result.
//!
//! A transform is the middle ground between a view and a stream job. A view is
//! computed per query; a stream job reacts to every change as it happens. A
//! transform **recomputes on a schedule** and stores its result, so a dashboard
//! reads a table rather than running an expensive aggregation, and a source that
//! is written in bursts is transformed once per burst rather than once per row.
//!
//! Elasticsearch calls this a transform; a materialized view with a
//! `refresh every` is the same shape, and the difference is what the transform
//! promises: it writes into a **collection the caller names**, with a
//! **declared key**, so a consumer reads it like any other table and the write
//! is idempotent.
//!
//! # Why the target is a collection and not a view
//!
//! A materialized view owns its storage and the engine decides how a row is
//! addressed. A transform writes rows into a collection the declaration names,
//! which means:
//!
//! - the target has a primary key, so a rerun **upserts** rather than appending
//!   a second copy of every row — the property that makes a transform safe to
//!   retry after a crash;
//! - a change stream on the target sees the transform's writes, so a downstream
//!   consumer treats them like any other write;
//! - a row the source no longer produces can be **removed** when the transform
//!   says `mode replace`, which is what makes a transform a mirror rather than
//!   an accumulating log.
//!
//! # Enrichment
//!
//! A transform's source is a pipeline, so enrichment is a join: the lookup is a
//! collection with a primary key, and the join is the one the engine already
//! implements. There is no separate lookup API, because a second one would be a
//! second join implementation to keep correct.

use serde::{Deserialize, Serialize};

use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use crate::database::Database;
use crate::security::Session;

/// How a transform writes its result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    /// Insert or update the rows the source produces, leaving others.
    ///
    /// This is what a transform that aggregates into a growing table wants: a
    /// group that disappears from the source keeps its last row.
    Upsert,
    /// Replace the target with exactly what the source produces.
    ///
    /// The rows the source no longer produces are removed, which is what makes
    /// the target a mirror. A rerun after a crash produces the same rows again,
    /// so the mode does not need a transaction across the whole run to be safe.
    Replace,
}

impl WriteMode {
    /// The name a declaration writes.
    pub fn as_str(self) -> &'static str {
        match self {
            WriteMode::Upsert => "upsert",
            WriteMode::Replace => "replace",
        }
    }

    /// The mode a declaration names.
    pub fn parse(name: &str) -> Option<WriteMode> {
        match name.to_ascii_lowercase().as_str() {
            "upsert" => Some(WriteMode::Upsert),
            "replace" => Some(WriteMode::Replace),
            _ => None,
        }
    }
}

/// A transform's declaration and its schedule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TransformSchema {
    #[serde(default = "default_schema")]
    pub schema: String,
    pub name: String,
    /// The pipeline that produces the rows, as written.
    pub source: String,
    /// The collection the rows are written to.
    pub target: String,
    /// The target field that addresses a row, which is what makes a rerun an
    /// update rather than a duplicate.
    pub key: String,
    /// How the rows are written.
    pub mode: WriteMode,
    /// How often it runs, in microseconds.
    pub every_micros: i64,
    /// When it last ran, in microseconds.
    #[serde(default)]
    pub last_run_micros: i64,
    /// The rows the last run wrote.
    #[serde(default)]
    pub last_rows: u64,
    /// The last run's failure, when it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub created_micros: i64,
}

fn default_schema() -> String {
    crate::catalog::DEFAULT_SCHEMA.to_owned()
}

impl TransformSchema {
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
        self.last_run_micros
            .saturating_add(self.every_micros)
            <= now
    }

    /// Check the declaration.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("a transform has no name".to_owned());
        }
        if self.source.trim().is_empty() {
            return Err("a transform has no source".to_owned());
        }
        if self.target.trim().is_empty() {
            return Err("a transform has no target".to_owned());
        }
        if self.key.trim().is_empty() {
            return Err("a transform names no key".to_owned());
        }
        if self.every_micros <= 0 {
            return Err(
                "a transform needs a positive `every <duration>`: without a schedule it would \
                 never run"
                    .to_owned(),
            );
        }
        Ok(())
    }
}

/// What one run did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunOutcome {
    /// The rows the source produced and were written.
    pub rows: u64,
    /// The rows the target held that the source no longer produces, removed by
    /// a `replace` run.
    pub removed: u64,
    /// Whether the run changed anything.
    pub changed: bool,
}

/// Run one transform.
///
/// The source is executed as a read, its rows are written into the target in
/// the mode the declaration named, and — for `replace` — the rows the source no
/// longer produces are removed. Every step is a real statement, so the target's
/// change log records the writes like any other and a consumer of the target
/// sees them.
pub fn run_transform(
    database: &Database,
    session: &Session,
    transform: &TransformSchema,
) -> SonicResult<RunOutcome> {
    // Check the key against the target before doing anything: a transform whose
    // key names no field of the target can never be idempotent, and finding
    // that out after the source has run wastes the work.
    let catalog = database.catalog();
    let Some(target) = catalog.collection_str(&transform.target).cloned() else {
        return Err(SonicError::InvalidArgument(format!(
            "the transform `{}` writes to `{}`, which does not exist",
            transform.display(),
            transform.target
        )));
    };
    if target.field(&transform.key).is_none() {
        return Err(SonicError::InvalidArgument(format!(
            "the transform `{}` keys on `{}`, and `{}` has no such field",
            transform.display(),
            transform.key,
            transform.target
        )));
    }
    if !target
        .primary_key
        .iter()
        .any(|id| target.field(&transform.key).is_some_and(|field| field.id == *id))
    {
        return Err(SonicError::InvalidArgument(format!(
            "the transform `{}` keys on `{}`, which is not part of the primary key of `{}`: a \
             key that does not address a row makes a rerun a duplicate rather than an update",
            transform.display(),
            transform.key,
            transform.target
        )));
    }

    // The source is a pipeline that only reads. Running it **once** as one
    // statement means the engine's planner, its policies, and its change log
    // apply, and there is no second execution path to keep correct. It is run
    // once rather than twice because a source is not required to be
    // deterministic — a source with `limit` or a sample would answer differently
    // on the second run, and the columns would then describe the first answer
    // while the rows came from the second.
    let result = database.execute_as(session, &transform.source)?;
    let produced = result.rows.len() as u64;
    if produced == 0 && transform.mode == WriteMode::Upsert {
        return Ok(RunOutcome::default());
    }
    let columns: Vec<String> = result.columns.iter().map(|column| column.name.clone()).collect();
    if columns.is_empty() {
        return Err(SonicError::InvalidArgument(format!(
            "the transform `{}` produced no column",
            transform.display()
        )));
    }
    let missing: Vec<&String> = columns
        .iter()
        .filter(|name| target.field(name).is_none())
        .collect();
    if !missing.is_empty() {
        return Err(SonicError::InvalidArgument(format!(
            "the transform `{}` produces {} but `{}` has no such field",
            transform.display(),
            missing
                .iter()
                .map(|name| format!("`{name}`"))
                .collect::<Vec<_>>()
                .join(", "),
            transform.target
        )));
    }

    let mut removed = 0u64;
    if transform.mode == WriteMode::Replace {
        // Remove what the source no longer produces before writing: a row that
        // disappears and reappears within one run is then one row, not two.
        removed = remove_stale(database, session, transform, &result.rows)?;
    }

    // The write is an upsert, which is what makes a rerun safe. It goes through
    // the engine as a statement, so the target's change log records it.
    let mut written = 0u64;
    for chunk in result.rows.chunks(500) {
        let source = write_statement(&transform.target, &transform.key, &columns, chunk);
        let outcome = database.execute_as(session, &source)?;
        written += outcome.affected;
    }
    Ok(RunOutcome {
        rows: written,
        removed,
        changed: written > 0 || removed > 0,
    })
}

/// The rows of the target that the source no longer produces.
///
/// The comparison is the engine's own: the target's rows whose key is **not in**
/// the source's keys are deleted, as one statement. Neither set is held in this
/// process, which is what makes a `replace` over a large target cost the
/// engine's memory rather than the caller's — the first version read every key
/// of the target and every key of the source into two `BTreeSet`s and compared
/// them.
///
/// The source's keys are staged in a scratch collection so the subquery can
/// read them twice (once per delete) without re-running the source, which is
/// what a transform over an expensive pipeline needs.
fn remove_stale(
    database: &Database,
    session: &Session,
    transform: &TransformSchema,
    produced: &[Vec<Value>],
) -> SonicResult<u64> {
    let catalog = database.catalog();
    let Some(target) = catalog.collection_str(&transform.target).cloned() else {
        return Ok(0);
    };
    let Some(slot) = target
        .live_fields()
        .position(|field| field.name == transform.key)
    else {
        return Ok(0);
    };
    // The keys the source produced, staged for the subquery. A scratch
    // collection rather than a list in the statement, because a source of a
    // million rows would otherwise be a million-literal command.
    let scratch = format!("__transform_keys_{}", transform.name);
    let _ = database.execute_as(session, &format!("drop collection if exists {scratch}"));
    let key_type = target
        .field(&transform.key)
        .map(|field| field.data_type.clone())
        .unwrap_or(sonic_core::types::datum::DataType::Text);
    let declaration = type_declaration(&key_type);
    let result = (|| -> SonicResult<u64> {
        database.execute_as(
            session,
            &format!("create collection {scratch} {{ k: {declaration} primary }}"),
        )?;
        // The keys are written one per statement, as a parameter: a statement
        // holding a thousand literals would be a thousand-argument parse, and
        // the value's type would have to be spliced into the text.
        for row in produced {
            let Some(value) = row.get(slot).cloned() else {
                continue;
            };
            if matches!(value, Value::Null) {
                continue;
            }
            database.execute_with_as(
                session,
                &format!("{scratch} | upsert on k [{{ k: $1 }}]"),
                &[value],
            )?;
        }
        // The rows of the target whose key the source did not produce. One
        // statement, so the engine decides how to find them.
        let source = format!(
            "{} | where {} not in ({} | pick k) | delete",
            transform.target, transform.key, scratch
        );
        let removed = database.execute_as(session, &source)?.affected;
        Ok(removed)
    })();
    let _ = database.execute_as(session, &format!("drop collection if exists {scratch}"));
    result
}

/// A field's type, as a collection declares it.
fn type_declaration(data_type: &sonic_core::types::datum::DataType) -> &'static str {
    use sonic_core::types::datum::DataType;
    match data_type {
        DataType::Bool => "bool",
        DataType::U8 | DataType::U16 | DataType::U32 | DataType::U64 => "u64",
        DataType::I8 | DataType::I16 | DataType::I32 | DataType::I64 => "i64",
        DataType::F32 | DataType::F64 => "f64",
        DataType::Timestamp => "timestamp",
        DataType::Date => "date",
        DataType::Uuid => "uuid",
        _ => "text",
    }
}

/// An upsert statement for one chunk of rows.
///
/// A row is an object whose keys are the source's column names, so the write
/// names the fields rather than relying on the target's order. The key the
/// caller declared is the one the upsert conflicts on, which is what makes a
/// rerun an update.
fn write_statement(target: &str, key: &str, columns: &[String], rows: &[Vec<Value>]) -> String {
    let values = rows
        .iter()
        .map(|row| {
            let cells = columns
                .iter()
                .zip(row)
                .map(|(name, value)| format!("{name}: {}", literal(value)))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{{ {cells} }}")
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("{target} | upsert on {key} [{values}]")
}

/// A value as an insert statement writes it.
fn literal(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(value) => value.to_string(),
        Value::Text(text) | Value::String(text) => {
            format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
        }
        Value::Bytes(bytes) => format!(
            "0x{}",
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        ),
        Value::Timestamp(micros) => {
            let stamp = chrono::DateTime::from_timestamp_micros(*micros)
                .unwrap_or_else(|| {
                    chrono::DateTime::from_timestamp_micros(0).expect("the epoch")
                })
                .format("%Y-%m-%dT%H:%M:%S%.6fZ")
                .to_string();
            format!("\"{stamp}\"")
        }
        other => other.to_string(),
    }
}

/// Run every transform whose schedule is due.
pub fn run_due(database: &Database, now: i64) -> SonicResult<Vec<(String, RunOutcome)>> {
    let mut transforms: Vec<TransformSchema> = database.catalog().transforms().cloned().collect();
    transforms.sort_by(|left, right| left.name.cmp(&right.name));
    let mut out = Vec::new();
    for transform in transforms {
        if !transform.is_due(now) {
            continue;
        }
        let session = Session::system();
        let outcome = run_transform(database, &session, &transform);
        // Record what happened, so `system | stats transforms` can say whether
        // a transform is keeping up and why it is not.
        // The name carries the schema it was stored under, so the lookup in
        // `mark_transform_run` finds it rather than defaulting to `public`.
        let name = crate::ast::Name::new(transform.name.clone(), crate::token::Span::new(0, 0));
        let name = match transform.schema.as_str() {
            "" => name,
            schema => crate::ast::Name::qualified(
                crate::ast::Name::new(schema, crate::token::Span::new(0, 0)),
                transform.name.clone(),
                crate::token::Span::new(0, 0),
            ),
        };
        // The catalog is read fresh for each run: recording one transform's
        // outcome changes it, and a stale copy would write the previous
        // transform's state back over the latest.
        let catalog = database.catalog();
        let recorded = match &outcome {
            Ok(outcome) => catalog.mark_transform_run(&name, now, outcome.rows, None, "transform"),
            Err(error) => catalog.mark_transform_run(
                &name,
                now,
                0,
                Some(error.to_string()),
                "transform",
            ),
        };
        if let Ok(Some(change)) = recorded {
            database.apply(change)?;
        }
        match outcome {
            Ok(outcome) => out.push((transform.display(), outcome)),
            Err(error) => {
                // A failing transform does not stop the others: one broken
                // pipeline must not halt every dashboard.
                log::error!("the transform `{}` failed: {error}", transform.display());
                out.push((
                    transform.display(),
                    RunOutcome {
                        rows: 0,
                        removed: 0,
                        changed: false,
                    },
                ));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transform_without_a_schedule_never_runs() {
        let transform = TransformSchema {
            schema: "public".to_owned(),
            name: "t".to_owned(),
            source: "src | pick id".to_owned(),
            target: "dst".to_owned(),
            key: "id".to_owned(),
            mode: WriteMode::Upsert,
            every_micros: 0,
            last_run_micros: 0,
            last_rows: 0,
            last_error: None,
            created_micros: 0,
        };
        assert!(transform.validate().is_err());
        assert!(!transform.is_due(1_000_000));
    }

    #[test]
    fn a_transform_is_due_when_its_interval_has_passed() {
        let transform = TransformSchema {
            schema: "public".to_owned(),
            name: "t".to_owned(),
            source: "src | pick id".to_owned(),
            target: "dst".to_owned(),
            key: "id".to_owned(),
            mode: WriteMode::Upsert,
            every_micros: 1_000,
            last_run_micros: 5_000,
            last_rows: 0,
            last_error: None,
            created_micros: 0,
        };
        assert!(!transform.is_due(5_999));
        assert!(transform.is_due(6_000));
    }

    #[test]
    fn the_two_write_modes_are_named_the_way_a_declaration_writes_them() {
        assert_eq!(WriteMode::parse("upsert"), Some(WriteMode::Upsert));
        assert_eq!(WriteMode::parse("replace"), Some(WriteMode::Replace));
        assert_eq!(WriteMode::parse("append"), None);
    }

    #[test]
    fn an_upsert_statement_names_the_columns_and_the_key() {
        let statement = write_statement(
            "dst",
            "id",
            &["id".to_owned(), "total".to_owned()],
            &[vec![Value::U64(1), Value::I64(10)]],
        );
        assert_eq!(
            statement,
            "dst | upsert on id [{ id: 1, total: 10 }]"
        );
    }
}
