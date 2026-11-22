//! Building, and appending to, the rows of a materialized view.
//!
//! The rows of one build are the rows of the source pipeline, with the hidden
//! `#row` field appended and written under the identifier of the build. The
//! identifier is allocated before the rows are written, and the catalog names
//! the build only after every row is stored: a failure in between leaves rows
//! that no reader can reach, and the caller frees them.
//!
//! A view that appends instead of rebuilding keeps its build and writes the
//! rows that its source added above the rows it already holds. The build then
//! records how many of its rows a reader sees, and a refresh writes above
//! that number and raises it only in the catalog change that stores the rows,
//! so a reader never sees an append that did not commit. [`append_shape`]
//! says which sources can be appended from at all: one collection, keyed by
//! one field, whose rows are read, filtered, and projected, and nothing that
//! would have to look at the rows of a build again to stay right.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::Arc;

use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};

use crate::analyzer::{Insert, RowSource};
use crate::catalog::{Build, Catalog, CollectionSchema, ViewSchema};
use crate::collation::Collation;
use crate::exec::{Runtime, collect};
use crate::expr::{CompareOp, Expr};
use crate::plan::{Column, Plan, Scan};
use crate::security::Session;
use crate::types::Type;
use crate::write::{Sequence, Writer};

/// The one build of a materialized view that a statement stores.
pub(crate) struct MaterializedBuilder<'a> {
    runtime: &'a Runtime<'a>,
    catalog: &'a Catalog,
    session: &'a Session,
    /// The rows as the writer sees them: the frozen columns, then `#row`.
    collection: Arc<CollectionSchema>,
    max_rows: usize,
    access_paths: bool,
}

impl<'a> MaterializedBuilder<'a> {
    pub(crate) fn new(
        runtime: &'a Runtime<'a>,
        catalog: &'a Catalog,
        session: &'a Session,
        view: &ViewSchema,
        build: &Build,
        max_rows: usize,
        access_paths: bool,
    ) -> MaterializedBuilder<'a> {
        MaterializedBuilder {
            runtime,
            catalog,
            session,
            collection: Arc::new(view.row_schema(build)),
            max_rows,
            access_paths,
        }
    }

    /// Run `plan` and store its rows as the build, numbered from zero.
    /// Returns the row count.
    pub(crate) fn build(&self, plan: Plan) -> SonicResult<u64> {
        let rows = self.rows(plan)?;
        self.store(rows, 0)
    }

    /// Store `rows` above the rows that the build already holds, numbered
    /// from `start`. Returns the number of rows that the build holds
    /// afterwards.
    pub(crate) fn append(&self, rows: Vec<Vec<Value>>, start: u64) -> SonicResult<u64> {
        self.store(rows, start)
    }

    /// Store `rows` as the build, numbered from `start`.
    fn store(&self, rows: Vec<Vec<Value>>, start: u64) -> SonicResult<u64> {
        let sources: Vec<RowSource> = rows
            .into_iter()
            .enumerate()
            .map(|(ordinal, row)| {
                let mut values: Vec<Option<Expr>> = row
                    .into_iter()
                    .map(|value| Some(Expr::Literal(value)))
                    .collect();
                let number = start.saturating_add(ordinal as u64);
                values.push(Some(Expr::Literal(Value::U64(number))));
                RowSource::Fields(values)
            })
            .collect();
        let insert = Insert {
            collection: Arc::clone(&self.collection),
            rows: sources,
            upsert: None,
            if_not_exists: false,
            returning: None,
        };
        let mut sequence = Sequence::default();
        let mut writer = Writer {
            runtime: self.runtime,
            catalog: self.catalog,
            session: Some(self.session),
            sequence: &mut sequence,
            max_rows: self.max_rows,
            access_paths: self.access_paths,
            segment: None,
            mutations: HashMap::new(),
            corpus: HashMap::new(),
            vectors: crate::hnsw::GraphUpdates::default(),
            before: None,
        };
        let affected = writer.insert(&insert)?.affected;
        Ok(start.saturating_add(affected))
    }

    /// Run `plan`, store its rows, and answer the row count and the greatest
    /// watermark value of the source.
    pub(crate) fn build_incremental(
        &self,
        plan: Plan,
        position: usize,
        data_type: &DataType,
    ) -> SonicResult<(u64, Option<Value>)> {
        let plan = with_watermark(plan, position, watermark_column(data_type));
        let rows = self.run_without_column_check(plan)?;
        let (rows, watermark) = split_watermark(rows);
        let count = self.store(rows, 0)?;
        Ok((count, watermark))
    }

    /// Read the rows above `watermark`, without storing them.
    pub(crate) fn rows_incremental(
        &self,
        plan: Plan,
        position: usize,
        watermark: Option<&Value>,
        data_type: &DataType,
    ) -> SonicResult<(Vec<Vec<Value>>, Option<Value>)> {
        let plan = above_watermark(plan, position, watermark, data_type);
        let plan = with_watermark(plan, position, watermark_column(data_type));
        let rows = self.run_without_column_check(plan)?;
        Ok(split_watermark(rows))
    }

    /// Read and append the rows above `watermark`, and answer the appended
    /// count and the greatest watermark value that they held.
    pub(crate) fn append_incremental(
        &self,
        plan: Plan,
        position: usize,
        watermark: Option<&Value>,
        data_type: &DataType,
        start: u64,
    ) -> SonicResult<(u64, Option<Value>)> {
        let plan = above_watermark(plan, position, watermark, data_type);
        let plan = with_watermark(plan, position, watermark_column(data_type));
        let rows = self.run_without_column_check(plan)?;
        let (rows, watermark) = split_watermark(rows);
        let appended = rows.len() as u64;
        let end = self.append(rows, start)?;
        Ok((end.saturating_sub(start).min(appended), watermark))
    }

    /// Run `plan` and answer its rows.
    pub(crate) fn rows(&self, plan: Plan) -> SonicResult<Vec<Vec<Value>>> {
        let plan = self.optimized(plan)?;
        if plan.columns().len() + 1 != self.collection.live_fields().count() {
            return Err(SonicError::Internal(
                "the stored columns of a materialized view changed after they were frozen"
                    .to_owned(),
            ));
        }
        collect(&plan, self.runtime, self.max_rows)
    }

    fn run_without_column_check(&self, plan: Plan) -> SonicResult<Vec<Vec<Value>>> {
        let plan = self.optimized(plan)?;
        collect(&plan, self.runtime, self.max_rows)
    }

    fn optimized(&self, plan: Plan) -> SonicResult<Plan> {
        let plan = if self.access_paths {
            plan.optimize()
        } else {
            plan.optimize_without_access_paths()
        };
        crate::subquery::resolve(plan, self.runtime)
    }
}

/// The scan of the one collection that a view's source reads, when the rows
/// that the source adds are the only rows that can make the view wrong.
///
/// The supported source reads one collection and may drop rows and compute
/// the columns of its result from the row alone. Anything else — a join, a
/// grouping, a sort, a limit, a duplicate removal, a set operation, a window,
/// an unnest, or a plan that reads the rows of a materialized view — depends
/// on more than the row that arrived, so the view is rebuilt instead.
pub(crate) fn append_shape(plan: &Plan) -> Option<&Scan> {
    match plan {
        Plan::Scan(scan) => Some(scan),
        Plan::Filter { input, .. } => match &**input {
            Plan::Scan(scan) => Some(scan),
            _ => None,
        },
        Plan::Project { input, .. } => match &**input {
            Plan::Scan(scan) => Some(scan),
            Plan::Filter { input, .. } => match &**input {
                Plan::Scan(scan) => Some(scan),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// The column that a source adds to say how far a build has come.
pub(crate) fn watermark_column(data_type: &DataType) -> Column {
    Column {
        name: WATERMARK_COLUMN.to_owned(),
        qualifier: None,
        ty: Type::Data(data_type.clone()),
        encrypted: false,
        collation: Collation::Binary,
    }
}

/// The name of the column that the watermark of a build is read as.
pub(crate) const WATERMARK_COLUMN: &str = "#watermark";

/// `field > watermark`, the condition that reads the rows that a build has
/// not taken.
fn above_condition(position: usize, watermark: &Value, data_type: &DataType) -> Expr {
    Expr::Compare {
        op: CompareOp::Greater,
        left: Box::new(Expr::Column {
            position,
            collation: Collation::Binary,
        }),
        right: Box::new(Expr::Literal(coerce_of(watermark, data_type))),
        collation: Collation::Binary,
    }
}

/// The watermark as a value of the type of its field.
///
/// The catalog keeps the value as it was read; reading it as the type of the
/// field keeps the key that the range scan is built from exact.
fn coerce_of(value: &Value, data_type: &DataType) -> Value {
    crate::types::coerce(value, data_type).unwrap_or_else(|_| value.clone())
}

/// The source `plan`, keeping only the rows that `watermark` has not seen.
pub(crate) fn above_watermark(
    plan: Plan,
    position: usize,
    watermark: Option<&Value>,
    data_type: &DataType,
) -> Plan {
    let Some(watermark) = watermark else {
        return plan;
    };
    let condition = above_condition(position, watermark, data_type);
    match plan {
        Plan::Scan(mut scan) => {
            scan.filter = Some(conjoin(scan.filter.take(), condition));
            Plan::Scan(scan)
        }
        Plan::Filter {
            input,
            condition: kept,
        } => match *input {
            Plan::Scan(mut scan) => {
                scan.filter = Some(conjoin(scan.filter.take(), condition));
                Plan::Filter {
                    input: Box::new(Plan::Scan(scan)),
                    condition: kept,
                }
            }
            other => Plan::Filter {
                input: Box::new(other),
                condition: kept,
            },
        },
        Plan::Project {
            input,
            expressions,
            columns,
        } => Plan::Project {
            input: Box::new(above_watermark(
                *input,
                position,
                Some(watermark),
                data_type,
            )),
            expressions,
            columns,
        },
        other => other,
    }
}

/// The source `plan` with the value of the watermark field as its last
/// column, so that one pass over the rows above a watermark gives both the
/// rows to store and how far the build has come.
pub(crate) fn with_watermark(plan: Plan, position: usize, column: Column) -> Plan {
    let expression = Expr::Column {
        position,
        collation: Collation::Binary,
    };
    match plan {
        Plan::Project {
            input,
            mut expressions,
            mut columns,
        } => {
            expressions.push(expression);
            columns.push(column);
            Plan::Project {
                input,
                expressions,
                columns,
            }
        }
        other => {
            let mut columns: Vec<Column> = other.columns().to_vec();
            let mut expressions: Vec<Expr> = columns
                .iter()
                .enumerate()
                .map(|(position, column)| Expr::Column {
                    position,
                    collation: column.collation,
                })
                .collect();
            expressions.push(expression);
            columns.push(column);
            Plan::Project {
                input: Box::new(other),
                expressions,
                columns,
            }
        }
    }
}

/// The rows that a plan that ends in [`with_watermark`] produced: the rows of
/// the source, and the greatest watermark value among them.
pub(crate) fn split_watermark(mut rows: Vec<Vec<Value>>) -> (Vec<Vec<Value>>, Option<Value>) {
    let mut highest: Option<Value> = None;
    for row in &mut rows {
        let Some(value) = row.pop() else {
            continue;
        };
        if matches!(value, Value::Null) {
            continue;
        }
        highest = Some(match highest {
            Some(current) if crate::types::sort_order(&value, &current).is_lt() => current,
            _ => value,
        });
    }
    (rows, highest)
}

/// The keys at or above `start` among the rows of the build `storage`.
///
/// A refresh that wrote rows and then failed to store the change that names
/// them leaves rows that no reader sees. They sit at and above the row count
/// that the build recorded, so the next append removes them before it writes
/// those numbers again. The keys are bounded by `limit`, which is what one
/// write may remove; a build with more to remove than that is rebuilt.
pub(crate) fn tail_of(
    engine: &dyn crate::store::Store,
    tenant: Option<u64>,
    storage: u32,
    start: u64,
    limit: usize,
) -> SonicResult<Vec<Vec<u8>>> {
    let rows = crate::catalog::row_prefix_for_format(
        tenant,
        storage,
        crate::catalog::PARTITION_FORMAT_LEGACY,
    );
    let mut from = rows.clone();
    crate::keys::encode_value(
        &mut from,
        &Value::U64(start),
        &DataType::U64,
        crate::keys::Direction::Ascending,
    )?;
    let end = crate::catalog::prefix_end(&rows);
    let mut keys = Vec::new();
    let mut resume: Option<Vec<u8>> = None;
    loop {
        let batch =
            engine.scan_keys_batch(resume.as_deref().unwrap_or(&from), end.as_deref(), 512)?;
        keys.extend(batch.keys);
        if keys.len() > limit {
            return Err(SonicError::InvalidArgument(
                "the rows of a materialized view that an unfinished append left behind are more \
                 than one write may remove"
                    .to_owned(),
            ));
        }
        match batch.resume {
            Some(next) => resume = Some(next),
            None => break,
        }
    }
    Ok(keys)
}

/// The conjunction of two conditions, one of which may be missing.
fn conjoin(existing: Option<Expr>, condition: Expr) -> Expr {
    match existing {
        Some(existing) => Expr::And(vec![existing, condition]),
        None => condition,
    }
}
