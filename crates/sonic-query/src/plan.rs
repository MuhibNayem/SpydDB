//! Plans: what a query does, step by step, after analysis.
//!
//! A plan is a tree whose leaves read collections and whose inner nodes
//! filter, compute, order, and limit the rows that flow up to the root. The
//! optimizer rewrites it before it runs: conditions move down onto the
//! collection that they read, a scan chooses the primary key or an index
//! when a condition names a range of it, an order that the scan already
//! delivers is not sorted again, and a sort under a limit keeps only the rows
//! that the limit lets through.
//!
//! A scan always keeps its whole condition and checks every row against it,
//! even when an index narrowed what it reads. The range that an index scan
//! reads therefore only has to hold every matching row, never exactly the
//! matching rows, and using an index can never change the answer.

use std::fmt::{self, Write as _};
use std::sync::Arc;

use sonic_core::types::datum::Value;

use crate::catalog::{CollectionSchema, IndexSchema};
use crate::expr::{CompareOp, Expr};
use crate::types::Type;

/// A column of the rows that a plan produces.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    /// The collection or alias that the column belongs to, if any.
    pub qualifier: Option<String>,
    pub ty: Type,
}

/// A key of a sort.
#[derive(Debug, Clone)]
pub struct SortKey {
    pub expr: Expr,
    pub descending: bool,
    /// Whether nulls come first. By default they sort as the smallest value:
    /// first when ascending, last when descending.
    pub nulls_first: bool,
}

/// The rows of a collection that a scan reads.
#[derive(Debug, Clone)]
pub enum Access {
    /// Every row.
    Full,
    /// The rows whose primary key falls in a range.
    Primary(KeyRange),
    /// The rows that the entries of an index in a range point to.
    Index { index: IndexSchema, range: KeyRange },
}

/// A range of a key: equal values for its first fields, then optionally a
/// range of the next one. Its values are expressions, computed when the scan
/// opens, so that a parameter takes the value bound to it at that time.
#[derive(Debug, Clone, Default)]
pub struct KeyRange {
    pub equal: Vec<Expr>,
    pub low: Option<(Expr, bool)>,
    pub high: Option<(Expr, bool)>,
}

impl KeyRange {
    /// How selective the range is, for choosing between ranges: the number
    /// of fields it fixes, then whether it bounds the next one.
    pub fn score(&self) -> (usize, usize) {
        (
            self.equal.len(),
            usize::from(self.low.is_some()) + usize::from(self.high.is_some()),
        )
    }
}

/// A scan of a collection.
#[derive(Debug, Clone)]
pub struct Scan {
    pub collection: Arc<CollectionSchema>,
    /// The fields that the rows of the scan hold, in the order of the
    /// collection: every live field.
    pub columns: Vec<Column>,
    pub field_ids: Vec<u16>,
    pub access: Access,
    /// The condition that every row of the scan has to satisfy.
    pub filter: Option<Expr>,
    /// Which columns a row needs at all; the others stay null and are never
    /// decoded.
    pub needed: Vec<bool>,
}

/// An aggregate function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    /// The number of rows, or of the values that are not null.
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

/// One aggregate that a grouping computes for every group.
#[derive(Debug, Clone)]
pub struct Aggregate {
    pub function: AggregateFunction,
    /// The value that it aggregates; `None` for `count()`, which counts rows.
    pub argument: Option<Expr>,
    /// Whether every value counts once.
    pub distinct: bool,
    /// The type of the result, which decides how sums are added: exactly in
    /// integers or decimals, or as floats.
    pub output: sonic_core::types::datum::DataType,
}

/// A query plan.
#[derive(Debug, Clone)]
pub enum Plan {
    Scan(Box<Scan>),
    /// Rows known in advance, such as statistics.
    Values {
        columns: Vec<Column>,
        rows: Vec<Vec<Value>>,
    },
    Filter {
        input: Box<Plan>,
        condition: Expr,
    },
    Project {
        input: Box<Plan>,
        expressions: Vec<Expr>,
        columns: Vec<Column>,
    },
    Sort {
        input: Box<Plan>,
        keys: Vec<SortKey>,
        /// Only this many rows of the order are wanted, so the sort keeps no
        /// more than that.
        limit: Option<Expr>,
    },
    Limit {
        input: Box<Plan>,
        skip: Option<Expr>,
        take: Option<Expr>,
    },
    Distinct {
        input: Box<Plan>,
    },
    /// The number of input rows, as one row with one column.
    Count {
        input: Box<Plan>,
        column: Column,
    },
    /// One row for every group of input rows that share their keys, with
    /// the keys and then the aggregates. Without keys, one row for the whole
    /// input, even when it is empty.
    Aggregate {
        input: Box<Plan>,
        group: Vec<Expr>,
        aggregates: Vec<Aggregate>,
        columns: Vec<Column>,
    },
}

impl Plan {
    /// The columns of the rows that the plan produces.
    pub fn columns(&self) -> &[Column] {
        match self {
            Plan::Scan(scan) => &scan.columns,
            Plan::Values { columns, .. }
            | Plan::Project { columns, .. }
            | Plan::Aggregate { columns, .. } => columns,
            Plan::Filter { input, .. }
            | Plan::Sort { input, .. }
            | Plan::Limit { input, .. }
            | Plan::Distinct { input } => input.columns(),
            Plan::Count { column, .. } => std::slice::from_ref(column),
        }
    }

    /// Rewrite the plan into the one that runs.
    pub fn optimize(self) -> Plan {
        let plan = push_filters(self);
        let mut plan = choose_access(plan);
        plan = drop_delivered_sorts(plan);
        plan = limit_sorts(plan);
        let width = plan.columns().len();
        mark_needed(&mut plan, (0..width).collect());
        plan
    }

    /// Turn off every rewrite that changes how rows are found, for checking
    /// that the rewrites never change an answer.
    pub fn optimize_without_access_paths(self) -> Plan {
        let mut plan = self;
        let width = plan.columns().len();
        mark_needed(&mut plan, (0..width).collect());
        plan
    }
}

// ------------------------------------------------------------- pushdown

/// Move every filter as far down as it can go without changing what it
/// keeps: into the scan under it, under a sort, and under a projection that
/// only renames or reorders the columns it reads. A filter never moves under
/// a limit, a distinct, or a count, which would change which rows it sees.
fn push_filters(plan: Plan) -> Plan {
    match plan {
        Plan::Filter { input, condition } => {
            let input = push_filters(*input);
            push_filter_into(input, condition)
        }
        other => map_inputs(other, push_filters),
    }
}

fn push_filter_into(input: Plan, condition: Expr) -> Plan {
    match input {
        Plan::Scan(mut scan) => {
            scan.filter = Some(match scan.filter.take() {
                Some(existing) => conjoin(existing, condition),
                None => condition,
            });
            Plan::Scan(scan)
        }
        Plan::Filter {
            input,
            condition: existing,
        } => push_filter_into(*input, conjoin(existing, condition)),
        Plan::Sort { input, keys, limit } if limit.is_none() => Plan::Sort {
            input: Box::new(push_filter_into(*input, condition)),
            keys,
            limit,
        },
        Plan::Project {
            input,
            expressions,
            columns,
        } if renames_only(&expressions, &condition) => {
            let mut pushed = condition;
            pushed.remap_columns(&|position| match &expressions[position] {
                Expr::Column(inner) => *inner,
                _ => unreachable!("checked by renames_only"),
            });
            Plan::Project {
                input: Box::new(push_filter_into(*input, pushed)),
                expressions,
                columns,
            }
        }
        other => Plan::Filter {
            input: Box::new(other),
            condition,
        },
    }
}

/// Whether every column that `condition` reads is a plain column of the
/// projection's input.
fn renames_only(expressions: &[Expr], condition: &Expr) -> bool {
    let mut read = Vec::new();
    condition.columns(&mut read);
    read.iter()
        .all(|&position| matches!(expressions.get(position), Some(Expr::Column(_))))
}

fn conjoin(a: Expr, b: Expr) -> Expr {
    let mut operands = Vec::new();
    for expr in [a, b] {
        match expr {
            Expr::And(inner) => operands.extend(inner),
            other => operands.push(other),
        }
    }
    Expr::And(operands)
}

fn map_inputs(plan: Plan, rewrite: fn(Plan) -> Plan) -> Plan {
    match plan {
        Plan::Scan(_) | Plan::Values { .. } => plan,
        Plan::Filter { input, condition } => Plan::Filter {
            input: Box::new(rewrite(*input)),
            condition,
        },
        Plan::Project {
            input,
            expressions,
            columns,
        } => Plan::Project {
            input: Box::new(rewrite(*input)),
            expressions,
            columns,
        },
        Plan::Sort { input, keys, limit } => Plan::Sort {
            input: Box::new(rewrite(*input)),
            keys,
            limit,
        },
        Plan::Limit { input, skip, take } => Plan::Limit {
            input: Box::new(rewrite(*input)),
            skip,
            take,
        },
        Plan::Distinct { input } => Plan::Distinct {
            input: Box::new(rewrite(*input)),
        },
        Plan::Count { input, column } => Plan::Count {
            input: Box::new(rewrite(*input)),
            column,
        },
        Plan::Aggregate {
            input,
            group,
            aggregates,
            columns,
        } => Plan::Aggregate {
            input: Box::new(rewrite(*input)),
            group,
            aggregates,
            columns,
        },
    }
}

// ---------------------------------------------------------- access paths

/// A condition on one column of a scan: `column op value`, where the value
/// reads no column.
struct Bound<'a> {
    column: usize,
    op: CompareOp,
    value: &'a Expr,
}

fn conjuncts(filter: &Expr) -> Vec<&Expr> {
    match filter {
        Expr::And(operands) => operands.iter().collect(),
        other => vec![other],
    }
}

fn bounds_of(filter: &Expr) -> Vec<Bound<'_>> {
    let mut bounds = Vec::new();
    for conjunct in conjuncts(filter) {
        match conjunct {
            Expr::Compare { op, left, right } if *op != CompareOp::NotEqual => {
                match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(column), value) if !value.reads_row() => bounds.push(Bound {
                        column: *column,
                        op: *op,
                        value,
                    }),
                    (value, Expr::Column(column)) if !value.reads_row() => bounds.push(Bound {
                        column: *column,
                        op: op.flipped(),
                        value,
                    }),
                    _ => {}
                }
            }
            Expr::Between {
                operand,
                low,
                high,
                negated: false,
            } => {
                if let Expr::Column(column) = operand.as_ref()
                    && !low.reads_row()
                    && !high.reads_row()
                {
                    bounds.push(Bound {
                        column: *column,
                        op: CompareOp::GreaterEqual,
                        value: low,
                    });
                    bounds.push(Bound {
                        column: *column,
                        op: CompareOp::LessEqual,
                        value: high,
                    });
                }
            }
            _ => {}
        }
    }
    bounds
}

/// The range of a key over the columns `key` that the bounds describe.
fn range_for(key: &[usize], bounds: &[Bound<'_>]) -> KeyRange {
    let mut range = KeyRange::default();
    for &column in key {
        if let Some(bound) = bounds
            .iter()
            .find(|bound| bound.column == column && bound.op == CompareOp::Equal)
        {
            range.equal.push(bound.value.clone());
            continue;
        }
        for bound in bounds.iter().filter(|bound| bound.column == column) {
            match bound.op {
                CompareOp::Greater | CompareOp::GreaterEqual if range.low.is_none() => {
                    range.low = Some((bound.value.clone(), bound.op == CompareOp::GreaterEqual));
                }
                CompareOp::Less | CompareOp::LessEqual if range.high.is_none() => {
                    range.high = Some((bound.value.clone(), bound.op == CompareOp::LessEqual));
                }
                _ => {}
            }
        }
        break;
    }
    range
}

/// Let every scan read through the primary key or the index whose range
/// its condition narrows the most.
fn choose_access(plan: Plan) -> Plan {
    match plan {
        Plan::Scan(mut scan) => {
            if let Some(filter) = &scan.filter {
                let bounds = bounds_of(filter);
                let position = |field: &u16| scan.field_ids.iter().position(|id| id == field);
                let primary: Option<Vec<usize>> =
                    scan.collection.primary_key.iter().map(position).collect();
                let mut best: Option<((usize, usize, bool), Access)> = None;
                if let Some(key) = primary {
                    let range = range_for(&key, &bounds);
                    let score = range.score();
                    if score != (0, 0) {
                        let point = range.equal.len() == key.len();
                        best = Some(((score.0, score.1, point), Access::Primary(range)));
                    }
                }
                for index in scan
                    .collection
                    .indexes
                    .iter()
                    .filter(|index| !index.building)
                {
                    let Some(key) = index
                        .fields
                        .iter()
                        .map(position)
                        .collect::<Option<Vec<usize>>>()
                    else {
                        continue;
                    };
                    let range = range_for(&key, &bounds);
                    let score = range.score();
                    if score == (0, 0) {
                        continue;
                    }
                    let point = index.unique && range.equal.len() == key.len();
                    let candidate = (score.0, score.1, point);
                    // The primary key wins a tie: it reads the row directly.
                    if best
                        .as_ref()
                        .is_none_or(|(current, _)| candidate > *current)
                    {
                        best = Some((
                            candidate,
                            Access::Index {
                                index: index.clone(),
                                range,
                            },
                        ));
                    }
                }
                if let Some((_, access)) = best {
                    scan.access = access;
                }
            }
            Plan::Scan(scan)
        }
        other => map_inputs(other, choose_access),
    }
}

/// Drop a sort that asks for the order in which the scan under it already
/// delivers its rows: ascending by a prefix of the primary key.
fn drop_delivered_sorts(plan: Plan) -> Plan {
    match plan {
        Plan::Sort { input, keys, limit } => {
            let input = drop_delivered_sorts(*input);
            if delivers(&input, &keys) {
                match limit {
                    Some(take) => Plan::Limit {
                        input: Box::new(input),
                        skip: None,
                        take: Some(take),
                    },
                    None => input,
                }
            } else {
                Plan::Sort {
                    input: Box::new(input),
                    keys,
                    limit,
                }
            }
        }
        other => map_inputs(other, drop_delivered_sorts),
    }
}

fn delivers(input: &Plan, keys: &[SortKey]) -> bool {
    let scan = match input {
        Plan::Scan(scan) => scan,
        _ => return false,
    };
    if matches!(scan.access, Access::Index { .. }) || keys.len() > scan.collection.primary_key.len()
    {
        return false;
    }
    keys.iter().zip(&scan.collection.primary_key).all(|(key, field)| {
        // Primary key fields are never null, so the place of nulls is moot.
        !key.descending
            && matches!(&key.expr, Expr::Column(position) if scan.field_ids.get(*position) == Some(field))
    })
}

/// Let a sort under a limit keep only the rows that the limit lets through.
fn limit_sorts(plan: Plan) -> Plan {
    match plan {
        Plan::Limit { input, skip, take } => {
            let input = limit_sorts(*input);
            match (input, &take) {
                (
                    Plan::Sort {
                        input,
                        keys,
                        limit: None,
                    },
                    Some(take),
                ) => {
                    let wanted = match &skip {
                        Some(skip) => Expr::Arithmetic {
                            op: crate::expr::ArithmeticOp::Add,
                            kind: crate::expr::Arithmetic::Signed,
                            left: Box::new(skip.clone()),
                            right: Box::new(take.clone()),
                        },
                        None => take.clone(),
                    };
                    Plan::Limit {
                        input: Box::new(Plan::Sort {
                            input,
                            keys,
                            limit: Some(wanted),
                        }),
                        skip,
                        take: Some(take.clone()),
                    }
                }
                (input, _) => Plan::Limit {
                    input: Box::new(input),
                    skip,
                    take,
                },
            }
        }
        other => map_inputs(other, limit_sorts),
    }
}

/// Record in every scan which of its columns the plan above it reads.
fn mark_needed(plan: &mut Plan, used: Vec<usize>) {
    match plan {
        Plan::Scan(scan) => {
            let mut needed = vec![false; scan.columns.len()];
            for position in used {
                if let Some(slot) = needed.get_mut(position) {
                    *slot = true;
                }
            }
            if let Some(filter) = &scan.filter {
                let mut read = Vec::new();
                filter.columns(&mut read);
                for position in read {
                    needed[position] = true;
                }
            }
            scan.needed = needed;
        }
        Plan::Values { .. } => {}
        Plan::Filter { input, condition } => {
            let mut used = used;
            condition.columns(&mut used);
            mark_needed(input, used);
        }
        Plan::Project {
            input, expressions, ..
        } => {
            let mut read = Vec::new();
            for (position, expression) in expressions.iter().enumerate() {
                if used.contains(&position) {
                    expression.columns(&mut read);
                }
            }
            mark_needed(input, read);
        }
        Plan::Sort { input, keys, .. } => {
            let mut used = used;
            for key in keys.iter() {
                key.expr.columns(&mut used);
            }
            mark_needed(input, used);
        }
        Plan::Limit { input, .. } => mark_needed(input, used),
        Plan::Distinct { input } => {
            let width = input.columns().len();
            mark_needed(input, (0..width).collect());
        }
        // A count reads no column, only the number of rows.
        Plan::Count { input, .. } => mark_needed(input, Vec::new()),
        Plan::Aggregate {
            input,
            group,
            aggregates,
            ..
        } => {
            let mut read = Vec::new();
            for key in group.iter() {
                key.columns(&mut read);
            }
            for aggregate in aggregates.iter() {
                if let Some(argument) = &aggregate.argument {
                    argument.columns(&mut read);
                }
            }
            mark_needed(input, read);
        }
    }
}

// --------------------------------------------------------------- display

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = String::new();
        describe(self, 0, &mut text);
        f.write_str(text.trim_end())
    }
}

fn describe(plan: &Plan, depth: usize, out: &mut String) {
    let indent = "  ".repeat(depth);
    let names = |columns: &[Column]| {
        columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    match plan {
        Plan::Scan(scan) => {
            let access = match &scan.access {
                Access::Full => "every row".to_owned(),
                Access::Primary(range) => format!("primary key, {}", describe_range(range)),
                Access::Index { index, range } => {
                    format!("index {}, {}", index.name, describe_range(range))
                }
            };
            let _ = writeln!(out, "{indent}scan {} by {access}", scan.collection.name);
            if scan.filter.is_some() {
                let _ = writeln!(out, "{indent}  checking every row against the condition");
            }
            let read: Vec<&str> = scan
                .columns
                .iter()
                .zip(&scan.needed)
                .filter(|(_, needed)| **needed)
                .map(|(column, _)| column.name.as_str())
                .collect();
            if read.len() < scan.columns.len() {
                let _ = writeln!(
                    out,
                    "{indent}  reading {}",
                    if read.is_empty() {
                        "no field".to_owned()
                    } else {
                        read.join(", ")
                    }
                );
            }
        }
        Plan::Values { rows, .. } => {
            let _ = writeln!(out, "{indent}values, {} rows", rows.len());
        }
        Plan::Filter { input, .. } => {
            let _ = writeln!(out, "{indent}filter");
            describe(input, depth + 1, out);
        }
        Plan::Project { input, columns, .. } => {
            let _ = writeln!(out, "{indent}compute {}", names(columns));
            describe(input, depth + 1, out);
        }
        Plan::Sort { input, keys, limit } => {
            let kind = if limit.is_some() { "top rows" } else { "sort" };
            let _ = writeln!(out, "{indent}{kind} by {} keys", keys.len());
            describe(input, depth + 1, out);
        }
        Plan::Limit { input, skip, take } => {
            let mut parts = Vec::new();
            if skip.is_some() {
                parts.push("skip");
            }
            if take.is_some() {
                parts.push("take");
            }
            let _ = writeln!(out, "{indent}{}", parts.join(" and "));
            describe(input, depth + 1, out);
        }
        Plan::Distinct { input } => {
            let _ = writeln!(out, "{indent}distinct");
            describe(input, depth + 1, out);
        }
        Plan::Count { input, .. } => {
            let _ = writeln!(out, "{indent}count");
            describe(input, depth + 1, out);
        }
        Plan::Aggregate {
            input,
            group,
            aggregates,
            ..
        } => {
            let _ = writeln!(
                out,
                "{indent}aggregate {} values by {} keys",
                aggregates.len(),
                group.len()
            );
            describe(input, depth + 1, out);
        }
    }
}

fn describe_range(range: &KeyRange) -> String {
    let mut parts = Vec::new();
    if !range.equal.is_empty() {
        parts.push(format!("{} fields equal", range.equal.len()));
    }
    if range.low.is_some() || range.high.is_some() {
        parts.push("a range".to_owned());
    }
    parts.join(" and ")
}
