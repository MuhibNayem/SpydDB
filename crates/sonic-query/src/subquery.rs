//! Uncorrelated subqueries.
//!
//! A subquery in an expression is not a row of the outer query; it is a value
//! that is the same for every row. The analyzer therefore keeps the subquery
//! as a plan inside the expression, and this module executes that plan once,
//! before the outer plan runs, and replaces the expression with the value it
//! produced.
//!
//! The pass is deliberately a rewrite rather than an operator: after it,
//! `in (subquery)` is a set of keys, `exists` is a boolean, and a value
//! subquery is a literal. The rest of the executor never sees a subquery, and
//! a subquery that reaches evaluation is reported as an internal defect
//! instead of being executed twice.
//!
//! Only uncorrelated subqueries are supported. A subquery that reads a field
//! of the outer row needs the outer row to be evaluated, which is a different
//! execution shape; the analyzer reports the unknown field, and the error
//! names the outer scope as the reason.

use std::collections::HashSet;
use std::sync::Arc;

use sonic_core::SonicResult;
use sonic_core::error::QueryError;
use sonic_core::types::datum::Value;

use crate::analyzer::{Delete, Insert, RowSource, Update};
use crate::exec::{Runtime, collect, open, row_size};
use crate::expr::Expr;
use crate::plan::{Access, FrameEdge, KeyRange, Plan};
use crate::types::group_key;

/// The most rows that one subquery may produce before it is refused.
///
/// A set subquery is materialised, so its size is memory. The bound is the same
/// order as the result limit of a statement; a query that needs more asks for
/// it explicitly with a statement of its own.
pub const MAX_SUBQUERY_ROWS: usize = 1_000_000;

/// Resolve every subquery in `plan` against `runtime`.
pub(crate) fn resolve(plan: Plan, runtime: &Runtime<'_>) -> SonicResult<Plan> {
    resolve_plan(plan, runtime)
}

fn resolve_plan(plan: Plan, runtime: &Runtime<'_>) -> SonicResult<Plan> {
    Ok(match plan {
        Plan::Scan(mut scan) => {
            if let Some(filter) = &mut scan.filter {
                resolve_expr(filter, runtime)?;
            }
            match &mut scan.access {
                Access::Full => {}
                Access::Primary(range) => resolve_range(range, runtime)?,
                Access::Index { range, .. } => resolve_range(range, runtime)?,
            }
            Plan::Scan(scan)
        }
        Plan::Values { .. } => plan,
        Plan::Filter {
            input,
            mut condition,
        } => {
            resolve_expr(&mut condition, runtime)?;
            Plan::Filter {
                input: Box::new(resolve_plan(*input, runtime)?),
                condition,
            }
        }
        Plan::Project {
            input,
            mut expressions,
            columns,
        } => {
            for expression in &mut expressions {
                resolve_expr(expression, runtime)?;
            }
            Plan::Project {
                input: Box::new(resolve_plan(*input, runtime)?),
                expressions,
                columns,
            }
        }
        Plan::Sort {
            input,
            mut keys,
            mut limit,
        } => {
            for key in &mut keys {
                resolve_expr(&mut key.expr, runtime)?;
            }
            if let Some(limit) = &mut limit {
                resolve_expr(limit, runtime)?;
            }
            Plan::Sort {
                input: Box::new(resolve_plan(*input, runtime)?),
                keys,
                limit,
            }
        }
        Plan::Limit {
            input,
            mut skip,
            mut take,
        } => {
            if let Some(skip) = &mut skip {
                resolve_expr(skip, runtime)?;
            }
            if let Some(take) = &mut take {
                resolve_expr(take, runtime)?;
            }
            Plan::Limit {
                input: Box::new(resolve_plan(*input, runtime)?),
                skip,
                take,
            }
        }
        Plan::Distinct { input } => Plan::Distinct {
            input: Box::new(resolve_plan(*input, runtime)?),
        },
        Plan::Count { input, column } => Plan::Count {
            input: Box::new(resolve_plan(*input, runtime)?),
            column,
        },
        Plan::Aggregate {
            input,
            mut group,
            mut aggregates,
            columns,
        } => {
            for expression in &mut group {
                resolve_expr(expression, runtime)?;
            }
            for aggregate in &mut aggregates {
                if let Some(argument) = &mut aggregate.argument {
                    resolve_expr(argument, runtime)?;
                }
            }
            Plan::Aggregate {
                input: Box::new(resolve_plan(*input, runtime)?),
                group,
                aggregates,
                columns,
            }
        }
        Plan::Window {
            input,
            mut functions,
            columns,
        } => {
            for function in &mut functions {
                for expression in &mut function.arguments {
                    resolve_expr(expression, runtime)?;
                }
                for expression in &mut function.partition {
                    resolve_expr(expression, runtime)?;
                }
                for key in &mut function.order {
                    resolve_expr(&mut key.expr, runtime)?;
                }
                resolve_frame(&mut function.frame, runtime)?;
            }
            Plan::Window {
                input: Box::new(resolve_plan(*input, runtime)?),
                functions,
                columns,
            }
        }
        Plan::Join {
            left,
            right,
            kind,
            mut condition,
            mut equal,
            columns,
        } => {
            if let Some(condition) = &mut condition {
                resolve_expr(condition, runtime)?;
            }
            for (a, b) in &mut equal {
                resolve_expr(a, runtime)?;
                resolve_expr(b, runtime)?;
            }
            Plan::Join {
                left: Box::new(resolve_plan(*left, runtime)?),
                right: Box::new(resolve_plan(*right, runtime)?),
                kind,
                condition,
                equal,
                columns,
            }
        }
        Plan::SetOperation {
            left,
            right,
            operator,
        } => Plan::SetOperation {
            left: Box::new(resolve_plan(*left, runtime)?),
            right: Box::new(resolve_plan(*right, runtime)?),
            operator,
        },
    })
}

fn resolve_range(range: &mut KeyRange, runtime: &Runtime<'_>) -> SonicResult<()> {
    for expression in &mut range.equal {
        resolve_expr(expression, runtime)?;
    }
    if let Some((expression, _)) = &mut range.low {
        resolve_expr(expression, runtime)?;
    }
    if let Some((expression, _)) = &mut range.high {
        resolve_expr(expression, runtime)?;
    }
    Ok(())
}

fn resolve_frame(frame: &mut crate::plan::Frame, runtime: &Runtime<'_>) -> SonicResult<()> {
    for edge in [&mut frame.start, &mut frame.end] {
        match edge {
            FrameEdge::Preceding(offset) | FrameEdge::Following(offset) => {
                resolve_expr(offset, runtime)?;
            }
            FrameEdge::UnboundedPreceding
            | FrameEdge::CurrentRow
            | FrameEdge::UnboundedFollowing => {}
        }
    }
    Ok(())
}

fn resolve_expr(expr: &mut Expr, runtime: &Runtime<'_>) -> SonicResult<()> {
    // Take the expression out so that a subquery can consume its plan and
    // replace itself without borrowing the slot that holds it.
    let original = std::mem::replace(expr, Expr::Literal(Value::Null));
    match original {
        Expr::InSubquery {
            mut operand,
            set,
            negated,
        } => {
            resolve_expr(&mut operand, runtime)?;
            let rows = rows_of(*set, runtime)?;
            let mut values = HashSet::new();
            let mut has_null = false;
            for row in rows {
                let [value] = row.as_slice() else {
                    return Err(QueryError::TypeError(
                        "a subquery of `in` has more than one field".to_owned(),
                    )
                    .into());
                };
                if value.is_null() {
                    has_null = true;
                    continue;
                }
                let mut key = Vec::new();
                group_key(&mut key, value);
                if values.insert(key.clone()) {
                    runtime.budget.take(key.len() + 48)?;
                }
            }
            *expr = Expr::InValues {
                operand,
                values: Arc::new(values),
                has_null,
                negated,
            };
        }
        Expr::Exists(set) => {
            let plan = resolve_plan((*set).optimize(), runtime)?;
            let mut operator = open(&plan, runtime)?;
            let exists = operator.next()?.is_some();
            *expr = Expr::Literal(Value::Bool(exists));
        }
        Expr::Scalar(set) => {
            let plan = resolve_plan((*set).optimize(), runtime)?;
            let mut operator = open(&plan, runtime)?;
            let first = operator.next()?;
            if operator.next()?.is_some() {
                return Err(QueryError::TypeError(
                    "a value subquery returned more than one row".to_owned(),
                )
                .into());
            }
            let value = match first {
                Some(row) => {
                    let [value] = row.as_slice() else {
                        return Err(QueryError::TypeError(
                            "a value subquery has more than one field".to_owned(),
                        )
                        .into());
                    };
                    value.clone()
                }
                None => Value::Null,
            };
            *expr = Expr::Literal(value);
        }
        other => {
            *expr = other;
            for child in expr.children_mut() {
                resolve_expr(child, runtime)?;
            }
        }
    }
    Ok(())
}

fn rows_of(plan: Plan, runtime: &Runtime<'_>) -> SonicResult<Vec<Vec<Value>>> {
    let plan = resolve_plan(plan.optimize(), runtime)?;
    let rows = collect(&plan, runtime, MAX_SUBQUERY_ROWS)?;
    let bytes = rows.iter().map(|row| row_size(row)).sum::<usize>();
    // The rows become a set of keys; the set charges its own memory. The
    // rows that were only a temporary carrier are released from the budget.
    runtime.budget.give_back(bytes);
    Ok(rows)
}

/// Resolve the subqueries of an insert, before it computes a row.
pub(crate) fn resolve_insert(insert: &mut Insert, runtime: &Runtime<'_>) -> SonicResult<()> {
    for source in &mut insert.rows {
        if let RowSource::Fields(values) = source {
            for expression in values.iter_mut().flatten() {
                resolve_expr(expression, runtime)?;
            }
        }
    }
    if let Some(returning) = &mut insert.returning {
        for expression in &mut returning.expressions {
            resolve_expr(expression, runtime)?;
        }
    }
    Ok(())
}

/// Resolve the subqueries of an update.
pub(crate) fn resolve_update(update: &mut Update, runtime: &Runtime<'_>) -> SonicResult<()> {
    update.target = resolve_plan(update.target.clone(), runtime)?;
    for (_, expression) in &mut update.assignments {
        resolve_expr(expression, runtime)?;
    }
    if let Some(returning) = &mut update.returning {
        for expression in &mut returning.expressions {
            resolve_expr(expression, runtime)?;
        }
    }
    Ok(())
}

/// Resolve the subqueries of a delete.
pub(crate) fn resolve_delete(delete: &mut Delete, runtime: &Runtime<'_>) -> SonicResult<()> {
    delete.target = resolve_plan(delete.target.clone(), runtime)?;
    if let Some(returning) = &mut delete.returning {
        for expression in &mut returning.expressions {
            resolve_expr(expression, runtime)?;
        }
    }
    Ok(())
}
