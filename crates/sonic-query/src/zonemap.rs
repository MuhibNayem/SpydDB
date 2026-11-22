//! Conservative segment pruning from physical zone maps.
//!
//! A zone map may only skip a segment when no physical row can satisfy the
//! predicate. Physical rows are a superset of the rows visible at a snapshot,
//! so pruning remains correct for deletes, updates, historical snapshots, and
//! partially obsolete segments. Encrypted fields have no statistics. A field
//! masked for this session is treated as having no statistics, because the
//! predicate sees the masked value, not the stored one.

use std::cmp::Ordering;

use sonic_core::SonicResult;
use sonic_core::types::datum::{DataType, Value};

use crate::columnar::SegmentStats;
use crate::expr::{CompareOp, Context, Expr};
use crate::types::compare;

/// Whether no row of the segment can make `expr` true.
pub(crate) fn can_skip(
    expr: &Expr,
    stats: &SegmentStats,
    fields: &[(u16, DataType)],
    masked: &[bool],
    context: &Context<'_>,
) -> SonicResult<bool> {
    if !expr.reads_row() {
        return Ok(!matches!(expr.eval(&[], context)?, Value::Bool(true)));
    }
    Ok(impossible(expr, stats, fields, masked, context)?.is_some())
}

fn impossible(
    expr: &Expr,
    stats: &SegmentStats,
    fields: &[(u16, DataType)],
    masked: &[bool],
    context: &Context<'_>,
) -> SonicResult<Option<()>> {
    match expr {
        Expr::And(operands) => {
            for operand in operands {
                if impossible(operand, stats, fields, masked, context)?.is_some() {
                    return Ok(Some(()));
                }
            }
            Ok(None)
        }
        Expr::Or(operands) => {
            for operand in operands {
                if impossible(operand, stats, fields, masked, context)?.is_none() {
                    return Ok(None);
                }
            }
            Ok(Some(()))
        }
        Expr::Not(operand) => match operand.as_ref() {
            Expr::IsNull { operand, negated } => is_null(operand, !negated, stats, fields, masked),
            Expr::Compare {
                op, left, right, ..
            } => comparison(left, negate(*op), right, stats, fields, masked, context),
            _ => Ok(None),
        },
        Expr::Compare {
            op, left, right, ..
        } => comparison(left, *op, right, stats, fields, masked, context),
        Expr::IsNull { operand, negated } => is_null(operand, *negated, stats, fields, masked),
        Expr::InList {
            operand,
            list,
            negated: false,
            ..
        } => {
            let Expr::Column { position, .. } = operand.as_ref() else {
                return Ok(None);
            };
            if masked.get(*position).copied().unwrap_or(false) {
                return Ok(None);
            }
            let field = &fields[*position].0;
            let Some(stats) = stats.fields.get(field) else {
                return Ok(None);
            };
            let (Some(min), Some(max)) = (&stats.min, &stats.max) else {
                return Ok(Some(()));
            };
            if list.is_empty() {
                return Ok(Some(()));
            }
            for item in list {
                let Some(value) = constant(item, context)? else {
                    return Ok(None);
                };
                if matches!(value, Value::Null) {
                    continue;
                }
                let (Some(against_min), Some(against_max)) =
                    (compare(&value, min), compare(&value, max))
                else {
                    return Ok(None);
                };
                if against_min == Ordering::Greater && against_max == Ordering::Greater {
                    continue;
                }
                if against_max == Ordering::Less && against_min == Ordering::Less {
                    continue;
                }
                return Ok(None);
            }
            Ok(Some(()))
        }
        Expr::Between {
            operand,
            low,
            high,
            negated: false,
            ..
        } => {
            let Expr::Column { position, .. } = operand.as_ref() else {
                return Ok(None);
            };
            if masked.get(*position).copied().unwrap_or(false) {
                return Ok(None);
            }
            let field = &fields[*position].0;
            let Some(stats) = stats.fields.get(field) else {
                return Ok(None);
            };
            let (Some(min), Some(max)) = (&stats.min, &stats.max) else {
                return Ok(Some(()));
            };
            let Some(low) = constant(low, context)? else {
                return Ok(None);
            };
            let Some(high) = constant(high, context)? else {
                return Ok(None);
            };
            if matches!(low, Value::Null) || matches!(high, Value::Null) {
                return Ok(Some(()));
            }
            if compare(&low, &high) == Some(Ordering::Greater) {
                return Ok(Some(()));
            }
            if compare(max, &low) == Some(Ordering::Less)
                || compare(min, &high) == Some(Ordering::Greater)
            {
                return Ok(Some(()));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn is_null(
    operand: &Expr,
    negated: bool,
    stats: &SegmentStats,
    fields: &[(u16, DataType)],
    masked: &[bool],
) -> SonicResult<Option<()>> {
    let Expr::Column { position, .. } = operand else {
        return Ok(None);
    };
    if masked.get(*position).copied().unwrap_or(false) {
        return Ok(None);
    }
    let field = &fields[*position].0;
    let Some(field_stats) = stats.fields.get(field) else {
        return Ok(None);
    };
    let impossible = if negated {
        field_stats.nulls == stats.row_count
    } else {
        field_stats.nulls == 0
    };
    Ok(impossible.then_some(()))
}

fn comparison(
    left: &Expr,
    op: CompareOp,
    right: &Expr,
    stats: &SegmentStats,
    fields: &[(u16, DataType)],
    masked: &[bool],
    context: &Context<'_>,
) -> SonicResult<Option<()>> {
    let (position, op, constant_expr) = match (left, right) {
        (Expr::Column { position, .. }, other) => (*position, op, other),
        (other, Expr::Column { position, .. }) => (*position, op.flipped(), other),
        _ => return Ok(None),
    };
    if masked.get(position).copied().unwrap_or(false) {
        return Ok(None);
    }
    let field = &fields[position].0;
    let Some(stats) = stats.fields.get(field) else {
        return Ok(None);
    };
    let Some(value) = constant(constant_expr, context)? else {
        return Ok(None);
    };
    if matches!(value, Value::Null) {
        return Ok(Some(()));
    }
    let (Some(min), Some(max)) = (&stats.min, &stats.max) else {
        return Ok(Some(()));
    };
    let impossible = match op {
        CompareOp::Equal => {
            compare(&value, min) == Some(Ordering::Less)
                || compare(&value, max) == Some(Ordering::Greater)
        }
        CompareOp::NotEqual => {
            compare(min, max) == Some(Ordering::Equal)
                && compare(min, &value) == Some(Ordering::Equal)
        }
        CompareOp::Less => matches!(
            compare(min, &value),
            Some(Ordering::Greater | Ordering::Equal)
        ),
        CompareOp::LessEqual => compare(min, &value) == Some(Ordering::Greater),
        CompareOp::Greater => {
            matches!(compare(max, &value), Some(Ordering::Less | Ordering::Equal))
        }
        CompareOp::GreaterEqual => compare(max, &value) == Some(Ordering::Less),
    };
    Ok(impossible.then_some(()))
}

fn constant(expr: &Expr, context: &Context<'_>) -> SonicResult<Option<Value>> {
    if expr.reads_row() {
        return Ok(None);
    }
    expr.eval(&[], context).map(Some)
}

fn negate(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Equal => CompareOp::NotEqual,
        CompareOp::NotEqual => CompareOp::Equal,
        CompareOp::Less => CompareOp::GreaterEqual,
        CompareOp::LessEqual => CompareOp::Greater,
        CompareOp::Greater => CompareOp::LessEqual,
        CompareOp::GreaterEqual => CompareOp::Less,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::columnar::FieldStats;
    use std::collections::HashMap;

    fn stats(min: i64, max: i64, row_count: u32, nulls: u32) -> SegmentStats {
        let mut fields = HashMap::new();
        fields.insert(
            1,
            FieldStats {
                nulls,
                min: Some(Value::I64(min)),
                max: Some(Value::I64(max)),
            },
        );
        SegmentStats { row_count, fields }
    }

    fn fields() -> Vec<(u16, DataType)> {
        vec![(1, DataType::I64)]
    }

    fn context() -> Context<'static> {
        Context::new(&[], 0)
    }

    fn compare_expr(op: CompareOp, value: i64) -> Expr {
        Expr::Compare {
            op,
            left: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            right: Box::new(Expr::Literal(Value::I64(value))),
            collation: crate::collation::Collation::Binary,
        }
    }

    #[test]
    fn a_range_outside_the_segment_is_skipped() {
        let stats = stats(10, 20, 100, 0);
        let context = context();
        assert!(
            can_skip(
                &compare_expr(CompareOp::Less, 10),
                &stats,
                &fields(),
                &[false],
                &context
            )
            .unwrap()
        );
        assert!(
            can_skip(
                &compare_expr(CompareOp::Greater, 20),
                &stats,
                &fields(),
                &[false],
                &context
            )
            .unwrap()
        );
        assert!(
            !can_skip(
                &compare_expr(CompareOp::GreaterEqual, 15),
                &stats,
                &fields(),
                &[false],
                &context
            )
            .unwrap()
        );
    }

    #[test]
    fn a_masked_field_is_never_pruned() {
        let stats = stats(10, 20, 100, 0);
        assert!(
            !can_skip(
                &compare_expr(CompareOp::Less, 10),
                &stats,
                &fields(),
                &[true],
                &context()
            )
            .unwrap()
        );
    }

    #[test]
    fn null_tests_use_the_null_count() {
        let segment = stats(10, 20, 100, 0);
        let is_null = Expr::IsNull {
            operand: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            negated: false,
        };
        assert!(can_skip(&is_null, &segment, &fields(), &[false], &context()).unwrap());
        let segment = stats(10, 20, 100, 100);
        let is_not_null = Expr::IsNull {
            operand: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            negated: true,
        };
        assert!(can_skip(&is_not_null, &segment, &fields(), &[false], &context()).unwrap());
    }

    #[test]
    fn and_and_or_are_conservative() {
        let stats = stats(10, 20, 100, 0);
        let impossible = compare_expr(CompareOp::Less, 10);
        let possible = compare_expr(CompareOp::GreaterEqual, 15);
        let and = Expr::And(vec![impossible.clone(), possible.clone()]);
        let or = Expr::Or(vec![impossible.clone(), possible.clone()]);
        assert!(can_skip(&and, &stats, &fields(), &[false], &context()).unwrap());
        assert!(!can_skip(&or, &stats, &fields(), &[false], &context()).unwrap());
        let or = Expr::Or(vec![impossible.clone(), impossible]);
        assert!(can_skip(&or, &stats, &fields(), &[false], &context()).unwrap());
    }

    #[test]
    fn a_list_outside_the_range_is_skipped() {
        let stats = stats(10, 20, 100, 0);
        let expr = Expr::InList {
            operand: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            list: vec![Expr::Literal(Value::I64(1)), Expr::Literal(Value::I64(30))],
            negated: false,
            collation: crate::collation::Collation::Binary,
        };
        assert!(can_skip(&expr, &stats, &fields(), &[false], &context()).unwrap());
    }

    #[test]
    fn a_null_constant_never_matches_a_comparison() {
        let stats = stats(10, 20, 100, 0);
        let expr = Expr::Compare {
            op: CompareOp::Equal,
            left: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            right: Box::new(Expr::Literal(Value::Null)),
            collation: crate::collation::Collation::Binary,
        };
        assert!(can_skip(&expr, &stats, &fields(), &[false], &context()).unwrap());
    }
}
