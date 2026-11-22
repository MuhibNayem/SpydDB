//! Chunk predicates over decoded columnar segments.
//!
//! Three-valued logic is kept as two byte masks: `yes` and `no`. A row with
//! neither bit set is unknown. A filter keeps only `yes`, so null handling is
//! identical to the row evaluator. The compiler refuses any predicate that
//! reads a masked field; such a row would see a different value.

use std::cmp::Ordering;

use sonic_core::types::datum::Value;

use crate::columnar::DecodedSegment;
use crate::expr::{CompareOp, Context, Expr};
use crate::simd;
use crate::types::{compare, equals};

/// A predicate compiled for a column chunk.
pub(crate) enum Predicate {
    Always(Option<bool>),
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Not(Box<Predicate>),
    Compare {
        position: usize,
        op: CompareOp,
        value: Value,
    },
    IsNull {
        position: usize,
        negated: bool,
    },
    InList {
        position: usize,
        values: Vec<Value>,
        negated: bool,
    },
    Between {
        position: usize,
        low: Value,
        high: Value,
        negated: bool,
    },
}

/// The result of a chunk predicate for every row.
pub(crate) struct Truth {
    pub yes: Vec<u8>,
    pub no: Vec<u8>,
}

impl Truth {
    fn new(rows: usize) -> Truth {
        Truth {
            yes: vec![0; rows],
            no: vec![0; rows],
        }
    }

    fn constant(rows: usize, value: Option<bool>) -> Truth {
        match value {
            Some(true) => Truth {
                yes: vec![1; rows],
                no: vec![0; rows],
            },
            Some(false) => Truth {
                yes: vec![0; rows],
                no: vec![1; rows],
            },
            None => Truth::new(rows),
        }
    }
}

/// Compile a filter for chunk evaluation, or return `None` when the generic
/// row evaluator must handle it.
pub(crate) fn compile(expr: &Expr, masked: &[bool], context: &Context<'_>) -> Option<Predicate> {
    if !expr.reads_row() {
        let value = expr.eval(&[], context).ok()?;
        return Some(Predicate::Always(match value {
            Value::Bool(value) => Some(value),
            _ => None,
        }));
    }
    match expr {
        Expr::And(operands) => {
            let mut compiled = Vec::with_capacity(operands.len());
            for operand in operands {
                let predicate = compile(operand, masked, context)?;
                match predicate {
                    Predicate::Always(Some(false)) => {
                        return Some(Predicate::Always(Some(false)));
                    }
                    Predicate::Always(Some(true)) => {}
                    other => compiled.push(other),
                }
            }
            Some(match compiled.len() {
                0 => Predicate::Always(Some(true)),
                1 => compiled.pop().expect("one predicate"),
                _ => Predicate::And(compiled),
            })
        }
        Expr::Or(operands) => {
            let mut compiled = Vec::with_capacity(operands.len());
            for operand in operands {
                let predicate = compile(operand, masked, context)?;
                match predicate {
                    Predicate::Always(Some(true)) => {
                        return Some(Predicate::Always(Some(true)));
                    }
                    Predicate::Always(Some(false)) => {}
                    other => compiled.push(other),
                }
            }
            Some(match compiled.len() {
                0 => Predicate::Always(Some(false)),
                1 => compiled.pop().expect("one predicate"),
                _ => Predicate::Or(compiled),
            })
        }
        Expr::Not(operand) => Some(match compile(operand, masked, context)? {
            Predicate::Always(value) => Predicate::Always(value.map(|value| !value)),
            other => Predicate::Not(Box::new(other)),
        }),
        Expr::Compare {
            op, left, right, ..
        } => {
            let (position, op, value) = match (left.as_ref(), right.as_ref()) {
                (Expr::Column { position, .. }, other) if !other.reads_row() => {
                    (*position, *op, other.eval(&[], context).ok()?)
                }
                (other, Expr::Column { position, .. }) if !other.reads_row() => {
                    (*position, op.flipped(), other.eval(&[], context).ok()?)
                }
                _ => return None,
            };
            if masked.get(position).copied().unwrap_or(true) {
                return None;
            }
            Some(if matches!(value, Value::Null) {
                Predicate::Always(None)
            } else {
                Predicate::Compare {
                    position,
                    op,
                    value,
                }
            })
        }
        Expr::IsNull { operand, negated } => {
            let Expr::Column { position, .. } = operand.as_ref() else {
                return None;
            };
            if masked.get(*position).copied().unwrap_or(true) {
                return None;
            }
            Some(Predicate::IsNull {
                position: *position,
                negated: *negated,
            })
        }
        Expr::InList {
            operand,
            list,
            negated,
            ..
        } => {
            let Expr::Column { position, .. } = operand.as_ref() else {
                return None;
            };
            if masked.get(*position).copied().unwrap_or(true) {
                return None;
            }
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                if item.reads_row() {
                    return None;
                }
                values.push(item.eval(&[], context).ok()?);
            }
            Some(Predicate::InList {
                position: *position,
                values,
                negated: *negated,
            })
        }
        Expr::Between {
            operand,
            low,
            high,
            negated,
            ..
        } => {
            let Expr::Column { position, .. } = operand.as_ref() else {
                return None;
            };
            if masked.get(*position).copied().unwrap_or(true) {
                return None;
            }
            let low = constant(low, context)?;
            let high = constant(high, context)?;
            Some(Predicate::Between {
                position: *position,
                low,
                high,
                negated: *negated,
            })
        }
        _ => None,
    }
}

fn constant(expr: &Expr, context: &Context<'_>) -> Option<Value> {
    if expr.reads_row() {
        return None;
    }
    expr.eval(&[], context).ok()
}

impl Predicate {
    pub(crate) fn evaluate(&self, batch: &DecodedSegment) -> Truth {
        let rows = batch.row_count;
        match self {
            Predicate::Always(value) => Truth::constant(rows, *value),
            Predicate::And(operands) => {
                let mut truth = Truth::constant(rows, Some(true));
                for operand in operands {
                    let next = operand.evaluate(batch);
                    for index in 0..rows {
                        truth.yes[index] &= next.yes[index];
                        truth.no[index] |= next.no[index];
                    }
                }
                truth
            }
            Predicate::Or(operands) => {
                let mut truth = Truth::constant(rows, Some(false));
                for operand in operands {
                    let next = operand.evaluate(batch);
                    for index in 0..rows {
                        truth.yes[index] |= next.yes[index];
                        truth.no[index] &= next.no[index];
                    }
                }
                truth
            }
            Predicate::Not(operand) => {
                let truth = operand.evaluate(batch);
                Truth {
                    yes: truth.no,
                    no: truth.yes,
                }
            }
            Predicate::Compare {
                position,
                op,
                value,
            } => compare_column(batch, *position, *op, value),
            Predicate::IsNull { position, negated } => {
                let mut truth = Truth::new(rows);
                for (index, value) in batch.columns[*position].iter().enumerate() {
                    let null = matches!(value, Value::Null);
                    if null != *negated {
                        truth.yes[index] = 1;
                    } else {
                        truth.no[index] = 1;
                    }
                }
                truth
            }
            Predicate::InList {
                position,
                values,
                negated,
            } => in_list(batch, *position, values, *negated),
            Predicate::Between {
                position,
                low,
                high,
                negated,
            } => between(batch, *position, low, high, *negated),
        }
    }
}

fn compare_column(
    batch: &DecodedSegment,
    position: usize,
    op: CompareOp,
    constant: &Value,
) -> Truth {
    let values = &batch.columns[position];
    let mut truth = Truth::new(batch.row_count);
    if let Value::I64(constant) = constant
        && let Some((numbers, present)) = signed_values(values)
    {
        let yes = simd::compare_i64(&numbers, op, *constant);
        for index in 0..batch.row_count {
            if present[index] != 0 {
                truth.yes[index] = yes[index];
                truth.no[index] = 1 - yes[index];
            }
        }
        return truth;
    }
    if let Value::U64(constant) = constant
        && let Some((numbers, present)) = unsigned_values(values)
    {
        let yes = simd::compare_u64(&numbers, op, *constant);
        for index in 0..batch.row_count {
            if present[index] != 0 {
                truth.yes[index] = yes[index];
                truth.no[index] = 1 - yes[index];
            }
        }
        return truth;
    }
    if let Value::F64(constant) = constant
        && !constant.is_nan()
        && let Some((numbers, present)) = float_values(values)
    {
        let yes = simd::compare_f64(&numbers, op, *constant);
        for index in 0..batch.row_count {
            if present[index] != 0 {
                truth.yes[index] = yes[index];
                truth.no[index] = 1 - yes[index];
            }
        }
        return truth;
    }
    for (index, value) in values.iter().enumerate() {
        if let Some(order) = compare(value, constant) {
            if op.holds(order) {
                truth.yes[index] = 1;
            } else {
                truth.no[index] = 1;
            }
        }
    }
    truth
}

fn signed_values(values: &[Value]) -> Option<(Vec<i64>, Vec<u8>)> {
    let mut numbers = Vec::with_capacity(values.len());
    let mut present = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::I64(value) => {
                numbers.push(*value);
                present.push(1);
            }
            Value::Null => {
                numbers.push(0);
                present.push(0);
            }
            _ => return None,
        }
    }
    Some((numbers, present))
}

fn unsigned_values(values: &[Value]) -> Option<(Vec<u64>, Vec<u8>)> {
    let mut numbers = Vec::with_capacity(values.len());
    let mut present = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::U64(value) => {
                numbers.push(*value);
                present.push(1);
            }
            Value::Null => {
                numbers.push(0);
                present.push(0);
            }
            _ => return None,
        }
    }
    Some((numbers, present))
}

fn float_values(values: &[Value]) -> Option<(Vec<f64>, Vec<u8>)> {
    let mut numbers = Vec::with_capacity(values.len());
    let mut present = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::F64(value) => {
                numbers.push(*value);
                present.push(1);
            }
            Value::Null => {
                numbers.push(0.0);
                present.push(0);
            }
            _ => return None,
        }
    }
    Some((numbers, present))
}

fn in_list(batch: &DecodedSegment, position: usize, values: &[Value], negated: bool) -> Truth {
    let mut truth = Truth::new(batch.row_count);
    for (index, value) in batch.columns[position].iter().enumerate() {
        if matches!(value, Value::Null) {
            continue;
        }
        let mut found = false;
        let mut unknown = false;
        for item in values {
            match equals(value, item) {
                Some(true) => {
                    found = true;
                    break;
                }
                Some(false) => {}
                None => unknown = true,
            }
        }
        if found {
            if negated {
                truth.no[index] = 1;
            } else {
                truth.yes[index] = 1;
            }
        } else if !unknown {
            if negated {
                truth.yes[index] = 1;
            } else {
                truth.no[index] = 1;
            }
        }
    }
    truth
}

fn between(
    batch: &DecodedSegment,
    position: usize,
    low: &Value,
    high: &Value,
    negated: bool,
) -> Truth {
    let mut truth = Truth::new(batch.row_count);
    for (index, value) in batch.columns[position].iter().enumerate() {
        let low = compare(value, low).map(|order| order != Ordering::Less);
        let high = compare(value, high).map(|order| order != Ordering::Greater);
        let inside = match (low, high) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        };
        match inside {
            Some(inside) if inside != negated => truth.yes[index] = 1,
            Some(_) => truth.no[index] = 1,
            None => {}
        }
    }
    truth
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn batch() -> DecodedSegment {
        let column = vec![
            Value::I64(1),
            Value::Null,
            Value::I64(10),
            Value::I64(20),
            Value::I64(30),
        ];
        DecodedSegment {
            row_count: 5,
            columns: vec![column],
        }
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

    fn compare_f64_expr(op: CompareOp, value: f64) -> Expr {
        Expr::Compare {
            op,
            left: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            right: Box::new(Expr::Literal(Value::F64(value))),
            collation: crate::collation::Collation::Binary,
        }
    }

    fn evaluated(expr: &Expr, rows: usize) -> Vec<u8> {
        let batch = batch();
        let context = context();
        let predicate = compile(expr, &[false], &context).expect("compilable");
        let truth = predicate.evaluate(&batch);
        let mut expected = vec![0; rows];
        for (index, expected) in expected.iter_mut().enumerate() {
            let row = batch.row(index);
            if matches!(expr.eval(&row, &context).unwrap(), Value::Bool(true)) {
                *expected = 1;
            }
        }
        assert_eq!(truth.yes, expected);
        truth.yes
    }

    #[test]
    fn scalar_and_simd_comparisons_match_row_evaluation() {
        for op in [
            CompareOp::Equal,
            CompareOp::NotEqual,
            CompareOp::Less,
            CompareOp::LessEqual,
            CompareOp::Greater,
            CompareOp::GreaterEqual,
        ] {
            for value in [0, 1, 10, 30, 31] {
                evaluated(&compare_expr(op, value), 5);
            }
        }
    }

    #[test]
    fn float_comparisons_match_row_evaluation() {
        let batch = DecodedSegment {
            row_count: 6,
            columns: vec![vec![
                Value::F64(1.5),
                Value::Null,
                Value::F64(f64::NAN),
                Value::F64(-2.0),
                Value::F64(10.0),
                Value::F64(f64::INFINITY),
            ]],
        };
        let context = context();
        for op in [
            CompareOp::Equal,
            CompareOp::NotEqual,
            CompareOp::Less,
            CompareOp::LessEqual,
            CompareOp::Greater,
            CompareOp::GreaterEqual,
        ] {
            for value in [-2.0, 0.0, 1.5, 10.0, f64::NAN, f64::INFINITY] {
                let expr = compare_f64_expr(op, value);
                let predicate = compile(&expr, &[false], &context).expect("compilable");
                let truth = predicate.evaluate(&batch);
                let expected = (0..batch.row_count)
                    .map(|index| {
                        u8::from(matches!(
                            expr.eval(&batch.row(index), &context).unwrap(),
                            Value::Bool(true)
                        ))
                    })
                    .collect::<Vec<_>>();
                assert_eq!(truth.yes, expected, "{op:?} {value}");
            }
        }
    }

    #[test]
    fn and_or_and_not_keep_three_valued_logic() {
        let and = Expr::And(vec![
            compare_expr(CompareOp::GreaterEqual, 10),
            compare_expr(CompareOp::Less, 30),
        ]);
        assert_eq!(evaluated(&and, 5), vec![0, 0, 1, 1, 0]);
        let null_and = Expr::And(vec![
            compare_expr(CompareOp::GreaterEqual, 10),
            Expr::IsNull {
                operand: Box::new(Expr::Column {
                    position: 0,
                    collation: crate::collation::Collation::Binary,
                }),
                negated: false,
            },
        ]);
        assert_eq!(evaluated(&null_and, 5), vec![0, 0, 0, 0, 0]);
        let not = Expr::Not(Box::new(Expr::IsNull {
            operand: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            negated: false,
        }));
        assert_eq!(evaluated(&not, 5), vec![1, 0, 1, 1, 1]);
    }

    #[test]
    fn a_masked_field_is_not_compiled() {
        let expr = compare_expr(CompareOp::Equal, 10);
        assert!(compile(&expr, &[true], &context()).is_none());
    }

    #[test]
    fn an_in_list_and_between_match_row_evaluation() {
        let list = Expr::InList {
            operand: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            list: vec![
                Expr::Literal(Value::I64(10)),
                Expr::Literal(Value::Null),
                Expr::Literal(Value::I64(30)),
            ],
            negated: false,
            collation: crate::collation::Collation::Binary,
        };
        assert_eq!(evaluated(&list, 5), vec![0, 0, 1, 0, 1]);
        let between = Expr::Between {
            operand: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            low: Box::new(Expr::Literal(Value::I64(10))),
            high: Box::new(Expr::Literal(Value::I64(20))),
            negated: false,
            collation: crate::collation::Collation::Binary,
        };
        assert_eq!(evaluated(&between, 5), vec![0, 0, 1, 1, 0]);
    }

    #[test]
    fn a_text_chunk_falls_back_to_the_scalar_comparison() {
        let batch = DecodedSegment {
            row_count: 3,
            columns: vec![vec![
                Value::Text(Arc::from("a")),
                Value::Text(Arc::from("m")),
                Value::Null,
            ]],
        };
        let expr = Expr::Compare {
            op: CompareOp::Less,
            left: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            right: Box::new(Expr::Literal(Value::Text(Arc::from("m")))),
            collation: crate::collation::Collation::Binary,
        };
        let predicate = compile(&expr, &[false], &context()).unwrap();
        assert_eq!(predicate.evaluate(&batch).yes, vec![1, 0, 0]);
    }
}
