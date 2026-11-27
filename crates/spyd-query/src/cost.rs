//! Cost-based access-path choice.
//!
//! # The problem this solves
//!
//! A scan can find its rows in more than one way: read every row and decide
//! each, probe the primary key over a range, or probe an ordinary index. Which
//! one is cheapest is not a property of the statement alone. `where id > 0`
//! over a million rows is a scan; `where id > 999_990` over the same rows is ten
//! probes. The two statements differ only in a literal, so a rule that looks at
//! the *shape* of the condition cannot tell them apart, and a chooser built on
//! shape either scans everything or probes for everything.
//!
//! This module answers the question with arithmetic over the statistics the
//! storage already keeps. Every columnar segment carries, for each field, its
//! minimum, maximum and null count. The estimate below counts how many of a
//! segment's rows a predicate can keep, given those bounds.
//!
//! # What the estimate is and is not
//!
//! It is an estimate, and it is treated as one: the plan is still correct
//! whichever access path is chosen, because a path narrows rows and the
//! ordinary filter decides the rest. A wrong estimate costs time and never an
//! answer.
//!
//! Within a segment the rows are assumed to be spread evenly between the
//! minimum and the maximum, which is exact for a sorted or clustered key and
//! the standard approximation otherwise. A field with no statistics —
//! encrypted, unsupported, or written before the field existed — counts as
//! unknown rather than being guessed at, so missing statistics make the
//! estimate conservative rather than optimistic: the planner falls back
//! towards scanning, which is always correct.
//!
//! # Why the cost, not only the row count
//!
//! The two paths do not do the same work per row. A scan decodes a segment once
//! and walks it, so a row costs about one unit. An index probe reads an entry,
//! follows a pointer, and decodes the segment that holds the row; a run of
//! probes into one segment decodes that segment once, but a run scattered
//! across thousands of segments decodes thousands of them. So a probe is
//! charged several units per row, which is what stops a predicate matching a
//! large share of a collection from being served by a lookup per row.

use std::collections::HashMap;
use std::sync::Arc;

use spyd_core::types::datum::Value;

use crate::columnar::{self, Layout};
use crate::expr::{CompareOp, Expr};
use crate::plan::{Access, Plan, Scan};
use crate::store::Store;
use crate::types::compare;

/// The statistics of every collection that one statement reads, by identifier.
pub type Statistics = HashMap<u32, Arc<CollectionStatistics>>;

/// How many segments one collection's estimate reads before it samples.
///
/// A plan is chosen on every statement, so reading a statistic per segment has
/// to be bounded: past this many, every k-th segment is read and the counts are
/// scaled by the share that was read, which keeps the *fraction* of rows a
/// predicate can keep right even though the absolute count is sampled. The
/// fraction is what the comparison between paths uses.
pub const MAX_SEGMENTS_READ: usize = 256;

/// The work of reading one row through a full scan, in arbitrary units.
pub const SCAN_ROW: f64 = 1.0;

/// The work of reading one row through a primary-key probe.
///
/// A probe reads the key directly rather than decoding a segment for it, so it
/// costs more than the row a scan already has in hand, and less than an index
/// probe, which reads an entry before it reads the row.
pub const PRIMARY_ROW: f64 = 2.0;

/// The work of reading one row through an ordinary index probe.
pub const INDEX_ROW: f64 = 4.0;

/// One field's statistics, over the segments that were read.
#[derive(Debug, Clone, Default)]
pub struct FieldStatistics {
    /// The rows whose value of this field is null.
    pub nulls: u64,
    /// For every segment read: the field's bounds and the segment's row count.
    /// `None` bounds mean no value of the field in that segment carries one.
    pub segments: Vec<(Option<Value>, Option<Value>, u32)>,
}

impl FieldStatistics {
    /// The rows of the segments read.
    pub fn rows(&self) -> u64 {
        self.segments
            .iter()
            .map(|(_, _, rows)| u64::from(*rows))
            .sum()
    }
}

/// What the statistics of one collection say.
#[derive(Debug, Clone, Default)]
pub struct CollectionStatistics {
    /// The rows in the segments read.
    pub rows: u64,
    /// The segments read, which `rows` is the total of.
    pub segments_read: usize,
    /// Every segment of the collection, which is larger than `segments_read`
    /// when the estimate sampled.
    pub segments_total: usize,
    /// The fields with statistics, by field identifier.
    pub fields: HashMap<u16, FieldStatistics>,
}

impl CollectionStatistics {
    /// The share of the collection that the estimate read.
    pub fn sampled(&self) -> f64 {
        if self.segments_total > self.segments_read {
            self.segments_read as f64 / self.segments_total as f64
        } else {
            1.0
        }
    }

    /// The estimated number of rows that a condition keeps.
    ///
    /// `fields` maps a column position of the scan to the field identifier,
    /// because the expression names positions and the statistics name fields.
    ///
    /// Every conjunct narrows the rows, so their fractions multiply: that is
    /// the independence assumption, and it is the standard one. A conjunct the
    /// estimate cannot reason about keeps half the rows.
    pub fn estimate_rows(&self, filter: Option<&Expr>, fields: &[u16]) -> u64 {
        let Some(filter) = filter else {
            return self.rows;
        };
        let mut kept = 1.0f64;
        for conjunct in conjuncts(filter) {
            kept *= self.selectivity(conjunct, fields);
        }
        let rows = kept * self.rows as f64;
        // A condition that can match must be allowed to match once: rounding
        // to zero would make a plan call the predicate free.
        if self.rows > 0 {
            rows.max(1.0) as u64
        } else {
            0
        }
    }

    /// The estimated fraction of rows that one conjunct keeps.
    fn selectivity(&self, conjunct: &Expr, fields: &[u16]) -> f64 {
        match conjunct {
            Expr::And(operands) => operands
                .iter()
                .map(|one| self.selectivity(one, fields))
                .product(),
            Expr::Or(operands) => {
                // Two disjuncts may overlap, so adding their fractions can
                // exceed one. Clamping is what keeps a condition from being
                // estimated as keeping more rows than exist.
                operands
                    .iter()
                    .map(|one| self.selectivity(one, fields))
                    .sum::<f64>()
                    .min(1.0)
            }
            Expr::Not(operand) => (1.0 - self.selectivity(operand, fields)).max(0.0),
            Expr::IsNull { operand, negated } => {
                let Some(stats) = self.field_of(operand, fields) else {
                    return unknown();
                };
                let rows = stats.rows();
                if rows == 0 {
                    return 0.0;
                }
                let nulls = stats.nulls as f64 / rows as f64;
                if *negated { 1.0 - nulls } else { nulls }
            }
            Expr::Compare {
                op, left, right, ..
            } => {
                let (field, literal, op) = match (column_of(left, fields), literal_of(right)) {
                    (Some(field), Some(value)) => (field, value, *op),
                    _ => match (column_of(right, fields), literal_of(left)) {
                        (Some(field), Some(value)) => (field, value, flip(*op)),
                        _ => return unknown(),
                    },
                };
                self.range_fraction(field, op, literal)
            }
            Expr::InList {
                operand,
                list,
                negated,
                ..
            } => {
                let Some(field) = column_of(operand, fields) else {
                    return unknown();
                };
                let mut kept = 0.0;
                for item in list {
                    let Some(value) = literal_of(item) else {
                        return unknown();
                    };
                    kept += self.range_fraction(field, CompareOp::Equal, value);
                }
                if *negated {
                    (1.0 - kept).max(0.0)
                } else {
                    kept.min(1.0)
                }
            }
            Expr::Between {
                operand,
                low,
                high,
                negated,
                ..
            } => {
                let Some(field) = column_of(operand, fields) else {
                    return unknown();
                };
                let (Some(low), Some(high)) = (literal_of(low), literal_of(high)) else {
                    return unknown();
                };
                let kept = self
                    .range_fraction(field, CompareOp::GreaterEqual, low)
                    .min(self.range_fraction(field, CompareOp::LessEqual, high));
                if *negated {
                    (1.0 - kept).max(0.0)
                } else {
                    kept
                }
            }
            // A `like` with a literal prefix is a range over the text.
            Expr::Like {
                operand, pattern, ..
            } => {
                let (Some(field), Some(pattern)) =
                    (column_of(operand, fields), literal_of(pattern))
                else {
                    return unknown();
                };
                let Some(text) = as_text(pattern) else {
                    return unknown();
                };
                let prefix: String = text
                    .chars()
                    .take_while(|character| !matches!(character, '%' | '_'))
                    .collect();
                if prefix.is_empty() {
                    return self.anonymous_text(field);
                }
                self.prefix_fraction(field, &prefix)
            }
            _ => unknown(),
        }
    }

    /// The statistics of the field that an operand reads.
    fn field_of(&self, operand: &Expr, fields: &[u16]) -> Option<&FieldStatistics> {
        let field = column_of(operand, fields)?;
        self.fields.get(&field)
    }

    /// The fraction kept by one comparison of a field with a literal.
    fn range_fraction(&self, field: u16, op: CompareOp, literal: &Value) -> f64 {
        let Some(stats) = self.fields.get(&field) else {
            return unknown();
        };
        let total = stats.rows();
        if total == 0 {
            return 0.0;
        }
        // A null never satisfies a comparison, so the rows that can match at
        // all exclude them.
        let present = total.saturating_sub(stats.nulls);
        if present == 0 {
            return 0.0;
        }
        let mut kept = 0.0f64;
        for (min, max, rows) in &stats.segments {
            let rows = f64::from(*rows);
            let (Some(min), Some(max)) = (min, max) else {
                // No bounds: the segment counts in full, because a segment
                // whose values are unknown may hold a match.
                kept += rows;
                continue;
            };
            kept += rows * span_fraction(min, max, op, literal);
        }
        if matches!(op, CompareOp::NotEqual) {
            // A null satisfies neither a comparison nor its negation, so the
            // rows that hold the value are the present rows minus the matches.
            let held = kept.min(present as f64);
            return ((present as f64 - held) / total as f64).clamp(0.0, 1.0);
        }
        // The fraction is of every row of the collection, nulls included: the
        // estimate is multiplied by the collection's own row count, and a null
        // row is a row the condition does not keep.
        (kept.min(present as f64) / total as f64).clamp(0.0, 1.0)
    }

    /// The fraction of a text field that a `like` prefix covers.
    fn prefix_fraction(&self, field: u16, prefix: &str) -> f64 {
        let Some(stats) = self.fields.get(&field) else {
            return unknown();
        };
        let total = stats.rows();
        if total == 0 {
            return 0.0;
        }
        let mut kept = 0.0f64;
        for (min, max, rows) in &stats.segments {
            let rows = f64::from(*rows);
            let (Some(Value::Text(min)), Some(Value::Text(max))) = (min, max) else {
                // A segment whose bounds are not text is not reasoned about.
                kept += rows;
                continue;
            };
            let low = min.as_ref();
            let high = max.as_ref();
            if low < prefix {
                if high >= prefix {
                    // The span straddles the prefix: split it at the first
                    // byte, which keeps the estimate bounded and monotone.
                    let low_byte = low.as_bytes().first().copied().unwrap_or(0);
                    let high_byte = high.as_bytes().first().copied().unwrap_or(255);
                    let width = f64::from(high_byte) - f64::from(low_byte) + 1.0;
                    kept += if width <= 0.0 { rows } else { rows / width };
                }
            } else {
                // Every value of the segment starts at or above the prefix, so
                // the prefix cannot match any of them.
            }
        }
        (kept / total as f64).min(1.0)
    }

    /// A text field's share when a pattern has no literal prefix.
    fn anonymous_text(&self, field: u16) -> f64 {
        match self.fields.get(&field) {
            Some(stats) => {
                let total = stats.rows();
                if total == 0 {
                    0.0
                } else {
                    total.saturating_sub(stats.nulls) as f64 / total as f64
                }
            }
            None => unknown(),
        }
    }
}

/// The estimate for a condition nothing is known about: half the rows.
///
/// Not zero and not one: a condition that nothing is known about is unlikely to
/// keep everything, and treating it as keeping nothing would make every
/// unestimated predicate choose an index.
fn unknown() -> f64 {
    0.5
}

/// The cost of reading the rows of a scan by one access path.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Cost {
    /// The estimated rows the path reads or produces.
    pub rows: u64,
    /// The work, where reading one row through a full scan is 1.0.
    pub work: f64,
}

/// The cost of reading `scan`'s rows through `access`.
///
/// A full scan reads every row and decides each. A keyed path reads only the
/// rows the condition can keep, but pays more per row for the probe, which is
/// the trade the constants in this module record.
pub fn cost_of(access: &Access, scan: &Scan, statistics: &CollectionStatistics) -> Cost {
    let kept = statistics
        .estimate_rows(scan.filter.as_ref(), &scan.field_ids)
        .min(statistics.rows);
    let rows = statistics.rows;
    match access {
        // A full scan reads every row of the collection, whatever the
        // condition keeps: the rows it discards were still read and decoded.
        Access::Full => Cost {
            rows,
            work: rows as f64 * SCAN_ROW,
        },
        Access::Primary(_) => Cost {
            rows: kept,
            work: kept as f64 * PRIMARY_ROW + 1.0,
        },
        Access::Index { .. } => Cost {
            rows: kept,
            work: kept as f64 * INDEX_ROW + 1.0,
        },
        // An ordered index delivers rows in the index's own order, which is
        // what lets a `take` stop early; it is charged as a scan because it
        // walks the same rows.
        Access::Ordered { .. } => Cost {
            rows,
            work: rows as f64 * SCAN_ROW,
        },
        Access::Intersect { accesses } => accesses
            .iter()
            .map(|access| cost_of(access, scan, statistics))
            .fold(
                Cost {
                    rows,
                    work: rows as f64 * SCAN_ROW,
                },
                |best, one| {
                    if one.work < best.work { one } else { best }
                },
            ),
        // A full-text, vector or geo index answers an order or a set that the
        // statistics of the collection do not describe, so it is charged by the
        // rows it is known to answer, which is what its own access carries.
        Access::FullText { .. } | Access::MultiFullText { .. } => Cost {
            rows: kept,
            work: kept as f64 * INDEX_ROW + 1.0,
        },
        Access::Vector { k, .. } => {
            let wanted = match k {
                Expr::Literal(value) => as_u64(value).unwrap_or(rows),
                _ => rows,
            };
            Cost {
                rows: wanted.min(rows),
                work: wanted.min(rows) as f64 * INDEX_ROW + 1.0,
            }
        }
        Access::Geo { .. } => Cost {
            rows: kept,
            work: kept as f64 * INDEX_ROW + 1.0,
        },
    }
}

// ------------------------------------------------------------------ gather

/// Read the statistics of one collection, sampling when it has many segments.
///
/// The statistics are read beside the data they describe, from the same keys
/// the writer put them under, so the estimate and the pruning of a scan agree
/// about a segment.
pub(crate) fn gather(
    store: &dyn Store,
    layout: &Layout<'_>,
    tenant: Option<u64>,
) -> spyd_core::SpydResult<CollectionStatistics> {
    let prefix = columnar::stats_prefix(tenant, layout.collection);
    let end = crate::catalog::prefix_end(&prefix);
    let keys = store.scan_keys_batch(&prefix, end.as_deref(), MAX_SEGMENTS_READ + 1)?;
    // Asking for one key past the limit is what tells a full collection from a
    // sampled one without a second query.
    let total = keys.keys.len();
    let sampling = total > MAX_SEGMENTS_READ;
    let count = if sampling { MAX_SEGMENTS_READ } else { total };
    let stride = if sampling {
        total.div_ceil(count.max(1))
    } else {
        1
    }
    .max(1);
    let mut out = CollectionStatistics {
        segments_total: if sampling {
            total.saturating_mul(stride)
        } else {
            total
        },
        ..CollectionStatistics::default()
    };
    for key in keys.keys.iter().take(count).step_by(stride) {
        let Some(bytes) = store.get(key)? else {
            continue;
        };
        // A segment whose statistics cannot be read is left out rather than
        // treated as empty: leaving it out keeps the estimate on the side of
        // scanning, and treating it as empty would make a predicate free.
        let Ok(stats) = columnar::decode_stats(layout, &bytes) else {
            continue;
        };
        out.segments_read += 1;
        out.rows += u64::from(stats.row_count);
        for (id, field) in stats.fields {
            let entry = out.fields.entry(id).or_default();
            entry.nulls += u64::from(field.nulls);
            entry.segments.push((field.min, field.max, stats.row_count));
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------- explain

/// One line per scan that a cost decision was made for.
///
/// A path is only a good choice relative to the alternatives, so the line names
/// the path's own cost and what a full scan would have cost: that is the
/// comparison the planner made.
pub fn explain_estimates(plan: &Plan, statistics: &Statistics) -> Vec<String> {
    let mut lines = Vec::new();
    plan.visit_scans(&mut |scan: &Scan| {
        let Some(stats) = statistics.get(&scan.collection.id) else {
            return;
        };
        let chosen = cost_of(&scan.access, scan, stats);
        let full = cost_of(&Access::Full, scan, stats);
        lines.push(format!(
            "estimate: {} keeps {} of {} rows, {} work {:.0} against {:.0} for a full scan{}",
            scan.collection.name,
            chosen.rows,
            stats.rows,
            access_name(&scan.access),
            chosen.work,
            full.work,
            if stats.sampled() < 1.0 {
                format!(
                    " (sampled {} of {} segments)",
                    stats.segments_read, stats.segments_total
                )
            } else {
                String::new()
            }
        ));
    });
    lines
}

fn access_name(access: &Access) -> &'static str {
    match access {
        Access::Full => "scanning",
        Access::Primary(_) => "the primary key",
        Access::Index { .. } => "an index",
        Access::Ordered { .. } => "an ordered index",
        Access::Intersect { .. } => "an intersection",
        Access::FullText { .. } | Access::MultiFullText { .. } => "a full-text index",
        Access::Vector { .. } => "a vector index",
        Access::Geo { .. } => "a geo index",
    }
}

// ------------------------------------------------------------------ helpers

fn conjuncts(filter: &Expr) -> Vec<&Expr> {
    match filter {
        Expr::And(operands) => operands.iter().collect(),
        other => vec![other],
    }
}

/// The field that an expression reads, when it reads exactly one.
///
/// The expression names a column *position* of the scan's row, and the
/// statistics name fields, so the position is mapped through `fields`.
fn column_of(expression: &Expr, fields: &[u16]) -> Option<u16> {
    match expression {
        Expr::Column { position, .. } => fields.get(*position).copied(),
        _ => None,
    }
}

/// The value that an expression is, when it is a constant.
fn literal_of(expression: &Expr) -> Option<&Value> {
    match expression {
        Expr::Literal(value) => Some(value),
        _ => None,
    }
}

fn as_text(value: &Value) -> Option<&str> {
    match value {
        Value::Text(text) | Value::String(text) => Some(text),
        _ => None,
    }
}

fn as_u64(value: &Value) -> Option<u64> {
    match value {
        Value::U8(number) => Some(u64::from(*number)),
        Value::U16(number) => Some(u64::from(*number)),
        Value::U32(number) => Some(u64::from(*number)),
        Value::U64(number) => Some(*number),
        Value::I8(number) => u64::try_from(*number).ok(),
        Value::I16(number) => u64::try_from(*number).ok(),
        Value::I32(number) => u64::try_from(*number).ok(),
        Value::I64(number) => u64::try_from(*number).ok(),
        _ => None,
    }
}

/// The share of a segment's rows that a comparison against its bounds keeps.
///
/// The rows are assumed to be spread evenly between the minimum and the
/// maximum, which is exact for a sorted or clustered column and the standard
/// approximation otherwise. A comparison outside the bounds keeps nothing; one
/// covering them keeps everything.
fn span_fraction(min: &Value, max: &Value, op: CompareOp, literal: &Value) -> f64 {
    use std::cmp::Ordering;

    if matches!(op, CompareOp::Equal) {
        if compare(min, max) == Some(Ordering::Equal) {
            // The whole segment holds one value, so a match is all of it or
            // none of it.
            return if compare(min, literal) == Some(Ordering::Equal) {
                1.0
            } else {
                0.0
            };
        }
        if !within(min, max, literal) {
            return 0.0;
        }
        // One value of a span of whole numbers holds one row's worth of the
        // span; a span of floats is treated as one step wide.
        return 1.0 / (span_width(min, max) as f64).max(1.0);
    }
    let Some(order_low) = compare(literal, min) else {
        return unknown();
    };
    let Some(order_high) = compare(literal, max) else {
        return unknown();
    };
    let at = fractional_position(min, max, literal);
    // `order_low` is where the literal lies relative to the segment's
    // minimum, and `order_high` where it lies relative to the maximum. A `<`
    // keeps everything when the literal is above the maximum, and nothing when
    // it is at or below the minimum.
    match op {
        CompareOp::Equal | CompareOp::NotEqual => unknown(),
        CompareOp::Less => match order_low {
            // Nothing is below the minimum.
            Ordering::Less | Ordering::Equal => 0.0,
            _ => match order_high {
                // Everything is below a literal above the maximum.
                Ordering::Greater => 1.0,
                _ => at,
            },
        },
        CompareOp::LessEqual => match order_low {
            Ordering::Less => 0.0,
            _ => match order_high {
                Ordering::Greater | Ordering::Equal => 1.0,
                _ => at,
            },
        },
        CompareOp::Greater => match order_high {
            // Nothing is above the maximum.
            Ordering::Greater | Ordering::Equal => 0.0,
            _ => match order_low {
                // Everything is above a literal below the minimum.
                Ordering::Less => 1.0,
                _ => 1.0 - at,
            },
        },
        CompareOp::GreaterEqual => match order_high {
            Ordering::Greater => 0.0,
            _ => match order_low {
                Ordering::Less | Ordering::Equal => 1.0,
                _ => 1.0 - at,
            },
        },
    }
}

fn within(min: &Value, max: &Value, value: &Value) -> bool {
    use std::cmp::Ordering;
    matches!(
        compare(value, min),
        Some(Ordering::Greater | Ordering::Equal)
    ) && matches!(compare(value, max), Some(Ordering::Less | Ordering::Equal))
}

/// How far `value` lies between `min` and `max`, from 0.0 to 1.0.
fn fractional_position(min: &Value, max: &Value, value: &Value) -> f64 {
    let width = span_width(min, max) as f64;
    if width <= 0.0 {
        return unknown();
    }
    (distance(min, value) / width).clamp(0.0, 1.0)
}

/// The number of whole steps between a span's bounds.
fn span_width(min: &Value, max: &Value) -> u128 {
    match (as_i128(min), as_i128(max)) {
        (Some(min), Some(max)) if max > min => (max - min) as u128,
        // A span of floats, or one that holds a single value, has no steps to
        // count, so a position inside it is answered by the value's own place.
        _ => 1,
    }
}

fn distance(min: &Value, value: &Value) -> f64 {
    match (as_i128(min), as_i128(value)) {
        (Some(min), Some(value)) => (value - min) as f64,
        _ => match (as_f64(min), as_f64(value)) {
            (Some(min), Some(value)) => (value - min).max(0.0),
            _ => unknown(),
        },
    }
}

fn as_i128(value: &Value) -> Option<i128> {
    Some(match value {
        Value::U8(number) => i128::from(*number),
        Value::U16(number) => i128::from(*number),
        Value::U32(number) => i128::from(*number),
        Value::U64(number) => i128::from(*number),
        Value::I8(number) => i128::from(*number),
        Value::I16(number) => i128::from(*number),
        Value::I32(number) => i128::from(*number),
        Value::I64(number) => i128::from(*number),
        Value::Timestamp(micros) => i128::from(*micros),
        Value::Date(days) => i128::from(*days),
        _ => return None,
    })
}

fn as_f64(value: &Value) -> Option<f64> {
    match value {
        Value::F32(number) => Some(f64::from(*number)),
        Value::F64(number) => Some(*number),
        _ => None,
    }
}

fn flip(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Less => CompareOp::Greater,
        CompareOp::LessEqual => CompareOp::GreaterEqual,
        CompareOp::Greater => CompareOp::Less,
        CompareOp::GreaterEqual => CompareOp::LessEqual,
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collation::Collation;

    fn statistics() -> CollectionStatistics {
        let mut fields = HashMap::new();
        // Field 1 holds `id`: ten segments of a hundred rows each, segment `n`
        // holding `100n ..= 100n + 99`.
        fields.insert(
            1u16,
            FieldStatistics {
                nulls: 0,
                segments: (0..10u64)
                    .map(|segment| {
                        let low = segment * 100;
                        (Some(Value::U64(low)), Some(Value::U64(low + 99)), 100u32)
                    })
                    .collect(),
            },
        );
        CollectionStatistics {
            rows: 1_000,
            segments_read: 10,
            segments_total: 10,
            fields,
        }
    }

    /// The field identifiers of a scan whose column 0 is field 1.
    const FIELDS: [u16; 1] = [1];

    fn compare_expr(op: CompareOp, value: Value) -> Expr {
        Expr::Compare {
            op,
            left: Box::new(Expr::Column {
                position: 0,
                collation: Collation::Binary,
            }),
            right: Box::new(Expr::Literal(value)),
            collation: Collation::Binary,
        }
    }

    #[test]
    fn a_condition_over_the_whole_range_keeps_every_row() {
        let statistics = statistics();
        let filter = compare_expr(CompareOp::GreaterEqual, Value::U64(0));
        assert_eq!(statistics.estimate_rows(Some(&filter), &FIELDS), 1_000);
    }

    #[test]
    fn a_condition_over_the_last_segment_keeps_about_a_tenth() {
        let statistics = statistics();
        let filter = compare_expr(CompareOp::GreaterEqual, Value::U64(900));
        assert_eq!(
            statistics.estimate_rows(Some(&filter), &FIELDS),
            100,
            "one segment of ten"
        );
    }

    #[test]
    fn a_narrow_range_keeps_about_its_share() {
        let statistics = statistics();
        let filter = Expr::And(vec![
            compare_expr(CompareOp::GreaterEqual, Value::U64(990)),
            compare_expr(CompareOp::LessEqual, Value::U64(999)),
        ]);
        let rows = statistics.estimate_rows(Some(&filter), &FIELDS);
        assert!((8..=12).contains(&rows), "ten rows of a thousand: {rows}");
    }

    #[test]
    fn a_condition_beyond_the_range_keeps_the_least_one_row() {
        // A predicate that can match must be allowed to: rounding it to zero
        // would make the plan call the statement free.
        let statistics = statistics();
        let filter = compare_expr(CompareOp::Greater, Value::U64(10_000));
        assert_eq!(statistics.estimate_rows(Some(&filter), &FIELDS), 1);
    }

    #[test]
    fn an_equality_on_a_wide_span_keeps_one_value_s_share() {
        let statistics = statistics();
        let filter = compare_expr(CompareOp::Equal, Value::U64(500));
        let rows = statistics.estimate_rows(Some(&filter), &FIELDS);
        assert!((1..=11).contains(&rows), "one value of a hundred: {rows}");
    }

    #[test]
    fn a_null_count_makes_a_comparison_keep_fewer_rows() {
        let mut statistics = statistics();
        statistics.fields.get_mut(&1).unwrap().nulls = 500;
        let filter = compare_expr(CompareOp::GreaterEqual, Value::U64(0));
        assert_eq!(
            statistics.estimate_rows(Some(&filter), &FIELDS),
            500,
            "a null never satisfies a comparison"
        );
    }

    #[test]
    fn an_unknown_field_is_half_the_rows_whatever_the_operator() {
        // Every operator, including a `!=`, is answered conservatively when the
        // field has no statistics, rather than by the shape of the condition.
        let statistics = statistics();
        for op in [
            CompareOp::Equal,
            CompareOp::NotEqual,
            CompareOp::Less,
            CompareOp::LessEqual,
            CompareOp::Greater,
            CompareOp::GreaterEqual,
        ] {
            let filter = Expr::Compare {
                op,
                left: Box::new(Expr::Column {
                    position: 0,
                    collation: Collation::Binary,
                }),
                right: Box::new(Expr::Literal(Value::U64(500))),
                collation: Collation::Binary,
            };
            let mut missing = statistics.clone();
            missing.fields.clear();
            assert_eq!(
                missing.estimate_rows(Some(&filter), &FIELDS),
                500,
                "{op:?} on a field with no statistics"
            );
        }
    }

    #[test]
    fn a_conjunction_of_two_independent_conditions_multiplies() {
        let statistics = statistics();
        let filter = Expr::And(vec![
            compare_expr(CompareOp::GreaterEqual, Value::U64(0)),
            compare_expr(CompareOp::LessEqual, Value::U64(99)),
        ]);
        let rows = statistics.estimate_rows(Some(&filter), &FIELDS);
        assert!((90..=110).contains(&rows), "one segment: {rows}");
    }

    #[test]
    fn a_disjunction_never_keeps_more_than_every_row() {
        let statistics = statistics();
        let filter = Expr::Or(vec![
            compare_expr(CompareOp::GreaterEqual, Value::U64(0)),
            compare_expr(CompareOp::LessEqual, Value::U64(999)),
        ]);
        assert_eq!(statistics.estimate_rows(Some(&filter), &FIELDS), 1_000);
    }
}
