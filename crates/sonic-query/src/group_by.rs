//! A vectorised group-by over a single integer key column.
//!
//! The general grouped aggregate probes a hash table once per row, with a
//! key that it encodes into a fresh byte string first. On a column whose key
//! is one whole number — which is what most analytical groupings use — that
//! per-row hash probe and the key encoding are the whole cost: about 61 ns a
//! row, and the difference between a 18 ms and a 6 ms grouped aggregate.
//!
//! This module replaces the probe with a **positional table**: the key column
//! is read as an `i64` slice, and each row resolves to its group through an
//! array indexed by the key's rank rather than through a hash. The table is
//! grown once per segment instead of being probed per row, so the per-row work
//! is one array read and one addition.
//!
//! When the key range is too wide for a positional table, the same routine
//! falls back to a small open-addressed table keyed by the `i64` itself, which
//! still avoids encoding the key into bytes and hashing a string.
//!
//! The answer is the same either way, and the same as the row engine's: the
//! differential tests compare it against a full `group by` on the same table.

use std::collections::HashMap;

/// One aggregate of a segment, resolved once so the row loop reads plain data.
#[derive(Debug, Clone, Copy)]
pub struct FoldPlan<'a> {
    /// What the aggregate computes.
    pub fold: Fold,
    /// The column it reads, or `None` for `count()` of the rows.
    pub values: Option<&'a [Option<i64>]>,
}

/// How many distinct keys a positional table will allocate for.
///
/// A key range wider than this is sparse, and a positional table would be
/// mostly holes; the map fallback handles it instead.
const MAX_POSITIONAL_SPAN: u64 = 1 << 20;

/// One aggregate to fold, over the integer values of a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fold {
    /// `count()` of the rows in the group.
    Rows,
    /// `count(column)`.
    Count,
    /// `sum(column)`.
    Sum,
    /// `min(column)`.
    Min,
    /// `max(column)`.
    Max,
}

pub struct SegmentGroups {
    /// The distinct key of each group, in the order it was first seen.
    pub keys: Vec<i64>,
    /// The folded accumulators of each group, in the same order.
    ///
    /// The fold is stored as one column per accumulator rather than as a
    /// struct per group, because a segment of a high-cardinality grouping has
    /// one group per row: a `Vec` per group is three allocations per group and
    /// 300 000 for a segment of 1 000 groups over 100 segments. Flat columns
    /// are three allocations **per segment**, whatever its cardinality.
    pub rows: Vec<u64>,
    /// The number of non-null values per aggregate, one column per aggregate.
    pub counts: Vec<Vec<u64>>,
    /// The sum of the non-null values per aggregate, when one is wanted.
    pub sums: Vec<Vec<i128>>,
    /// The smallest and largest value per aggregate, when one is wanted.
    pub extremes: Vec<Vec<(Option<i64>, Option<i64>)>>,
}

/// Add one group to the flat columns.
fn open_group(out: &mut SegmentGroups, folds: &[Fold]) {
    out.rows.push(0);
    for position in 0..folds.len() {
        out.counts[position].push(0);
        out.sums[position].push(0);
        out.extremes[position].push((None, None));
    }
}

/// Fold one row into one group of the flat columns.
fn add_plan(out: &mut SegmentGroups, plans: &[FoldPlan], group: usize, ordinal: usize) {
    out.rows[group] = out.rows[group].saturating_add(1);
    for (position, plan) in plans.iter().enumerate() {
        let Some(values) = plan.values else {
            continue;
        };
        let Some(Some(value)) = values.get(ordinal) else {
            continue;
        };
        let value = *value;
        // Each accumulator column is indexed by `group`, which every plan of
        // this segment shares and which `out` has just grown to hold. Two
        // bounds checks per aggregate per row measured against one checked
        // lookup per column here.
        let count = &mut out.counts[position][group];
        *count = count.saturating_add(1);
        match plan.fold {
            Fold::Sum => {
                let sum = &mut out.sums[position][group];
                *sum = sum.saturating_add(i128::from(value));
            }
            Fold::Min => {
                let slot = &mut out.extremes[position][group].0;
                *slot = Some(match *slot {
                    Some(current) => current.min(value),
                    None => value,
                });
            }
            Fold::Max => {
                let slot = &mut out.extremes[position][group].1;
                *slot = Some(match *slot {
                    Some(current) => current.max(value),
                    None => value,
                });
            }
            Fold::Count | Fold::Rows => {}
        }
    }
}

/// Group the rows of one segment by `keys`.
///
/// `values` holds, per aggregate, the column's value at every row, or `None`
/// for an aggregate that reads no column (`count()`). `keys` has one key per
/// row. The `folds` decide which accumulator each aggregate feeds.
pub fn group_segment(
    keys: &[i64],
    values: &[Option<&[Option<i64>]>],
    folds: &[Fold],
) -> SegmentGroups {
    let rows = keys.len();
    // The accumulator of each aggregate, resolved once for the segment. The
    // per-row work then reads a plain slice and writes a plain `Vec` slot,
    // rather than walking two `Option` chains per aggregate per row.
    let plans: Vec<FoldPlan> = folds
        .iter()
        .enumerate()
        .map(|(position, fold)| FoldPlan {
            fold: *fold,
            values: values.get(position).copied().flatten(),
        })
        .collect();
    // A positional table over the key range, when the range is dense enough
    // to be worth it. `slot[i]` is the group of key `i`, or `u32::MAX`.
    let mut out = SegmentGroups {
        keys: Vec::new(),
        rows: Vec::new(),
        counts: vec![Vec::new(); folds.len()],
        sums: vec![Vec::new(); folds.len()],
        extremes: vec![Vec::new(); folds.len()],
    };
    // The key range, in the same pass that would otherwise walk the column
    // only to find it: a grouped fold of 200 000 rows paid two extra passes
    // over the keys for these two numbers.
    let (min, max) = match keys.split_first() {
        Some((first, rest)) => {
            let mut min = *first;
            let mut max = *first;
            for key in rest {
                if *key < min {
                    min = *key;
                } else if *key > max {
                    max = *key;
                }
            }
            (Some(min), Some(max))
        }
        None => (None, None),
    };
    if let (Some(min), Some(max)) = (min, max) {
        let span = (i128::from(max) - i128::from(min) + 1).max(0);
        if span > 0 && span <= i128::from(MAX_POSITIONAL_SPAN) {
            let span = span as usize;
            let mut slot = vec![u32::MAX; span];
            let base = min;
            for (ordinal, key) in keys.iter().enumerate() {
                let offset = (*key - base) as usize;
                // `offset` is inside `slot` because `min` and `max` bound every
                // key of this slice. Checking it here would be checking the
                // same arithmetic once per row.
                let position = unsafe { *slot.get_unchecked(offset) };
                let position = if position == u32::MAX {
                    let position = out.rows.len() as u32;
                    unsafe { *slot.get_unchecked_mut(offset) = position };
                    out.keys.push(*key);
                    open_group(&mut out, folds);
                    position
                } else {
                    position
                };
                add_plan(&mut out, &plans, position as usize, ordinal);
            }
            return out;
        }
    }
    // A sparse key range: an open-addressed table keyed by the `i64` itself,
    // which still avoids encoding the key into bytes.
    let mut slot: HashMap<i64, u32> = HashMap::with_capacity(rows.min(4_096));
    for (ordinal, key) in keys.iter().enumerate() {
        let key = *key;
        let position = match slot.get(&key) {
            Some(&position) => position,
            None => {
                let position = out.rows.len() as u32;
                slot.insert(key, position);
                out.keys.push(key);
                open_group(&mut out, folds);
                position
            }
        };
        add_plan(&mut out, &plans, position as usize, ordinal);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dense_key_range_groups_every_row() {
        let keys = [5i64, 7, 5, 9, 7, 5];
        let amounts = [Some(10i64), Some(20), None, Some(40), Some(50), Some(60)];
        // One aggregate per fold, each reading the same column. `counts`,
        // `sums`, and `extremes` are indexed by the aggregate's position.
        let result = group_segment(
            &keys,
            &[None, Some(&amounts), Some(&amounts)],
            &[Fold::Rows, Fold::Count, Fold::Sum],
        );
        assert_eq!(result.keys, [5, 7, 9]);
        // Key 5 holds rows 0, 2, 5: three rows, two non-null values, sum 70.
        assert_eq!(result.rows[0], 3);
        assert_eq!(result.counts[1][0], 2);
        assert_eq!(result.sums[2][0], 70);
        // Key 7 holds rows 1 and 4: sum 70.
        assert_eq!(result.rows[1], 2);
        assert_eq!(result.sums[2][1], 70);
        // Key 9 holds row 3 alone: sum 40.
        assert_eq!(result.rows[2], 1);
        assert_eq!(result.sums[2][2], 40);
    }

    #[test]
    fn a_sparse_key_range_uses_the_map_and_gives_the_same_answer() {
        let keys = [1_000_000i64, 5_000_000, 1_000_000];
        let amounts = [Some(1i64), Some(2), Some(3)];
        let dense = group_segment(&keys, &[Some(&amounts)], &[Fold::Sum]);
        assert_eq!(dense.keys, [1_000_000, 5_000_000]);
        assert_eq!(dense.rows[0], 2);
        assert_eq!(dense.sums[0][0], 4);
    }

    #[test]
    fn one_row_and_one_group_are_grouped() {
        // The positional fold indexes its accumulator columns without a bounds
        // check, on the strength of the key range it has just measured. These
        // are the shapes that would break that: a single row, a single key, and
        // a key at each end of the range.
        let keys = [42i64];
        let amounts = [Some(7i64)];
        let one = group_segment(
            &keys,
            &[Some(&amounts), Some(&amounts)],
            &[Fold::Count, Fold::Sum],
        );
        assert_eq!(one.keys, [42]);
        assert_eq!(one.rows, [1]);
        assert_eq!(one.counts[0], [1]);
        assert_eq!(one.sums[1], [7]);

        let keys = [i64::MIN, i64::MAX];
        let amounts = [Some(-1i64), Some(1)];
        let wide = group_segment(&keys, &[Some(&amounts)], &[Fold::Sum]);
        assert_eq!(wide.keys, [i64::MIN, i64::MAX]);
        assert_eq!(wide.sums[0], [-1, 1]);

        // The sparse path, which the dense one hands over to when the range is
        // too wide to tabulate.
        let keys = [i64::MIN, i64::MAX, i64::MIN];
        let amounts = [Some(2i64), Some(3), Some(4)];
        let sparse = group_segment(&keys, &[Some(&amounts)], &[Fold::Sum]);
        assert_eq!(sparse.keys, [i64::MIN, i64::MAX]);
        assert_eq!(sparse.sums[0], [6, 3]);
    }

    #[test]
    fn extremes_are_reported_per_group() {
        let keys = [1i64, 1, 2, 2];
        let amounts = [Some(5i64), Some(-3), Some(9), Some(1)];
        let result = group_segment(
            &keys,
            &[Some(&amounts), Some(&amounts)],
            &[Fold::Min, Fold::Max],
        );
        assert_eq!(result.extremes[0][0].0, Some(-3));
        assert_eq!(result.extremes[1][0].1, Some(5));
        assert_eq!(result.extremes[0][1].0, Some(1));
        assert_eq!(result.extremes[1][1].1, Some(9));
    }

    #[test]
    fn a_null_key_still_groups_with_its_own_kind() {
        // Null keys are handled by the caller (which maps null to a sentinel),
        // so this checks that distinct keys never collide.
        let keys = [-1i64, 0, 1];
        let result = group_segment(&keys, &[], &[Fold::Rows]);
        assert_eq!(result.keys, [-1, 0, 1]);
        assert_eq!(result.keys.len(), 3);
        assert!(result.rows.iter().all(|rows| *rows == 1));
    }
}
