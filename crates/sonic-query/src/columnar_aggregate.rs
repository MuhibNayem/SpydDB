//! Vectorised aggregation over encoded columnar bodies.
//!
//! A columnar aggregate normally decodes a segment into one `Value` per cell
//! and folds those. That materialisation is the dominant cost of a grouped
//! aggregate: a 2 000-row segment costs about 60 µs, almost all of it building
//! `Value`s and looking each of them up in the column's dictionary.
//!
//! This module folds the encoded column directly. Nothing here allocates per
//! row: a dictionary is decoded once per *segment* rather than once per row,
//! a run-length column is multiplied by its run length, and a plain column is
//! read out of its body without a `Value` in between.
//!
//! The contract with the rest of the engine is exactness: every function here
//! answers the same number the row path answers, including for negative
//! values, for nulls, and for a value that does not fit an `i64` (those
//! decline, and the caller falls back to the general path). The differential
//! tests compare this module against the row aggregate over the same table.

use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};

use crate::columnar::VectorColumn;

/// The result of accumulating one aggregate column over one segment.
#[derive(Debug, Clone, PartialEq)]
pub enum VectorPartial {
    /// The count of non-null values, and the sum of them.
    CountSum { count: u64, sum: i128 },
    /// The count of non-null values, with no sum.
    Count(u64),
    /// The count of non-null values and the smallest and largest of them.
    CountExtremes {
        count: u64,
        min: Option<i64>,
        max: Option<i64>,
    },
}

impl VectorPartial {
    /// Merge another segment's partial into this one.
    #[allow(dead_code)]
    pub fn merge(&mut self, other: VectorPartial) -> SonicResult<()> {
        match (self, other) {
            (
                VectorPartial::CountSum { count, sum },
                VectorPartial::CountSum {
                    count: other_count,
                    sum: other_sum,
                },
            ) => {
                *count = count.saturating_add(other_count);
                *sum = sum.saturating_add(other_sum);
            }
            (VectorPartial::Count(count), VectorPartial::Count(other_count)) => {
                *count = count.saturating_add(other_count);
            }
            (
                VectorPartial::CountExtremes { count, min, max },
                VectorPartial::CountExtremes {
                    count: other_count,
                    min: other_min,
                    max: other_max,
                },
            ) => {
                *count = count.saturating_add(other_count);
                if let Some(value) = other_min {
                    *min = Some(min.map_or(value, |current| current.min(value)));
                }
                if let Some(value) = other_max {
                    *max = Some(max.map_or(value, |current| current.max(value)));
                }
            }
            (left, right) => {
                return Err(SonicError::Internal(format!(
                    "cannot merge a {left:?} with a {right:?}"
                )));
            }
        }
        Ok(())
    }

    /// The count of non-null values.
    #[allow(dead_code)]
    pub fn count(&self) -> u64 {
        match self {
            VectorPartial::CountSum { count, .. }
            | VectorPartial::Count(count)
            | VectorPartial::CountExtremes { count, .. } => *count,
        }
    }

    /// The sum of the non-null values, when the kernel computed one.
    #[allow(dead_code)]
    pub fn sum(&self) -> Option<i128> {
        match self {
            VectorPartial::CountSum { sum, .. } => Some(*sum),
            _ => None,
        }
    }
}

/// The aggregate a column feeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kernel {
    /// `count(column)`.
    Count,
    /// `sum(column)`, which reports a count of non-null values too so that a
    /// merge can tell an all-null segment from an absent one.
    Sum,
    /// `min(column)` and `max(column)` together, since they read the same
    /// bytes.
    Extremes,
}

/// Accumulate `kernel` over one column of one segment.
///
/// Returns `None` when the column cannot be read this way: it is encrypted, it
/// is not a whole number, it is stored in the row group, or one of its values
/// does not fit an `i64`. The caller then takes the general path, so this is
/// an optimisation and never a semantic change.
pub fn accumulate(
    column: &VectorColumn,
    data_type: &DataType,
    kernel: Kernel,
) -> SonicResult<Option<VectorPartial>> {
    if !is_integer(data_type) {
        return Ok(None);
    }
    match column {
        VectorColumn::Dictionary { values, ids, nulls } => {
            accumulate_dictionary(values, ids, nulls, kernel)
        }
        VectorColumn::RunLength { runs, nulls } => accumulate_runs(runs, nulls, kernel),
        VectorColumn::Plain { values, nulls } => accumulate_plain(values, nulls, data_type, kernel),
    }
}

fn is_integer(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
    )
}

/// The `i64` a value holds, or `None` when it does not fit.
///
/// A `u64` above `i64::MAX` declines rather than wrapping: the caller falls
/// back to the exact path, which sums in `i128`.
fn integer_of(value: &Value) -> Option<i64> {
    match value {
        Value::I8(value) => Some(i64::from(*value)),
        Value::I16(value) => Some(i64::from(*value)),
        Value::I32(value) => Some(i64::from(*value)),
        Value::I64(value) => Some(*value),
        Value::U8(value) => Some(i64::from(*value)),
        Value::U16(value) => Some(i64::from(*value)),
        Value::U32(value) => Some(i64::from(*value)),
        Value::U64(value) => i64::try_from(*value).ok(),
        _ => None,
    }
}

pub(crate) fn is_null(bitmap: &[u8], index: usize) -> bool {
    bitmap
        .get(index / 8)
        .is_some_and(|byte| byte & (1 << (index % 8)) != 0)
}

fn accumulate_dictionary(
    values: &[Value],
    ids: &[u32],
    nulls: &[u8],
    kernel: Kernel,
) -> SonicResult<Option<VectorPartial>> {
    // Every dictionary entry is decoded once, then the identifiers are folded.
    // A 2 000-row column with 64 distinct values does 64 conversions, not
    // 2 000.
    let mut decoded: Vec<i64> = Vec::with_capacity(values.len());
    for value in values {
        match integer_of(value) {
            Some(value) => decoded.push(value),
            None => return Ok(None),
        }
    }
    let mut partial = start(kernel);
    for (index, id) in ids.iter().enumerate() {
        if is_null(nulls, index) || *id == u32::MAX {
            continue;
        }
        let Some(value) = decoded.get(*id as usize) else {
            return Err(SonicError::Corruption(
                "a columnar dictionary identifier is out of range".to_owned(),
            ));
        };
        fold(&mut partial, *value);
    }
    Ok(Some(partial))
}

fn accumulate_runs(
    runs: &[(u32, Value)],
    nulls: &[u8],
    kernel: Kernel,
) -> SonicResult<Option<VectorPartial>> {
    let mut partial = start(kernel);
    let mut index = 0usize;
    for (count, value) in runs {
        let Some(value) = integer_of(value) else {
            return Ok(None);
        };
        let run = *count as usize;
        // A run-length column marks every row non-null, but the bitmap is read
        // anyway so the answer does not depend on that.
        let mut non_null = 0u64;
        for offset in 0..run {
            if !is_null(nulls, index + offset) {
                non_null += 1;
            }
        }
        index += run;
        if non_null == 0 {
            continue;
        }
        match &mut partial {
            VectorPartial::CountSum { count, sum } => {
                *count = count.saturating_add(non_null);
                *sum = sum.saturating_add(i128::from(value) * i128::from(non_null));
            }
            VectorPartial::Count(count) => *count = count.saturating_add(non_null),
            VectorPartial::CountExtremes { count, min, max } => {
                *count = count.saturating_add(non_null);
                *min = Some(min.map_or(value, |current| current.min(value)));
                *max = Some(max.map_or(value, |current| current.max(value)));
            }
        }
    }
    Ok(Some(partial))
}

fn accumulate_plain(
    values: &[Vec<u8>],
    nulls: &[u8],
    data_type: &DataType,
    kernel: Kernel,
) -> SonicResult<Option<VectorPartial>> {
    let mut partial = start(kernel);
    for (index, bytes) in values.iter().enumerate() {
        if is_null(nulls, index) {
            continue;
        }
        let Some(value) = scalar_of(bytes, data_type)? else {
            return Ok(None);
        };
        fold(&mut partial, value);
    }
    Ok(Some(partial))
}

/// The `i64` that one encoded scalar holds.
///
/// The body of a plain column is the field encoding that the row store uses
/// for a value: a present marker and then a big-endian integer in an order
/// that sorts. Reading it here avoids building a `Value` for it.
fn scalar_of(bytes: &[u8], data_type: &DataType) -> SonicResult<Option<i64>> {
    // The body of a plain column is written with `row::encode_field`, so it is
    // read with the matching decoder. This used to read it as a **key**, which
    // is a different format — a key is sortable and masked, a row field is
    // little-endian — so it decoded the integer as garbage. A segment is only
    // dictionary-encoded from sixteen non-null values up, so every segment
    // smaller than that answered a global aggregate with a corruption error.
    let mut input = bytes;
    let value = crate::row::decode_field(&mut input, data_type)?;
    if !input.is_empty() {
        return Ok(None);
    }
    Ok(integer_of(&value))
}

fn start(kernel: Kernel) -> VectorPartial {
    match kernel {
        Kernel::Count => VectorPartial::Count(0),
        Kernel::Sum => VectorPartial::CountSum { count: 0, sum: 0 },
        Kernel::Extremes => VectorPartial::CountExtremes {
            count: 0,
            min: None,
            max: None,
        },
    }
}

fn fold(partial: &mut VectorPartial, value: i64) {
    match partial {
        VectorPartial::CountSum { count, sum } => {
            *count = count.saturating_add(1);
            *sum = sum.saturating_add(i128::from(value));
        }
        VectorPartial::Count(count) => *count = count.saturating_add(1),
        VectorPartial::CountExtremes { count, min, max } => {
            *count = count.saturating_add(1);
            *min = Some(min.map_or(value, |current| current.min(value)));
            *max = Some(max.map_or(value, |current| current.max(value)));
        }
    }
}
