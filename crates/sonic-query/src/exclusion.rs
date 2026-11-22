//! Exclusion constraints, resolved against the catalog and enforced against
//! the store.
//!
//! An exclusion constraint promises that no two rows of a collection agree on
//! the fields that it spans. Only equality is implemented, which is the
//! operator that an index answers without reading a row; the parser refuses
//! the range and overlap operators rather than let a definition mean less than
//! it says.
//!
//! The constraint is checked against the rows as they are stored, not against
//! the rows that a row policy lets a session see. A write that a policy hides
//! still conflicts with the rows that a policy hides from it, because the
//! promise is about the collection, not about the session. The tenant of the
//! statement is part of the namespace of every key that the check reads, so a
//! tenant can never conflict with the rows of another tenant.
//!
//! A row that holds a null in one of the fields promises nothing, as it does
//! for a unique index. The check reads the entries of an index over the fields
//! of the constraint when the collection has one; otherwise it reads the rows,
//! in batches, until it finds a row that agrees. A scan that reaches
//! [`MAX_SCAN_ROWS`] rows without an answer refuses the statement rather than
//! let an incomplete check pass for a complete one.

use std::collections::HashMap;

use sonic_core::error::QueryError;
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use crate::catalog::{ExclusionSchema, IndexKind, IndexSchema, prefix_end};
use crate::exec::{Budget, Row, RowCodec};
use crate::keys::{Direction, encode_value};
use crate::store::Store;
use crate::types::display;

/// Rows that one check reads before it refuses the statement.
pub const MAX_SCAN_ROWS: usize = 1 << 20;

/// The values that the fields of a constraint hold, as a key: two rows agree
/// on the constraint exactly when their keys are equal.
type ValueKey = Vec<u8>;

/// What one statement has already done to the rows that it does not write
/// yet, so that the rows of one statement do not conflict with each other.
///
/// An insert of two rows that agree is refused, and so is an update that
/// moves a value from one row to another: the first row takes the value, and
/// the second finds it taken. A row that the statement moves away from a
/// value is not a conflict for the row that takes it.
#[derive(Default)]
pub struct Claims {
    /// The row that took each value, by index in the constraints of the
    /// collection.
    took: HashMap<(usize, ValueKey), Vec<u8>>,
    /// The values that the statement leaves, by the row that leaves them:
    /// the constraint, and the value that the row no longer holds.
    left: HashMap<Vec<u8>, Vec<(usize, ValueKey)>>,
}

impl Claims {
    /// Record that the statement takes `old` away from the values that it
    /// holds: the row is gone, or the values of the constraint change.
    pub fn release(
        &mut self,
        codec: &RowCodec,
        constraints: &[Exclusion],
        old: &Row,
        new: &Row,
    ) -> SonicResult<()> {
        let old_key = codec.row_key(old)?;
        let new_key = codec.row_key(new)?;
        for (ordinal, constraint) in constraints.iter().enumerate() {
            let Some(before) = constraint.key(codec, old)? else {
                continue;
            };
            let after = constraint.key(codec, new)?;
            if old_key != new_key || after.as_deref() != Some(before.as_slice()) {
                self.left
                    .entry(old_key.clone())
                    .or_default()
                    .push((ordinal, before));
            }
        }
        Ok(())
    }

    /// Whether the statement takes `row` away from `values` under the
    /// constraint at `ordinal`.
    fn left(&self, ordinal: usize, values: &[u8], row: &[u8]) -> bool {
        self.left.get(row).is_some_and(|left| {
            left.iter()
                .any(|(constraint, value)| *constraint == ordinal && value.as_slice() == values)
        })
    }
}

/// An exclusion constraint of a collection, resolved against the catalog and
/// the codec that addresses the rows of the collection.
pub struct Exclusion {
    /// The name of the constraint.
    pub name: String,
    /// The positions of those fields in a row of the collection.
    positions: Vec<usize>,
    /// The index that answers the equality of every field, when the
    /// collection has one. A blind index answers the same question over
    /// encrypted fields without revealing them.
    index: Option<IndexSchema>,
}

impl Exclusion {
    /// Resolve `schema` against `codec`, which addresses the collection that
    /// holds it.
    ///
    /// The catalog checked the constraint when it was defined, so a field that
    /// is missing here means that the catalog and the constraint disagree,
    /// which is corruption rather than a statement that a client can fix. A
    /// field in an encrypted envelope is compared through a blind index: the
    /// catalog refuses such a constraint without one, and this refuses to
    /// enforce it against ciphertext if the index disappeared anyway.
    pub fn resolve(schema: &ExclusionSchema, codec: &RowCodec) -> SonicResult<Exclusion> {
        let mut positions = Vec::with_capacity(schema.fields.len());
        let mut encrypted = false;
        for &id in &schema.fields {
            let field = codec
                .collection
                .field_by_id(id)
                .filter(|field| !field.dropped)
                .ok_or_else(|| {
                    SonicError::Corruption(format!(
                        "the exclusion constraint `{}` of `{}` names a field that it does not have",
                        schema.name, codec.collection.name
                    ))
                })?;
            encrypted |= field.encrypted;
            positions.push(codec.position(id));
        }
        let index = codec.collection.exclusion_index(schema).cloned();
        if encrypted
            && index
                .as_ref()
                .is_none_or(|index| index.kind != IndexKind::Blind)
        {
            return Err(SonicError::Corruption(format!(
                "the exclusion constraint `{}` of `{}` spans an encrypted field, and the blind \
                 index that answers its equality is gone; create it again, or drop the constraint",
                schema.name, codec.collection.name
            )));
        }
        Ok(Exclusion {
            name: schema.name.clone(),
            positions,
            index,
        })
    }

    /// The key that `row` gives the constraint, or `None` when one of its
    /// fields is null, which promises nothing.
    pub(crate) fn key(&self, codec: &RowCodec, row: &[Value]) -> SonicResult<Option<ValueKey>> {
        for &position in &self.positions {
            if matches!(row[position], Value::Null) {
                return Ok(None);
            }
        }
        match &self.index {
            Some(index) => Ok(Some(codec.index_values_prefix(index, row)?)),
            None => {
                let mut key = Vec::new();
                for &position in &self.positions {
                    let (_, data_type) = &codec.fields[position];
                    encode_value(&mut key, &row[position], data_type, Direction::Ascending)?;
                }
                Ok(Some(key))
            }
        }
    }

    /// Whether `candidate` holds the same values in the fields of the
    /// constraint as `row`.
    fn agrees(&self, candidate: &[Value], row: &[Value]) -> bool {
        self.positions
            .iter()
            .all(|&position| candidate[position] == row[position])
    }

    /// Whether a row other than `key` holds `values`, among the rows that
    /// this statement leaves alone.
    #[allow(clippy::too_many_arguments)]
    fn held_elsewhere(
        &self,
        store: &dyn Store,
        codec: &RowCodec,
        row: &[Value],
        values: &[u8],
        ordinal: usize,
        key: &[u8],
        claims: &Claims,
        budget: &Budget,
    ) -> SonicResult<bool> {
        match &self.index {
            // An index over exactly these fields holds them for every row
            // that it points at, so its entries answer the question without
            // reading a row that cannot agree.
            Some(index) => {
                let end = prefix_end(values);
                let mut start = values.to_vec();
                let mut read = 0usize;
                loop {
                    budget.check_deadline()?;
                    let batch = store.scan_batch(&start, end.as_deref(), 16)?;
                    for (entry, _) in &batch.entries {
                        read += 1;
                        if read > MAX_SCAN_ROWS {
                            return Err(self.exhausted(codec));
                        }
                        let other = codec.row_key_of_entry(index, entry)?;
                        if other.as_slice() == key || claims.left(ordinal, values, &other) {
                            continue;
                        }
                        let Some(value) = store.get(&other)? else {
                            continue;
                        };
                        let holder = codec.decode_stored(store, &other, &value, None)?;
                        // A stale entry is not a holder.
                        if self.agrees(&holder, row) {
                            return Ok(true);
                        }
                    }
                    match batch.resume {
                        Some(next) => start = next,
                        None => return Ok(false),
                    }
                }
            }
            None => {
                let prefix = codec.row_prefix();
                let end = prefix_end(&prefix);
                let mut needed = vec![false; codec.fields.len()];
                for &position in &self.positions {
                    needed[position] = true;
                }
                let mut start = prefix;
                let mut read = 0usize;
                loop {
                    budget.check_deadline()?;
                    let batch = store.scan_batch(&start, end.as_deref(), 256)?;
                    for (other, value) in &batch.entries {
                        read += 1;
                        if read > MAX_SCAN_ROWS {
                            return Err(self.exhausted(codec));
                        }
                        if other.as_slice() == key || claims.left(ordinal, values, other) {
                            continue;
                        }
                        let candidate = codec.decode_stored(store, other, value, Some(&needed))?;
                        if self.agrees(&candidate, row) {
                            return Ok(true);
                        }
                    }
                    match batch.resume {
                        Some(next) => start = next,
                        None => return Ok(false),
                    }
                }
            }
        }
    }

    /// The conflict that a row of `codec`'s collection reports, with the
    /// values that it holds in the fields of the constraint.
    fn conflict(&self, codec: &RowCodec, row: &[Value]) -> SonicError {
        let shown: Vec<String> = self
            .positions
            .iter()
            .map(|&position| {
                let field = codec
                    .collection
                    .field_by_id(codec.fields[position].0)
                    .expect("a live field");
                format!("{} {}", field.name, display(&row[position]))
            })
            .collect();
        QueryError::TypeError(format!(
            "the exclusion constraint `{}` of `{}` refuses a row that agrees with another row of \
             it on {}",
            self.name,
            codec.collection.name,
            shown.join(", ")
        ))
        .into()
    }

    /// The refusal of a check that read [`MAX_SCAN_ROWS`] rows without an
    /// answer.
    fn exhausted(&self, codec: &RowCodec) -> SonicError {
        QueryError::ResourceBudgetExceeded(format!(
            "the exclusion constraint `{}` of `{}` was checked against {MAX_SCAN_ROWS} rows \
             without finding whether one of them agrees with the row; give the constraint an \
             index over the fields that it spans",
            self.name, codec.collection.name
        ))
        .into()
    }
}

/// Resolve every exclusion constraint of the collection that `codec`
/// addresses.
pub fn constraints_of(codec: &RowCodec) -> SonicResult<Vec<Exclusion>> {
    codec
        .collection
        .exclusion_constraints
        .iter()
        .map(|schema| Exclusion::resolve(schema, codec))
        .collect()
}

/// Check that `row`, which the statement writes under `key`, does not agree
/// with another row on the fields of any exclusion constraint of its
/// collection, and claim its values for it.
///
/// The rows that the statement leaves alone are read from the store, and the
/// rows that it writes are read from `claims`; the row itself is not a
/// conflict with itself, and a row that the statement moves away from a value
/// is not a conflict for the row that takes it.
pub fn check_row(
    store: &dyn Store,
    codec: &RowCodec,
    constraints: &[Exclusion],
    row: &[Value],
    key: &[u8],
    claims: &mut Claims,
    budget: &Budget,
) -> SonicResult<()> {
    for (ordinal, constraint) in constraints.iter().enumerate() {
        budget.check_deadline()?;
        let Some(values) = constraint.key(codec, row)? else {
            // A null promises nothing, so the row is free.
            continue;
        };
        if let Some(holder) = claims.took.get(&(ordinal, values.clone()))
            && holder.as_slice() != key
        {
            return Err(constraint.conflict(codec, row));
        }
        if constraint.held_elsewhere(store, codec, row, &values, ordinal, key, claims, budget)? {
            return Err(constraint.conflict(codec, row));
        }
        claims.took.insert((ordinal, values), key.to_vec());
    }
    Ok(())
}
