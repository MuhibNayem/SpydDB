//! Foreign keys, resolved against the catalog and enforced against the store.
//!
//! A foreign key promises two things. A child row holds the values of a parent
//! row that exists, or holds a null and promises nothing; and a parent row
//! that a child row names keeps those values until the child row is gone. The
//! catalog holds the promise, and this module is what keeps it: [`ForeignKey`]
//! resolves a constraint into the key of the parent that it names, and the
//! checks below answer the two questions that the write path asks.
//!
//! The parent side of an insert is a lookup. The primary key of a collection
//! is the key that its rows are stored under, so the values of a constraint
//! compose the key of the row that must exist, and the store answers whether
//! it does in one read. A unique index answers the same question with one
//! scan of the entries that share the values.
//!
//! The child side of a delete asks the question the other way: which rows of
//! the child hold the values of the parent row. When the child has an index
//! over the fields of the constraint, its entries answer directly; otherwise
//! the rows of the child are scanned, in batches, until a row that names the
//! parent appears. That scan is the price of deleting a parent row from a
//! child that no index of it covers, and it reads nothing but the fields of
//! the constraint. A scan that reaches [`MAX_SCAN_ROWS`] rows without a match
//! refuses the statement rather than let an incomplete check pass for a
//! complete one.

use std::sync::Arc;

use sonic_core::error::QueryError;
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use crate::catalog::{Catalog, CollectionSchema, ForeignKeySchema, IndexSchema, prefix_end};
use crate::encryption::Keyring;
use crate::exec::{Budget, Row, RowCodec};
use crate::store::Store;
use crate::types::display;

/// Rows that one child-side check reads before it refuses the statement.
pub const MAX_SCAN_ROWS: usize = 1 << 20;

/// How the values of a constraint reach the row of a parent.
enum Lookup {
    /// The primary key of the parent: the values compose its row key.
    Key,
    /// A unique index of the parent: the values compose the prefix of its
    /// entries.
    Index(IndexSchema),
    /// Neither, because the index that the constraint named was dropped. The
    /// rows of the parent are read instead, which is exact but slow.
    Scan,
}

/// A foreign key of a collection, resolved against the catalog.
pub struct ForeignKey {
    /// The name of the constraint.
    pub name: String,
    /// The fields of the child that hold the values, in the order of the key
    /// of the parent.
    pub fields: Vec<u16>,
    /// The fields of the parent that the values name, in the order of its key.
    pub parent_fields: Vec<u16>,
    /// The parent collection, and the codec that addresses its rows.
    parent: Arc<CollectionSchema>,
    codec: RowCodec,
    lookup: Lookup,
}

impl ForeignKey {
    /// Resolve `constraint` of `child` against `catalog`.
    ///
    /// The catalog checked the constraint when it was defined; a parent that
    /// is missing here means that the catalog and the constraint disagree,
    /// which is corruption rather than a statement that a client can fix.
    pub fn resolve(
        catalog: &Catalog,
        child: &CollectionSchema,
        constraint: &ForeignKeySchema,
    ) -> SonicResult<ForeignKey> {
        let parent = catalog.collection_str(&constraint.parent).ok_or_else(|| {
            SonicError::Corruption(format!(
                "the foreign key `{}` of `{}` names the collection `{}`, which does not exist",
                constraint.name, child.name, constraint.parent
            ))
        })?;
        let lookup = if constraint.parent_fields == parent.primary_key {
            Lookup::Key
        } else {
            match parent.indexes.iter().find(|index| {
                index.unique
                    && index.fields.len() == constraint.parent_fields.len()
                    && same_fields(&index.fields, &constraint.parent_fields)
            }) {
                Some(index) => Lookup::Index(index.clone()),
                None => Lookup::Scan,
            }
        };
        Ok(ForeignKey {
            name: constraint.name.clone(),
            fields: constraint.fields.clone(),
            parent_fields: constraint.parent_fields.clone(),
            codec: RowCodec::new(Arc::clone(parent)),
            parent: Arc::clone(parent),
            lookup,
        })
    }

    /// Attach the keyring and the tenant of the statement to the codec of the
    /// parent.
    pub fn with_context(
        mut self,
        keyring: Option<Arc<Keyring>>,
        tenant: Option<u64>,
    ) -> ForeignKey {
        self.codec = self.codec.with_keyring(keyring).with_tenant(tenant);
        self
    }

    /// The values that `row` of the child gives the constraint, or `None`
    /// when one of them is null, which promises nothing.
    fn values(&self, child: &RowCodec, row: &Row) -> Option<Vec<Value>> {
        let mut values = Vec::with_capacity(self.fields.len());
        for &id in &self.fields {
            let value = row[child.position(id)].clone();
            if matches!(value, Value::Null) {
                return None;
            }
            values.push(value);
        }
        Some(values)
    }

    /// Whether the parent holds a row with `values`.
    fn holds(&self, store: &dyn Store, values: &[Value]) -> SonicResult<bool> {
        let positions: Vec<usize> = match &self.lookup {
            Lookup::Index(index) => index.fields.clone(),
            Lookup::Key | Lookup::Scan => self.parent_fields.clone(),
        }
        .into_iter()
        .map(|id| self.codec.position(id))
        .collect();
        match &self.lookup {
            Lookup::Key => {
                let mut row: Row = vec![Value::Null; self.codec.fields.len()];
                for (value, position) in values.iter().zip(&positions) {
                    row[*position] = value.clone();
                }
                let key = self.codec.row_key(&row)?;
                Ok(store.get(&key)?.is_some())
            }
            Lookup::Index(index) => {
                let mut row: Row = vec![Value::Null; self.codec.fields.len()];
                for (value, position) in values.iter().zip(&positions) {
                    row[*position] = value.clone();
                }
                let prefix = self.codec.index_values_prefix(index, &row)?;
                let end = prefix_end(&prefix);
                let mut start = prefix;
                loop {
                    let batch = store.scan_batch(&start, end.as_deref(), 16)?;
                    for (entry, _) in &batch.entries {
                        let key = self.codec.row_key_of_entry(index, entry)?;
                        let Some(value) = store.get(&key)? else {
                            continue;
                        };
                        let holder = self.codec.decode_stored(store, &key, &value, None)?;
                        // A stale entry is not a holder.
                        if self.codec.index_key(index, &holder)? == *entry {
                            return Ok(true);
                        }
                    }
                    match batch.resume {
                        Some(next) => start = next,
                        None => return Ok(false),
                    }
                }
            }
            Lookup::Scan => {
                let prefix = self.codec.row_prefix();
                let end = prefix_end(&prefix);
                let mut needed = vec![false; self.codec.fields.len()];
                for &id in &self.parent_fields {
                    needed[self.codec.position(id)] = true;
                }
                let mut start = prefix;
                let mut read = 0usize;
                loop {
                    let batch = store.scan_batch(&start, end.as_deref(), 256)?;
                    for (key, value) in &batch.entries {
                        read += 1;
                        if read > MAX_SCAN_ROWS {
                            return Err(SonicError::Corruption(format!(
                                "the foreign key `{}` of `{}` names a key of `{}` that no index \
                                 of it holds, and more than {MAX_SCAN_ROWS} rows had to be read \
                                 to check it",
                                self.name, self.parent.name, self.parent.name
                            )));
                        }
                        let candidate =
                            self.codec.decode_stored(store, key, value, Some(&needed))?;
                        if values
                            .iter()
                            .zip(&positions)
                            .all(|(value, position)| candidate[*position] == *value)
                        {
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
}

/// Resolve every foreign key of `collection`, with the keyring and the tenant
/// of the statement.
pub fn constraints_of(
    catalog: &Catalog,
    collection: &CollectionSchema,
    keyring: Option<Arc<Keyring>>,
    tenant: Option<u64>,
) -> SonicResult<Vec<ForeignKey>> {
    let mut resolved = Vec::with_capacity(collection.foreign_keys.len());
    for constraint in &collection.foreign_keys {
        resolved.push(
            ForeignKey::resolve(catalog, collection, constraint)?
                .with_context(keyring.clone(), tenant),
        );
    }
    Ok(resolved)
}

/// Check that `row`, which `child` describes, names a parent row for every one
/// of its constraints.
pub fn check_row(
    store: &dyn Store,
    child: &RowCodec,
    constraints: &[ForeignKey],
    row: &Row,
) -> SonicResult<()> {
    for constraint in constraints {
        let Some(values) = constraint.values(child, row) else {
            // A null promises nothing. The field is either nullable, in which
            // case the row means "no parent", or the write refused the null
            // before the row reached this point.
            continue;
        };
        if constraint.holds(store, &values)? {
            continue;
        }
        let shown: Vec<String> = constraint
            .fields
            .iter()
            .zip(&values)
            .map(|(id, value)| {
                let field = child.collection.field_by_id(*id).expect("a live field");
                format!("{} {}", field.name, display(value))
            })
            .collect();
        return Err(QueryError::TypeError(format!(
            "the foreign key `{}` of `{}` names no row of `{}` with {}",
            constraint.name,
            child.collection.name,
            constraint.parent.name,
            shown.join(", ")
        ))
        .into());
    }
    Ok(())
}

/// Whether a row of `child` holds `values` in the fields of `constraint`,
/// where `values` are the values that a parent row gives its key.
///
/// The rows of the child are read in batches until one names the parent, so
/// the check stops as soon as it can answer. The budget of the statement
/// applies: a cancelled or timed out statement stops here too.
pub fn references(
    store: &dyn Store,
    child: &Arc<CollectionSchema>,
    constraint: &ForeignKeySchema,
    codec: &RowCodec,
    values: &[Value],
    budget: &Budget,
) -> SonicResult<bool> {
    // An index over the fields of the constraint answers the question with a
    // scan of the entries that share the values: those entries hold every
    // field of the index, so the rows behind them are the rows that can name
    // the parent.
    if let Some(index) = child.indexes.iter().find(|index| {
        index.fields.len() == constraint.fields.len()
            && same_fields(&index.fields, &constraint.fields)
    }) {
        let mut row: Row = vec![Value::Null; codec.fields.len()];
        for (value, id) in values.iter().zip(&constraint.fields) {
            row[codec.position(*id)] = value.clone();
        }
        let prefix = codec.index_values_prefix(index, &row)?;
        let end = prefix_end(&prefix);
        let mut start = prefix;
        loop {
            budget.check_deadline()?;
            let batch = store.scan_batch(&start, end.as_deref(), 64)?;
            for (entry, _) in &batch.entries {
                let key = codec.row_key_of_entry(index, entry)?;
                let Some(value) = store.get(&key)? else {
                    continue;
                };
                let holder = codec.decode_stored(store, &key, &value, None)?;
                if names(codec, constraint, &holder, values) {
                    return Ok(true);
                }
            }
            match batch.resume {
                Some(next) => start = next,
                None => return Ok(false),
            }
        }
    }

    let prefix = codec.row_prefix();
    let end = prefix_end(&prefix);
    let mut needed = vec![false; codec.fields.len()];
    for &id in &constraint.fields {
        needed[codec.position(id)] = true;
    }
    let mut start = prefix;
    let mut read = 0usize;
    loop {
        budget.check_deadline()?;
        let batch = store.scan_batch(&start, end.as_deref(), 256)?;
        for (key, value) in &batch.entries {
            read += 1;
            if read > MAX_SCAN_ROWS {
                return Err(QueryError::ResourceBudgetExceeded(format!(
                    "the foreign key `{}` of `{}` was checked against {MAX_SCAN_ROWS} rows \
                     without finding whether one of them names `{}`; give the constraint an \
                     index over the fields that it spans",
                    constraint.name, child.name, constraint.parent
                ))
                .into());
            }
            let candidate = codec.decode_stored(store, key, value, Some(&needed))?;
            if names(codec, constraint, &candidate, values) {
                return Ok(true);
            }
        }
        match batch.resume {
            Some(next) => start = next,
            None => return Ok(false),
        }
    }
}

/// Whether `row` of the child holds `values` in the fields of `constraint`.
fn names(codec: &RowCodec, constraint: &ForeignKeySchema, row: &Row, values: &[Value]) -> bool {
    constraint
        .fields
        .iter()
        .zip(values)
        .all(|(id, value)| row[codec.position(*id)] == *value)
}

/// Whether two lists name the same fields, in any order.
fn same_fields(left: &[u16], right: &[u16]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut left = left.to_vec();
    let mut right = right.to_vec();
    left.sort_unstable();
    right.sort_unstable();
    left == right
}
