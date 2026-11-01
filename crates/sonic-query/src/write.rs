//! Writes: insert, upsert, update, and delete.
//!
//! A write runs while it holds the lock of its collection, so no other
//! write of the collection runs beside it, and it works in two steps. First
//! it computes every row that it writes and checks every one of them: types,
//! nulls, sizes, the primary key, and the unique indexes, against the store
//! as the write will leave it. Only then does it write, so a write that is
//! refused leaves nothing behind. An update or a delete reads every row that
//! it changes before it changes the first one, so a row that the write moves
//! ahead of a running scan is never changed twice.
//!
//! The entries of a row reach the store in an order that keeps every state
//! in between readable: a new index entry before its row, and a row before
//! the index entries that it no longer has. A write is one record of the log,
//! so it is atomic: a crash keeps either every row of it or none. A write
//! whose rows do not fit in one record is refused rather than split, because
//! the batches of a split write are durable one after the other, and a
//! failure in a later one would leave the earlier ones applied while the
//! statement reported a failure.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use sonic_core::error::QueryError;
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};
use sonic_storage::{BatchOperation, MAX_BATCH_PAYLOAD, MAX_ENTRY_PAYLOAD, MAX_KEY_SIZE};

use crate::analyzer::{
    Delete, Insert, Returning, RowSource, Update, analyze_policy_expression, default_expression,
};
use crate::catalog::{Catalog, CollectionSchema, IndexSchema, prefix_end, sequence_key};
use crate::columnar;
use crate::exec::{Row, RowCodec, Runtime, collect};
use crate::expr::Expr;
use crate::security::Session;
use crate::store::Store;
use crate::types::{Number, coerce, display};

/// Identifiers that an auto-increment field reserves at once. A restart
/// skips what a reservation did not use, so identifiers may have gaps, but
/// one is never handed out twice.
const SEQUENCE_BLOCK: u64 = 1_024;

/// The auto-increment counter of a collection.
#[derive(Debug, Clone, Copy, Default)]
pub struct Sequence {
    /// The next identifier to hand out.
    pub next: u64,
    /// The highest identifier that the store has reserved.
    pub reserved: u64,
}

impl Sequence {
    /// Read the counter of `collection` from the store.
    pub fn load(engine: &dyn Store, collection: u32) -> SonicResult<Sequence> {
        Ok(match engine.get(&sequence_key(collection))? {
            Some(bytes) => {
                let reserved = u64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| {
                    SonicError::Corruption("an auto-increment counter is damaged".to_owned())
                })?);
                Sequence {
                    next: reserved.saturating_add(1),
                    reserved,
                }
            }
            None => Sequence {
                next: 1,
                reserved: 0,
            },
        })
    }

    fn observe(&mut self, id: u64) {
        if id >= self.next {
            self.next = id.saturating_add(1);
        }
    }
}

/// What a write did.
pub struct Written {
    pub affected: u64,
    /// The rows that `returning` asked for.
    pub returned: Option<Vec<Row>>,
}

/// Everything that a write needs.
pub struct Writer<'a> {
    pub runtime: &'a Runtime<'a>,
    pub catalog: &'a Catalog,
    pub session: Option<&'a Session>,
    /// The counter of the collection, which the write advances when it
    /// succeeds.
    pub sequence: &'a mut Sequence,
    /// Most rows that one write may change.
    pub max_rows: usize,
    /// Whether the rows to change may be found through an index.
    pub access_paths: bool,
    /// The last columnar segment identifier that this statement allocated.
    pub(crate) segment: Option<(u32, u64)>,
}

fn refuse(message: impl Into<String>) -> SonicError {
    QueryError::TypeError(message.into()).into()
}

/// The planned writes of one row, which reach the store together.
type RowWrites = Vec<BatchOperation>;

/// The state of the store as the write will leave it, for the checks of
/// uniqueness.
struct Claims {
    /// Row keys and index entries that the write removes.
    released: HashSet<Vec<u8>>,
    /// The row keys that the write stores, and for every unique index the
    /// values it stores, with the row that holds them.
    rows: HashSet<Vec<u8>>,
    unique: HashMap<(u16, Vec<u8>), Vec<u8>>,
}

impl<'a> Writer<'a> {
    fn engine(&self) -> &'a dyn Store {
        self.runtime.engine
    }

    /// Register the tenant namespace in the same atomic batch as its first
    /// write, so admin scans and index builds can enumerate it.
    fn tenant_head(&self) -> SonicResult<Vec<BatchOperation>> {
        match self.runtime.tenant {
            Some(tenant) => Ok(vec![BatchOperation::Put {
                key: crate::catalog::tenant_registry_key(tenant),
                value: Vec::new(),
            }]),
            None => Ok(Vec::new()),
        }
    }

    // ------------------------------------------------------------ insert

    pub fn insert(&mut self, insert: &Insert) -> SonicResult<Written> {
        let collection = &insert.collection;
        let codec = RowCodec::new(Arc::clone(collection))
            .with_keyring(self.runtime.keyring.clone())
            .with_tenant(self.runtime.tenant)
            .with_tenant(self.runtime.tenant);
        if insert.rows.len() > self.max_rows {
            return Err(self.too_many(insert.rows.len()));
        }
        let defaults = self.defaults(collection)?;
        let mut sequence = *self.sequence;
        let increment = collection
            .live_fields()
            .position(|field| field.auto_increment);

        let mut claims = Claims {
            released: HashSet::new(),
            rows: HashSet::new(),
            unique: HashMap::new(),
        };
        let mut writes: Vec<RowWrites> = Vec::with_capacity(insert.rows.len());
        let mut written: Vec<Row> = Vec::with_capacity(insert.rows.len());
        let mut fresh: Vec<(usize, Vec<u8>, Row)> = Vec::new();

        for (row, provided) in self.input_rows(&codec, &insert.rows)? {
            self.runtime.budget.check_deadline()?;
            let mut row = row;

            // An upsert first looks for the row that holds its key.
            if let Some(key) = &insert.upsert
                && let Some(existing) = self.find(&codec, key, &row, &provided)?
            {
                let mut merged = existing.clone();
                for (position, given) in provided.iter().enumerate() {
                    if *given {
                        merged[position] = row[position].clone();
                    }
                }
                let merged = self.finish(&codec, merged)?;
                self.check_row(collection, &merged)?;
                if let Some(position) = increment {
                    observe(&mut sequence, &merged[position]);
                }
                writes.push(self.changed(&codec, &existing, &merged, &mut claims)?);
                written.push(merged);
                continue;
            }

            for (position, given) in provided.iter().enumerate() {
                if !*given && let Some(default) = &defaults[position] {
                    row[position] = default.eval(&[], &self.runtime.context)?;
                }
            }
            if let Some(position) = increment {
                if let Value::Null = row[position] {
                    let id = sequence.next;
                    sequence.next = id
                        .checked_add(1)
                        .ok_or_else(|| refuse("the auto-increment counter is exhausted"))?;
                    row[position] =
                        coerce(&Value::U64(id), &codec.fields[position].1).map_err(|_| {
                            refuse(format!(
                                "`{}` has run out of identifiers of its type {}",
                                collection
                                    .field_by_id(codec.fields[position].0)
                                    .expect("a field")
                                    .name,
                                codec.fields[position].1
                            ))
                        })?;
                } else {
                    observe(&mut sequence, &row[position]);
                }
            }
            let row = self.finish(&codec, row)?;
            self.check_row(collection, &row)?;
            if codec.is_columnar() {
                let slot = writes.len();
                let (key, index_writes) = self.inserted_indexes(&codec, &row, &mut claims)?;
                fresh.push((slot, key, row.clone()));
                writes.push(index_writes);
            } else {
                writes.push(self.inserted(&codec, &row, &mut claims)?);
            }
            written.push(row);
        }

        // The rows that the statement returns are computed before the write
        // reaches the store. A returning expression that fails at run time
        // therefore reports the error while the write has not happened yet,
        // instead of leaving rows behind that the caller was told failed.
        let returned = self.returning(insert.returning.as_ref(), &written)?;

        let mut head = Vec::new();
        if increment.is_some() && sequence.next.saturating_sub(1) > sequence.reserved {
            let reserved = (sequence.next - 1).saturating_add(SEQUENCE_BLOCK - 1);
            head.push(BatchOperation::Put {
                key: sequence_key(collection.id),
                value: reserved.to_le_bytes().to_vec(),
            });
            sequence.reserved = reserved;
        }
        let mut start = 0;
        while start < fresh.len() {
            let mut end = fresh.len();
            let value = loop {
                let rows: Vec<Row> = fresh[start..end]
                    .iter()
                    .map(|(_, _, row)| row.clone())
                    .collect();
                match columnar::encode(&codec.columnar_layout(), &rows) {
                    Ok(value) => break value,
                    Err(error) if columnar::segment_too_large(&error) && end - start > 1 => {
                        end = start + (end - start) / 2;
                    }
                    Err(error) => return Err(error),
                }
            };
            let segment = self.next_segment(collection.id)?;
            let key = columnar::segment_key(codec.tenant(), collection.id, segment);
            check_entry(
                &key,
                &value,
                &format!("a columnar segment of `{}`", collection.name),
            )?;
            head.push(BatchOperation::Put { key, value });
            for (ordinal, (slot, key, _)) in fresh[start..end].iter().enumerate() {
                let pointer = columnar::encode_pointer(columnar::Pointer {
                    segment,
                    ordinal: ordinal as u32,
                });
                check_entry(key, &pointer, &format!("a row of `{}`", collection.name))?;
                writes[*slot].push(BatchOperation::Put {
                    key: key.clone(),
                    value: pointer,
                });
            }
            start = end;
        }
        head.extend(self.tenant_head()?);
        if let Some(usage) = self.tenant_usage(&codec, &head, &writes)? {
            head.push(usage);
        }
        head.extend(self.segment_head()?);
        write(self.engine(), head, writes)?;
        *self.sequence = sequence;

        Ok(Written {
            affected: written.len() as u64,
            returned,
        })
    }

    /// The row that already holds the key of an upsert.
    fn find(
        &self,
        codec: &RowCodec,
        key: &[usize],
        row: &[Value],
        provided: &[bool],
    ) -> SonicResult<Option<Row>> {
        for &position in key {
            if !provided[position] {
                let name = &codec
                    .collection
                    .field_by_id(codec.fields[position].0)
                    .expect("a field")
                    .name;
                return Err(refuse(format!(
                    "the upsert finds its row by `{name}`, which the row leaves out"
                )));
            }
        }
        let mut row: Row = row.to_vec();
        for &position in key {
            row[position] = coerce(&row[position], &codec.fields[position].1)?;
        }
        let mut primary: Vec<usize> = codec.key.clone();
        primary.sort_unstable();
        let mut wanted = key.to_vec();
        wanted.sort_unstable();
        if primary == wanted {
            let key = codec.row_key(&row)?;
            return match self.engine().get(&key)? {
                Some(value) => Ok(Some(codec.decode_stored(
                    self.engine(),
                    &key,
                    &value,
                    None,
                )?)),
                None => Ok(None),
            };
        }
        let ids: Vec<u16> = wanted
            .iter()
            .map(|&position| codec.fields[position].0)
            .collect();
        let index = codec
            .collection
            .indexes
            .iter()
            .find(|index| {
                let mut fields = index.fields.clone();
                fields.sort_unstable();
                index.unique && fields == ids
            })
            .expect("the analyzer found the unique index");
        self.holder(codec, index, &row, None)
    }

    /// The rows of an insert, each with the fields that it gives.
    fn input_rows(
        &self,
        codec: &RowCodec,
        sources: &[RowSource],
    ) -> SonicResult<Vec<(Row, Vec<bool>)>> {
        let mut rows = Vec::with_capacity(sources.len());
        for source in sources {
            match source {
                RowSource::Fields(values) => {
                    let mut row = Vec::with_capacity(values.len());
                    for value in values {
                        row.push(match value {
                            Some(expr) => expr.eval(&[], &self.runtime.context)?,
                            None => Value::Null,
                        });
                    }
                    rows.push((row, values.iter().map(Option::is_some).collect()));
                }
                RowSource::Parameter(index) => {
                    let value = self
                        .runtime
                        .context
                        .parameters
                        .get(*index)
                        .cloned()
                        .unwrap_or(Value::Null);
                    let documents = match value {
                        Value::Json(serde_json::Value::Array(items)) => items,
                        Value::Json(document @ serde_json::Value::Object(_)) => vec![document],
                        _ => {
                            return Err(refuse(format!(
                                "parameter ${} is bound to rows: a document {{\"field\": value}}, or an array of them",
                                index + 1
                            )));
                        }
                    };
                    for document in documents {
                        let serde_json::Value::Object(entries) = document else {
                            return Err(refuse("a row is a document of fields and values"));
                        };
                        let mut row = vec![Value::Null; codec.fields.len()];
                        let mut provided = vec![false; codec.fields.len()];
                        for (name, value) in entries {
                            let field = codec.collection.field(&name).ok_or_else(|| {
                                refuse(format!("`{}` has no field `{name}`", codec.collection.name))
                            })?;
                            let position = codec.position(field.id);
                            row[position] = from_json(value);
                            provided[position] = true;
                        }
                        rows.push((row, provided));
                    }
                }
            }
            if rows.len() > self.max_rows {
                return Err(self.too_many(rows.len()));
            }
        }
        Ok(rows)
    }

    // ------------------------------------------------------------ update

    pub fn update(&mut self, update: &Update) -> SonicResult<Written> {
        let codec = RowCodec::new(Arc::clone(&update.collection))
            .with_keyring(self.runtime.keyring.clone())
            .with_tenant(self.runtime.tenant)
            .with_tenant(self.runtime.tenant);
        let plan = self.plan(update.target.clone());
        let targets =
            collect(&plan, self.runtime, self.max_rows).map_err(|error| self.limit_error(error))?;
        let increment = update
            .collection
            .live_fields()
            .position(|field| field.auto_increment);
        let mut sequence = *self.sequence;

        let mut changed = Vec::with_capacity(targets.len());
        for old in &targets {
            self.runtime.budget.check_deadline()?;
            let mut new = old.clone();
            for (position, expr) in &update.assignments {
                new[*position] = expr.eval(old, &self.runtime.context)?;
            }
            let new = self.finish(&codec, new)?;
            self.check_row(&update.collection, &new)?;
            if let Some(position) = increment {
                observe(&mut sequence, &new[position]);
            }
            changed.push(new);
        }

        // What the update removes is free for the rows that it writes.
        let mut claims = Claims {
            released: HashSet::new(),
            rows: HashSet::new(),
            unique: HashMap::new(),
        };
        for (old, new) in targets.iter().zip(&changed) {
            let (old_key, new_key) = (codec.row_key(old)?, codec.row_key(new)?);
            if old_key != new_key {
                claims.released.insert(old_key);
            }
            for index in &codec.collection.indexes {
                let (before, after) = (codec.index_key(index, old)?, codec.index_key(index, new)?);
                if before != after {
                    claims.released.insert(before);
                }
            }
        }
        let mut writes = Vec::with_capacity(targets.len());
        for (old, new) in targets.iter().zip(&changed) {
            writes.push(self.changed(&codec, old, new, &mut claims)?);
        }

        let returned = self.returning(update.returning.as_ref(), &changed)?;

        let mut head = Vec::new();
        if increment.is_some() && sequence.next.saturating_sub(1) > sequence.reserved {
            let reserved = (sequence.next - 1).saturating_add(SEQUENCE_BLOCK - 1);
            head.push(BatchOperation::Put {
                key: sequence_key(update.collection.id),
                value: reserved.to_le_bytes().to_vec(),
            });
            sequence.reserved = reserved;
        }
        head.extend(self.tenant_head()?);
        if let Some(usage) = self.tenant_usage(&codec, &head, &writes)? {
            head.push(usage);
        }
        head.extend(self.segment_head()?);
        write(self.engine(), head, writes)?;
        *self.sequence = sequence;
        Ok(Written {
            affected: changed.len() as u64,
            returned,
        })
    }

    // ------------------------------------------------------------ delete

    pub fn delete(&mut self, delete: &Delete) -> SonicResult<Written> {
        let codec = RowCodec::new(Arc::clone(&delete.collection))
            .with_keyring(self.runtime.keyring.clone())
            .with_tenant(self.runtime.tenant)
            .with_tenant(self.runtime.tenant);
        let plan = self.plan(delete.target.clone());
        let targets =
            collect(&plan, self.runtime, self.max_rows).map_err(|error| self.limit_error(error))?;
        let mut writes = Vec::with_capacity(targets.len());
        for row in &targets {
            // The row goes first, then the entries that pointed to it.
            let mut row_writes = vec![BatchOperation::Delete {
                key: codec.row_key(row)?,
            }];
            for index in &codec.collection.indexes {
                row_writes.push(BatchOperation::Delete {
                    key: codec.index_key(index, row)?,
                });
            }
            writes.push(row_writes);
        }
        let returned = self.returning(delete.returning.as_ref(), &targets)?;
        let mut head = self.tenant_head()?;
        if let Some(usage) = self.tenant_usage(&codec, &head, &writes)? {
            head.push(usage);
        }
        write(self.engine(), head, writes)?;
        Ok(Written {
            affected: targets.len() as u64,
            returned,
        })
    }

    fn plan(&self, target: crate::plan::Plan) -> crate::plan::Plan {
        let target = target.without_masks();
        if self.access_paths {
            target.optimize()
        } else {
            target.optimize_without_access_paths()
        }
    }

    // ------------------------------------------------------------ checks

    /// Check a row that is about to be written against its collection's row
    /// policies. Reading an existing row is not enough: an insert, an upsert,
    /// or an update can move a row out of the set that its policy allows.
    fn check_row(&self, collection: &CollectionSchema, row: &Row) -> SonicResult<()> {
        let Some(session) = self.session else {
            return Ok(());
        };
        if session.is_system() {
            return Ok(());
        }
        for policy in self.catalog.policies_for(&collection.name) {
            if let Some(text) = &policy.filter {
                let expression = analyze_policy_expression(
                    self.catalog,
                    collection,
                    &policy.name,
                    text,
                    session,
                )?;
                if !expression.holds(row, &self.runtime.context)? {
                    return Err(QueryError::PermissionDenied(format!(
                        "the row does not satisfy policy `{}` on `{}`",
                        policy.name, collection.name
                    ))
                    .into());
                }
            }
            if let Some(text) = &policy.deny {
                let expression = analyze_policy_expression(
                    self.catalog,
                    collection,
                    &policy.name,
                    text,
                    session,
                )?;
                if expression.holds(row, &self.runtime.context)? {
                    return Err(QueryError::PermissionDenied(format!(
                        "the row is denied by policy `{}` on `{}`",
                        policy.name, collection.name
                    ))
                    .into());
                }
            }
        }
        Ok(())
    }

    fn too_many(&self, rows: usize) -> SonicError {
        QueryError::ResourceBudgetExceeded(format!(
            "the write changes {rows} rows, more than the {} that one write may; split it with `take`",
            self.max_rows
        ))
        .into()
    }

    fn limit_error(&self, error: SonicError) -> SonicError {
        match error {
            SonicError::Query(QueryError::ResourceBudgetExceeded(_))
                if !error.to_string().contains("memory") =>
            {
                self.too_many(self.max_rows + 1)
            }
            other => other,
        }
    }

    /// The defaults of the live fields, analyzed once for the write.
    fn defaults(&self, collection: &CollectionSchema) -> SonicResult<Vec<Option<Expr>>> {
        collection
            .live_fields()
            .map(|field| match &field.default {
                Some(text) => default_expression(text, &field.data_type, self.catalog)
                    .map(Some)
                    .map_err(|error| {
                        refuse(format!(
                            "the default of `{}` cannot be computed: {error}",
                            field.name
                        ))
                    }),
                None => Ok(None),
            })
            .collect()
    }

    /// Convert every value to the type of its field and check the nulls.
    fn finish(&self, codec: &RowCodec, row: Row) -> SonicResult<Row> {
        let mut finished = Vec::with_capacity(row.len());
        for (position, value) in row.into_iter().enumerate() {
            let (id, data_type) = &codec.fields[position];
            let field = codec.collection.field_by_id(*id).expect("a live field");
            let value = coerce(&value, data_type)
                .map_err(|error| refuse(format!("`{}`: {}", field.name, plain(&error))))?;
            if matches!(value, Value::Null) && !field.nullable {
                return Err(refuse(format!("`{}` cannot be null", field.name)));
            }
            finished.push(value);
        }
        Ok(finished)
    }

    /// The row that holds the values of `row` in the unique `index`, other
    /// than the row stored under `own`.
    fn holder(
        &self,
        codec: &RowCodec,
        index: &IndexSchema,
        row: &[Value],
        own: Option<&[u8]>,
    ) -> SonicResult<Option<Row>> {
        let prefix = codec.index_values_prefix(index, row)?;
        let end = prefix_end(&prefix);
        let mut start = prefix;
        loop {
            let batch = self.engine().scan_batch(&start, end.as_deref(), 16)?;
            for (entry, _) in &batch.entries {
                let key = codec.row_key_of_entry(index, entry)?;
                if own == Some(key.as_slice()) {
                    continue;
                }
                let Some(value) = self.engine().get(&key)? else {
                    continue;
                };
                let holder = codec.decode_stored(self.engine(), &key, &value, None)?;
                // A stale entry is not a holder.
                if codec.index_key(index, &holder)? == *entry {
                    return Ok(Some(holder));
                }
            }
            match batch.resume {
                Some(next) => start = next,
                None => break,
            }
        }
        Ok(None)
    }

    /// Check that `row` may take its key and its unique values, and claim
    /// them for it.
    fn claim(
        &self,
        codec: &RowCodec,
        row: &[Value],
        key: &[u8],
        new_key: bool,
        claims: &mut Claims,
    ) -> SonicResult<()> {
        let collection = &codec.collection;
        if new_key {
            let taken = !claims.rows.insert(key.to_vec())
                || (!claims.released.contains(key) && self.engine().get(key)?.is_some());
            if taken {
                let shown: Vec<String> = codec
                    .key
                    .iter()
                    .map(|&position| {
                        format!(
                            "{} {}",
                            collection
                                .field_by_id(codec.fields[position].0)
                                .expect("a field")
                                .name,
                            display(&row[position])
                        )
                    })
                    .collect();
                return Err(refuse(format!(
                    "`{}` holds a row with {} already",
                    collection.name,
                    shown.join(", ")
                )));
            }
        }
        for index in collection.indexes.iter().filter(|index| index.unique) {
            if index
                .fields
                .iter()
                .any(|id| matches!(row[codec.position(*id)], Value::Null))
            {
                continue;
            }
            let values = codec.index_values_prefix(index, row)?;
            let claimed = claims.unique.insert((index.id, values), key.to_vec());
            let mut conflict = claimed.is_some_and(|holder| holder != key);
            if !conflict && let Some(holder) = self.holder(codec, index, row, Some(key))? {
                let entry = codec.index_key(index, &holder)?;
                conflict = !claims.released.contains(&entry);
            }
            if conflict {
                let shown: Vec<String> = index
                    .fields
                    .iter()
                    .map(|id| {
                        format!(
                            "{} {}",
                            collection.field_by_id(*id).expect("a field").name,
                            display(&row[codec.position(*id)])
                        )
                    })
                    .collect();
                return Err(refuse(format!(
                    "the unique index `{}` of `{}` holds {} already",
                    index.name,
                    collection.name,
                    shown.join(", ")
                )));
            }
        }
        Ok(())
    }

    /// The writes of a new row: its index entries, then the row.
    fn inserted(
        &self,
        codec: &RowCodec,
        row: &[Value],
        claims: &mut Claims,
    ) -> SonicResult<RowWrites> {
        let (key, mut writes) = self.inserted_indexes(codec, row, claims)?;
        let value = codec.row_value(row)?;
        check_entry(
            &key,
            &value,
            &format!("a row of `{}`", codec.collection.name),
        )?;
        writes.push(BatchOperation::Put { key, value });
        Ok(writes)
    }

    /// Claim a new row and build its index entries, leaving the row pointer
    /// to the caller so that a columnar insert can put all rows in one
    /// segment first.
    fn inserted_indexes(
        &self,
        codec: &RowCodec,
        row: &[Value],
        claims: &mut Claims,
    ) -> SonicResult<(Vec<u8>, RowWrites)> {
        let key = codec.row_key(row)?;
        self.claim(codec, row, &key, true, claims)?;
        let mut writes = Vec::with_capacity(codec.collection.indexes.len());
        for index in &codec.collection.indexes {
            let entry = codec.index_key(index, row)?;
            check_entry(&entry, &[], &format!("the index `{}`", index.name))?;
            writes.push(BatchOperation::Put {
                key: entry,
                value: Vec::new(),
            });
        }
        Ok((key, writes))
    }

    /// The writes that turn `old` into `new`: the new index entries, the
    /// row, and then the entries and the key that the row no longer has.
    fn changed(
        &mut self,
        codec: &RowCodec,
        old: &[Value],
        new: &[Value],
        claims: &mut Claims,
    ) -> SonicResult<RowWrites> {
        let (old_key, new_key) = (codec.row_key(old)?, codec.row_key(new)?);
        let moved = old_key != new_key;
        self.claim(codec, new, &new_key, moved, claims)?;
        let mut added = Vec::new();
        let mut removed = Vec::new();
        for index in &codec.collection.indexes {
            let (before, after) = (codec.index_key(index, old)?, codec.index_key(index, new)?);
            if before != after {
                check_entry(&after, &[], &format!("the index `{}`", index.name))?;
                added.push(BatchOperation::Put {
                    key: after,
                    value: Vec::new(),
                });
                removed.push(BatchOperation::Delete { key: before });
            }
        }
        let mut writes = added;
        if codec.is_columnar() {
            let segment = self.next_segment(codec.collection.id)?;
            let value = columnar::encode(&codec.columnar_layout(), &[new.to_vec()])?;
            let segment_key = columnar::segment_key(codec.tenant(), codec.collection.id, segment);
            check_entry(
                &segment_key,
                &value,
                &format!("a columnar segment of `{}`", codec.collection.name),
            )?;
            writes.push(BatchOperation::Put {
                key: segment_key,
                value,
            });
            let pointer = columnar::encode_pointer(columnar::Pointer {
                segment,
                ordinal: 0,
            });
            check_entry(
                &new_key,
                &pointer,
                &format!("a row of `{}`", codec.collection.name),
            )?;
            writes.push(BatchOperation::Put {
                key: new_key.clone(),
                value: pointer,
            });
        } else {
            let value = codec.row_value(new)?;
            check_entry(
                &new_key,
                &value,
                &format!("a row of `{}`", codec.collection.name),
            )?;
            writes.push(BatchOperation::Put {
                key: new_key.clone(),
                value,
            });
        }
        if moved {
            writes.push(BatchOperation::Delete { key: old_key });
        }
        writes.extend(removed);
        Ok(writes)
    }

    /// Allocate the next durable segment identifier for `collection`.
    ///
    /// The counter is a versioned data value, written in the same batch as
    /// the segment and its pointers. A crash therefore leaves a gap at most;
    /// it never reuses an identifier that a live segment already holds.
    fn next_segment(&mut self, collection: u32) -> SonicResult<u64> {
        if self.segment.map(|(id, _)| id) != Some(collection) {
            let current = match self
                .engine()
                .get(&columnar::counter_key(self.runtime.tenant, collection))?
            {
                Some(bytes) => columnar::decode_counter(&bytes)?,
                None => 0,
            };
            self.segment = Some((collection, current));
        }
        let (_, current) = self.segment.expect("the segment counter was set");
        let next = current.checked_add(1).ok_or_else(|| {
            SonicError::Internal("the columnar segment counter is exhausted".to_owned())
        })?;
        self.segment = Some((collection, next));
        Ok(next)
    }

    /// Enforce and update the tenant's stored bytes and rows.
    ///
    /// The usage key is written in the same atomic batch as the data, so a
    /// refused write leaves no usage change and a crash cannot separate the
    /// two. If a tenant predates quota accounting, the first write measures
    /// its existing keys before applying the delta.
    fn tenant_usage(
        &self,
        codec: &RowCodec,
        head: &[BatchOperation],
        writes: &[RowWrites],
    ) -> SonicResult<Option<BatchOperation>> {
        let Some(tenant) = self.runtime.tenant else {
            return Ok(None);
        };
        if self.runtime.tenant_max_bytes == 0 && self.runtime.tenant_max_rows == 0 {
            return Ok(None);
        }
        let usage_key = crate::catalog::tenant_usage_key(tenant);
        let (mut bytes, mut rows) = match self.engine().get(&usage_key)? {
            Some(raw) if raw.len() == 16 => (
                u64::from_le_bytes(raw[..8].try_into().expect("eight bytes")),
                u64::from_le_bytes(raw[8..].try_into().expect("eight bytes")),
            ),
            Some(_) => {
                return Err(SonicError::Corruption(
                    "a tenant usage record is damaged".to_owned(),
                ));
            }
            None => self.measure_tenant(tenant)?,
        };
        let puts: HashSet<&[u8]> = head
            .iter()
            .chain(writes.iter().flatten())
            .filter_map(|operation| match operation {
                BatchOperation::Put { key, .. } => Some(key.as_slice()),
                BatchOperation::Delete { .. } => None,
            })
            .collect();
        let mut delta_bytes: i128 = 0;
        let mut delta_rows: i128 = 0;
        for operation in head.iter().chain(writes.iter().flatten()) {
            let (key, value) = match operation {
                BatchOperation::Put { key, value } => (key, Some(value)),
                BatchOperation::Delete { key } => (key, None),
            };
            if key.first() != Some(&crate::catalog::DATA_NAMESPACE) {
                continue;
            }
            if key == &usage_key
                || key.starts_with(&crate::catalog::tenant_registry_prefix())
                || key.get(5) == Some(&crate::catalog::TENANT_COUNTER_MARKER)
            {
                continue;
            }
            if value.is_none() && puts.contains(key.as_slice()) {
                continue;
            }
            let old = self.engine().get(key)?;
            let old_size = old.as_ref().map_or(0, |old| key.len() + old.len());
            let is_row =
                key.starts_with(&codec.row_prefix()) && key.len() > codec.row_prefix().len();
            match value {
                Some(value) => {
                    delta_bytes += (key.len() + value.len()) as i128 - old_size as i128;
                    if is_row && old.is_none() {
                        delta_rows += 1;
                    }
                }
                None => {
                    delta_bytes -= old_size as i128;
                    if is_row && old.is_some() {
                        delta_rows -= 1;
                    }
                }
            }
        }
        let new_bytes = (i128::from(bytes) + delta_bytes).max(0);
        let new_rows = (i128::from(rows) + delta_rows).max(0);
        if self.runtime.tenant_max_bytes > 0
            && new_bytes > i128::from(self.runtime.tenant_max_bytes)
        {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "tenant {tenant} would store {new_bytes} bytes, past its {} byte quota",
                self.runtime.tenant_max_bytes
            ))
            .into());
        }
        if self.runtime.tenant_max_rows > 0 && new_rows > i128::from(self.runtime.tenant_max_rows) {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "tenant {tenant} would hold {new_rows} rows, past its {} row quota",
                self.runtime.tenant_max_rows
            ))
            .into());
        }
        bytes = new_bytes.min(i128::from(u64::MAX)) as u64;
        rows = new_rows.min(i128::from(u64::MAX)) as u64;
        let mut value = Vec::with_capacity(16);
        value.extend_from_slice(&bytes.to_le_bytes());
        value.extend_from_slice(&rows.to_le_bytes());
        Ok(Some(BatchOperation::Put {
            key: usage_key,
            value,
        }))
    }

    fn measure_tenant(&self, tenant: u64) -> SonicResult<(u64, u64)> {
        let start = vec![crate::catalog::DATA_NAMESPACE];
        let end = prefix_end(&start);
        let mut resume = None;
        let (mut bytes, mut rows) = (0u64, 0u64);
        loop {
            let batch = self.engine().scan_batch(
                resume.as_deref().unwrap_or(&start),
                end.as_deref(),
                512,
            )?;
            for (key, value) in batch.entries {
                if key.len() < 14 || key[..5] != [crate::catalog::DATA_NAMESPACE, 0, 0, 0, 0] {
                    continue;
                }
                let marker = key[5];
                if marker != crate::catalog::TENANT_ROW_MARKER
                    && marker != crate::catalog::TENANT_COLUMN_MARKER
                {
                    continue;
                }
                let key_tenant = u64::from_be_bytes(key[6..14].try_into().expect("eight bytes"));
                if key_tenant != tenant {
                    continue;
                }
                bytes = bytes.saturating_add((key.len() + value.len()) as u64);
                if marker == crate::catalog::TENANT_ROW_MARKER
                    && key.len() >= 20
                    && key[18..20] == [0, 0]
                {
                    rows = rows.saturating_add(1);
                }
            }
            match batch.resume {
                Some(next) => resume = Some(next),
                None => break,
            }
        }
        Ok((bytes, rows))
    }

    /// The write of the segment counter, if this statement allocated one.
    fn segment_head(&self) -> SonicResult<Vec<BatchOperation>> {
        match self.segment {
            Some((collection, current)) => Ok(vec![BatchOperation::Put {
                key: columnar::counter_key(self.runtime.tenant, collection),
                value: columnar::encode_counter(current),
            }]),
            None => Ok(Vec::new()),
        }
    }

    fn returning(
        &self,
        returning: Option<&Returning>,
        rows: &[Row],
    ) -> SonicResult<Option<Vec<Row>>> {
        let Some(returning) = returning else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let mut values = Vec::with_capacity(returning.expressions.len());
            for expr in &returning.expressions {
                values.push(expr.eval(row, &self.runtime.context)?);
            }
            out.push(values);
        }
        Ok(Some(out))
    }
}

/// The value that a JSON value of a bound row stands for; the field's type
/// takes it from there.
fn from_json(value: serde_json::Value) -> Value {
    match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(flag) => Value::Bool(flag),
        serde_json::Value::String(text) => Value::Text(Arc::from(text)),
        serde_json::Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                Value::I64(integer)
            } else if let Some(integer) = number.as_u64() {
                Value::U64(integer)
            } else {
                number.as_f64().map_or(Value::Null, Value::F64)
            }
        }
        other => Value::Json(other),
    }
}

fn observe(sequence: &mut Sequence, value: &Value) {
    if let Some(Number::Integer(id)) = Number::of(value)
        && let Ok(id) = u64::try_from(id)
    {
        sequence.observe(id);
    }
}

fn check_entry(key: &[u8], value: &[u8], what: &str) -> SonicResult<()> {
    if key.len() > MAX_KEY_SIZE {
        return Err(refuse(format!(
            "the key of {what} takes {} bytes, more than the {MAX_KEY_SIZE} that a key may",
            key.len()
        )));
    }
    if key.len() + value.len() > MAX_ENTRY_PAYLOAD {
        return Err(refuse(format!(
            "{what} takes {} bytes, more than the {MAX_ENTRY_PAYLOAD} that one row may",
            key.len() + value.len()
        )));
    }
    Ok(())
}

/// Write the planned rows as one write.
///
/// A key that one row leaves and another takes, as in `set { id: id + 1 }`,
/// is put by the second row and deleted by the first. The operations of a
/// batch apply in order, so the delete of a row that comes later would
/// remove the key that an earlier row just took; a delete of a key that the
/// write puts anywhere is therefore dropped.
///
/// The whole write is one record of the log, so it is atomic: a crash keeps
/// either every row of it or none. A write whose operations do not fit in
/// one record is refused rather than split, because the batches of a split
/// write are durable one after the other, and a failure in a later one would
/// leave the earlier ones applied while the statement reported a failure.
/// A statement that is too large is run as several statements, and each of
/// them is atomic.
fn write(engine: &dyn Store, head: Vec<BatchOperation>, rows: Vec<RowWrites>) -> SonicResult<()> {
    let taken: HashSet<Vec<u8>> = rows
        .iter()
        .flatten()
        .filter_map(|operation| match operation {
            BatchOperation::Put { key, .. } => Some(key.clone()),
            BatchOperation::Delete { .. } => None,
        })
        .collect();
    let rows: Vec<RowWrites> = rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .filter(|operation| match operation {
                    BatchOperation::Delete { key } => !taken.contains(key),
                    BatchOperation::Put { .. } => true,
                })
                .collect()
        })
        .collect();
    let size = |operations: &[BatchOperation]| {
        operations
            .iter()
            .map(BatchOperation::encoded_len)
            .sum::<usize>()
    };

    let limit = MAX_BATCH_PAYLOAD - 4;
    let total = size(&head) + rows.iter().map(|row| size(row)).sum::<usize>();
    if total > limit {
        return Err(refuse(format!(
            "the write holds {total} bytes, which exceeds the {limit} bytes that one write may \
             hold; run it as several statements, so that each of them is written whole"
        )));
    }

    let mut batch = head;
    for row in rows {
        batch.extend(row);
    }
    if !batch.is_empty() {
        engine.write_batch(&batch)?;
    }
    Ok(())
}

fn plain(error: &SonicError) -> String {
    match error {
        SonicError::Query(QueryError::TypeError(message)) => message.clone(),
        other => other.to_string(),
    }
}
