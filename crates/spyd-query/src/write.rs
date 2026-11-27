//! Writes: insert, upsert, update, delete, and merge.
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

use spyd_core::error::QueryError;
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};
use spyd_storage::{BatchOperation, MAX_BATCH_PAYLOAD, MAX_ENTRY_PAYLOAD, MAX_KEY_SIZE};

use crate::analyzer::{
    Delete, Insert, Merge, Returning, RowSource, Update, analyze_policy_expression,
    default_expression,
};
use crate::catalog::{Catalog, CollectionSchema, IndexSchema, prefix_end, sequence_key};
use crate::columnar;
use crate::database::ResultColumn;
use crate::exclusion::{Exclusion, check_row as check_exclusions, constraints_of as exclusions_of};
use crate::exec::{Row, RowCodec, Runtime, collect, open, row_size};
use crate::expr::Expr;
use crate::foreign::{ForeignKey, check_row as check_foreign_keys, constraints_of, references};
use crate::fulltext::{self, CorpusDelta};
use crate::geo;
use crate::security::Session;
use crate::store::Store;
use crate::types::{Number, coerce, display, group_key_with};
use crate::vector_index;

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
    pub fn load(engine: &dyn Store, collection: u32) -> SpydResult<Sequence> {
        Ok(match engine.get(&sequence_key(collection))? {
            Some(bytes) => {
                let reserved = u64::from_le_bytes(bytes.as_slice().try_into().map_err(|_| {
                    SpydError::Corruption("an auto-increment counter is damaged".to_owned())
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
    /// The columns of `returned`, when the write returns rows.
    pub columns: Option<Vec<ResultColumn>>,
    /// The rows that an insert wrote, in insertion order and in the field
    /// order of the collection. Empty for an update, a delete, or a merge.
    pub inserted: Vec<Row>,
    /// The rows that an update changed, as the old row and the new row, in
    /// update order. Empty for an insert, a delete, or a merge.
    pub updated: Vec<(Row, Row)>,
    /// The rows that a delete removed, in delete order. Empty for an insert,
    /// an update, or a merge.
    pub deleted: Vec<Row>,
}

/// How many rows a collection has added, and how many it has updated or
/// deleted, in the namespace of one tenant.
///
/// A materialized view that appends the rows its source adds reads these
/// counters to prove that the rows above its watermark are exactly the rows
/// that the source added since its build. The counters are kept only for a
/// collection that such a view reads; every other collection is written
/// without a counter, so a database that has no appending view never pays for
/// them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteCounters {
    /// The rows inserted, counted once when they were written.
    pub appends: u64,
    /// The rows updated or deleted, counted once when they were written.
    pub mutations: u64,
}

impl WriteCounters {
    /// The counters of the collection in `tenant`, or zero when it has not
    /// been written since the first appending view was created.
    pub fn read(
        engine: &dyn Store,
        tenant: Option<u64>,
        collection: u32,
    ) -> SpydResult<WriteCounters> {
        let key = crate::catalog::append_counter_key(tenant, collection);
        match engine.get(&key)? {
            Some(bytes) => WriteCounters::decode(&bytes),
            None => Ok(WriteCounters::default()),
        }
    }

    /// The value that stores these counters.
    pub fn encode(self) -> Vec<u8> {
        let mut value = Vec::with_capacity(16);
        value.extend_from_slice(&self.appends.to_be_bytes());
        value.extend_from_slice(&self.mutations.to_be_bytes());
        value
    }

    fn decode(value: &[u8]) -> SpydResult<WriteCounters> {
        if value.len() != 16 {
            return Err(SpydError::Corruption(
                "the write counters of a collection are damaged".to_owned(),
            ));
        }
        Ok(WriteCounters {
            appends: u64::from_be_bytes(value[..8].try_into().expect("eight bytes")),
            mutations: u64::from_be_bytes(value[8..].try_into().expect("eight bytes")),
        })
    }

    /// These counters after a write that added `appends` rows and updated or
    /// deleted `mutations` of them.
    fn advanced(self, appends: u64, mutations: u64) -> WriteCounters {
        WriteCounters {
            appends: self.appends.saturating_add(appends),
            mutations: self.mutations.saturating_add(mutations),
        }
    }
}

/// A row policy compiled once for one write statement.
///
/// Policy text lives in the catalog, so compiling it for every row would run
/// the lexer, the parser, and the analyzer once per row. The expressions are
/// immutable for the duration of the statement, so they are compiled once and
/// evaluated for every row.
struct CompiledPolicy {
    name: String,
    filter: Option<Expr>,
    deny: Option<Expr>,
}

/// The row-level `before` triggers of a write. They run on the computed rows
/// before constraints and the write, and a `new | set` trigger may change the
/// pending new row.
pub(crate) type BeforeRows<'a> = dyn FnMut(&mut [Row]) -> SpydResult<()> + 'a;

/// Everything that a write needs.
pub struct Writer<'a, 'b> {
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
    /// The segments this statement has superseded an ordinal in, by collection.
    ///
    /// A scan proves an ordinal live by walking every row key of the collection,
    /// which is 28.65 ms of a 34.52 ms count on 100 000 rows. That walk is only
    /// needed for the segments a write has touched, so this records them in the
    /// same atomic batch as the rows that advanced them.
    pub(crate) mutations: HashMap<u32, columnar::MutationStamp>,
    /// The change that the statement makes to the corpus of each full-text
    /// index of the collection it writes, by `(index_id, field_ordinal)`
    /// (`None` for single-field indexes, `Some(ord)` for multi-field indexes).
    pub(crate) corpus: HashMap<(u16, Option<u8>), CorpusDelta>,
    /// The nodes that the statement changes in the HNSW graphs of the
    /// collection. The graphs are read through the store of the statement,
    /// and every changed node reaches the store once, in the batch of the
    /// write, so a statement that inserts many rows does not write the same
    /// neighbor of the graph once per row.
    pub(crate) vectors: crate::hnsw::GraphUpdates<'a>,
    /// The row-level `before` triggers, which run on the rows that the write
    /// computed and before the write reaches the store.
    pub(crate) before: Option<&'b mut BeforeRows<'b>>,
}

fn refuse(message: impl Into<String>) -> SpydError {
    QueryError::TypeError(message.into()).into()
}

/// The planned writes of one row, which reach the store together.
type RowWrites = Vec<BatchOperation>;

/// The state of the store as the write will leave it, for the checks of
/// uniqueness and exclusion.
struct Claims {
    /// Row keys and index entries that the write removes.
    released: HashSet<Vec<u8>>,
    /// The row keys that the write stores, and for every unique index the
    /// values it stores, with the row that holds them.
    rows: HashSet<Vec<u8>>,
    unique: HashMap<(u16, Vec<u8>), Vec<u8>>,
    /// The values of the fields of the exclusion constraints that the write
    /// stores, and the values that it moves a row away from.
    excluded: crate::exclusion::Claims,
}

impl<'a, 'b> Writer<'a, 'b> {
    fn engine(&self) -> &'a dyn Store {
        self.runtime.engine
    }

    fn before_rows(&mut self, rows: &mut [Row]) -> SpydResult<()> {
        if let Some(before) = &mut self.before {
            before(rows)?;
        }
        Ok(())
    }

    /// Take the graph nodes that this statement changed, as operations of
    /// its batch.
    fn graph_operations(&mut self) -> SpydResult<Vec<BatchOperation>> {
        if self.vectors.is_empty() {
            return Ok(Vec::new());
        }
        std::mem::take(&mut self.vectors).operations()
    }

    /// Insert or replace the graph node of the exact entry `key`, whose
    /// value is `value`.
    fn vector_upsert(
        &mut self,
        codec: &RowCodec,
        index: &IndexSchema,
        key: &[u8],
        value: &[u8],
    ) -> SpydResult<()> {
        let prefix = vector_index::entries_prefix(codec, index);
        let primary = vector_index::entry_primary(key, &prefix)?.to_vec();
        let vector = vector_index::decode_vector(value)?;
        let engine = self.runtime.engine;
        self.vectors.upsert(engine, codec, index, &primary, &vector)
    }

    /// Tombstone the graph node of the exact entry `key`.
    fn vector_delete(
        &mut self,
        codec: &RowCodec,
        index: &IndexSchema,
        key: &[u8],
    ) -> SpydResult<()> {
        let prefix = vector_index::entries_prefix(codec, index);
        let primary = vector_index::entry_primary(key, &prefix)?.to_vec();
        let engine = self.runtime.engine;
        self.vectors.delete(engine, codec, index, &primary)
    }

    /// Count what the write did to its collection, when a materialized view
    /// appends the rows that the collection adds.
    ///
    /// The counter is one value for the collection and its tenant namespace.
    /// Every write of a collection holds the lock of that collection, so no
    /// two writes read and advance the counter at once, and the counter goes
    /// into the same atomic record as the rows: a write that fails leaves no
    /// count, and a crash cannot separate the two.
    fn counters_head(
        &self,
        collection: &CollectionSchema,
        appends: u64,
        mutations: u64,
    ) -> SpydResult<Option<BatchOperation>> {
        // A columnar collection records its counters even when no
        // materialized view tracks it, because a columnar scan reads them to
        // decide whether it may skip the visibility map. A counter that is
        // only kept for a view would make the scan pay for a full row walk on
        // a collection that has never seen an update or a delete.
        let tracked = self
            .catalog
            .tracks_append(self.runtime.tenant, collection.id)
            || collection.uses_segment_store();
        if (appends == 0 && mutations == 0) || !tracked {
            return Ok(None);
        }
        let current = WriteCounters::read(self.engine(), self.runtime.tenant, collection.id)?;
        Ok(Some(BatchOperation::Put {
            key: crate::catalog::append_counter_key(self.runtime.tenant, collection.id),
            value: current.advanced(appends, mutations).encode(),
        }))
    }

    /// Register the tenant namespace in the same atomic batch as its first
    /// write, so admin scans and index builds can enumerate it.
    fn tenant_head(&self) -> SpydResult<Vec<BatchOperation>> {
        match self.runtime.tenant {
            Some(tenant) => Ok(vec![BatchOperation::Put {
                key: crate::catalog::tenant_registry_key(tenant),
                value: Vec::new(),
            }]),
            None => Ok(Vec::new()),
        }
    }

    // ------------------------------------------------------------ insert

    pub fn insert(&mut self, insert: &Insert) -> SpydResult<Written> {
        let collection = &insert.collection;
        let codec = RowCodec::new(Arc::clone(collection))
            .with_keyring(self.runtime.keyring.clone())
            .with_tenant(self.runtime.tenant)
            .with_tenant(self.runtime.tenant);
        if insert.rows.len() > self.max_rows {
            return Err(self.too_many(insert.rows.len()));
        }
        let defaults = self.defaults(collection)?;
        let policies = self.compiled_policies(collection)?;
        let foreign = self.constraints(collection)?;
        let exclusions = exclusions_of(&codec)?;
        let mut sequence = *self.sequence;
        let increment = collection
            .live_fields()
            .position(|field| field.auto_increment);

        let mut claims = Claims {
            released: HashSet::new(),
            rows: HashSet::new(),
            unique: HashMap::new(),
            excluded: crate::exclusion::Claims::default(),
        };
        let mut pending: Vec<(Option<Row>, Row)> = Vec::with_capacity(insert.rows.len());
        let mut seen_rows: HashSet<Vec<u8>> = HashSet::new();
        let mut seen_unique: HashSet<(u16, Vec<u8>)> = HashSet::new();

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
                pending.push((Some(existing), merged));
                continue;
            }

            for (position, given) in provided.iter().enumerate() {
                if !*given && let Some(default) = &defaults[position] {
                    row[position] = default.eval(&[], &self.runtime.context)?;
                }
            }
            if let Some(position) = increment {
                self.increment(&codec, &mut row, position, &mut sequence)?;
            }
            if insert.if_not_exists {
                let key = codec.row_key(&row)?;
                if seen_rows.contains(&key) || self.engine().get(&key)?.is_some() {
                    continue;
                }
                let mut unique_values = Vec::new();
                let mut conflict = false;
                for index in collection.indexes.iter().filter(|index| index.unique) {
                    if index
                        .fields
                        .iter()
                        .any(|id| matches!(row[codec.position(*id)], Value::Null))
                    {
                        continue;
                    }
                    let values = codec.index_values_prefix(index, &row)?;
                    if seen_unique.contains(&(index.id, values.clone()))
                        || self.holder(&codec, index, &row, None)?.is_some()
                    {
                        conflict = true;
                        break;
                    }
                    unique_values.push((index.id, values));
                }
                if conflict {
                    continue;
                }
                seen_rows.insert(key);
                seen_unique.extend(unique_values);
            }
            pending.push((None, row));
        }

        if self.before.is_some() {
            let mut rows: Vec<Row> = pending.iter().map(|(_, row)| row.clone()).collect();
            self.before_rows(&mut rows)?;
            for ((_, row), final_row) in pending.iter_mut().zip(rows) {
                *row = final_row;
            }
        }

        let mut writes: Vec<RowWrites> = Vec::with_capacity(pending.len());
        let mut written: Vec<Row> = Vec::with_capacity(pending.len());
        let mut fresh: Vec<(usize, Vec<u8>, Row)> = Vec::new();
        let mut appended = 0u64;
        let mut replaced = 0u64;
        for (existing, row) in pending {
            let row = self.finish(&codec, row)?;
            self.check_row(collection, &policies, &row)?;
            check_foreign_keys(self.engine(), &codec, &foreign, &row)?;
            if let Some(position) = increment {
                observe(&mut sequence, &row[position]);
            }
            if let Some(existing) = existing {
                replaced = replaced.saturating_add(1);
                writes.push(self.changed(&codec, &existing, &row, &exclusions, &mut claims)?);
            } else if codec.is_columnar() {
                appended = appended.saturating_add(1);
                let slot = writes.len();
                let (key, index_writes) =
                    self.inserted_indexes(&codec, &row, &exclusions, &mut claims)?;
                fresh.push((slot, key, row.clone()));
                writes.push(index_writes);
            } else {
                appended = appended.saturating_add(1);
                writes.push(self.inserted(&codec, &row, &exclusions, &mut claims)?);
            }
            written.push(row);
        }

        // The rows that the statement returns are computed before the write
        // reaches the store. A returning expression that fails at run time
        // therefore reports the error while the write has not happened yet,
        // instead of leaving rows behind that the caller was told failed.
        let returned = self.returning(insert.returning.as_ref(), &written)?;
        let columns = insert.returning.as_ref().map(Self::returning_columns);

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
            let (value, stats) = loop {
                let rows: Vec<Row> = fresh[start..end]
                    .iter()
                    .map(|(_, _, row)| row.clone())
                    .collect();
                match columnar::encode_with_stats(&codec.columnar_layout(), &rows) {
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
            let stats_key = columnar::stats_key(codec.tenant(), collection.id, segment);
            check_entry(
                &stats_key,
                &stats,
                &format!(
                    "the statistics of a columnar segment of `{}`",
                    collection.name
                ),
            )?;
            head.push(BatchOperation::Put {
                key: stats_key,
                value: stats,
            });
            head.push(BatchOperation::Put { key, value });
            for (ordinal, (slot, key, row)) in fresh[start..end].iter().enumerate() {
                let pointer = columnar::encode_pointer(columnar::Pointer {
                    segment,
                    ordinal: ordinal as u32,
                });
                check_entry(key, &pointer, &format!("a row of `{}`", collection.name))?;
                writes[*slot].push(BatchOperation::Put {
                    key: key.clone(),
                    value: pointer.clone(),
                });
                // The index entries of this row are rewritten with the pointer
                // it was just given, so a probe reads the row from the entry.
                writes[*slot].extend(self.pointer_writes(&codec, row, &pointer)?);
            }
            start = end;
        }
        head.extend(self.tenant_head()?);
        self.corpus_head(&codec, &mut head)?;
        head.extend(self.graph_operations()?);
        if let Some(counters) = self.counters_head(collection, appended, replaced)? {
            head.push(counters);
        }
        if let Some(usage) = self.tenant_usage(&codec, &head, &writes)? {
            head.push(usage);
        }
        head.extend(self.segment_head()?);
        write(self.engine(), head, writes)?;
        *self.sequence = sequence;

        Ok(Written {
            affected: written.len() as u64,
            returned,
            columns,
            inserted: written,
            updated: Vec::new(),
            deleted: Vec::new(),
        })
    }

    /// The row that already holds the key of an upsert.
    fn find(
        &self,
        codec: &RowCodec,
        key: &[usize],
        row: &[Value],
        provided: &[bool],
    ) -> SpydResult<Option<Row>> {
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
    ) -> SpydResult<Vec<(Row, Vec<bool>)>> {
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
                        // A schemaless collection keeps the fields it does not
                        // declare in its document field, so a document with
                        // fields the collection never named is a row rather
                        // than a refusal. A typed collection still refuses an
                        // unknown name, because there is nowhere to put it.
                        let mut extra = serde_json::Map::new();
                        for (name, value) in entries {
                            let Some(field) = codec.collection.field(&name) else {
                                if codec.collection.schemaless {
                                    extra.insert(name, value);
                                    continue;
                                }
                                return Err(refuse(format!(
                                    "`{}` has no field `{name}`",
                                    codec.collection.name
                                )));
                            };
                            let position = codec.position(field.id);
                            row[position] = from_json(value);
                            provided[position] = true;
                        }
                        if !extra.is_empty() {
                            let document = codec
                                .collection
                                .field(crate::catalog::DOCUMENT_FIELD)
                                .ok_or_else(|| {
                                refuse(format!(
                                    "`{}` is schemaless but has no `{}` field",
                                    codec.collection.name,
                                    crate::catalog::DOCUMENT_FIELD
                                ))
                            })?;
                            let position = codec.position(document.id);
                            row[position] = Value::Json(serde_json::Value::Object(extra));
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

    pub fn update(&mut self, update: &Update) -> SpydResult<Written> {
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
        let policies = self.compiled_policies(&update.collection)?;
        let foreign = self.constraints(&update.collection)?;
        let exclusions = exclusions_of(&codec)?;
        let mut sequence = *self.sequence;

        let mut changed = Vec::with_capacity(targets.len());
        for old in &targets {
            self.runtime.budget.check_deadline()?;
            let mut new = old.clone();
            for (position, expr) in &update.assignments {
                new[*position] = expr.eval(old, &self.runtime.context)?;
            }
            changed.push(new);
        }
        if self.before.is_some() {
            let width = codec.fields.len();
            let mut bindings: Vec<Row> = targets
                .iter()
                .zip(&changed)
                .map(|(old, new)| old.iter().chain(new.iter()).cloned().collect())
                .collect();
            self.before_rows(&mut bindings)?;
            for (slot, binding) in bindings.into_iter().enumerate() {
                changed[slot] = binding[width..].to_vec();
            }
        }
        for (slot, old) in targets.iter().enumerate() {
            let new = self.finish(&codec, changed[slot].clone())?;
            self.check_row(&update.collection, &policies, &new)?;
            check_foreign_keys(self.engine(), &codec, &foreign, &new)?;
            self.check_parent_references(&update.collection, &codec, old)?;
            if let Some(position) = increment {
                observe(&mut sequence, &new[position]);
            }
            changed[slot] = new;
        }

        // What the update removes is free for the rows that it writes.
        let mut claims = Claims {
            released: HashSet::new(),
            rows: HashSet::new(),
            unique: HashMap::new(),
            excluded: crate::exclusion::Claims::default(),
        };
        for (old, new) in targets.iter().zip(&changed) {
            let (old_key, new_key) = (codec.row_key(old)?, codec.row_key(new)?);
            if old_key != new_key {
                claims.released.insert(old_key);
            }
            for index in &codec.collection.indexes {
                // Non-keyed indexes hold no single key that `index_key` can
                // build, and none of these kinds is unique.
                if index.kind.is_fulltext()
                    || index.kind.is_vector()
                    || index.kind.is_geo()
                    || index.kind.is_graph()
                {
                    continue;
                }
                let (before, after) = (codec.index_key(index, old)?, codec.index_key(index, new)?);
                if before != after {
                    claims.released.insert(before);
                }
            }
            claims.excluded.release(&codec, &exclusions, old, new)?;
        }
        let mut writes = Vec::with_capacity(targets.len());
        for (old, new) in targets.iter().zip(&changed) {
            writes.push(self.changed(&codec, old, new, &exclusions, &mut claims)?);
        }

        let returned = self.returning(update.returning.as_ref(), &changed)?;
        let columns = update.returning.as_ref().map(Self::returning_columns);

        let mut head = Vec::new();
        if increment.is_some() && sequence.next.saturating_sub(1) > sequence.reserved {
            let reserved = (sequence.next - 1).saturating_add(SEQUENCE_BLOCK - 1);
            head.push(BatchOperation::Put {
                key: sequence_key(update.collection.id),
                value: reserved.to_le_bytes().to_vec(),
            });
            sequence.reserved = reserved;
        }
        self.note_mutated_segments(&codec, &targets)?;
        head.extend(self.tenant_head()?);
        self.corpus_head(&codec, &mut head)?;
        head.extend(self.graph_operations()?);
        head.extend(self.mutations_head()?);
        if let Some(counters) = self.counters_head(&update.collection, 0, changed.len() as u64)? {
            head.push(counters);
        }
        if let Some(usage) = self.tenant_usage(&codec, &head, &writes)? {
            head.push(usage);
        }
        head.extend(self.segment_head()?);
        write(self.engine(), head, writes)?;
        *self.sequence = sequence;
        Ok(Written {
            affected: changed.len() as u64,
            returned,
            columns,
            inserted: Vec::new(),
            updated: targets.into_iter().zip(changed).collect(),
            deleted: Vec::new(),
        })
    }

    // ------------------------------------------------------------ delete

    pub fn delete(&mut self, delete: &Delete) -> SpydResult<Written> {
        let codec = RowCodec::new(Arc::clone(&delete.collection))
            .with_keyring(self.runtime.keyring.clone())
            .with_tenant(self.runtime.tenant)
            .with_tenant(self.runtime.tenant);
        let plan = self.plan(delete.target.clone());
        let mut targets =
            collect(&plan, self.runtime, self.max_rows).map_err(|error| self.limit_error(error))?;
        let mut writes = Vec::with_capacity(targets.len());
        for row in &targets {
            // The row goes first, then the entries that pointed to it.
            let mut row_writes = vec![BatchOperation::Delete {
                key: codec.row_key(row)?,
            }];
            for index in &codec.collection.indexes {
                if index.kind.is_fulltext() {
                    let (entries, analyses) = fulltext::postings_and_analyses(&codec, index, row)?;
                    row_writes.extend(
                        entries
                            .into_iter()
                            .map(|(key, _)| BatchOperation::Delete { key }),
                    );
                    for (slot, analyzed) in analyses {
                        self.note_corpus(
                            index,
                            slot,
                            CorpusDelta::between(analyzed.as_ref(), None),
                        );
                    }
                    continue;
                }
                if index.kind.is_vector() {
                    if let Some((key, _)) = vector_index::entry_for_row(&codec, index, row)? {
                        self.vector_delete(&codec, index, &key)?;
                        row_writes.push(BatchOperation::Delete { key });
                    }
                    continue;
                }
                if index.kind.is_geo() {
                    for entry in geo::entries_for_row(&codec, index, row)? {
                        row_writes.push(BatchOperation::Delete { key: entry.key });
                    }
                    for key in geo::legacy_polygon_keys(self.engine(), &codec, index, row)? {
                        row_writes.push(BatchOperation::Delete { key });
                    }
                    continue;
                }
                if index.kind.is_graph() {
                    for (key, _) in crate::graph_index::entries_for_row(&codec, index, row)? {
                        row_writes.push(BatchOperation::Delete { key });
                    }
                    continue;
                }
                row_writes.push(BatchOperation::Delete {
                    key: codec.index_key(index, row)?,
                });
            }
            writes.push(row_writes);
        }
        for target in &targets {
            self.check_parent_references(&delete.collection, &codec, target)?;
        }
        let returned = self.returning(delete.returning.as_ref(), &targets)?;
        let columns = delete.returning.as_ref().map(Self::returning_columns);
        self.before_rows(&mut targets)?;
        self.note_mutated_segments(&codec, &targets)?;
        let mut head = self.tenant_head()?;
        self.corpus_head(&codec, &mut head)?;
        head.extend(self.graph_operations()?);
        head.extend(self.mutations_head()?);
        if let Some(counters) = self.counters_head(&delete.collection, 0, targets.len() as u64)? {
            head.push(counters);
        }
        if let Some(usage) = self.tenant_usage(&codec, &head, &writes)? {
            head.push(usage);
        }
        write(self.engine(), head, writes)?;
        let affected = targets.len() as u64;
        Ok(Written {
            affected,
            returned,
            columns,
            inserted: Vec::new(),
            updated: Vec::new(),
            deleted: targets,
        })
    }

    // ------------------------------------------------------------- merge

    /// Merge the rows of a source into a collection: update the rows that a
    /// row of the source matches, and insert the rows that match nothing, as
    /// one write.
    ///
    /// The source is read whole before the first row of the target is
    /// matched, because a target row has to see every row that it may match,
    /// and because the rows that nothing matches are the rows to insert. The
    /// target is then read once: a row that one source row matches is
    /// updated, a row that several source rows match is refused, and a row
    /// that nothing matches is left alone. Everything the statement computes
    /// is checked before the first entry reaches the store, so a merge that
    /// is refused leaves nothing behind, and the entries reach the store as
    /// one record, so a merge that is accepted applies whole.
    pub fn merge(&mut self, merge: &Merge) -> SpydResult<Written> {
        let collection = &merge.collection;
        let codec = RowCodec::new(Arc::clone(collection))
            .with_keyring(self.runtime.keyring.clone())
            .with_tenant(self.runtime.tenant);
        let width = codec.fields.len();
        let source_width = merge.source.columns().len();

        let source_plan = self.plan(merge.source.clone());
        let source = collect(&source_plan, self.runtime, self.max_rows)
            .map_err(|error| self.limit_error(error))?;

        // The rows of the source by the values that the condition pairs them
        // with the target. A condition without an equality puts every row
        // under the empty key, and every target row then reads all of them.
        let mut table: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        for (position, row) in source.iter().enumerate() {
            if let Some(key) = self.merge_key(&merge.equal, row, false)? {
                // The table is memory that the statement holds, like the rows
                // that it indexes.
                self.runtime.budget.take(key.len() + 48)?;
                table.entry(key).or_default().push(position);
            }
        }
        let mut matched = vec![false; source.len()];

        let increment = collection
            .live_fields()
            .position(|field| field.auto_increment);
        let defaults = self.defaults(collection)?;
        let policies = self.compiled_policies(collection)?;
        let foreign = self.constraints(collection)?;
        let exclusions = exclusions_of(&codec)?;
        let mut sequence = *self.sequence;

        // The rows of the target that a source row matches, as they are and as
        // they will be. Only the rows that change are held: the rest of the
        // collection flows through the scan.
        let mut updated: Vec<(Row, Row)> = Vec::new();
        let target_plan = self.plan(merge.target.clone());
        let mut target = open(&target_plan, self.runtime)?;
        let mut combined: Row = Vec::with_capacity(width + source_width);
        loop {
            self.runtime.budget.check_deadline()?;
            let Some(row) = target.next()? else { break };
            if row.len() != width {
                return Err(SpydError::Internal(
                    "a row of the target of a merge has the wrong width".to_owned(),
                ));
            }
            let Some(key) = self.merge_key(&merge.equal, &row, true)? else {
                continue;
            };
            let mut found: Vec<usize> = Vec::new();
            for &position in table.get(&key).map_or(&[][..], Vec::as_slice) {
                combined.clear();
                combined.extend(row.iter().cloned());
                combined.extend(source[position].iter().cloned());
                if merge.condition.holds(&combined, &self.runtime.context)? {
                    found.push(position);
                }
            }
            let only = match found.as_slice() {
                [] => continue,
                [only] => *only,
                many => {
                    return Err(refuse(format!(
                        "the source of the merge has {} rows that match one row of `{}`; a merge \
                         needs each row of the target to match at most one row of the source, so \
                         that the row to update it with does not depend on the order in which the \
                         source is read. Make the source produce one row for each row of the \
                         target, with `distinct` or a grouping",
                        many.len(),
                        collection.name
                    )));
                }
            };
            matched[only] = true;
            if merge.assignments.is_empty() {
                continue;
            }
            combined.clear();
            combined.extend(row.iter().cloned());
            combined.extend(source[only].iter().cloned());
            let mut new = row.clone();
            for (position, expression) in &merge.assignments {
                new[*position] = expression.eval(&combined, &self.runtime.context)?;
            }
            let new = self.finish(&codec, new)?;
            self.check_row(collection, &policies, &new)?;
            check_foreign_keys(self.engine(), &codec, &foreign, &new)?;
            self.check_parent_references(collection, &codec, &row)?;
            if let Some(position) = increment {
                observe(&mut sequence, &new[position]);
            }
            if updated.len() == self.max_rows {
                return Err(self.too_many(updated.len() + 1));
            }
            self.runtime.budget.take(row_size(&row) + row_size(&new))?;
            updated.push((row, new));
        }

        // The rows of the source that matched nothing are the rows to insert;
        // their values are computed from the row of the source alone.
        let mut inserted: Vec<Row> = Vec::new();
        if let Some(values) = &merge.insert {
            for (position, row) in source.iter().enumerate() {
                if matched[position] {
                    continue;
                }
                self.runtime.budget.check_deadline()?;
                let mut new: Row = Vec::with_capacity(width);
                for value in values {
                    new.push(match value {
                        Some(expression) => expression.eval(row, &self.runtime.context)?,
                        None => Value::Null,
                    });
                }
                for (slot, value) in values.iter().enumerate() {
                    if value.is_none()
                        && let Some(default) = &defaults[slot]
                    {
                        new[slot] = default.eval(&[], &self.runtime.context)?;
                    }
                }
                if let Some(slot) = increment {
                    self.increment(&codec, &mut new, slot, &mut sequence)?;
                }
                let new = self.finish(&codec, new)?;
                self.check_row(collection, &policies, &new)?;
                check_foreign_keys(self.engine(), &codec, &foreign, &new)?;
                if updated.len() + inserted.len() == self.max_rows {
                    return Err(self.too_many(updated.len() + inserted.len() + 1));
                }
                self.runtime.budget.take(row_size(&new))?;
                inserted.push(new);
            }
        }

        // What the updates remove is free for the rows that they take and for
        // the rows that the statement inserts.
        let mut claims = Claims {
            released: HashSet::new(),
            rows: HashSet::new(),
            unique: HashMap::new(),
            excluded: crate::exclusion::Claims::default(),
        };
        for (old, new) in &updated {
            let (old_key, new_key) = (codec.row_key(old)?, codec.row_key(new)?);
            if old_key != new_key {
                claims.released.insert(old_key);
            }
            for index in &codec.collection.indexes {
                // Non-keyed indexes hold no single key that `index_key` can
                // build, and none of these kinds is unique.
                if index.kind.is_fulltext()
                    || index.kind.is_vector()
                    || index.kind.is_geo()
                    || index.kind.is_graph()
                {
                    continue;
                }
                let (before, after) = (codec.index_key(index, old)?, codec.index_key(index, new)?);
                if before != after {
                    claims.released.insert(before);
                }
            }
            claims.excluded.release(&codec, &exclusions, old, new)?;
        }
        let mut writes: Vec<RowWrites> = Vec::with_capacity(updated.len() + inserted.len());
        for (old, new) in &updated {
            writes.push(self.changed(&codec, old, new, &exclusions, &mut claims)?);
        }

        // The rows that are inserted are computed before the write reaches the
        // store, so a returning expression that fails at run time reports the
        // error while the write has not happened yet.
        let returned = match &merge.returning {
            Some(returning) => {
                let mut rows: Vec<Row> = updated.iter().map(|(_, new)| new.clone()).collect();
                rows.extend(inserted.iter().cloned());
                self.returning(Some(returning), &rows)?
            }
            None => None,
        };
        let columns = merge.returning.as_ref().map(Self::returning_columns);

        let mut head = Vec::new();
        if increment.is_some() && sequence.next.saturating_sub(1) > sequence.reserved {
            let reserved = (sequence.next - 1).saturating_add(SEQUENCE_BLOCK - 1);
            head.push(BatchOperation::Put {
                key: sequence_key(collection.id),
                value: reserved.to_le_bytes().to_vec(),
            });
            sequence.reserved = reserved;
        }
        if codec.is_columnar() {
            // The rows that a columnar collection receives share a segment
            // each time the block of rows that is written together grows past
            // what one segment may hold.
            let mut fresh: Vec<(usize, Vec<u8>, Row)> = Vec::new();
            for row in &inserted {
                let slot = writes.len();
                let (key, index_writes) =
                    self.inserted_indexes(&codec, row, &exclusions, &mut claims)?;
                fresh.push((slot, key, row.clone()));
                writes.push(index_writes);
            }
            let mut start = 0;
            while start < fresh.len() {
                let mut end = fresh.len();
                let (value, stats) = loop {
                    let rows: Vec<Row> = fresh[start..end]
                        .iter()
                        .map(|(_, _, row)| row.clone())
                        .collect();
                    match columnar::encode_with_stats(&codec.columnar_layout(), &rows) {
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
                let stats_key = columnar::stats_key(codec.tenant(), collection.id, segment);
                check_entry(
                    &stats_key,
                    &stats,
                    &format!(
                        "the statistics of a columnar segment of `{}`",
                        collection.name
                    ),
                )?;
                head.push(BatchOperation::Put {
                    key: stats_key,
                    value: stats,
                });
                head.push(BatchOperation::Put { key, value });
                for (ordinal, (slot, key, row)) in fresh[start..end].iter().enumerate() {
                    let pointer = columnar::encode_pointer(columnar::Pointer {
                        segment,
                        ordinal: ordinal as u32,
                    });
                    check_entry(key, &pointer, &format!("a row of `{}`", collection.name))?;
                    // The entries of this row are rewritten with the pointer
                    // that was just chosen for it.
                    writes[*slot].extend(self.pointer_writes(&codec, row, &pointer)?);
                    writes[*slot].push(BatchOperation::Put {
                        key: key.clone(),
                        value: pointer,
                    });
                }
                start = end;
            }
        } else {
            for row in &inserted {
                writes.push(self.inserted(&codec, row, &exclusions, &mut claims)?);
            }
        }
        head.extend(self.tenant_head()?);
        self.corpus_head(&codec, &mut head)?;
        head.extend(self.graph_operations()?);
        // A merge adds the rows of its source that matched nothing and changes
        // the rows that matched; it never deletes a row.
        if let Some(counters) =
            self.counters_head(collection, inserted.len() as u64, updated.len() as u64)?
        {
            head.push(counters);
        }
        if let Some(usage) = self.tenant_usage(&codec, &head, &writes)? {
            head.push(usage);
        }
        head.extend(self.segment_head()?);
        write(self.engine(), head, writes)?;
        *self.sequence = sequence;

        Ok(Written {
            affected: (updated.len() + inserted.len()) as u64,
            returned,
            columns,
            inserted,
            updated,
            deleted: Vec::new(),
        })
    }

    /// The key that the equalities of a merge condition give a row, or `None`
    /// when one of the values is null, which equals nothing.
    fn merge_key(
        &self,
        equal: &[(Expr, Expr, crate::collation::Collation)],
        row: &[Value],
        target: bool,
    ) -> SpydResult<Option<Vec<u8>>> {
        let mut key = Vec::new();
        for (on_target, on_source, collation) in equal {
            let value =
                if target { on_target } else { on_source }.eval(row, &self.runtime.context)?;
            if let Value::Null = value {
                return Ok(None);
            }
            // Numbers of different types that are equal share a key.
            group_key_with(&mut key, &value, *collation);
        }
        Ok(Some(key))
    }

    /// The identifier of a row that leaves its auto-increment field empty.
    fn increment(
        &self,
        codec: &RowCodec,
        row: &mut Row,
        position: usize,
        sequence: &mut Sequence,
    ) -> SpydResult<()> {
        if !matches!(row[position], Value::Null) {
            observe(sequence, &row[position]);
            return Ok(());
        }
        let id = sequence.next;
        sequence.next = id
            .checked_add(1)
            .ok_or_else(|| refuse("the auto-increment counter is exhausted"))?;
        row[position] = coerce(&Value::U64(id), &codec.fields[position].1).map_err(|_| {
            refuse(format!(
                "`{}` has run out of identifiers of its type {}",
                codec
                    .collection
                    .field_by_id(codec.fields[position].0)
                    .expect("a field")
                    .name,
                codec.fields[position].1
            ))
        })?;
        Ok(())
    }

    fn plan(&self, target: crate::plan::Plan) -> crate::plan::Plan {
        let target = target.without_masks().without_downsample();
        if self.access_paths {
            target.optimize()
        } else {
            target.optimize_without_access_paths()
        }
    }

    // ------------------------------------------------------------ checks

    /// Resolve the foreign keys of `collection` for this statement.
    fn constraints(&self, collection: &CollectionSchema) -> SpydResult<Vec<ForeignKey>> {
        constraints_of(
            self.catalog,
            collection,
            self.runtime.keyring.clone(),
            self.runtime.tenant,
        )
    }

    /// Refuse to remove or change a parent row while a child names it.
    fn check_parent_references(
        &self,
        parent: &CollectionSchema,
        codec: &RowCodec,
        row: &Row,
    ) -> SpydResult<()> {
        for child in self.catalog.collections() {
            for constraint in child
                .foreign_keys
                .iter()
                .filter(|constraint| constraint.parent == parent.name)
            {
                let child_codec = RowCodec::new(Arc::clone(child))
                    .with_keyring(self.runtime.keyring.clone())
                    .with_tenant(self.runtime.tenant);
                let values: Vec<Value> = constraint
                    .parent_fields
                    .iter()
                    .map(|id| row[codec.position(*id)].clone())
                    .collect();
                if references(
                    self.engine(),
                    child,
                    constraint,
                    &child_codec,
                    &values,
                    self.runtime.budget,
                )? {
                    return Err(refuse(format!(
                        "the row of `{}` is named by the foreign key `{}` of `{}`",
                        parent.name, constraint.name, child.name
                    )));
                }
            }
        }
        Ok(())
    }

    /// Compile the row policies of `collection` once for one write.
    fn compiled_policies(&self, collection: &CollectionSchema) -> SpydResult<Vec<CompiledPolicy>> {
        let Some(session) = self.session else {
            return Ok(Vec::new());
        };
        let policies: Vec<_> = if session.is_system() {
            Vec::new()
        } else {
            self.catalog.policies_for(collection).cloned().collect()
        };
        let mut compiled = Vec::with_capacity(policies.len() + collection.fields.len());
        for field in collection.live_fields() {
            for check in &field.checks {
                compiled.push(CompiledPolicy {
                    name: format!("check on `{}`", field.name),
                    filter: Some(analyze_policy_expression(
                        self.catalog,
                        collection,
                        "check",
                        check,
                        &Session::system(),
                    )?),
                    deny: None,
                });
            }
        }
        for policy in policies {
            let filter = match &policy.filter {
                Some(text) => Some(analyze_policy_expression(
                    self.catalog,
                    collection,
                    &policy.name,
                    text,
                    session,
                )?),
                None => None,
            };
            let deny = match &policy.deny {
                Some(text) => Some(analyze_policy_expression(
                    self.catalog,
                    collection,
                    &policy.name,
                    text,
                    session,
                )?),
                None => None,
            };
            compiled.push(CompiledPolicy {
                name: policy.name,
                filter,
                deny,
            });
        }
        Ok(compiled)
    }

    /// Check a row that is about to be written against its collection's row
    /// policies. Reading an existing row is not enough: an insert, an upsert,
    /// or an update can move a row out of the set that its policy allows.
    fn check_row(
        &self,
        collection: &CollectionSchema,
        policies: &[CompiledPolicy],
        row: &Row,
    ) -> SpydResult<()> {
        for policy in policies {
            if let Some(expression) = &policy.filter
                && !expression.holds(row, &self.runtime.context)?
            {
                return Err(QueryError::PermissionDenied(format!(
                    "the row does not satisfy policy `{}` on `{}`",
                    policy.name, collection.name
                ))
                .into());
            }
            if let Some(expression) = &policy.deny
                && expression.holds(row, &self.runtime.context)?
            {
                return Err(QueryError::PermissionDenied(format!(
                    "the row is denied by policy `{}` on `{}`",
                    policy.name, collection.name
                ))
                .into());
            }
        }
        Ok(())
    }

    fn too_many(&self, rows: usize) -> SpydError {
        QueryError::ResourceBudgetExceeded(format!(
            "the write changes {rows} rows, more than the {} that one write may; split it with `take`",
            self.max_rows
        ))
        .into()
    }

    fn limit_error(&self, error: SpydError) -> SpydError {
        match error {
            SpydError::Query(QueryError::ResourceBudgetExceeded(_))
                if !error.to_string().contains("memory") =>
            {
                self.too_many(self.max_rows + 1)
            }
            other => other,
        }
    }

    /// The defaults of the live fields, analyzed once for the write.
    fn defaults(&self, collection: &CollectionSchema) -> SpydResult<Vec<Option<Expr>>> {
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
    fn finish(&self, codec: &RowCodec, row: Row) -> SpydResult<Row> {
        let mut finished = Vec::with_capacity(row.len());
        for (position, value) in row.into_iter().enumerate() {
            let (id, data_type) = &codec.fields[position];
            let field = codec.collection.field_by_id(*id).expect("a live field");
            let value = coerce(&value, data_type)
                .map_err(|error| refuse(format!("`{}`: {}", field.name, plain(&error))))?;
            if matches!(value, Value::Null) && !field.nullable {
                return Err(refuse(format!("`{}` cannot be null", field.name)));
            }
            if matches!(value, Value::Null) && codec.collection.partition_by == Some(*id) {
                return Err(refuse(format!(
                    "the partition field `{}` cannot be null",
                    field.name
                )));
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
    ) -> SpydResult<Option<Row>> {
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

    /// Check that `row` may take its key, its unique values, and its values
    /// in the fields of the exclusion constraints, and claim them for it.
    fn claim(
        &self,
        codec: &RowCodec,
        row: &[Value],
        key: &[u8],
        new_key: bool,
        exclusions: &[Exclusion],
        claims: &mut Claims,
    ) -> SpydResult<()> {
        let collection = &codec.collection;
        check_exclusions(
            self.engine(),
            codec,
            exclusions,
            row,
            key,
            &mut claims.excluded,
            self.runtime.budget,
        )?;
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
        &mut self,
        codec: &RowCodec,
        row: &[Value],
        exclusions: &[Exclusion],
        claims: &mut Claims,
    ) -> SpydResult<RowWrites> {
        let (key, mut writes) = self.inserted_indexes(codec, row, exclusions, claims)?;
        let value = codec.row_value(row)?;
        check_entry(
            &key,
            &value,
            &format!("a row of `{}`", codec.collection.name),
        )?;
        writes.push(BatchOperation::Put { key, value });
        Ok(writes)
    }

    /// The writes that attach `pointer` to the index entries of `row`.
    ///
    /// An index entry names its row, so it carries that row's pointer: six
    /// bytes saying which segment and which ordinal hold it. A probe then
    /// decodes the row straight from the entry, where it used to derive the
    /// row key and read the row's own entry for the pointer — a second page
    /// fetch for every row an index scan visits, measured at 922 ns and 16.5 ms
    /// of an 18 ms range query.
    ///
    /// The entries are written here rather than with the rest of a row's index
    /// writes because the pointer is only known once the row's segment has been
    /// chosen, which happens after the row is encoded.
    fn pointer_writes(
        &self,
        codec: &RowCodec,
        row: &[Value],
        pointer: &[u8],
    ) -> SpydResult<Vec<BatchOperation>> {
        let mut writes = Vec::new();
        for index in &codec.collection.indexes {
            if index.kind.is_fulltext()
                || index.kind.is_vector()
                || index.kind.is_geo()
                || index.kind.is_graph()
            {
                continue;
            }
            if index
                .fields
                .iter()
                .any(|id| matches!(row[codec.position(*id)], Value::Null))
            {
                continue;
            }
            let entry = codec.index_key(index, row)?;
            check_entry(&entry, pointer, &format!("the index `{}`", index.name))?;
            writes.push(BatchOperation::Put {
                key: entry,
                value: pointer.to_vec(),
            });
        }
        Ok(writes)
    }

    /// Claim a new row and build its index entries, leaving the row pointer
    /// to the caller so that a columnar insert can put all rows in one
    /// segment first.
    fn inserted_indexes(
        &mut self,
        codec: &RowCodec,
        row: &[Value],
        exclusions: &[Exclusion],
        claims: &mut Claims,
    ) -> SpydResult<(Vec<u8>, RowWrites)> {
        let key = codec.row_key(row)?;
        self.claim(codec, row, &key, true, exclusions, claims)?;
        let mut writes = Vec::with_capacity(codec.collection.indexes.len());
        for index in &codec.collection.indexes {
            if index.kind.is_fulltext() {
                let (entries, analyses) = fulltext::postings_and_analyses(codec, index, row)?;
                check_postings(&entries, index)?;
                for (key, value) in entries {
                    writes.push(BatchOperation::Put { key, value });
                }
                for (slot, analyzed) in analyses {
                    self.note_corpus(index, slot, CorpusDelta::between(None, analyzed.as_ref()));
                }
                continue;
            }
            if index.kind.is_vector() {
                if let Some((key, value)) = vector_index::entry_for_row(codec, index, row)? {
                    check_entry(&key, &value, &format!("the vector index `{}`", index.name))?;
                    self.vector_upsert(codec, index, &key, &value)?;
                    writes.push(BatchOperation::Put { key, value });
                }
                continue;
            }
            if index.kind.is_geo() {
                for entry in geo::entries_for_row(codec, index, row)? {
                    check_entry(
                        &entry.key,
                        &entry.value,
                        &format!("the geo index `{}`", index.name),
                    )?;
                    writes.push(BatchOperation::Put {
                        key: entry.key,
                        value: entry.value,
                    });
                }
                continue;
            }
            if index.kind.is_graph() {
                for (key, value) in crate::graph_index::entries_for_row(codec, index, row)? {
                    check_entry(&key, &value, &format!("the graph index `{}`", index.name))?;
                    writes.push(BatchOperation::Put { key, value });
                }
                continue;
            }
            let entry = codec.index_key(index, row)?;
            // The value is attached once the row's segment is known: a probe
            // reads the pointer from here, so the entry is written with it by
            // `pointer_writes`.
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
        exclusions: &[Exclusion],
        claims: &mut Claims,
    ) -> SpydResult<RowWrites> {
        let (old_key, new_key) = (codec.row_key(old)?, codec.row_key(new)?);
        let moved = old_key != new_key;
        self.claim(codec, new, &new_key, moved, exclusions, claims)?;
        let mut added = Vec::new();
        let mut removed = Vec::new();
        for index in &codec.collection.indexes {
            if index.kind.is_vector() {
                let before = vector_index::entry_for_row(codec, index, old)?;
                let after = vector_index::entry_for_row(codec, index, new)?;
                if let Some((key, _)) = &before {
                    removed.push(BatchOperation::Delete { key: key.clone() });
                }
                if let Some((key, value)) = &after {
                    check_entry(key, value, &format!("the vector index `{}`", index.name))?;
                    added.push(BatchOperation::Put {
                        key: key.clone(),
                        value: value.clone(),
                    });
                }
                match (&before, &after) {
                    (Some((before_key, before_value)), Some((after_key, after_value))) => {
                        if before_key == after_key {
                            // The node keeps its level and its links; only
                            // its vector changes, so it is reconnected in
                            // place.
                            if before_value != after_value {
                                self.vector_upsert(codec, index, after_key, after_value)?;
                            }
                        } else {
                            self.vector_delete(codec, index, before_key)?;
                            self.vector_upsert(codec, index, after_key, after_value)?;
                        }
                    }
                    (Some((before_key, _)), None) => {
                        self.vector_delete(codec, index, before_key)?;
                    }
                    (None, Some((after_key, after_value))) => {
                        self.vector_upsert(codec, index, after_key, after_value)?;
                    }
                    (None, None) => {}
                }
                continue;
            }
            if index.kind.is_geo() {
                for entry in geo::entries_for_row(codec, index, old)? {
                    removed.push(BatchOperation::Delete { key: entry.key });
                }
                for key in geo::legacy_polygon_keys(self.engine(), codec, index, old)? {
                    removed.push(BatchOperation::Delete { key });
                }
                for entry in geo::entries_for_row(codec, index, new)? {
                    check_entry(
                        &entry.key,
                        &entry.value,
                        &format!("the geo index `{}`", index.name),
                    )?;
                    added.push(BatchOperation::Put {
                        key: entry.key,
                        value: entry.value,
                    });
                }
                continue;
            }
            if index.kind.is_graph() {
                for (key, _) in crate::graph_index::entries_for_row(codec, index, old)? {
                    removed.push(BatchOperation::Delete { key });
                }
                for (key, value) in crate::graph_index::entries_for_row(codec, index, new)? {
                    check_entry(&key, &value, &format!("the graph index `{}`", index.name))?;
                    added.push(BatchOperation::Put { key, value });
                }
                continue;
            }
            if index.kind.is_fulltext() {
                // A full-text index holds one entry for each word of the row,
                // so a row that changes holds a different set of them. The
                // entries of the new text are put before the row and the
                // entries of the old text are removed after it, which `write`
                // filters whenever the new row still keeps the key.
                let (before, before_analyses) = fulltext::postings_and_analyses(codec, index, old)?;
                let (after, after_analyses) = fulltext::postings_and_analyses(codec, index, new)?;
                check_postings(&after, index)?;
                added.extend(
                    after
                        .into_iter()
                        .map(|(key, value)| BatchOperation::Put { key, value }),
                );
                removed.extend(
                    before
                        .into_iter()
                        .map(|(key, _)| BatchOperation::Delete { key }),
                );
                for ((slot, before_analysis), (_, after_analysis)) in
                    before_analyses.into_iter().zip(after_analyses)
                {
                    self.note_corpus(
                        index,
                        slot,
                        CorpusDelta::between(before_analysis.as_ref(), after_analysis.as_ref()),
                    );
                }
                continue;
            }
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
            let (value, stats) =
                columnar::encode_with_stats(&codec.columnar_layout(), &[new.to_vec()])?;
            let segment_key = columnar::segment_key(codec.tenant(), codec.collection.id, segment);
            check_entry(
                &segment_key,
                &value,
                &format!("a columnar segment of `{}`", codec.collection.name),
            )?;
            let stats_key = columnar::stats_key(codec.tenant(), codec.collection.id, segment);
            check_entry(
                &stats_key,
                &stats,
                &format!(
                    "the statistics of a columnar segment of `{}`",
                    codec.collection.name
                ),
            )?;
            writes.push(BatchOperation::Put {
                key: stats_key,
                value: stats,
            });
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
                value: pointer.clone(),
            });
            // An updated row moves to a new segment, so its index entries are
            // rewritten with the pointer of where it is now. Leaving the old
            // pointer there made a probe answer the row as it was before the
            // update.
            writes.extend(self.pointer_writes(codec, new, &pointer)?);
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
    fn next_segment(&mut self, collection: u32) -> SpydResult<u64> {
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
            SpydError::Internal("the columnar segment counter is exhausted".to_owned())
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
    ) -> SpydResult<Option<BatchOperation>> {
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
                return Err(SpydError::Corruption(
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
            let row_prefix = codec.row_prefix();
            let is_row = key.starts_with(&row_prefix) && key.len() > row_prefix.len();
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

    fn measure_tenant(&self, tenant: u64) -> SpydResult<(u64, u64)> {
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
                    && crate::catalog::is_primary_index(u16::from_be_bytes(
                        key[18..20].try_into().expect("the key holds an index id"),
                    ))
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
    fn segment_head(&self) -> SpydResult<Vec<BatchOperation>> {
        match self.segment {
            Some((collection, current)) => Ok(vec![BatchOperation::Put {
                key: columnar::counter_key(self.runtime.tenant, collection),
                value: columnar::encode_counter(current),
            }]),
            None => Ok(Vec::new()),
        }
    }

    /// Record the segments of `rows` that this statement supersedes an ordinal
    /// in, by reading each row's own pointer.
    ///
    /// The segment lives in the pointer, not in the row — `RowCodec::row_key`
    /// is `row_prefix + encode_value(primary)` and carries no segment — so this
    /// costs one `get` per mutated row. That is bounded by the rows the
    /// statement changes, and it saves a scan a walk of **every** row key of the
    /// collection.
    fn note_mutated_segments(&mut self, codec: &RowCodec, rows: &[Vec<Value>]) -> SpydResult<()> {
        if !codec.is_columnar() {
            return Ok(());
        }
        let collection = codec.collection.id;
        let mut segments = Vec::with_capacity(rows.len());
        for row in rows {
            let key = codec.row_key(row)?;
            if let Some(value) = self.engine().get(&key)?
                && let Some(pointer) = columnar::decode_pointer(&value)
            {
                segments.push(pointer.segment);
            }
        }
        if segments.is_empty() {
            return Ok(());
        }
        let stamp = self.mutations.entry(collection).or_default();
        stamp.add(segments);
        // A stamp that names every segment is no better than no stamp, and a
        // decoded stamp is bounded, so a collection past the bound stops
        // recording rather than growing without limit.
        if stamp.segments.len() > columnar::MutationStamp::MAX_SEGMENTS {
            stamp.segments.clear();
        }
        Ok(())
    }

    /// Write the segments this statement superseded an ordinal in.
    fn mutations_head(&mut self) -> SpydResult<Vec<BatchOperation>> {
        let stamps: Vec<(u32, columnar::MutationStamp)> = self.mutations.drain().collect();
        let mut head = Vec::with_capacity(stamps.len());
        for (collection, own) in stamps {
            // Merged with what the collection already recorded, because a
            // statement only sees the segments it touched.
            let key = columnar::mutation_prefix(self.runtime.tenant, collection);
            let mut stamp = self
                .engine()
                .get(&key)?
                .and_then(|bytes| columnar::MutationStamp::decode(&bytes))
                .unwrap_or_default();
            stamp.add(own.segments);
            if stamp.segments.len() > columnar::MutationStamp::MAX_SEGMENTS {
                stamp.segments.clear();
            }
            head.push(BatchOperation::Put {
                key,
                value: stamp.encode(),
            });
        }
        Ok(head)
    }

    /// Record the change that one row makes to the corpus of `(index, slot)`.
    fn note_corpus(&mut self, index: &IndexSchema, slot: Option<u8>, delta: CorpusDelta) {
        if delta.is_zero() {
            return;
        }
        self.corpus
            .entry((index.id, slot))
            .or_default()
            .merge(delta);
    }

    /// Append the corpus of every full-text index slot that the statement changes
    /// to `head`, computed from the corpus the statement read.
    fn corpus_head(&self, codec: &RowCodec, head: &mut Vec<BatchOperation>) -> SpydResult<()> {
        if self.corpus.is_empty() {
            return Ok(());
        }
        for (&(index_id, slot), &delta) in &self.corpus {
            let Some(index) = codec
                .collection
                .indexes
                .iter()
                .find(|candidate| candidate.id == index_id)
            else {
                continue;
            };
            fulltext::apply_corpus_delta_for(self.engine(), codec, index, slot, delta, head)?;
        }
        Ok(())
    }

    fn returning_columns(returning: &Returning) -> Vec<ResultColumn> {
        returning
            .columns
            .iter()
            .map(|column| ResultColumn {
                name: column.name.clone(),
                data_type: column.ty.data_type(),
            })
            .collect()
    }

    fn returning(
        &self,
        returning: Option<&Returning>,
        rows: &[Row],
    ) -> SpydResult<Option<Vec<Row>>> {
        let Some(returning) = returning else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let mut masked;
            let row = if returning.masks.is_empty() {
                row
            } else {
                masked = row.clone();
                for (position, mask) in &returning.masks {
                    masked[*position] = mask.eval(&masked, &self.runtime.context)?;
                }
                &masked
            };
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

/// Check that every posting of `index` that `entries` holds fits the store.
fn check_postings(entries: &[(Vec<u8>, Vec<u8>)], index: &IndexSchema) -> SpydResult<()> {
    for (key, value) in entries {
        check_entry(key, value, &format!("the full-text index `{}`", index.name))?;
    }
    Ok(())
}

/// Check that one entry that a write stores fits the store.
pub(crate) fn check_entry(key: &[u8], value: &[u8], what: &str) -> SpydResult<()> {
    if key.len() > MAX_KEY_SIZE {
        return Err(refuse(format!(
            "the key of {what} takes {} bytes, more than the {MAX_KEY_SIZE} that a key may",
            key.len()
        )));
    }
    let data = key.first() == Some(&crate::catalog::DATA_NAMESPACE);
    if !data && key.len() + value.len() > MAX_ENTRY_PAYLOAD {
        return Err(refuse(format!(
            "{what} takes {} bytes, more than the {MAX_ENTRY_PAYLOAD} that one entry may",
            key.len() + value.len()
        )));
    }
    if data && value.len() > crate::versioned::MAX_CHUNKED_VALUE {
        return Err(refuse(format!(
            "{what} takes {} bytes, more than the {} that one version may store",
            value.len(),
            crate::versioned::MAX_CHUNKED_VALUE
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
fn write(engine: &dyn Store, head: Vec<BatchOperation>, rows: Vec<RowWrites>) -> SpydResult<()> {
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
    // Externalized `DATA_NAMESPACE` values (> INLINE_VALUE_BYTES) are written out of line into
    // `VALUE_NAMESPACE` chunks before the atomic commit batch; only a fixed-size ChunkRef head
    // (+ optional history pointer) enters the single WAL commit record. Account for that head
    // size in the WAL batch check, while bounding total chunked raw payload separately to
    // `MAX_CHUNKED_VALUE`.
    const EXTERNALIZED_HEAD_ESTIMATE: usize = 272;
    let is_externalized = |operation: &BatchOperation| -> Option<usize> {
        match operation {
            BatchOperation::Put { key, value }
                if key.first() == Some(&crate::catalog::DATA_NAMESPACE)
                    && value.len() > crate::versioned::INLINE_VALUE_BYTES =>
            {
                Some(value.len())
            }
            _ => None,
        }
    };
    let wal_size = |operations: &[BatchOperation]| -> usize {
        operations
            .iter()
            .map(|operation| match operation {
                BatchOperation::Put { key, value }
                    if key.first() == Some(&crate::catalog::DATA_NAMESPACE)
                        && value.len() > crate::versioned::INLINE_VALUE_BYTES =>
                {
                    1 + 4 + key.len() + 4 + EXTERNALIZED_HEAD_ESTIMATE
                }
                _ => operation.encoded_len(),
            })
            .sum()
    };

    let limit = MAX_BATCH_PAYLOAD - 4;
    let total = wal_size(&head) + rows.iter().map(|row| wal_size(row)).sum::<usize>();
    if total > limit {
        return Err(refuse(format!(
            "the write holds {total} bytes, which exceeds the {limit} bytes that one write may \
             hold; run it as several statements, so that each of them is written whole"
        )));
    }
    let chunked_payload_bytes: usize = head
        .iter()
        .chain(rows.iter().flatten())
        .filter_map(is_externalized)
        .fold(0usize, |acc, len| acc.saturating_add(len));
    if chunked_payload_bytes > crate::versioned::MAX_CHUNKED_VALUE {
        return Err(refuse(format!(
            "the write holds {chunked_payload_bytes} bytes of externalized payloads, which exceeds \
             the {} bytes that one statement may store",
            crate::versioned::MAX_CHUNKED_VALUE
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

pub(crate) fn plain(error: &SpydError) -> String {
    match error {
        SpydError::Query(QueryError::TypeError(message)) => message.clone(),
        other => other.to_string(),
    }
}
