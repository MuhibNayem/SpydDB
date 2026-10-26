//! The database: SonicQL statements against a store.
//!
//! [`Database::execute`] parses a statement, analyzes it against the
//! catalog, binds its parameters, and runs it. A value bound to a parameter
//! is a value and never text, so it can never change what a statement does.
//!
//! Reads run beside each other and beside writes, without locks. A write
//! takes the lock of its collection first and only then reads the catalog,
//! so it always writes under the identifier that the collection has: a
//! truncate or a drop that ran while the write waited is seen, and the write
//! never lands under the identifier that the collection left behind. A
//! change of the catalog takes the lock of the catalog and the lock of the
//! collection it changes.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use sonic_core::config::SonicConfig;
use sonic_core::error::QueryError;
use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};
use sonic_storage::{BatchOperation, StorageEngine};

use crate::analyzer::{Bound, SystemReport, analyze, bind};
use crate::ast::{Name, OperationKind, Source, Statement, StatementKind};
use crate::catalog::{Catalog, CatalogChange, CollectionSchema, index_prefix, prefix_end};
use crate::diagnostic::semantic_error;
use crate::exec::{Budget, Row, RowCodec, Runtime, collect};
use crate::expr::Context;
use crate::parser::{parse, parse_statement};
use crate::plan::{Column, Plan};
use crate::write::{Sequence, Writer};

/// The limits that keep one statement from exhausting the database.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Most rows that a statement returns.
    pub max_result_rows: usize,
    /// Most memory that a statement may hold in rows that it remembers,
    /// such as the rows of a sort.
    pub max_query_memory: usize,
    /// Most rows that one write may change.
    pub max_write_rows: usize,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            max_result_rows: 1_000_000,
            max_query_memory: 256 * 1024 * 1024,
            max_write_rows: 1_000_000,
        }
    }
}

/// A column of a result.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultColumn {
    pub name: String,
    pub data_type: DataType,
}

/// What a statement did.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct QueryResult {
    pub columns: Vec<ResultColumn>,
    pub rows: Vec<Row>,
    /// The rows that a write changed.
    pub affected: u64,
    /// What a statement that returns no rows did, in words.
    pub message: Option<String>,
}

impl QueryResult {
    fn of_rows(columns: &[Column], rows: Vec<Row>) -> QueryResult {
        QueryResult {
            columns: columns
                .iter()
                .map(|column| ResultColumn {
                    name: column.name.clone(),
                    data_type: column.ty.data_type(),
                })
                .collect(),
            rows,
            affected: 0,
            message: None,
        }
    }

    fn of_message(message: impl Into<String>) -> QueryResult {
        QueryResult {
            message: Some(message.into()),
            ..QueryResult::default()
        }
    }

    /// The values of the column called `name`, for tests and tools.
    pub fn column(&self, name: &str) -> Option<Vec<Value>> {
        let position = self.columns.iter().position(|column| column.name == name)?;
        Some(self.rows.iter().map(|row| row[position].clone()).collect())
    }
}

/// A statement that is running.
struct Active {
    text: String,
    started: Instant,
}

/// A SonicDB database.
pub struct Database {
    engine: StorageEngine,
    catalog: ArcSwap<Catalog>,
    /// Held by every change of the catalog.
    catalog_lock: Mutex<()>,
    /// The lock of every collection, by identifier, held by its writes.
    collection_locks: Mutex<HashMap<u32, Arc<Mutex<()>>>>,
    sequences: Mutex<HashMap<u32, Sequence>>,
    active: Mutex<HashMap<u64, Active>>,
    next_query: AtomicU64,
    limits: Limits,
    /// Whether the optimizer may choose how rows are found; turned off only
    /// to check that its choices never change an answer.
    access_paths: bool,
}

impl Database {
    /// Open the database stored as `config` describes, creating it when the
    /// store is new.
    pub fn open(config: &SonicConfig) -> SonicResult<Database> {
        Database::open_with(config, Limits::default())
    }

    /// Open the database with the given limits.
    pub fn open_with(config: &SonicConfig, limits: Limits) -> SonicResult<Database> {
        let engine = StorageEngine::open(config)?;
        let (start, end) = Catalog::key_range();
        let entries: Vec<(Vec<u8>, Vec<u8>)> = engine
            .range(&start, Some(&end), 1_024)
            .collect::<SonicResult<_>>()?;
        let catalog = Catalog::load(entries)?;
        let database = Database {
            engine,
            catalog: ArcSwap::from_pointee(catalog),
            catalog_lock: Mutex::new(()),
            collection_locks: Mutex::new(HashMap::new()),
            sequences: Mutex::new(HashMap::new()),
            active: Mutex::new(HashMap::new()),
            next_query: AtomicU64::new(1),
            limits,
            access_paths: true,
        };
        database.remove_unfinished_indexes()?;
        Ok(database)
    }

    /// Turn off the choice of indexes and key ranges, so that every scan
    /// reads every row. Results never differ; only the work does.
    #[doc(hidden)]
    pub fn without_access_paths(mut self) -> Database {
        self.access_paths = false;
        self
    }

    /// The storage engine under the database.
    pub fn engine(&self) -> &StorageEngine {
        &self.engine
    }

    /// The catalog as it is now.
    pub fn catalog(&self) -> Arc<Catalog> {
        self.catalog.load_full()
    }

    /// Run one statement without parameters.
    pub fn execute(&self, source: &str) -> SonicResult<QueryResult> {
        self.execute_with(source, &[])
    }

    /// Run one statement with the values of its numbered parameters, `$1`
    /// first.
    pub fn execute_with(&self, source: &str, parameters: &[Value]) -> SonicResult<QueryResult> {
        let statement = parse_statement(source)?;
        self.run(&statement, source, parameters, &HashMap::new())
    }

    /// Run one statement with the values of its named parameters.
    pub fn execute_named(
        &self,
        source: &str,
        parameters: &HashMap<String, Value>,
    ) -> SonicResult<QueryResult> {
        let statement = parse_statement(source)?;
        self.run(&statement, source, &[], parameters)
    }

    /// Run every statement of `source` in order, stopping at the first that
    /// fails.
    pub fn execute_script(&self, source: &str) -> SonicResult<Vec<QueryResult>> {
        let script = parse(source)?;
        let mut results = Vec::with_capacity(script.statements.len());
        for statement in &script.statements {
            results.push(self.run(statement, source, &[], &HashMap::new())?);
        }
        Ok(results)
    }

    fn run(
        &self,
        statement: &Statement,
        source: &str,
        positional: &[Value],
        named: &HashMap<String, Value>,
    ) -> SonicResult<QueryResult> {
        let id = self.next_query.fetch_add(1, Ordering::Relaxed);
        let text: String = source[statement.span.start..statement.span.end]
            .chars()
            .take(256)
            .collect();
        self.active.lock().insert(
            id,
            Active {
                text,
                started: Instant::now(),
            },
        );
        let result = self.dispatch(statement, source, positional, named);
        self.active.lock().remove(&id);
        result
    }

    fn dispatch(
        &self,
        statement: &Statement,
        source: &str,
        positional: &[Value],
        named: &HashMap<String, Value>,
    ) -> SonicResult<QueryResult> {
        // A write locks its collection before it reads the catalog, and
        // tries again when the collection moved while it waited.
        if let Some(name) = written_collection(statement) {
            loop {
                let catalog = self.catalog.load_full();
                let Some(collection) = catalog.collection(&name.value) else {
                    // The analyzer reports the missing collection where it
                    // is named.
                    analyze(statement, &catalog, source)?;
                    return Err(SonicError::Internal(
                        "a missing collection was analyzed".to_owned(),
                    ));
                };
                let lock = self.lock_of(collection.id);
                let _guard = lock.lock();
                let current = self.catalog.load_full();
                if current
                    .collection(&name.value)
                    .map(|collection| collection.id)
                    != Some(collection.id)
                {
                    continue;
                }
                let (bound, parameters) = analyze(statement, &current, source)?;
                let values = bind(&parameters, positional, named)?;
                return self.execute_bound(&bound, &current, &values);
            }
        }
        let catalog = self.catalog.load_full();
        let (bound, parameters) = analyze(statement, &catalog, source)?;
        let values = bind(&parameters, positional, named)?;
        match &bound {
            Bound::CreateCollection(definition) => {
                let _catalog = self.catalog_lock.lock();
                let catalog = self.catalog.load_full();
                match catalog.create_collection(definition, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created collection {}",
                            definition.name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "collection {} exists",
                        definition.name.value
                    ))),
                }
            }
            Bound::DropCollection { name, if_exists } => {
                let _catalog = self.catalog_lock.lock();
                let Some(collection) = self.catalog.load().collection(&name.value).cloned() else {
                    return match self
                        .catalog
                        .load()
                        .drop_collection(name, *if_exists, source)?
                    {
                        Some(_) => unreachable!("the collection does not exist"),
                        None => Ok(QueryResult::of_message(format!(
                            "collection {} does not exist",
                            name.value
                        ))),
                    };
                };
                let lock = self.lock_of(collection.id);
                let _collection = lock.lock();
                let change = self
                    .catalog
                    .load()
                    .drop_collection(name, *if_exists, source)?
                    .expect("the collection exists under the catalog lock");
                self.apply(change)?;
                self.sequences.lock().remove(&collection.id);
                Ok(QueryResult::of_message(format!(
                    "dropped collection {}",
                    name.value
                )))
            }
            Bound::TruncateCollection { name } => self.truncate(name, source),
            Bound::CreateIndex { collection, index } => {
                self.create_index(collection, index, source)
            }
            Bound::DropIndex {
                name,
                collection,
                if_exists,
            } => self.drop_index(name, collection, *if_exists, source),
            Bound::AlterCollection(alter) => self.alter(alter, source),
            _ => self.execute_bound(&bound, &catalog, &values),
        }
    }

    fn now() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_micros() as i64)
            .unwrap_or(0)
    }

    fn execute_bound(
        &self,
        bound: &Bound,
        catalog: &Catalog,
        values: &[Value],
    ) -> SonicResult<QueryResult> {
        let budget = Budget::new(self.limits.max_query_memory);
        let runtime = Runtime {
            engine: &self.engine,
            context: Context {
                parameters: values,
                now: Database::now(),
            },
            budget: &budget,
        };
        match bound {
            Bound::Query(plan) => {
                let plan = self.optimize(plan.clone());
                let rows = collect(&plan, &runtime, self.limits.max_result_rows)?;
                Ok(QueryResult::of_rows(plan.columns(), rows))
            }
            Bound::Explain { analyze, statement } => {
                let plan = match statement.as_ref() {
                    Bound::Query(plan) => self.optimize(plan.clone()),
                    Bound::Update(update) => self.optimize(update.target.clone()),
                    Bound::Delete(delete) => self.optimize(delete.target.clone()),
                    _ => {
                        return Err(QueryError::TypeError(
                            "`explain` shows the plan of a read".to_owned(),
                        )
                        .into());
                    }
                };
                let mut lines: Vec<String> = plan.to_string().lines().map(str::to_owned).collect();
                if *analyze {
                    let started = Instant::now();
                    let rows = collect(&plan, &runtime, self.limits.max_result_rows)?;
                    lines.push(format!(
                        "returned {} rows in {:.3} ms",
                        rows.len(),
                        started.elapsed().as_secs_f64() * 1_000.0
                    ));
                }
                let column = Column {
                    name: "plan".to_owned(),
                    qualifier: None,
                    ty: crate::types::Type::Data(DataType::Text),
                };
                let rows = lines
                    .into_iter()
                    .map(|line| vec![Value::Text(Arc::from(line))])
                    .collect();
                Ok(QueryResult::of_rows(&[column], rows))
            }
            Bound::Insert(insert) => {
                self.write(insert.collection.id, catalog, &runtime, |writer| {
                    writer.insert(insert)
                })
            }
            Bound::Update(update) => {
                self.write(update.collection.id, catalog, &runtime, |writer| {
                    writer.update(update)
                })
            }
            Bound::Delete(delete) => {
                self.write(delete.collection.id, catalog, &runtime, |writer| {
                    writer.delete(delete)
                })
            }
            Bound::System(report) => self.report(report, catalog),
            Bound::CreateCollection(_)
            | Bound::DropCollection { .. }
            | Bound::TruncateCollection { .. }
            | Bound::CreateIndex { .. }
            | Bound::DropIndex { .. }
            | Bound::AlterCollection(_) => Err(SonicError::Internal(
                "a change of the catalog reached the executor".to_owned(),
            )),
        }
    }

    fn optimize(&self, plan: Plan) -> Plan {
        if self.access_paths {
            plan.optimize()
        } else {
            plan.optimize_without_access_paths()
        }
    }

    fn write(
        &self,
        collection: u32,
        catalog: &Catalog,
        runtime: &Runtime<'_>,
        run: impl FnOnce(&mut Writer<'_>) -> SonicResult<crate::write::Written>,
    ) -> SonicResult<QueryResult> {
        let mut sequence = match self.sequences.lock().get(&collection) {
            Some(sequence) => *sequence,
            None => Sequence::load(&self.engine, collection)?,
        };
        let mut writer = Writer {
            runtime,
            catalog,
            sequence: &mut sequence,
            max_rows: self.limits.max_write_rows,
            access_paths: self.access_paths,
        };
        let written = run(&mut writer)?;
        self.sequences.lock().insert(collection, sequence);
        let mut result = QueryResult {
            affected: written.affected,
            ..QueryResult::default()
        };
        if let Some(rows) = written.returned {
            result.rows = rows;
        }
        Ok(result)
    }

    // ------------------------------------------------------------ locking

    fn lock_of(&self, collection: u32) -> Arc<Mutex<()>> {
        Arc::clone(
            self.collection_locks
                .lock()
                .entry(collection)
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    /// Store a change of the catalog, then install it.
    fn apply(&self, change: CatalogChange) -> SonicResult<()> {
        self.engine.write_batch(&change.operations)?;
        self.catalog.store(Arc::new(change.catalog));
        Ok(())
    }

    fn truncate(&self, name: &Name, source: &str) -> SonicResult<QueryResult> {
        let _catalog = self.catalog_lock.lock();
        let catalog = self.catalog.load_full();
        let Some(collection) = catalog.collection(&name.value).cloned() else {
            return Err(catalog
                .truncate_collection(name, source, None)
                .err()
                .expect("the collection is missing"));
        };
        let lock = self.lock_of(collection.id);
        let _collection = lock.lock();
        // The counter moves with the collection, so identifiers keep rising.
        let sequence = match self.sequences.lock().get(&collection.id) {
            Some(sequence) => *sequence,
            None => Sequence::load(&self.engine, collection.id)?,
        };
        let stored = (sequence.reserved > 0 || sequence.next > 1).then(|| {
            sequence
                .next
                .saturating_sub(1)
                .max(sequence.reserved)
                .to_le_bytes()
                .to_vec()
        });
        let change = self
            .catalog
            .load()
            .truncate_collection(name, source, stored)?;
        let moved = change
            .catalog
            .collection(&name.value)
            .expect("the collection moved")
            .id;
        self.apply(change)?;
        let mut sequences = self.sequences.lock();
        sequences.remove(&collection.id);
        sequences.remove(&moved);
        Ok(QueryResult::of_message(format!(
            "truncated collection {}",
            name.value
        )))
    }

    /// Create an index on a collection that may hold rows.
    ///
    /// The index is stored as building, with its identifier, before any of
    /// its entries is written, then filled from the rows, then stored as
    /// ready. A crash in between leaves an index that the next open removes,
    /// and entries under an identifier that is never handed out again.
    fn create_index(
        &self,
        collection_name: &Name,
        definition: &crate::ast::IndexDefinition,
        source: &str,
    ) -> SonicResult<QueryResult> {
        let _catalog = self.catalog_lock.lock();
        let collection = self.existing(collection_name, source)?;
        let lock = self.lock_of(collection.id);
        let _collection = lock.lock();
        self.build_index(collection_name, definition, source)?;
        Ok(QueryResult::of_message(format!(
            "created index {} on {}",
            definition.name.value, collection_name.value
        )))
    }

    /// The collection called `name`, or the error that it does not exist.
    fn existing(&self, name: &Name, source: &str) -> SonicResult<Arc<CollectionSchema>> {
        self.catalog
            .load()
            .collection(&name.value)
            .cloned()
            .ok_or_else(|| {
                semantic_error(
                    source,
                    name.span,
                    format!("there is no collection `{}`", name.value),
                )
            })
    }

    /// Build an index on a collection whose locks the caller holds.
    fn build_index(
        &self,
        collection_name: &Name,
        definition: &crate::ast::IndexDefinition,
        source: &str,
    ) -> SonicResult<()> {
        let collection = self.existing(collection_name, source)?;
        let mut building = CollectionSchema::clone(&collection);
        building.add_index(definition, source)?;
        building.version += 1;
        let index = {
            let index = building.indexes.last_mut().expect("the index was added");
            index.building = true;
            index.clone()
        };
        // The index and its identifier are stored, and installed, before
        // any entry is written; readers never use an index that is building.
        let staged = self.catalog.load().replace_collection(building.clone())?;
        self.apply(staged)?;

        if let Err(error) = self.fill_index(&collection, &index, &building) {
            // The index is removed again; its entries are left under an
            // identifier that is never handed out again.
            let mut removed = building.clone();
            removed.indexes.retain(|existing| existing.id != index.id);
            removed.version += 1;
            let change = self.catalog.load().replace_collection(removed)?;
            self.apply(change)?;
            return Err(match error {
                SonicError::Query(QueryError::TypeError(message)) => {
                    semantic_error(source, definition.name.span, message)
                }
                other => other,
            });
        }

        let mut ready = building;
        if let Some(index) = ready
            .indexes
            .iter_mut()
            .find(|existing| existing.id == index.id)
        {
            index.building = false;
        }
        ready.version += 1;
        let change = self.catalog.load().replace_collection(ready)?;
        self.apply(change)
    }

    fn drop_index(
        &self,
        name: &Name,
        collection_name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SonicResult<QueryResult> {
        let _catalog = self.catalog_lock.lock();
        let collection = self.existing(collection_name, source)?;
        let lock = self.lock_of(collection.id);
        let _collection = lock.lock();
        if collection.index(&name.value).is_none() && if_exists {
            return Ok(QueryResult::of_message(format!(
                "index {} does not exist",
                name.value
            )));
        }
        let mut changed = CollectionSchema::clone(&collection);
        changed.drop_index(name, source)?;
        changed.version += 1;
        let change = self.catalog.load().replace_collection(changed)?;
        self.apply(change)?;
        Ok(QueryResult::of_message(format!(
            "dropped index {} on {}",
            name.value, collection_name.value
        )))
    }

    /// Change a collection. The changes apply in order, and each one is
    /// stored before the next, so an index added after a field can hold it.
    fn alter(&self, alter: &crate::ast::AlterCollection, source: &str) -> SonicResult<QueryResult> {
        use crate::ast::CollectionChange;
        let _catalog = self.catalog_lock.lock();
        let collection = self.existing(&alter.name, source)?;
        let lock = self.lock_of(collection.id);
        let _collection = lock.lock();
        for change in &alter.changes {
            if let CollectionChange::AddIndex(index) = change {
                self.build_index(&alter.name, index, source)?;
                continue;
            }
            let mut changed = CollectionSchema::clone(&*self.existing(&alter.name, source)?);
            match change {
                CollectionChange::AddField(field) => {
                    changed.add_field(field, source)?;
                    let added = changed.fields.last_mut().expect("the field was added");
                    // The rows that exist hold the default, computed now.
                    if let Some(text) = added.default.clone() {
                        let expr = crate::analyzer::default_expression(
                            &text,
                            &added.data_type,
                            &self.catalog.load(),
                        )?;
                        let context = Context {
                            parameters: &[],
                            now: Database::now(),
                        };
                        let value =
                            crate::types::coerce(&expr.eval(&[], &context)?, &added.data_type)?;
                        added.missing = (!matches!(value, Value::Null)).then_some(value);
                    }
                }
                CollectionChange::DropField(name) => changed.drop_field(name, source)?,
                CollectionChange::RenameField { from, to } => {
                    changed.rename_field(from, to, source)?;
                }
                CollectionChange::DropIndex(name) => changed.drop_index(name, source)?,
                CollectionChange::AddIndex(_) => unreachable!("handled above"),
            }
            changed.version += 1;
            let change = self.catalog.load().replace_collection(changed)?;
            self.apply(change)?;
        }
        Ok(QueryResult::of_message(format!(
            "altered collection {}",
            alter.name.value
        )))
    }

    fn fill_index(
        &self,
        collection: &Arc<CollectionSchema>,
        index: &crate::catalog::IndexSchema,
        schema: &CollectionSchema,
    ) -> SonicResult<()> {
        let codec = RowCodec::new(Arc::new(schema.clone()));
        let prefix = index_prefix(collection.id, crate::catalog::PRIMARY_INDEX);
        let end = prefix_end(&prefix);
        let mut batch: Vec<BatchOperation> = Vec::new();
        let mut used = 0usize;
        // The unique values of the entries that the batch holds; earlier
        // batches are in the store, where the check finds them.
        let mut pending: HashSet<Vec<u8>> = HashSet::new();
        // A unique value is checked against the entries written so far,
        // those still in the batch and those already in the store.
        for entry in self.engine.range(&prefix, end.as_deref(), 512) {
            let (key, value) = entry?;
            let row = codec.decode(&key, &value)?;
            let entry = codec.index_key(index, &row)?;
            if entry.len() > sonic_storage::MAX_KEY_SIZE {
                return Err(QueryError::TypeError(format!(
                    "an entry of the index `{}` takes {} bytes, more than a key may",
                    index.name,
                    entry.len()
                ))
                .into());
            }
            if index.unique
                && !index
                    .fields
                    .iter()
                    .any(|id| matches!(row[codec.position(*id)], Value::Null))
            {
                let values = codec.index_values_prefix(index, &row)?;
                let values_end = prefix_end(&values);
                let repeated = !pending.insert(values.clone());
                let stored = self.engine.scan_batch(&values, values_end.as_deref(), 1)?;
                if repeated || !stored.entries.is_empty() {
                    return Err(QueryError::TypeError(format!(
                        "the rows of `{}` hold a value twice, so the unique index `{}` cannot be built",
                        collection.name, index.name
                    ))
                    .into());
                }
            }
            used += entry.len() + 9;
            batch.push(BatchOperation::Put {
                key: entry,
                value: Vec::new(),
            });
            if used > sonic_storage::MAX_BATCH_PAYLOAD / 2 {
                self.engine.write_batch(&batch)?;
                batch.clear();
                pending.clear();
                used = 0;
            }
        }
        if !batch.is_empty() {
            self.engine.write_batch(&batch)?;
        }
        Ok(())
    }

    /// Remove the indexes that a crash left building.
    fn remove_unfinished_indexes(&self) -> SonicResult<()> {
        let catalog = self.catalog.load_full();
        for collection in catalog.collections() {
            if collection.indexes.iter().any(|index| index.building) {
                let mut repaired = CollectionSchema::clone(collection);
                repaired.indexes.retain(|index| !index.building);
                repaired.version += 1;
                let change = self.catalog.load().replace_collection(repaired)?;
                self.apply(change)?;
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------ reports

    fn report(&self, report: &SystemReport, catalog: &Catalog) -> SonicResult<QueryResult> {
        let stats = self.engine.stats();
        let text = |value: &str| Value::Text(Arc::from(value));
        let metric = |name: &str, value: u64| vec![text(name), Value::U64(value)];
        let rows: Vec<Row> = match report {
            SystemReport::BufferPool => vec![
                metric("hits", stats.pool_hits),
                metric("misses", stats.pool_misses),
                metric("resident_pages", stats.resident_pages),
                metric("flushed_pages", stats.flushed_pages),
            ],
            SystemReport::Wal => vec![
                metric("last_lsn", stats.last_lsn),
                metric("segments", stats.wal_segments as u64),
            ],
            SystemReport::Storage => vec![
                metric("allocated_pages", stats.allocated_pages),
                metric("free_pages", stats.free_pages),
                metric("memtable_bytes", stats.memtable_bytes as u64),
                metric("frozen_memtables", stats.immutable_memtables as u64),
            ],
            SystemReport::Collections => {
                let mut names: Vec<&Arc<CollectionSchema>> = catalog.collections().collect();
                names.sort_by(|a, b| a.name.cmp(&b.name));
                let columns = [
                    column("collection", DataType::Text),
                    column("fields", DataType::U64),
                    column("indexes", DataType::U64),
                ];
                let rows = names
                    .into_iter()
                    .map(|collection| {
                        vec![
                            text(&collection.name),
                            Value::U64(collection.live_fields().count() as u64),
                            Value::U64(collection.indexes.len() as u64),
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
            }
            SystemReport::Collection(name) => {
                let collection = catalog.collection(name).cloned().ok_or_else(|| {
                    SonicError::from(QueryError::CollectionNotFound(name.clone()))
                })?;
                let codec = RowCodec::new(Arc::clone(&collection));
                let prefix = codec.row_prefix();
                let end = prefix_end(&prefix);
                let (mut count, mut bytes) = (0u64, 0u64);
                for entry in self.engine.range(&prefix, end.as_deref(), 1_024) {
                    let (key, value) = entry?;
                    count += 1;
                    bytes += (key.len() + value.len()) as u64;
                }
                vec![
                    metric("rows", count),
                    metric("bytes", bytes),
                    metric("fields", collection.live_fields().count() as u64),
                    metric("indexes", collection.indexes.len() as u64),
                    metric("version", u64::from(collection.version)),
                ]
            }
            SystemReport::Queries => {
                let active = self.active.lock();
                let mut queries: Vec<(&u64, &Active)> = active.iter().collect();
                queries.sort_by_key(|(id, _)| **id);
                let columns = [
                    column("id", DataType::U64),
                    column("elapsed_ms", DataType::F64),
                    column("query", DataType::Text),
                ];
                let rows = queries
                    .into_iter()
                    .map(|(id, query)| {
                        vec![
                            Value::U64(*id),
                            Value::F64(query.started.elapsed().as_secs_f64() * 1_000.0),
                            text(&query.text),
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
            }
        };
        Ok(QueryResult::of_rows(
            &[
                column("metric", DataType::Text),
                column("value", DataType::U64),
            ],
            rows,
        ))
    }
}

fn column(name: &str, data_type: DataType) -> Column {
    Column {
        name: name.to_owned(),
        qualifier: None,
        ty: crate::types::Type::Data(data_type),
    }
}

/// The collection that a statement writes rows of, if it writes rows.
fn written_collection(statement: &Statement) -> Option<&Name> {
    let StatementKind::Query(query) = &statement.kind else {
        return None;
    };
    let writes = query.operations.iter().any(|operation| {
        matches!(
            operation.kind,
            OperationKind::Insert(_)
                | OperationKind::Upsert { .. }
                | OperationKind::Set(_)
                | OperationKind::Delete
        )
    });
    match &query.source {
        Source::Collection(name) if writes => Some(name),
        _ => None,
    }
}
