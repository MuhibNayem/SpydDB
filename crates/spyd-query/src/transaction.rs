//! Concurrent MVCC snapshot transactions with a private write overlay and
//! serializable SSI validation.
//!
//! Multiple snapshot transactions execute concurrently without holding a
//! global writer lock during their lifetime. Reads observe a consistent MVCC
//! snapshot merged with the transaction's own overlay writes (read-your-writes).
//! Reads, range scans, and writes are tracked locally in the overlay during
//! execution with zero contention on the shared serialization graph, and
//! validated atomically against the SSI serialization graph and commit clock at
//! commit time.
//!
//! Catalog changes use the same overlay. A transaction reads a private clone
//! of the catalog, DDL writes catalog entries into the overlay, and commit
//! installs the new catalog only after the atomic data batch succeeds. A
//! catalog generation captured at begin detects a conflicting schema change.
//!
//! Savepoints snapshot the overlay's writes, the private catalog, and pending
//! reclaims. Rolling back to a savepoint restores them; reads and scanned ranges
//! collected after the savepoint stay recorded conservatively.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::{Mutex, RwLockReadGuard};
use spyd_core::SpydResult;
use spyd_core::error::QueryError;
use spyd_core::types::datum::Value;
use spyd_storage::{BatchOperation, ScanBatch};

use crate::CancellationToken;
use crate::catalog::{CollectionSchema, DATA_NAMESPACE};
use crate::database::{Database, Execution, QueryStreamSink};
use crate::security::Session;
use crate::store::Store;
use crate::versioned::{CommitClock, VersionedStore};

/// Key ranges a transaction scanned, as `[start, end)`.
pub(crate) type ScannedRanges = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// A private write set laid over the base store.
struct OverlayState {
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    reads: HashSet<Vec<u8>>,
    ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    bytes: usize,
    overlay_savepoints: Vec<(String, OverlaySnapshot)>,
}

pub(crate) struct Overlay<'a> {
    base: &'a dyn Store,
    clock: &'a CommitClock,
    snapshot: u64,
    state: Mutex<OverlayState>,
    max_bytes: usize,
    row_locks: &'a crate::row_lock::RowLocks,
    id: u64,
    has_skip_locked: AtomicBool,
    skip_locked_collections: Mutex<HashSet<u32>>,
}

/// Extracted write/read sets ready for atomic commit-time SSI validation.
pub(crate) struct OverlayCommit<'a> {
    base: &'a dyn Store,
    clock: &'a CommitClock,
    snapshot: u64,
    operations: Vec<BatchOperation>,
    reads_vec: Vec<Vec<u8>>,
    pub(crate) reads: HashSet<Vec<u8>>,
    pub(crate) ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub(crate) writes: HashSet<Vec<u8>>,
}

impl<'a> OverlayCommit<'a> {
    pub(crate) fn publish_with_image(
        &self,
        catalog: Option<&crate::catalog::Catalog>,
    ) -> SpydResult<crate::versioned::PublishedCommit<'a>> {
        if self.operations.is_empty() {
            return Ok(crate::versioned::PublishedCommit::read_only(self.clock));
        }
        VersionedStore::new(self.base, self.clock, self.snapshot).publish_with_extra(
            &self.operations,
            Some(self.snapshot),
            &self.reads_vec,
            |sequence| match catalog {
                Some(catalog) => crate::catalog_image::operations(catalog, sequence),
                None => Ok(Vec::new()),
            },
        )
    }
}

/// The write state of an overlay at a savepoint.
#[derive(Clone)]
struct OverlaySnapshot {
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    bytes: usize,
}

impl<'a> Overlay<'a> {
    pub(crate) fn new(
        base: &'a dyn Store,
        clock: &'a CommitClock,
        snapshot: u64,
        max_bytes: usize,
        serialization: &'a crate::serialization::SerializationGraph,
        id: u64,
    ) -> Overlay<'a> {
        Overlay {
            base,
            clock,
            snapshot,
            state: Mutex::new(OverlayState {
                writes: BTreeMap::new(),
                reads: HashSet::new(),
                ranges: Vec::new(),
                bytes: 0,
                overlay_savepoints: Vec::new(),
            }),
            max_bytes,
            row_locks: &serialization.row_locks,
            id,
            has_skip_locked: AtomicBool::new(false),
            skip_locked_collections: Mutex::new(HashSet::new()),
        }
    }

    fn snapshot(&self) -> OverlaySnapshot {
        let state = self.state.lock();
        OverlaySnapshot {
            writes: state.writes.clone(),
            bytes: state.bytes,
        }
    }

    /// Restore the writes of a savepoint. Reads and ranges stay recorded:
    /// keeping a read that a rolled-back statement made can only add a
    /// conservative serialization dependency.
    fn restore(&self, snapshot: &OverlaySnapshot) {
        let mut state = self.state.lock();
        state.writes = snapshot.writes.clone();
        state.bytes = snapshot.bytes;
    }

    pub(crate) fn into_commit_parts(self) -> OverlayCommit<'a> {
        let state = self.state.into_inner();
        let writes: HashSet<Vec<u8>> = state
            .writes
            .keys()
            .filter(|key| key.first() == Some(&DATA_NAMESPACE))
            .cloned()
            .collect();
        let operations: Vec<BatchOperation> = state
            .writes
            .into_iter()
            .map(|(key, value)| match value {
                Some(value) => BatchOperation::Put { key, value },
                None => BatchOperation::Delete { key },
            })
            .collect();
        let reads_vec: Vec<Vec<u8>> = state.reads.iter().cloned().collect();
        OverlayCommit {
            base: self.base,
            clock: self.clock,
            snapshot: self.snapshot,
            operations,
            reads_vec,
            reads: state.reads,
            ranges: state.ranges,
            writes,
        }
    }

    pub(crate) fn has_writes(&self) -> bool {
        !self.state.lock().writes.is_empty()
    }

    /// The commit sequence the transaction read at.
    pub(crate) fn snapshot_sequence(&self) -> u64 {
        self.snapshot
    }

    /// Take the write set, the read set, and the scanned ranges: what a
    /// commit would write and what it must be protected against.
    pub(crate) fn into_writes(self) -> (Vec<BatchOperation>, Vec<Vec<u8>>, ScannedRanges) {
        let state = self.state.into_inner();
        let operations: Vec<BatchOperation> = state
            .writes
            .into_iter()
            .map(|(key, value)| match value {
                Some(value) => BatchOperation::Put { key, value },
                None => BatchOperation::Delete { key },
            })
            .collect();
        (operations, state.reads.into_iter().collect(), state.ranges)
    }

    fn set_skip_locked_collections(&self, ids: HashSet<u32>) {
        let non_empty = !ids.is_empty();
        *self.skip_locked_collections.lock() = ids;
        self.has_skip_locked.store(non_empty, Ordering::Release);
    }

    fn clear_skip_locked_collections(&self) {
        self.has_skip_locked.store(false, Ordering::Release);
        self.skip_locked_collections.lock().clear();
    }

    fn track_read(&self, key: &[u8]) -> bool {
        if key.first() != Some(&DATA_NAMESPACE) {
            return false;
        }
        if !self.has_skip_locked.load(Ordering::Acquire) {
            return true;
        }
        let collection_bytes = if key.get(1..5) == Some(&[0; 4])
            && key.get(5) == Some(&crate::catalog::TENANT_ROW_MARKER)
        {
            key.get(14..18)
        } else {
            key.get(1..5)
        };
        let Some(bytes) = collection_bytes else {
            return true;
        };
        let Ok(arr): Result<[u8; 4], _> = bytes.try_into() else {
            return true;
        };
        !self
            .skip_locked_collections
            .lock()
            .contains(&u32::from_be_bytes(arr))
    }

    fn read_view(&self) -> VersionedStore<'a> {
        VersionedStore::new(self.base, self.clock, self.snapshot)
    }
}

impl Store for Overlay<'_> {
    fn get(&self, key: &[u8]) -> SpydResult<Option<Vec<u8>>> {
        if let Some(value) = self.state.lock().writes.get(key) {
            return Ok(value.clone());
        }
        let value = self.read_view().get(key)?;
        if self.track_read(key) {
            self.state.lock().reads.insert(key.to_vec());
        }
        Ok(value)
    }

    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SpydResult<ScanBatch> {
        let limit = limit.max(1);
        let overlay: Vec<(Vec<u8>, Option<Vec<u8>>)> = {
            let mut state = self.state.lock();
            if self.track_read(start) {
                let range = (start.to_vec(), end.map(Vec::from));
                if !state.ranges.contains(&range) {
                    state.ranges.push(range);
                }
            }
            state
                .writes
                .range(start.to_vec()..)
                .take_while(|(key, _)| end.is_none_or(|end| key.as_slice() < end))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        };
        let base = self
            .read_view()
            .scan_batch(start, end, limit.saturating_add(overlay.len()))?;
        {
            let mut state = self.state.lock();
            for (key, _) in &base.entries {
                if self.track_read(key) {
                    state.reads.insert(key.clone());
                }
            }
        }
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = base.entries.into_iter().collect();
        for (key, value) in overlay {
            match value {
                Some(value) => {
                    merged.insert(key, value);
                }
                None => {
                    merged.remove(&key);
                }
            }
        }
        let all: Vec<(Vec<u8>, Vec<u8>)> = merged.into_iter().collect();
        if all.len() > limit {
            let entries = all[..limit].to_vec();
            let resume = successor(&entries.last().expect("a non-empty batch").0);
            return Ok(ScanBatch { entries, resume });
        }
        let resume = match (base.resume, all.last()) {
            (Some(base_resume), Some((last, _))) if last < &base_resume => Some(base_resume),
            (Some(_), Some((last, _))) => successor(last),
            (Some(base_resume), None) => Some(base_resume),
            (None, _) => None,
        };
        Ok(ScanBatch {
            entries: all,
            resume,
        })
    }

    fn lock_row(
        &self,
        key: &[u8],
        mode: crate::LockMode,
        policy: crate::LockPolicy,
        check: &dyn Fn() -> SpydResult<()>,
    ) -> SpydResult<bool> {
        let marker = self.row_locks.marker(self.id);
        if !self
            .row_locks
            .acquire_checked(self.id, key, mode, policy, check)?
        {
            return Ok(false);
        }
        if self.clock.prepared_write_holder(key).is_some() {
            self.row_locks.release_after(self.id, marker);
            if policy == crate::LockPolicy::SkipLocked {
                return Ok(false);
            }
            return Err(QueryError::LockUnavailable(
                "row is held by a prepared distributed transaction".into(),
            )
            .into());
        }
        if let Err(error) = self.read_view().check_conflict(key, Some(self.snapshot)) {
            self.row_locks.release_after(self.id, marker);
            if policy == crate::LockPolicy::SkipLocked
                && matches!(
                    error,
                    spyd_core::SpydError::Query(QueryError::SerializationConflict(_))
                )
            {
                return Ok(false);
            }
            return Err(error);
        }
        self.state.lock().reads.insert(key.to_vec());
        Ok(true)
    }

    fn lock_marker(&self) -> usize {
        self.row_locks.marker(self.id)
    }

    fn release_locks_after(&self, marker: usize) {
        self.row_locks.release_after(self.id, marker);
    }

    fn write_batch(&self, operations: &[BatchOperation]) -> SpydResult<()> {
        let mut state = self.state.lock();
        for operation in operations {
            let (key, value) = match operation {
                BatchOperation::Put { key, value } => (key, Some(value)),
                BatchOperation::Delete { key } => (key, None),
            };
            let added = key.len() + value.map_or(0, Vec::len) + 48;
            if state.bytes.saturating_add(added) > self.max_bytes {
                return Err(QueryError::ResourceBudgetExceeded(format!(
                    "the transaction writes more than the {} MiB that it may hold; commit some \
                     work and start another transaction",
                    self.max_bytes / (1024 * 1024)
                ))
                .into());
            }
            state.bytes += added;
            state.writes.insert(key.clone(), value.cloned());
        }
        Ok(())
    }

    fn overlay_savepoint(&self, name: &str) -> SpydResult<bool> {
        if name.is_empty() {
            return Err(spyd_core::SpydError::InvalidArgument(
                "a savepoint needs a name".to_owned(),
            ));
        }
        let mut state = self.state.lock();
        let snap = OverlaySnapshot {
            writes: state.writes.clone(),
            bytes: state.bytes,
        };
        if let Some(pos) = state.overlay_savepoints.iter().position(|(n, _)| n == name) {
            state.overlay_savepoints.truncate(pos);
        }
        state.overlay_savepoints.push((name.to_owned(), snap));
        Ok(true)
    }

    fn overlay_rollback_to(&self, name: &str) -> SpydResult<()> {
        let mut state = self.state.lock();
        let Some(pos) = state.overlay_savepoints.iter().position(|(n, _)| n == name) else {
            return Err(QueryError::TypeError(format!("there is no savepoint `{name}`")).into());
        };
        let snap = state.overlay_savepoints[pos].1.clone();
        state.writes = snap.writes;
        state.bytes = snap.bytes;
        state.overlay_savepoints.truncate(pos + 1);
        Ok(())
    }

    fn overlay_release_savepoint(&self, name: &str) -> SpydResult<()> {
        let mut state = self.state.lock();
        let Some(pos) = state.overlay_savepoints.iter().position(|(n, _)| n == name) else {
            return Err(QueryError::TypeError(format!("there is no savepoint `{name}`")).into());
        };
        state.overlay_savepoints.truncate(pos);
        Ok(())
    }
}

/// A transaction handle. Dropping it rolls back.
pub struct Transaction<'a> {
    database: &'a Database,
    _backup: RwLockReadGuard<'a, ()>,
    overlay: Overlay<'a>,
    /// The catalog that this transaction sees, including its own DDL.
    catalog: crate::catalog::Catalog,
    base_generation: u64,
    replica_epoch: u64,
    replica_begin_error: Option<spyd_core::SpydError>,
    pending: Vec<PendingReclaim>,
    catalog_changed: bool,
    failed: bool,
    savepoints: Vec<Savepoint>,
    internal_savepoints: u64,
    graph: GraphGuard<'a>,
}

struct Savepoint {
    name: String,
    overlay: OverlaySnapshot,
    catalog: crate::catalog::Catalog,
    pending_len: usize,
    catalog_changed: bool,
    lock_marker: usize,
}

/// Removes an unfinished transaction from the graph when it is dropped.
struct GraphGuard<'a> {
    database: &'a Database,
    id: u64,
    done: bool,
}

impl Drop for GraphGuard<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.database.abort_transaction(self.id);
        }
    }
}

/// Work that must run after a transactional DDL commit, because it touches
/// data below the catalog and cannot be rolled back.
pub(crate) enum PendingReclaim {
    Collection(Arc<CollectionSchema>),
    Index { collection: u32, index: u16 },
    ForgetSequence(u32),
}

impl<'a> Transaction<'a> {
    pub(crate) fn new(
        database: &'a Database,
        backup: RwLockReadGuard<'a, ()>,
        overlay: Overlay<'a>,
        catalog: crate::catalog::Catalog,
        base_generation: u64,
        id: u64,
    ) -> Transaction<'a> {
        Transaction {
            database,
            _backup: backup,
            overlay,
            catalog,
            base_generation,
            replica_epoch: database.replica_epoch(),
            replica_begin_error: None,
            pending: Vec::new(),
            catalog_changed: false,
            failed: false,
            savepoints: Vec::new(),
            internal_savepoints: 0,
            graph: GraphGuard {
                database,
                id,
                done: false,
            },
        }
    }

    pub(crate) fn with_replica_begin_error(mut self, error: Option<spyd_core::SpydError>) -> Self {
        self.replica_begin_error = error;
        self
    }

    fn check_replica_epoch(&mut self) -> SpydResult<()> {
        if let Some(error) = self.replica_begin_error.take() {
            self.failed = true;
            return Err(error);
        }
        if self.replica_epoch != self.database.replica_epoch() {
            self.failed = true;
            return Err(QueryError::SerializationConflict(
                "the transaction belongs to an earlier replication epoch; roll it back and begin again".to_owned()).into());
        }
        Ok(())
    }

    fn execute_fenced(
        &mut self,
        session: &Session,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<crate::QueryResult> {
        self.check_replica_epoch()?;
        let database = self.database;
        // Collection pipelines only stage changes in the transaction overlay.
        // They can share the leader's guard until publication at COMMIT.
        let statement = self.statement(source);
        let overlay_only = statement.as_ref().is_ok_and(|statement| {
            crate::statement_need(statement) != crate::StatementNeed::Write
                || matches!(&statement.kind, crate::ast::StatementKind::Query(query)
                    if matches!(query.source, crate::ast::Source::Collection(_))
                        && !query.has_row_locks())
        });
        let replica = if overlay_only {
            database.enter_replica_read()
        } else {
            database.enter_replica()
        }
        .inspect_err(|_| self.failed = true)?;
        self.check_replica_epoch()?;
        let result = self.execute_checked(session, statement, source, parameters, cancellation);
        let succeeded = result.is_ok();
        let result = database.finish_replica(&replica, result);
        if succeeded && result.is_err() {
            self.failed = true;
        }
        result
    }

    fn statement(&self, source: &str) -> SpydResult<crate::ast::Statement> {
        crate::parse_statement(source)
    }

    fn execute_statement(
        &mut self,
        session: &Session,
        statement: &crate::ast::Statement,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<crate::QueryResult> {
        let named = HashMap::new();
        if matches!(
            statement.kind,
            crate::ast::StatementKind::Query(_)
                | crate::ast::StatementKind::Explain { .. }
                | crate::ast::StatementKind::Merge(_)
                | crate::ast::StatementKind::CallProcedure { .. }
                | crate::ast::StatementKind::GlobalSearch(_)
                | crate::ast::StatementKind::Suggest(_)
                | crate::ast::StatementKind::GraphMatch(_)
        ) {
            return self.database.run_on_store(Execution {
                session,
                store: &self.overlay,
                statement,
                source,
                positional: parameters,
                named: &named,
                cancellation,
                catalog: Some(&self.catalog),
                collection_locked: false,
                cache_context: None,
            });
        }
        if self.overlay.row_locks.marker(self.graph.id) != 0 {
            return Err(QueryError::Execution(
                "row locks cannot be combined with transactional DDL".into(),
            )
            .into());
        }
        self.database.transaction_ddl(
            session,
            &self.overlay,
            statement,
            source,
            &mut self.catalog,
            &mut self.pending,
            &mut self.catalog_changed,
        )
    }

    fn execute_checked(
        &mut self,
        session: &Session,
        statement: SpydResult<crate::ast::Statement>,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<crate::QueryResult> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        let statement = statement?;
        if matches!(
            statement.kind,
            crate::ast::StatementKind::CallProcedure { .. }
        ) {
            return self.execute_procedure_call(
                session,
                &statement,
                source,
                parameters,
                cancellation,
            );
        }
        let result = match &statement.kind {
            crate::ast::StatementKind::Query(query) if query.has_row_locks() => self
                .execute_locking(
                    session,
                    &statement,
                    source,
                    parameters,
                    &HashMap::new(),
                    cancellation,
                ),
            _ => self.execute_statement(session, &statement, source, parameters, cancellation),
        };
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    /// Run a procedure call as an atomic scope inside the transaction. A
    /// failed call restores the internal savepoint and leaves the transaction
    /// usable; a successful call keeps its writes in the transaction.
    fn execute_procedure_call(
        &mut self,
        session: &Session,
        statement: &crate::ast::Statement,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<crate::QueryResult> {
        self.internal_savepoints += 1;
        let name = format!("\0procedure{}", self.internal_savepoints);
        self.savepoint(&name)?;
        match self.execute_statement(session, statement, source, parameters, cancellation) {
            Ok(result) => {
                if let Err(error) = self.release_savepoint(&name) {
                    self.failed = true;
                    return Err(error);
                }
                Ok(result)
            }
            Err(error) => {
                if let Err(rollback) = self.rollback_to(&name) {
                    self.failed = true;
                    return Err(rollback);
                }
                if let Err(release) = self.release_savepoint(&name) {
                    self.failed = true;
                    return Err(release);
                }
                Err(error)
            }
        }
    }

    /// Run one statement in the transaction.
    ///
    /// A failed statement poisons the transaction. It cannot commit a partial
    /// catalog or a partial write; the caller must roll back and start again.
    /// A failed procedure call is the exception: it rolls back to an internal
    /// savepoint and leaves the transaction usable.
    pub fn execute(&mut self, session: &Session, source: &str) -> SpydResult<crate::QueryResult> {
        self.execute_fenced(session, source, &[], None)
    }

    /// Run one statement with numbered parameters.
    pub fn execute_with(
        &mut self,
        session: &Session,
        source: &str,
        parameters: &[Value],
    ) -> SpydResult<crate::QueryResult> {
        self.execute_fenced(session, source, parameters, None)
    }

    /// Run one statement with numbered parameters and a cancellation token.
    pub fn execute_with_cancellation(
        &mut self,
        session: &Session,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<crate::QueryResult> {
        self.execute_fenced(session, source, parameters, cancellation)
    }

    /// Run a read-only statement and hand its rows to `sink` as they are
    /// produced. Non-query statements return `None` so the caller can use the
    /// materialized path.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_with_stream(
        &mut self,
        session: &Session,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
        sink: &mut dyn QueryStreamSink,
    ) -> SpydResult<Option<crate::QueryResult>> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        self.check_replica_epoch()?;
        let statement = self.statement(source)?;
        if !matches!(&statement.kind, crate::ast::StatementKind::Query(query) if !query.has_row_locks())
            || crate::statement_need(&statement) == crate::StatementNeed::Write
        {
            return Ok(None);
        }
        let database = self.database;
        let replica = database
            .enter_replica_read()
            .inspect_err(|_| self.failed = true)?;
        self.check_replica_epoch()?;
        let named = HashMap::new();
        let result = self.database.run_on_store_stream(
            Execution {
                session,
                store: &self.overlay,
                statement: &statement,
                source,
                positional: parameters,
                named: &named,
                cancellation,
                catalog: Some(&self.catalog),
                collection_locked: false,
                cache_context: None,
            },
            sink,
        );
        let result = database.finish_replica(&replica, result);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(crate) fn execute_locking(
        &mut self,
        session: &Session,
        statement: &crate::ast::Statement,
        source: &str,
        parameters: &[Value],
        named: &HashMap<String, Value>,
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<crate::QueryResult> {
        if self.database.engine().replication_required() {
            return Err(
                QueryError::Execution("FOR UPDATE requires a standalone database".into()).into(),
            );
        }
        if self.catalog_changed {
            return Err(QueryError::Execution(
                "row locks cannot be combined with transactional DDL".into(),
            )
            .into());
        }
        let crate::ast::StatementKind::Query(query) = &statement.kind else {
            unreachable!("locking query")
        };
        // Ignore candidate scans of collections targeted by SKIP LOCKED, while
        // keeping dependencies on other tables read by predicates and policies.
        let mut query_sources: Vec<(String, String, u32)> = Vec::new();
        if let crate::ast::Source::Collection(name) = &query.source
            && let Some(collection) = self.catalog.collection(name)
        {
            query_sources.push((
                collection.name.clone(),
                collection.name.clone(),
                collection.id,
            ));
        }
        for op in &query.operations {
            if let crate::ast::OperationKind::Join {
                source: crate::ast::Source::Collection(name),
                alias,
                ..
            } = &op.kind
                && let Some(collection) = self.catalog.collection(name)
            {
                let qualifier = alias
                    .as_ref()
                    .map_or_else(|| collection.name.clone(), |a| a.value.clone());
                query_sources.push((qualifier, collection.name.clone(), collection.id));
            }
        }
        let mut skipped = HashSet::new();
        for clause in query.lock_clauses() {
            if clause.policy != crate::LockPolicy::SkipLocked {
                continue;
            }
            if clause.targets.is_empty() {
                for (_, _, id) in &query_sources {
                    skipped.insert(*id);
                }
            } else {
                for target in &clause.targets {
                    for (qualifier, col_name, id) in &query_sources {
                        if qualifier == &target.value || col_name == &target.value {
                            skipped.insert(*id);
                        }
                    }
                }
            }
        }
        self.overlay.set_skip_locked_collections(skipped);
        let result = self.database.run_on_store(Execution {
            session,
            statement,
            source,
            positional: parameters,
            named,
            cancellation,
            store: &self.overlay,
            catalog: Some(&self.catalog),
            collection_locked: false,
            cache_context: None,
        });
        self.overlay.clear_skip_locked_collections();
        result
    }

    /// Lock a complete primary key exclusively until commit, rollback, drop, or
    /// rollback past the acquiring savepoint. This is a trusted embedded
    /// primitive, like `Database::engine`; it does not authorize an untrusted
    /// session. A first locking read establishes its snapshot after waiting,
    /// eliminating hot-row retries. A transaction that already observed data
    /// keeps its original snapshot and may still fail serializable validation.
    pub fn lock_primary(
        &mut self,
        collection: &str,
        primary: &[Value],
        policy: crate::LockPolicy,
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<bool> {
        self.lock_primary_with_mode(
            collection,
            primary,
            crate::LockMode::Exclusive,
            policy,
            cancellation,
        )
    }

    /// Lock a complete primary key in `mode` (`Shared` or `Exclusive`) until
    /// commit, rollback, drop, or rollback past the acquiring savepoint.
    pub fn lock_primary_with_mode(
        &mut self,
        collection: &str,
        primary: &[Value],
        mode: crate::LockMode,
        policy: crate::LockPolicy,
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<bool> {
        self.check_replica_epoch()?;
        if self.failed {
            return Err(QueryError::SerializationConflict("transaction is aborted".into()).into());
        }
        if self.database.engine().replication_required() {
            return Err(QueryError::Execution("transaction-held row locks need replicated lock ownership; use a standalone participant".into()).into());
        }
        if self.catalog_changed {
            return Err(QueryError::Execution(
                "row locks cannot be combined with transactional DDL".into(),
            )
            .into());
        }
        let schema = self
            .catalog
            .collection_str(collection)
            .ok_or_else(|| QueryError::CollectionNotFound(collection.into()))?
            .clone();
        let codec = crate::exec::RowCodec::new(schema);
        if primary.len() != codec.key.len() {
            return Err(QueryError::TypeError(
                "row locking requires the complete primary key".into(),
            )
            .into());
        }
        let mut encoded = Vec::new();
        for (value, position) in primary.iter().zip(&codec.key) {
            let ty = &codec.fields[*position].1;
            crate::keys::encode_value(
                &mut encoded,
                &crate::types::coerce(value, ty)?,
                ty,
                crate::keys::Direction::Ascending,
            )?;
        }
        let key = codec.row_key_from_primary(&encoded)?;
        let marker = self.overlay.row_locks.marker(self.graph.id);
        let locked = self
            .overlay
            .row_locks
            .acquire(self.graph.id, &key, mode, policy, cancellation)
            .inspect_err(|_| self.failed = true)?;
        if locked && self.overlay.clock.prepared_write_holder(&key).is_some() {
            self.overlay.row_locks.release_after(self.graph.id, marker);
            if policy == crate::LockPolicy::SkipLocked {
                return Ok(false);
            }
            self.failed = true;
            return Err(QueryError::LockUnavailable(
                "row is held by a prepared distributed transaction".into(),
            )
            .into());
        }
        if locked {
            let state = self.overlay.state.lock();
            let pristine =
                state.writes.is_empty() && state.reads.is_empty() && state.ranges.is_empty();
            drop(state);
            if pristine {
                self.overlay.snapshot = self
                    .database
                    .serialization
                    .rebase_pristine(self.graph.id, self.overlay.clock);
            }
        }
        Ok(locked)
    }

    /// Establish a savepoint at the current transaction state.
    pub fn savepoint(&mut self, name: &str) -> SpydResult<()> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        if name.is_empty() {
            return Err(spyd_core::SpydError::InvalidArgument(
                "a savepoint needs a name".to_owned(),
            ));
        }
        if self
            .savepoints
            .iter()
            .any(|savepoint| savepoint.name == name)
        {
            return Err(
                QueryError::TypeError(format!("the savepoint `{name}` exists already")).into(),
            );
        }
        self.savepoints.push(Savepoint {
            name: name.to_owned(),
            overlay: self.overlay.snapshot(),
            catalog: self.catalog.clone(),
            pending_len: self.pending.len(),
            catalog_changed: self.catalog_changed,
            lock_marker: self.database.serialization.row_locks.marker(self.graph.id),
        });
        Ok(())
    }

    /// Roll the transaction back to a savepoint, keeping that savepoint.
    pub fn rollback_to(&mut self, name: &str) -> SpydResult<()> {
        let Some(index) = self
            .savepoints
            .iter()
            .position(|savepoint| savepoint.name == name)
        else {
            return Err(QueryError::TypeError(format!("there is no savepoint `{name}`")).into());
        };
        let overlay = self.savepoints[index].overlay.clone();
        let catalog = self.savepoints[index].catalog.clone();
        let pending_len = self.savepoints[index].pending_len;
        let catalog_changed = self.savepoints[index].catalog_changed;
        self.overlay.restore(&overlay);
        self.database
            .serialization
            .row_locks
            .release_after(self.graph.id, self.savepoints[index].lock_marker);
        self.catalog = catalog;
        self.pending.truncate(pending_len);
        self.catalog_changed = catalog_changed;
        self.savepoints.truncate(index + 1);
        self.failed = false;
        Ok(())
    }

    /// Release a savepoint and every savepoint established after it.
    pub fn release_savepoint(&mut self, name: &str) -> SpydResult<()> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        let Some(index) = self
            .savepoints
            .iter()
            .position(|savepoint| savepoint.name == name)
        else {
            return Err(QueryError::TypeError(format!("there is no savepoint `{name}`")).into());
        };
        self.savepoints.truncate(index);
        Ok(())
    }

    /// Apply the transaction as one atomic batch.
    pub fn commit(mut self) -> SpydResult<()> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        self.check_replica_epoch()?;
        let database = self.database;
        let before_security = database.catalog().security().security_version;
        let replica = database.enter_replica()?;
        self.check_replica_epoch()?;
        let point = if self.catalog_changed {
            "before-ddl-commit"
        } else {
            "before-data-commit"
        };
        crate::failpoints::hit(point);
        let result = self.database.commit_transaction(
            self.overlay,
            self.graph.id,
            self.catalog,
            self.base_generation,
            self.pending,
            self.catalog_changed,
            false,
            None,
        );
        if result.is_ok() {
            let point = if self.catalog_changed {
                "after-ddl-commit"
            } else {
                "after-data-commit"
            };
            crate::failpoints::hit(point);
            self.graph.done = true;
        }
        let outcome = database.finish_replica(&replica, result);
        if outcome.is_ok() && database.catalog().security().security_version != before_security {
            database.notify_security();
        }
        outcome
    }

    /// Turn the write set (including transactional DDL catalog changes) into a
    /// prepared intent, and abandon the local transaction handle.
    pub fn into_prepared(
        mut self,
        participant: &str,
    ) -> SpydResult<crate::distributed::PreparedIntent> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        self.check_replica_epoch()?;
        let catalog_snapshot = if self.catalog_changed {
            let entries = self.catalog.snapshot_entries()?;
            Some(crate::distributed::encode_catalog_snapshot(&entries)?)
        } else {
            None
        };
        let snapshot = self.overlay.snapshot_sequence();
        let (operations, reads, ranges) = self.overlay.into_writes();
        self.graph.done = true;
        self.database.abort_transaction(self.graph.id);
        Ok(crate::distributed::PreparedIntent {
            participant: participant.to_owned(),
            operations,
            reads,
            snapshot,
            catalog_changed: self.catalog_changed,
            base_catalog_generation: self.base_generation,
            catalog_snapshot,
            ranges,
            origin: crate::distributed::IntentOrigin::Local,
        })
    }

    /// The catalog visible within this transaction (including uncommitted DDL).
    pub fn catalog(&self) -> &crate::catalog::Catalog {
        &self.catalog
    }

    /// The MVCC commit sequence snapshot captured when this transaction began.
    pub fn snapshot_sequence(&self) -> u64 {
        self.overlay.snapshot_sequence()
    }

    /// Discard the transaction.
    pub fn rollback(mut self) {
        self.graph.done = true;
        self.database.abort_transaction(self.graph.id);
    }
}

fn successor(key: &[u8]) -> Option<Vec<u8>> {
    let mut next = key.to_vec();
    for index in (0..next.len()).rev() {
        if next[index] < 0xFF {
            next[index] += 1;
            next.truncate(index + 1);
            return Some(next);
        }
    }
    None
}
