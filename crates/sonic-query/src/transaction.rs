//! Snapshot transactions with a private write overlay.
//!
//! A transaction holds the store's single-writer isolation lock. Other
//! statements wait, so the base store is frozen for the life of the
//! transaction and every read is a consistent snapshot. Writes enter an
//! in-memory overlay; the query executor and the writer consult the overlay
//! first, which gives read-your-writes without exposing uncommitted data to
//! another session. Commit turns the overlay into one atomic storage batch;
//! rollback drops it. A crash before commit therefore leaves the base store
//! untouched.
//!
//! Catalog changes use the same overlay. A transaction reads a private clone
//! of the catalog, DDL writes catalog entries into the overlay, and commit
//! installs the new catalog only after the one atomic data batch succeeds. A
//! catalog generation captured at begin detects a schema change committed by
//! another transaction; that transaction aborts rather than merging two
//! catalog histories. A failed statement poisons the transaction, so a partial
//! DDL sequence can never commit. Full SSI serialisation-graph tracking is
//! still the next layer.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use parking_lot::{Mutex, RwLockReadGuard};
use sonic_core::SonicResult;
use sonic_core::error::QueryError;
use sonic_core::types::datum::Value;
use sonic_storage::{BatchOperation, ScanBatch};

use crate::catalog::{CollectionSchema, DATA_NAMESPACE};
use crate::database::{Database, Execution};
use crate::security::Session;
use crate::store::Store;
use crate::versioned::{CommitClock, VersionedStore};

/// A private write set laid over the base store.
struct OverlayState {
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    reads: HashSet<Vec<u8>>,
    bytes: usize,
}

pub(crate) struct Overlay<'a> {
    base: &'a dyn Store,
    clock: &'a CommitClock,
    snapshot: u64,
    state: Mutex<OverlayState>,
    max_bytes: usize,
    serialization: &'a crate::serialization::SerializationGraph,
    id: u64,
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
                bytes: 0,
            }),
            max_bytes,
            serialization,
            id,
        }
    }

    /// Commit the overlay and, when the catalog changed, write the catalog
    /// image whose keys carry the exact commit sequence assigned to the batch.
    pub(crate) fn commit_with_image(
        self,
        catalog: Option<&crate::catalog::Catalog>,
    ) -> SonicResult<u64> {
        let state = self.state.into_inner();
        let operations: Vec<BatchOperation> = state
            .writes
            .into_iter()
            .map(|(key, value)| match value {
                Some(value) => BatchOperation::Put { key, value },
                None => BatchOperation::Delete { key },
            })
            .collect();
        if operations.is_empty() {
            return Ok(self.clock.current());
        }
        let reads: Vec<Vec<u8>> = state.reads.into_iter().collect();
        VersionedStore::new(self.base, self.clock, self.snapshot).commit_with_extra(
            &operations,
            Some(self.snapshot),
            &reads,
            |sequence| match catalog {
                Some(catalog) => crate::catalog_image::operations(catalog, sequence),
                None => Ok(Vec::new()),
            },
        )
    }

    pub(crate) fn has_writes(&self) -> bool {
        !self.state.lock().writes.is_empty()
    }

    fn read_view(&self) -> VersionedStore<'a> {
        VersionedStore::new(self.base, self.clock, self.snapshot)
    }
}

impl Store for Overlay<'_> {
    fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>> {
        if let Some(value) = self.state.lock().writes.get(key) {
            return Ok(value.clone());
        }
        let value = self.read_view().get(key)?;
        if key.first() == Some(&DATA_NAMESPACE) {
            self.state.lock().reads.insert(key.to_vec());
            self.serialization.read(self.id, key);
        }
        Ok(value)
    }

    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SonicResult<ScanBatch> {
        let limit = limit.max(1);
        if start.first() == Some(&DATA_NAMESPACE) {
            self.serialization.read_range(self.id, start, end);
        }
        let overlay: Vec<(Vec<u8>, Option<Vec<u8>>)> = self
            .state
            .lock()
            .writes
            .range(start.to_vec()..)
            .take_while(|(key, _)| end.is_none_or(|end| key.as_slice() < end))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let base = self
            .read_view()
            .scan_batch(start, end, limit.saturating_add(overlay.len()))?;
        {
            let mut state = self.state.lock();
            for (key, _) in &base.entries {
                if key.first() == Some(&DATA_NAMESPACE) {
                    state.reads.insert(key.clone());
                    self.serialization.read(self.id, key);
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

    fn write_batch(&self, operations: &[BatchOperation]) -> SonicResult<()> {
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
            if key.first() == Some(&DATA_NAMESPACE) {
                self.serialization.write(self.id, key);
            }
            state.writes.insert(key.clone(), value.cloned());
        }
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
    pending: Vec<PendingReclaim>,
    catalog_changed: bool,
    failed: bool,
    graph: GraphGuard<'a>,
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
            pending: Vec::new(),
            catalog_changed: false,
            failed: false,
            graph: GraphGuard {
                database,
                id,
                done: false,
            },
        }
    }

    fn statement(&self, source: &str) -> SonicResult<crate::ast::Statement> {
        crate::parse_statement(source)
    }

    fn execute_statement(
        &mut self,
        session: &Session,
        statement: &crate::ast::Statement,
        source: &str,
        parameters: &[Value],
    ) -> SonicResult<crate::QueryResult> {
        let named = HashMap::new();
        if matches!(
            statement.kind,
            crate::ast::StatementKind::Query(_) | crate::ast::StatementKind::Explain { .. }
        ) {
            return self.database.run_on_store(Execution {
                session,
                store: &self.overlay,
                statement,
                source,
                positional: parameters,
                named: &named,
                cancellation: None,
                catalog: Some(&self.catalog),
                collection_locked: false,
            });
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

    /// Run one statement in the transaction.
    ///
    /// A failed statement poisons the transaction. It cannot commit a partial
    /// catalog or a partial write; the caller must roll back and start again.
    pub fn execute(&mut self, session: &Session, source: &str) -> SonicResult<crate::QueryResult> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        let statement = self.statement(source)?;
        let result = self.execute_statement(session, &statement, source, &[]);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    /// Run one statement with numbered parameters.
    pub fn execute_with(
        &mut self,
        session: &Session,
        source: &str,
        parameters: &[Value],
    ) -> SonicResult<crate::QueryResult> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        let statement = self.statement(source)?;
        let result = self.execute_statement(session, &statement, source, parameters);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    /// Apply the transaction as one atomic batch.
    pub fn commit(mut self) -> SonicResult<()> {
        if self.failed {
            return Err(QueryError::SerializationConflict(
                "the transaction is aborted; roll it back and start again".to_owned(),
            )
            .into());
        }
        let result = self.database.commit_transaction(
            self.overlay,
            self.graph.id,
            self.catalog,
            self.base_generation,
            self.pending,
            self.catalog_changed,
            false,
        );
        if result.is_ok() {
            self.graph.done = true;
        }
        result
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
