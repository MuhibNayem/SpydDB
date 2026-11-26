//! Leadership/session boundaries for query execution. Storage remains the
//! authoritative state machine; caches never outlive a recovered epoch.
use super::*;
use parking_lot::{RwLockReadGuard, RwLockWriteGuard};
use std::cell::RefCell;
use std::collections::HashMap;

thread_local! {
    static LOCK_DEPTH: RefCell<HashMap<usize, (usize, usize)>> = RefCell::new(HashMap::new());
}

fn db_key(db: &Database) -> usize {
    db as *const Database as usize
}

pub(crate) enum ReplicaLock<'a> {
    Shared {
        key: usize,
        _guard: RwLockReadGuard<'a, ()>,
    },
    Exclusive {
        key: usize,
        _guard: RwLockWriteGuard<'a, ()>,
    },
    ReentrantRead {
        key: usize,
    },
    ReentrantWrite {
        key: usize,
    },
}

impl Drop for ReplicaLock<'_> {
    fn drop(&mut self) {
        match *self {
            ReplicaLock::Shared { key, .. } | ReplicaLock::ReentrantRead { key } => {
                LOCK_DEPTH.with(|map| {
                    let mut map = map.borrow_mut();
                    if let Some((reads, writes)) = map.get_mut(&key) {
                        *reads = reads.saturating_sub(1);
                        if *reads == 0 && *writes == 0 {
                            map.remove(&key);
                        }
                    }
                });
            }
            ReplicaLock::Exclusive { key, .. } | ReplicaLock::ReentrantWrite { key } => {
                LOCK_DEPTH.with(|map| {
                    let mut map = map.borrow_mut();
                    if let Some((reads, writes)) = map.get_mut(&key) {
                        *writes = writes.saturating_sub(1);
                        if *reads == 0 && *writes == 0 {
                            map.remove(&key);
                        }
                    }
                });
            }
        }
    }
}

pub(crate) struct ReplicaExecution<'a> {
    database: &'a Database,
    term: u64,
    fault: u64,
    writes: u64,
    _scope: spyd_storage::ReplicationTermScope,
    _lock: ReplicaLock<'a>,
}
impl ReplicaExecution<'_> {
    fn finish(&self) -> SpydResult<()> {
        let term = self.database.engine.replication_read_barrier()?;
        if term != self.term || self.database.engine.replication_fault_epoch() != self.fault {
            return Err(QueryError::SerializationConflict(
                "leadership or commit outcome changed during execution; start a new operation"
                    .to_owned(),
            )
            .into());
        }
        Ok(())
    }
}

impl Database {
    /// Attach the storage consensus service while the database is exclusively
    /// owned. The closure returns its lifecycle handle, which must outlive use
    /// of the database. A cluster-bound store cannot fall back to standalone.
    pub fn configure_replication<T>(
        &mut self,
        configure: impl FnOnce(&mut StorageEngine) -> SpydResult<T>,
    ) -> SpydResult<T> {
        let result = configure(&mut self.engine);
        if self.engine.replication_required() {
            self.replica_recovery_pending.store(true, Ordering::Release);
        }
        result
    }

    /// Refresh a metadata/protocol caller before it consults a local catalog.
    /// Normal queries, prepared execution and transactions use guarded scopes
    /// that also fence their writes and validate successful completion.
    pub fn synchronize_replication(&self) -> SpydResult<()> {
        let _backup = self.backup_lock.read_recursive();
        let replica = self.enter_replica_read()?;
        self.finish_replica(&replica, Ok(()))
    }

    /// Session adapters use this to invalidate portals/cursors when a
    /// connection's database epoch changes, including after uncertain commits.
    pub fn replication_session_epoch(&self) -> SpydResult<u64> {
        self.synchronize_replication()?;
        Ok(self.replica_epoch())
    }

    fn lock_write(&self) -> SpydResult<ReplicaLock<'_>> {
        let key = db_key(self);
        let (reads, writes) = LOCK_DEPTH.with(|map| {
            map.borrow().get(&key).copied().unwrap_or((0, 0))
        });
        if writes > 0 {
            LOCK_DEPTH.with(|map| {
                let mut map = map.borrow_mut();
                map.entry(key).or_insert((0, 0)).1 += 1;
            });
            return Ok(ReplicaLock::ReentrantWrite { key });
        }
        if reads > 0 {
            return Err(QueryError::SerializationConflict(
                "cannot start an exclusive replicated operation inside a read callback".to_owned(),
            )
            .into());
        }
        let guard = self.replica_execution.write();
        LOCK_DEPTH.with(|map| {
            map.borrow_mut().entry(key).or_insert((0, 0)).1 += 1;
        });
        Ok(ReplicaLock::Exclusive {
            key,
            _guard: guard,
        })
    }

    fn try_lock_write(&self) -> Option<ReplicaLock<'_>> {
        let key = db_key(self);
        let (reads, writes) = LOCK_DEPTH.with(|map| {
            map.borrow().get(&key).copied().unwrap_or((0, 0))
        });
        if writes > 0 {
            LOCK_DEPTH.with(|map| {
                map.borrow_mut().entry(key).or_insert((0, 0)).1 += 1;
            });
            return Some(ReplicaLock::ReentrantWrite { key });
        }
        if reads > 0 {
            return None;
        }
        let guard = self.replica_execution.try_write()?;
        LOCK_DEPTH.with(|map| {
            map.borrow_mut().entry(key).or_insert((0, 0)).1 += 1;
        });
        Some(ReplicaLock::Exclusive {
            key,
            _guard: guard,
        })
    }

    fn lock_read(&self) -> ReplicaLock<'_> {
        let key = db_key(self);
        let (reads, writes) = LOCK_DEPTH.with(|map| {
            map.borrow().get(&key).copied().unwrap_or((0, 0))
        });
        if writes > 0 || reads > 0 {
            LOCK_DEPTH.with(|map| {
                map.borrow_mut().entry(key).or_insert((0, 0)).0 += 1;
            });
            return ReplicaLock::ReentrantRead { key };
        }
        let guard = self.replica_execution.read_recursive();
        LOCK_DEPTH.with(|map| {
            map.borrow_mut().entry(key).or_insert((0, 0)).0 += 1;
        });
        ReplicaLock::Shared {
            key,
            _guard: guard,
        }
    }

    /// Exclusive replication scope used by writes, DDL, transactions, and recovery.
    ///
    /// The caller already holds a backup read or write guard (a transaction
    /// keeps its read guard for its lifetime). Never invert this lock order.
    pub(crate) fn enter_replica(&self) -> SpydResult<Option<ReplicaExecution<'_>>> {
        if !self.engine.replication_required() {
            return Ok(None);
        }
        let lock = self.lock_write()?;
        self.synchronize_replica_guard(lock).map(Some)
    }

    /// Concurrent read-only replication scope. Runs parallel quorum `ReadIndex`
    /// barriers and concurrent execution once `term`, `fault`, clock, and recovery
    /// state match; falls back cleanly to exclusive synchronization on drift.
    pub(crate) fn enter_replica_read(&self) -> SpydResult<Option<ReplicaExecution<'_>>> {
        if !self.engine.replication_required() {
            return Ok(None);
        }
        let term = self.engine.replication_read_barrier()?;
        let fault = self.engine.replication_fault_epoch();
        let physical = CommitClock::load(&self.engine)?;
        if term == self.replica_term.load(Ordering::Acquire)
            && fault == self.replica_fault.load(Ordering::Acquire)
            && physical.current() == self.clock.current()
            && physical.floor() == self.clock.floor()
            && !self.replica_recovery_pending.load(Ordering::Acquire)
        {
            let lock = self.lock_read();
            let physical_after = CommitClock::load(&self.engine)?;
            if term == self.replica_term.load(Ordering::Acquire)
                && fault == self.replica_fault.load(Ordering::Acquire)
                && physical_after.current() == self.clock.current()
                && physical_after.floor() == self.clock.floor()
                && !self.replica_recovery_pending.load(Ordering::Acquire)
            {
                let scope = self.engine.replication_term_scope(term);
                return Ok(Some(ReplicaExecution {
                    database: self,
                    term,
                    fault,
                    writes: self.engine.replication_write_epoch(),
                    _scope: scope,
                    _lock: lock,
                }));
            }
            drop(lock);
        }
        self.enter_replica()
    }

    pub(crate) fn try_enter_replica(&self) -> SpydResult<Option<ReplicaExecution<'_>>> {
        if !self.engine.replication_required() {
            return Ok(None);
        }
        let Some(lock) = self.try_lock_write() else {
            return Ok(None);
        };
        self.synchronize_replica_guard(lock).map(Some)
    }

    fn synchronize_replica_guard<'a>(
        &'a self,
        lock: ReplicaLock<'a>,
    ) -> SpydResult<ReplicaExecution<'a>> {
        let term = self.engine.replication_read_barrier()?;
        let fault = self.engine.replication_fault_epoch();
        let physical = CommitClock::load(&self.engine)?;
        if term != self.replica_term.load(Ordering::Acquire)
            || fault != self.replica_fault.load(Ordering::Acquire)
            || physical.current() != self.clock.current()
            || physical.floor() != self.clock.floor()
        {
            let _catalog = self.catalog_lock.write();
            let (start, end) = Catalog::key_range();
            let entries = self
                .engine
                .range(&start, Some(&end), 1024)
                .collect::<SpydResult<Vec<_>>>()?;
            let catalog = Catalog::load(entries)?;
            // A role change during an unversioned catalog reload must not
            // publish a mixed catalog. Confirm the term before installing it.
            if self.engine.replication_read_barrier()? != term {
                return Err(QueryError::SerializationConflict(
                    "leadership changed while refreshing query state".to_owned(),
                )
                .into());
            }
            self.clock.reload(&self.engine)?;
            self.catalog.store(Arc::new(catalog));
            self.catalog_generation.fetch_add(1, Ordering::AcqRel);
            self.sequences.lock().clear();
            let mut cache = self.query_cache.lock();
            cache.entries.clear();
            cache.order.clear();
            cache.bytes = 0;
            self.replica_epoch.fetch_add(1, Ordering::AcqRel);
            self.replica_recovery_pending.store(true, Ordering::Release);
            self.replica_term.store(term, Ordering::Release);
            self.replica_fault.store(fault, Ordering::Release);
        }
        let scope = self.engine.replication_term_scope(term);
        let mut execution = ReplicaExecution {
            database: self,
            term,
            fault,
            writes: self.engine.replication_write_epoch(),
            _scope: scope,
            _lock: lock,
        };
        if self.replica_recovery_pending.swap(false, Ordering::AcqRel) {
            let recovery = (|| {
                self.remove_unfinished_indexes()?;
                self.recover_pending_reclaim();
                self.recover_materialized_builds();
                self.ensure_baseline_catalog_image()
            })();
            if let Err(error) = recovery {
                self.replica_recovery_pending.store(true, Ordering::Release);
                return Err(error);
            }
        }
        execution.writes = self.engine.replication_write_epoch();
        Ok(execution)
    }

    pub(crate) fn finish_replica<T>(
        &self,
        replica: &Option<ReplicaExecution<'_>>,
        result: SpydResult<T>,
    ) -> SpydResult<T> {
        let result = match result {
            Ok(value) => match replica.as_ref().map(|scope| scope.finish()).transpose() {
                Ok(_) => Ok(value),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        match result {
            Err(error)
                if replica
                    .as_ref()
                    .is_some_and(|scope| self.engine.replication_write_epoch() != scope.writes) =>
            {
                Err(SpydError::Replication {
                    message: format!(
                        "{error}; earlier writes in this operation may already have committed"
                    ),
                    outcome_unknown: true,
                })
            }
            other => other,
        }
    }

    pub(crate) fn replica_epoch(&self) -> u64 {
        self.replica_epoch.load(Ordering::Acquire)
    }
}
