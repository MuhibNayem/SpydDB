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
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Arc as SharedArc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use sonic_core::config::SonicConfig;
use sonic_core::error::QueryError;
use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};
use sonic_storage::{BatchOperation, StorageEngine};

use crate::analyzer::{Bound, SystemReport, analyze, analyze_as, bind};
use crate::ast::{Name, OperationKind, Source, Statement, StatementKind};
use crate::audit::AuditLog;
use crate::catalog::{
    Catalog, CatalogChange, CollectionSchema, DATA_NAMESPACE, PRIMARY_INDEX, index_prefix,
    prefix_end,
};
use crate::diagnostic::semantic_error;
use crate::encryption::Keyring;
use crate::exec::{Budget, Row, RowCodec, Runtime, collect};
use crate::expr::Context;
use crate::parser::{parse, parse_statement};
use crate::plan::{Column, Plan};
use crate::security::{self, Session};
use crate::store::Store;
use crate::versioned::{CommitClock, VersionedStore};
use crate::write::{Sequence, Writer};

/// Memory, time, and result-row limits for one statement.
type QueryLimits = (usize, Option<std::time::Duration>, usize);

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
    /// Longest time that one statement may run.
    pub max_query_time: Option<std::time::Duration>,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            max_result_rows: 1_000_000,
            max_query_memory: 256 * 1024 * 1024,
            max_write_rows: 1_000_000,
            max_query_time: None,
        }
    }
}

/// The result of verifying a base backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupVerification {
    pub sequence: u64,
    pub time: i64,
    pub floor: u64,
    pub collections: usize,
    pub rows: u64,
}

/// A point in the commit history to restore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestorePoint {
    Sequence(u64),
    Timestamp(i64),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BackupManifest {
    format: u32,
    sequence: u64,
    time: i64,
    #[serde(default)]
    floor: u64,
    #[serde(default)]
    lsn: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WalArchiveManifest {
    format: u32,
    last_lsn: u64,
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

/// The inputs that one statement needs while it is being executed.
///
/// Grouping them keeps the execution path small enough to audit: a caller
/// cannot accidentally transpose the source text and the parameter list, and
/// a transaction can reuse the same execution record against its overlay.
pub(crate) struct Execution<'a> {
    pub(crate) session: &'a Session,
    pub(crate) store: &'a dyn crate::store::Store,
    pub(crate) statement: &'a Statement,
    pub(crate) source: &'a str,
    pub(crate) positional: &'a [Value],
    pub(crate) named: &'a HashMap<String, Value>,
    pub(crate) cancellation: Option<&'a crate::CancellationToken>,
    /// The catalog of a transaction. `None` means the live catalog.
    pub(crate) catalog: Option<&'a Catalog>,
    /// Whether the caller already holds the target collection lock.
    pub(crate) collection_locked: bool,
}

/// A background WAL archiver. Dropping it stops and joins the archive thread.
pub struct WalArchiveHandle {
    stop: SharedArc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for WalArchiveHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A SonicDB database.
pub struct Database {
    engine: StorageEngine,
    catalog: ArcSwap<Catalog>,
    /// Held by every change of the catalog.
    catalog_lock: Mutex<()>,
    /// Bumped on every installed catalog. A transaction captures it at
    /// begin and aborts at commit if a schema change happened meanwhile.
    catalog_generation: AtomicU64,
    /// Whether data keys are physically partitioned by session tenant.
    multi_tenant: bool,
    tenant_max_bytes: u64,
    tenant_max_rows: u64,
    /// Per-tenant overrides of the global byte/row limits.
    tenant_quotas: RwLock<HashMap<u64, (u64, u64)>>,
    /// Per-tenant query memory, time, and result-row limits.
    tenant_query_limits: RwLock<HashMap<u64, QueryLimits>>,
    /// The serialization graph of snapshot transactions.
    serialization: crate::serialization::SerializationGraph,
    /// The next transaction identifier.
    next_transaction: AtomicU64,
    /// The lock of every collection, by identifier, held by its writes.
    collection_locks: Mutex<HashMap<u32, Arc<Mutex<()>>>>,
    sequences: Mutex<HashMap<u32, Sequence>>,
    active: Mutex<HashMap<u64, Active>>,
    next_query: AtomicU64,
    limits: Limits,
    clock: CommitClock,
    data_directory: PathBuf,
    wal_directory: PathBuf,
    keyring: RwLock<Option<Arc<Keyring>>>,
    /// Where the durable keyring lives, when column encryption is enabled.
    keyring_path: Option<PathBuf>,
    /// Statements hold this for reading; a backup holds it for writing, so a
    /// copy never catches a statement halfway through.
    backup_lock: RwLock<()>,
    audit_enabled: bool,
    audit: Mutex<Option<AuditLog>>,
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
        let clock = CommitClock::load(&engine)?;
        let keyring = if config.security.column_encryption_enabled {
            let path = config.security.master_key_path.as_deref().ok_or_else(|| {
                SonicError::InvalidArgument(
                    "column encryption is enabled but no keyring path is configured".to_owned(),
                )
            })?;
            Some(Arc::new(Keyring::load(Path::new(path))?))
        } else {
            None
        };
        let (start, end) = Catalog::key_range();
        let entries: Vec<(Vec<u8>, Vec<u8>)> = engine
            .range(&start, Some(&end), 1_024)
            .collect::<SonicResult<_>>()?;
        let catalog = Catalog::load(entries)?;
        let database = Database {
            engine,
            catalog: ArcSwap::from_pointee(catalog),
            catalog_lock: Mutex::new(()),
            catalog_generation: AtomicU64::new(0),
            multi_tenant: config.security.multi_tenant_enabled,
            tenant_max_bytes: config.security.tenant_max_bytes,
            tenant_max_rows: config.security.tenant_max_rows,
            tenant_quotas: RwLock::new(HashMap::new()),
            tenant_query_limits: RwLock::new(HashMap::new()),
            serialization: crate::serialization::SerializationGraph::default(),
            next_transaction: AtomicU64::new(1),
            collection_locks: Mutex::new(HashMap::new()),
            sequences: Mutex::new(HashMap::new()),
            active: Mutex::new(HashMap::new()),
            next_query: AtomicU64::new(1),
            limits,
            clock,
            data_directory: config.storage.data_dir.clone(),
            wal_directory: config
                .wal
                .wal_dir
                .clone()
                .unwrap_or_else(|| config.storage.data_dir.join("wal")),
            keyring: RwLock::new(keyring),
            keyring_path: config
                .security
                .column_encryption_enabled
                .then(|| config.security.master_key_path.clone())
                .flatten()
                .map(PathBuf::from),
            backup_lock: RwLock::new(()),
            audit_enabled: config.security.audit_enabled && !config.storage.read_only,
            audit: Mutex::new(None),
            access_paths: true,
        };
        database.remove_unfinished_indexes()?;
        database.recover_pending_reclaim();
        if !config.storage.read_only {
            database.ensure_baseline_catalog_image()?;
        }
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

    /// The tenant namespaces that contain data, or `None` for a legacy
    /// single-tenant store.
    fn tenants(&self) -> SonicResult<Vec<Option<u64>>> {
        if !self.multi_tenant {
            return Ok(vec![None]);
        }
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let prefix = crate::catalog::tenant_registry_prefix();
        let end = prefix_end(&prefix);
        let mut resume = None;
        let mut tenants = Vec::new();
        loop {
            let batch =
                view.scan_batch(resume.as_deref().unwrap_or(&prefix), end.as_deref(), 256)?;
            for (key, _) in batch.entries {
                if key.len() == prefix.len() + 8 {
                    let tenant =
                        u64::from_be_bytes(key[prefix.len()..].try_into().expect("eight bytes"));
                    tenants.push(Some(tenant));
                }
            }
            match batch.resume {
                Some(next) => resume = Some(next),
                None => break,
            }
        }
        tenants.sort_unstable();
        tenants.dedup();
        Ok(tenants)
    }

    /// Recompute a tenant's stored bytes and rows after a maintenance
    /// operation that bypassed the normal writer path.
    fn refresh_tenant_usage(&self, tenant: u64) -> SonicResult<()> {
        let (max_bytes, max_rows) = self.tenant_limits(Some(tenant));
        if !self.multi_tenant || (max_bytes == 0 && max_rows == 0) {
            return Ok(());
        }
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let start = vec![DATA_NAMESPACE];
        let end = prefix_end(&start);
        let mut resume = None;
        let (mut bytes, mut rows) = (0u64, 0u64);
        loop {
            let batch =
                view.scan_batch(resume.as_deref().unwrap_or(&start), end.as_deref(), 512)?;
            for (key, value) in batch.entries {
                if key.len() < 14 || key[..5] != [DATA_NAMESPACE, 0, 0, 0, 0] {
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
        let mut value = Vec::with_capacity(16);
        value.extend_from_slice(&bytes.to_le_bytes());
        value.extend_from_slice(&rows.to_le_bytes());
        view.commit(
            &[BatchOperation::Put {
                key: crate::catalog::tenant_usage_key(tenant),
                value,
            }],
            None,
        )?;
        Ok(())
    }

    /// Set a tenant's byte and row limits, overriding the database-wide
    /// per-tenant defaults. Zero means unlimited.
    pub fn set_tenant_quota(&self, tenant: u64, max_bytes: u64, max_rows: u64) {
        let mut quotas = self.tenant_quotas.write();
        if max_bytes == 0 && max_rows == 0 {
            quotas.remove(&tenant);
        } else {
            quotas.insert(tenant, (max_bytes, max_rows));
        }
    }

    /// Set per-tenant query memory, wall-clock time, and result-row limits.
    /// A zero memory or row value and a zero time use the database defaults.
    pub fn set_tenant_query_limits(
        &self,
        tenant: u64,
        max_memory: usize,
        max_time_millis: u64,
        max_result_rows: usize,
    ) {
        let time = (max_time_millis > 0).then(|| std::time::Duration::from_millis(max_time_millis));
        self.tenant_query_limits.write().insert(
            tenant,
            (
                if max_memory == 0 {
                    self.limits.max_query_memory
                } else {
                    max_memory
                },
                time.or(self.limits.max_query_time),
                if max_result_rows == 0 {
                    self.limits.max_result_rows
                } else {
                    max_result_rows
                },
            ),
        );
    }

    fn query_limits(&self, tenant: Option<u64>) -> QueryLimits {
        tenant
            .and_then(|tenant| self.tenant_query_limits.read().get(&tenant).copied())
            .unwrap_or((
                self.limits.max_query_memory,
                self.limits.max_query_time,
                self.limits.max_result_rows,
            ))
    }

    fn tenant_limits(&self, tenant: Option<u64>) -> (u64, u64) {
        tenant
            .and_then(|tenant| self.tenant_quotas.read().get(&tenant).copied())
            .unwrap_or((self.tenant_max_bytes, self.tenant_max_rows))
    }

    /// The keyring currently used for new values, if encryption is enabled.
    pub fn keyring(&self) -> Option<Arc<Keyring>> {
        self.keyring.read().clone()
    }

    /// The catalog as it is now.
    pub fn catalog(&self) -> Arc<Catalog> {
        self.catalog.load_full()
    }

    /// Run one statement without parameters as the system session.
    pub fn execute(&self, source: &str) -> SonicResult<QueryResult> {
        self.execute_with(source, &[])
    }

    /// Run one statement with the values of its numbered parameters, `$1`
    /// first, as the system session.
    pub fn execute_with(&self, source: &str, parameters: &[Value]) -> SonicResult<QueryResult> {
        self.execute_with_as(&Session::system(), source, parameters)
    }

    /// Run one statement with the values of its named parameters as the
    /// system session.
    pub fn execute_named(
        &self,
        source: &str,
        parameters: &HashMap<String, Value>,
    ) -> SonicResult<QueryResult> {
        self.execute_named_as(&Session::system(), source, parameters)
    }

    /// Begin a snapshot transaction.
    ///
    /// The base store is frozen while the transaction is open, so the
    /// transaction and every statement outside it see one consistent state.
    /// Other statements wait; concurrent write transactions arrive with the
    /// version store in the next layer.
    pub fn begin(&self) -> crate::transaction::Transaction<'_> {
        let backup = self.backup_lock.read();
        let snapshot = self.clock.current();
        let (catalog, generation) = {
            let _catalog = self.catalog_lock.lock();
            (
                (*self.catalog.load_full()).clone(),
                self.catalog_generation.load(Ordering::Acquire),
            )
        };
        let id = self.next_transaction.fetch_add(1, Ordering::Relaxed);
        self.serialization.begin(id, snapshot);
        let overlay = crate::transaction::Overlay::new(
            &self.engine,
            &self.clock,
            snapshot,
            self.limits.max_query_memory,
            &self.serialization,
            id,
        );
        crate::transaction::Transaction::new(self, backup, overlay, catalog, generation, id)
    }

    /// Run one statement for `session` without parameters.
    pub fn execute_as(&self, session: &Session, source: &str) -> SonicResult<QueryResult> {
        self.execute_with_as(session, source, &[])
    }

    /// Run one statement for `session` with numbered parameters.
    pub fn execute_with_as(
        &self,
        session: &Session,
        source: &str,
        parameters: &[Value],
    ) -> SonicResult<QueryResult> {
        let statement = parse_statement(source)?;
        self.run(
            session,
            &statement,
            source,
            parameters,
            &HashMap::new(),
            None,
        )
    }

    /// Run one statement for `session` with a cancellation token.
    pub fn execute_as_cancellable(
        &self,
        session: &Session,
        source: &str,
        cancellation: &crate::CancellationToken,
    ) -> SonicResult<QueryResult> {
        self.execute_with_as_cancellable(session, source, &[], cancellation)
    }

    /// Run one statement with numbered parameters and a cancellation token.
    pub fn execute_with_as_cancellable(
        &self,
        session: &Session,
        source: &str,
        parameters: &[Value],
        cancellation: &crate::CancellationToken,
    ) -> SonicResult<QueryResult> {
        let statement = parse_statement(source)?;
        self.run(
            session,
            &statement,
            source,
            parameters,
            &HashMap::new(),
            Some(cancellation),
        )
    }

    /// Run one statement for `session` with named parameters.
    pub fn execute_named_as(
        &self,
        session: &Session,
        source: &str,
        parameters: &HashMap<String, Value>,
    ) -> SonicResult<QueryResult> {
        let statement = parse_statement(source)?;
        self.run(session, &statement, source, &[], parameters, None)
    }

    /// Run every statement of `source` in order as the system session,
    /// stopping at the first that fails.
    pub fn execute_script(&self, source: &str) -> SonicResult<Vec<QueryResult>> {
        self.execute_script_as(&Session::system(), source)
    }

    /// Run every statement of `source` in order for `session`.
    pub fn execute_script_as(
        &self,
        session: &Session,
        source: &str,
    ) -> SonicResult<Vec<QueryResult>> {
        let script = parse(source)?;
        let mut results = Vec::with_capacity(script.statements.len());
        for statement in &script.statements {
            results.push(self.run(session, statement, source, &[], &HashMap::new(), None)?);
        }
        Ok(results)
    }

    /// Checkpoint every committed write while excluding open transactions.
    ///
    /// The backup guard is shared by statements and held for the lifetime of a
    /// transaction, so this method waits for every overlay to finish. That is
    /// the checkpoint barrier: a transaction's private writes cannot reach the
    /// store before the transaction commits, and the checkpoint can never
    /// capture an uncommitted version.
    pub fn checkpoint(&self) -> SonicResult<()> {
        let _backup = self.backup_lock.write();
        self.engine.flush()?;
        self.engine.sync()
    }

    /// Collect old versions that no live snapshot can need.
    ///
    /// The backup lock excludes statements and open transactions, so the
    /// current commit sequence is a safe horizon. For every data key the
    /// collector keeps the newest version at or below the horizon and every
    /// newer version; the visible value is therefore unchanged for every
    /// snapshot that can still exist.
    pub fn collect_versions(&self) -> SonicResult<u64> {
        let _backup = self.backup_lock.write();
        let horizon = self.clock.current();
        self.engine.write_batch(&[BatchOperation::Put {
            key: crate::versioned::floor_key(),
            value: horizon.to_le_bytes().to_vec(),
        }])?;
        self.clock.advance_floor(horizon);
        let start = vec![DATA_NAMESPACE];
        let end = prefix_end(&start);
        let mut resume = None;
        let mut changed = 0u64;
        loop {
            let batch =
                self.engine
                    .scan_batch(resume.as_deref().unwrap_or(&start), end.as_deref(), 512)?;
            let mut operations = Vec::new();
            for (key, value) in batch.entries {
                if let Some(collected) = crate::versioned::collect(&value, horizon)? {
                    operations.push(BatchOperation::Put {
                        key,
                        value: collected,
                    });
                    changed += 1;
                }
            }
            if !operations.is_empty() {
                self.engine.write_batch(&operations)?;
            }
            match batch.resume {
                Some(next) => resume = Some(next),
                None => break,
            }
        }
        changed = changed.saturating_add(self.collect_obsolete_segments(horizon)?);
        changed = changed.saturating_add(self.collect_old_catalog_images(horizon)?);
        Ok(changed)
    }

    /// Remove catalog images older than the one image that still covers the
    /// retention floor. The floor is the oldest sequence a restore may target,
    /// so an older image can never be selected again.
    fn collect_old_catalog_images(&self, floor: u64) -> SonicResult<u64> {
        let start = vec![DATA_NAMESPACE];
        let end = prefix_end(&start);
        let mut sequences = Vec::new();
        let mut resume = None;
        loop {
            let batch =
                self.engine
                    .scan_batch(resume.as_deref().unwrap_or(&start), end.as_deref(), 512)?;
            for (key, _) in batch.entries {
                if let Some(sequence) = crate::catalog_image::sequence_of(&key) {
                    sequences.push((sequence, key));
                }
            }
            match batch.resume {
                Some(next) => resume = Some(next),
                None => break,
            }
        }
        let keep_from = sequences
            .iter()
            .map(|(sequence, _)| *sequence)
            .filter(|sequence| *sequence <= floor)
            .max()
            .unwrap_or(0);
        let old: Vec<BatchOperation> = sequences
            .into_iter()
            .filter(|(sequence, _)| *sequence < keep_from)
            .map(|(_, key)| BatchOperation::Delete { key })
            .collect();
        if old.is_empty() {
            return Ok(0);
        }
        let removed = old.len() as u64;
        for chunk in old.chunks(512) {
            self.engine.write_batch(chunk)?;
        }
        Ok(removed)
    }

    /// Remove columnar segments whose rows are all no longer reachable.
    ///
    /// Immutable segments are deliberately not rewritten by an update or a
    /// delete: a historical snapshot may still need them. Once the version
    /// horizon has passed every such snapshot, a segment whose every pointer
    /// names a different segment can be removed. Segments that still hold a
    /// live row are kept whole, so the operation never rewrites a segment
    /// while a reader can see it.
    fn collect_obsolete_segments(&self, horizon: u64) -> SonicResult<u64> {
        let catalog = self.catalog.load_full();
        let view = crate::versioned::VersionedStore::new(&self.engine, &self.clock, horizon);
        let mut removed: u64 = 0;
        for collection in catalog.collections() {
            for tenant in self.tenants()? {
                let codec = RowCodec::new(Arc::clone(collection))
                    .with_keyring(self.keyring())
                    .with_tenant(tenant);
                let prefix = crate::columnar::collection_prefix(tenant, collection.id);
                let end = prefix_end(&prefix);
                let mut resume = None;
                loop {
                    let batch =
                        view.scan_batch(resume.as_deref().unwrap_or(&prefix), end.as_deref(), 64)?;
                    let mut obsolete = Vec::new();
                    for (key, value) in batch.entries {
                        let segment = crate::columnar::segment_number(&key)?;
                        let rows = crate::columnar::decode(&codec.columnar_layout(), &value)?;
                        let mut live = false;
                        for (ordinal, row) in rows.iter().enumerate() {
                            let pointer =
                                crate::columnar::encode_pointer(crate::columnar::Pointer {
                                    segment,
                                    ordinal: ordinal as u32,
                                });
                            let row_key = codec.row_key(row)?;
                            if view.get(&row_key)?.as_deref() == Some(pointer.as_slice()) {
                                live = true;
                                break;
                            }
                        }
                        if !live {
                            obsolete.push(BatchOperation::Delete { key });
                        }
                    }
                    if !obsolete.is_empty() {
                        removed = removed.saturating_add(obsolete.len() as u64);
                        self.engine.write_batch(&obsolete)?;
                    }
                    match batch.resume {
                        Some(next) => resume = Some(next),
                        None => break,
                    }
                }
            }
        }
        Ok(removed)
    }

    /// Verify a base backup without modifying it.
    ///
    /// A temporary copy is opened read-only, its catalog is loaded, every row
    /// is decoded, and every columnar segment is decoded and checksum-verified.
    /// The copy is deleted whether verification succeeds or fails.
    pub fn verify_backup(source: &Path, config: &SonicConfig) -> SonicResult<BackupVerification> {
        let manifest: BackupManifest = serde_json::from_slice(
            &std::fs::read(source.join("backup.json")).map_err(|error| {
                SonicError::Internal(format!("the backup manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| {
            SonicError::Internal(format!("the backup manifest is damaged: {error}"))
        })?;
        if manifest.format != 1 {
            return Err(SonicError::Internal(format!(
                "the backup format {} is not supported",
                manifest.format
            )));
        }
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let temporary =
            std::env::temp_dir().join(format!("sonicdb-verify-{}-{stamp}", std::process::id()));
        let _ = std::fs::remove_dir_all(&temporary);
        sonic_storage::security::create_private_directory(&temporary)?;
        copy_restore_tree(source, &temporary)?;
        let mut verify_config = config.clone();
        verify_config.storage.data_dir = temporary.clone();
        verify_config.storage.read_only = true;
        let result = (|| {
            let verified = Database::open(&verify_config)?;
            let rows = verified.verify_rows()?;
            Ok(BackupVerification {
                sequence: manifest.sequence,
                time: manifest.time,
                floor: manifest.floor,
                collections: verified.catalog().collections().count(),
                rows,
            })
        })();
        let _ = std::fs::remove_dir_all(&temporary);
        result
    }

    fn verify_rows(&self) -> SonicResult<u64> {
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let catalog = self.catalog.load_full();
        let mut rows = 0u64;
        for collection in catalog.collections() {
            for tenant in self.tenants()? {
                let codec = RowCodec::new(Arc::clone(collection))
                    .with_keyring(self.keyring())
                    .with_tenant(tenant);
                let row_start = codec.row_prefix();
                let row_end = prefix_end(&row_start);
                let mut resume = None;
                loop {
                    let scanned = view.scan_batch(
                        resume.as_deref().unwrap_or(&row_start),
                        row_end.as_deref(),
                        256,
                    )?;
                    for (key, value) in scanned.entries {
                        codec.decode_stored(&view, &key, &value, None)?;
                        rows = rows.saturating_add(1);
                    }
                    match scanned.resume {
                        Some(next) => resume = Some(next),
                        None => break,
                    }
                }
                let segment_start = crate::columnar::collection_prefix(tenant, collection.id);
                let segment_end = prefix_end(&segment_start);
                let mut resume = None;
                loop {
                    let scanned = view.scan_batch(
                        resume.as_deref().unwrap_or(&segment_start),
                        segment_end.as_deref(),
                        32,
                    )?;
                    for (_, value) in scanned.entries {
                        crate::columnar::decode(&codec.columnar_layout(), &value)?;
                    }
                    match scanned.resume {
                        Some(next) => resume = Some(next),
                        None => break,
                    }
                }
            }
        }
        Ok(rows)
    }

    /// Copy a consistent image of the store to `destination`.
    ///
    /// The copy waits for every statement that is already running, flushes
    /// the write-ahead log and the row store, and then copies the data,
    /// staging, log, and audit files. The destination must be new or empty;
    /// an existing store is never overwritten.
    pub fn backup_to(&self, destination: &Path) -> SonicResult<()> {
        let _backup = self.backup_lock.write();
        if destination.starts_with(&self.data_directory)
            || self.data_directory.starts_with(destination)
        {
            return Err(SonicError::Internal(
                "a backup destination cannot contain or be inside the store".to_owned(),
            ));
        }
        if destination.exists() {
            if !destination.is_dir() {
                return Err(SonicError::Internal(
                    "the backup destination is not a directory".to_owned(),
                ));
            }
            if std::fs::read_dir(destination)
                .map_err(|error| SonicError::Internal(error.to_string()))?
                .next()
                .is_some()
            {
                return Err(SonicError::Internal(
                    "the backup destination is not empty".to_owned(),
                ));
            }
        }
        self.engine.flush()?;
        self.engine.sync()?;
        sonic_storage::security::create_private_directory(destination)?;
        copy_store_tree(&self.data_directory, destination)?;
        let manifest = BackupManifest {
            format: 1,
            sequence: self.clock.current(),
            time: now_micros(),
            floor: self.clock.floor(),
            lsn: self.engine.stats().last_lsn,
        };
        let mut manifest_file =
            sonic_storage::security::open_private_file(&destination.join("backup.json"))?;
        manifest_file
            .write_all(&serde_json::to_vec(&manifest).map_err(|error| {
                SonicError::Internal(format!("the backup manifest cannot be written: {error}"))
            })?)
            .and_then(|()| manifest_file.sync_all())
            .map_err(|error| {
                SonicError::Internal(format!("the backup manifest cannot be written: {error}"))
            })?;
        Ok(())
    }

    /// Rotate the column-encryption key and re-encrypt every stored value.
    ///
    /// The new key is made durable before any value is rewritten, and old keys
    /// remain in the keyring for decryption. A crash during the pass therefore
    /// leaves a readable mix of old and new envelopes, not data that cannot be
    /// opened. Running the method again resumes and completes the rewrite.
    /// A blind-index token is independent of the encryption key, so indexes
    /// do not have to be rebuilt.
    pub fn rotate_keyring(&self) -> SonicResult<u32> {
        let path = self.keyring_path.clone().ok_or_else(|| {
            SonicError::InvalidArgument(
                "column encryption is not configured for this database".to_owned(),
            )
        })?;
        let _backup = self.backup_lock.write();
        let mut rotated = Keyring::load(&path)?;
        let active = rotated.rotate_random()?;
        rotated.save(&path)?;
        let rotated = Arc::new(rotated);
        *self.keyring.write() = Some(Arc::clone(&rotated));
        self.reencrypt_all(&rotated)?;
        Ok(active)
    }

    /// Retire every non-active key after proving that no stored value needs
    /// it. The check is a full decryptability scan; a failure leaves both the
    /// file and the live keyring untouched.
    pub fn retire_old_keys(&self) -> SonicResult<usize> {
        let path = self.keyring_path.clone().ok_or_else(|| {
            SonicError::InvalidArgument(
                "column encryption is not configured for this database".to_owned(),
            )
        })?;
        let _backup = self.backup_lock.write();
        let current = Keyring::load(&path)?;
        let stale: Vec<u32> = current
            .key_ids()
            .into_iter()
            .filter(|id| *id != current.active_key_id())
            .collect();
        if stale.is_empty() {
            return Ok(0);
        }
        let mut candidate = current.clone();
        for id in &stale {
            candidate.retire(*id)?;
        }
        self.verify_keyring_decrypts(&candidate)?;
        candidate.save(&path)?;
        *self.keyring.write() = Some(Arc::new(candidate));
        Ok(stale.len())
    }

    /// Prove that every stored row and segment can be read with `keyring`.
    fn verify_keyring_decrypts(&self, keyring: &Keyring) -> SonicResult<()> {
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let catalog = self.catalog.load_full();
        let keyring = Some(Arc::new(keyring.clone()));
        for collection in catalog.collections() {
            for tenant in self.tenants()? {
                let codec = RowCodec::new(Arc::clone(collection))
                    .with_keyring(keyring.clone())
                    .with_tenant(tenant);
                let row_start = codec.row_prefix();
                let row_end = prefix_end(&row_start);
                let mut resume = None;
                loop {
                    let scanned = view.scan_batch(
                        resume.as_deref().unwrap_or(&row_start),
                        row_end.as_deref(),
                        256,
                    )?;
                    for (key, value) in scanned.entries {
                        if crate::columnar::decode_pointer(&value).is_some() {
                            continue;
                        }
                        codec
                            .decode_stored(&view, &key, &value, None)
                            .map_err(|error| {
                                SonicError::InvalidArgument(format!(
                                    "an old encryption key is still needed: {error}"
                                ))
                            })?;
                    }
                    match scanned.resume {
                        Some(next) => resume = Some(next),
                        None => break,
                    }
                }
                let segment_start = crate::columnar::collection_prefix(tenant, collection.id);
                let segment_end = prefix_end(&segment_start);
                let mut resume = None;
                loop {
                    let scanned = view.scan_batch(
                        resume.as_deref().unwrap_or(&segment_start),
                        segment_end.as_deref(),
                        32,
                    )?;
                    for (_, value) in scanned.entries {
                        crate::columnar::decode(&codec.columnar_layout(), &value).map_err(
                            |error| {
                                SonicError::InvalidArgument(format!(
                                    "an old encryption key is still needed: {error}"
                                ))
                            },
                        )?;
                    }
                    match scanned.resume {
                        Some(next) => resume = Some(next),
                        None => break,
                    }
                }
            }
        }
        Ok(())
    }

    /// Rewrite every row and columnar segment with the active encryption key.
    fn reencrypt_all(&self, keyring: &Arc<Keyring>) -> SonicResult<u64> {
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let catalog = self.catalog.load_full();
        let mut rewritten = 0u64;
        for collection in catalog.collections() {
            for tenant in self.tenants()? {
                let codec = RowCodec::new(Arc::clone(collection))
                    .with_keyring(Some(Arc::clone(keyring)))
                    .with_tenant(tenant);
                let mut batch: Vec<BatchOperation> = Vec::new();
                let mut bytes = 0usize;

                let row_start = codec.row_prefix();
                let row_end = prefix_end(&row_start);
                let mut resume = None;
                loop {
                    let scanned = view.scan_batch(
                        resume.as_deref().unwrap_or(&row_start),
                        row_end.as_deref(),
                        256,
                    )?;
                    for (key, value) in scanned.entries {
                        if crate::columnar::decode_pointer(&value).is_some() {
                            continue;
                        }
                        let row = codec.decode_stored(&view, &key, &value, None)?;
                        let fresh = codec.row_value(&row)?;
                        if fresh != value {
                            bytes = bytes.saturating_add(key.len() + fresh.len());
                            batch.push(BatchOperation::Put { key, value: fresh });
                            rewritten = rewritten.saturating_add(1);
                        }
                    }
                    if bytes > sonic_storage::MAX_BATCH_PAYLOAD / 2 {
                        view.commit(&batch, None)?;
                        batch.clear();
                        bytes = 0;
                    }
                    match scanned.resume {
                        Some(next) => resume = Some(next),
                        None => break,
                    }
                }
                if !batch.is_empty() {
                    view.commit(&batch, None)?;
                }

                let segment_start = crate::columnar::collection_prefix(tenant, collection.id);
                let segment_end = prefix_end(&segment_start);
                let mut resume = None;
                let mut batch: Vec<BatchOperation> = Vec::new();
                let mut bytes = 0usize;
                loop {
                    let scanned = view.scan_batch(
                        resume.as_deref().unwrap_or(&segment_start),
                        segment_end.as_deref(),
                        32,
                    )?;
                    for (key, value) in scanned.entries {
                        let rows = crate::columnar::decode(&codec.columnar_layout(), &value)?;
                        let fresh = crate::columnar::encode(&codec.columnar_layout(), &rows)?;
                        if fresh != value {
                            bytes = bytes.saturating_add(key.len() + fresh.len());
                            batch.push(BatchOperation::Put { key, value: fresh });
                            rewritten = rewritten.saturating_add(1);
                        }
                    }
                    if bytes > sonic_storage::MAX_BATCH_PAYLOAD / 2 {
                        view.commit(&batch, None)?;
                        batch.clear();
                        bytes = 0;
                    }
                    match scanned.resume {
                        Some(next) => resume = Some(next),
                        None => break,
                    }
                }
                if !batch.is_empty() {
                    view.commit(&batch, None)?;
                }
            }
        }
        Ok(rewritten)
    }

    /// The latest write-ahead-log sequence number.
    pub fn last_lsn(&self) -> u64 {
        self.engine.stats().last_lsn
    }

    /// Archive the current WAL segments and a manifest of the last LSN.
    ///
    /// The data directory is not copied here; use [`Database::backup_to`] for
    /// the base image. The archive is written after the current log is synced
    /// and while the backup guard blocks new statements, so the segment copy
    /// is a consistent prefix of the log.
    pub fn archive_wal_to(&self, destination: &Path) -> SonicResult<u64> {
        self.archive_wal_snapshot(destination, false)
    }

    fn archive_wal_snapshot(&self, destination: &Path, refresh: bool) -> SonicResult<u64> {
        let _backup = self.backup_lock.write();
        if destination.starts_with(&self.data_directory)
            || self.data_directory.starts_with(destination)
        {
            return Err(SonicError::Internal(
                "a WAL archive cannot contain or be inside the store".to_owned(),
            ));
        }
        if !refresh
            && destination.exists()
            && std::fs::read_dir(destination)
                .map_err(|error| SonicError::Internal(error.to_string()))?
                .next()
                .is_some()
        {
            return Err(SonicError::Internal(
                "the WAL archive destination is not empty".to_owned(),
            ));
        }
        self.engine.sync()?;
        sonic_storage::security::create_private_directory(destination)?;
        copy_wal_archive(&self.wal_directory, destination)?;
        let manifest = WalArchiveManifest {
            format: 1,
            last_lsn: self.engine.stats().last_lsn,
        };
        let mut file = sonic_storage::security::open_private_file(&destination.join("wal.json"))?;
        file.write_all(&serde_json::to_vec(&manifest).map_err(|error| {
            SonicError::Internal(format!("the WAL manifest cannot be written: {error}"))
        })?)
        .and_then(|()| file.sync_all())
        .map_err(|error| {
            SonicError::Internal(format!("the WAL manifest cannot be written: {error}"))
        })?;
        Ok(manifest.last_lsn)
    }

    /// Start a background archiver that refreshes the WAL archive.
    pub fn start_wal_archiver(
        self: &SharedArc<Self>,
        destination: PathBuf,
        interval: std::time::Duration,
    ) -> SonicResult<WalArchiveHandle> {
        if interval.is_zero() {
            return Err(SonicError::InvalidArgument(
                "the WAL archive interval must be positive".to_owned(),
            ));
        }
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("sonicdb-wal-archiver".to_owned())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    std::thread::sleep(interval);
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    if let Err(error) = database.archive_wal_snapshot(&destination, true) {
                        log::error!("the WAL archive refresh failed: {error}");
                    }
                }
                if let Err(error) = database.archive_wal_snapshot(&destination, true) {
                    log::error!("the final WAL archive refresh failed: {error}");
                }
            })
            .map_err(|error| {
                SonicError::Internal(format!("the WAL archiver cannot start: {error}"))
            })?;
        Ok(WalArchiveHandle {
            stop,
            thread: Some(thread),
        })
    }

    /// Restore a base backup plus archived WAL to an exact LSN.
    ///
    /// The base image supplies the checkpointed store and catalog; the archive
    /// supplies the records after its checkpoint. Replay stops at `target_lsn`
    /// and the restored store is checkpointed before the remaining WAL is
    /// discarded, so reopening it cannot accidentally apply later records.
    pub fn restore_to_lsn(
        base_backup: &Path,
        wal_archive: &Path,
        destination: &Path,
        target_lsn: u64,
        config: &SonicConfig,
    ) -> SonicResult<Database> {
        let base: BackupManifest = serde_json::from_slice(
            &std::fs::read(base_backup.join("backup.json")).map_err(|error| {
                SonicError::Internal(format!("the backup manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| {
            SonicError::Internal(format!("the backup manifest is damaged: {error}"))
        })?;
        let archive: WalArchiveManifest = serde_json::from_slice(
            &std::fs::read(wal_archive.join("wal.json")).map_err(|error| {
                SonicError::Internal(format!("the WAL manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| SonicError::Internal(format!("the WAL manifest is damaged: {error}")))?;
        if target_lsn > archive.last_lsn {
            return Err(SonicError::Internal(format!(
                "the WAL archive ends at LSN {}, before the requested {target_lsn}",
                archive.last_lsn
            )));
        }
        if base.lsn > 0 && target_lsn < base.lsn {
            return Err(SonicError::Internal(format!(
                "the base backup starts at LSN {}, after the requested {target_lsn}",
                base.lsn
            )));
        }
        if destination.exists()
            && std::fs::read_dir(destination)
                .map_err(|error| SonicError::Internal(error.to_string()))?
                .next()
                .is_some()
        {
            return Err(SonicError::Internal(
                "the restore destination is not empty".to_owned(),
            ));
        }
        sonic_storage::security::create_private_directory(destination)?;
        copy_restore_tree(base_backup, destination)?;
        let restored_wal = destination.join("wal");
        copy_wal_archive(wal_archive, &restored_wal)?;
        let mut restore_config = config.clone();
        restore_config.storage.data_dir = destination.to_path_buf();
        restore_config.storage.read_only = false;
        let mut engine = StorageEngine::open_until(&restore_config, target_lsn)?;
        engine.flush()?;
        engine.close()?;
        drop(engine);
        std::fs::remove_dir_all(&restored_wal).map_err(|error| {
            SonicError::Internal(format!(
                "the replayed WAL cannot be removed after checkpointing: {error}"
            ))
        })?;
        Database::open(&restore_config)
    }

    /// The latest committed version sequence in this store.
    pub fn commit_sequence(&self) -> u64 {
        self.clock.current()
    }

    /// Restore a backup to `destination` at `point`, then open it.
    ///
    /// This is a logical restore from the version chains in the backup. The
    /// backup must have been made before the requested point; its catalog is
    /// the catalog at backup time, so catalog changes are not rewound.
    pub fn restore_to(
        source: &Path,
        destination: &Path,
        point: RestorePoint,
        config: &SonicConfig,
    ) -> SonicResult<Database> {
        let manifest: BackupManifest = serde_json::from_slice(
            &std::fs::read(source.join("backup.json")).map_err(|error| {
                SonicError::Internal(format!("the backup manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| {
            SonicError::Internal(format!("the backup manifest is damaged: {error}"))
        })?;
        if destination.exists()
            && std::fs::read_dir(destination)
                .map_err(|error| SonicError::Internal(error.to_string()))?
                .next()
                .is_some()
        {
            return Err(SonicError::Internal(
                "the restore destination is not empty".to_owned(),
            ));
        }
        match point {
            RestorePoint::Sequence(sequence) if sequence > manifest.sequence => {
                return Err(SonicError::Internal(format!(
                    "the backup ends at sequence {}, before the requested {sequence}",
                    manifest.sequence
                )));
            }
            RestorePoint::Sequence(sequence) if sequence < manifest.floor => {
                return Err(SonicError::Internal(format!(
                    "the requested sequence {sequence} is older than the version retention floor {}",
                    manifest.floor
                )));
            }
            RestorePoint::Timestamp(time) if time > manifest.time => {
                return Err(SonicError::Internal(format!(
                    "the backup ends at time {}, before the requested {time}",
                    manifest.time
                )));
            }
            _ => {}
        }
        sonic_storage::security::create_private_directory(destination)?;
        copy_restore_tree(source, destination)?;
        let mut restore_config = config.clone();
        restore_config.storage.data_dir = destination.to_path_buf();
        restore_config.storage.read_only = false;
        let mut engine = StorageEngine::open(&restore_config)?;
        let start = vec![DATA_NAMESPACE];
        let end = prefix_end(&start);
        let mut resume = None;
        let mut clock = 0u64;
        let mut images = crate::catalog_image::Images::default();
        loop {
            let batch =
                engine.scan_batch(resume.as_deref().unwrap_or(&start), end.as_deref(), 512)?;
            let mut operations = Vec::new();
            for (key, value) in batch.entries {
                let visible = match point {
                    RestorePoint::Sequence(sequence) => {
                        crate::versioned::visible_at_sequence(&value, sequence)
                    }
                    RestorePoint::Timestamp(time) => {
                        clock = clock.max(crate::versioned::sequence_at_time(&value, time));
                        crate::versioned::visible_at_time(&value, time)
                    }
                };
                match visible {
                    Some(value) => {
                        images.observe(&key, &value);
                        operations.push(BatchOperation::Put { key, value });
                    }
                    None => operations.push(BatchOperation::Delete { key }),
                }
            }
            if !operations.is_empty() {
                engine.write_batch(&operations)?;
            }
            match batch.resume {
                Some(next) => resume = Some(next),
                None => break,
            }
        }
        if let Some(entries) = images.newest()? {
            Catalog::install_image(&engine, &entries)?;
        }
        let clock = match point {
            RestorePoint::Sequence(sequence) => sequence,
            RestorePoint::Timestamp(_) => {
                if clock < manifest.floor {
                    return Err(SonicError::Internal(format!(
                        "the requested time is older than the version retention floor {}",
                        manifest.floor
                    )));
                }
                clock
            }
        };
        engine.write_batch(&[BatchOperation::Put {
            key: crate::versioned::clock_key(),
            value: clock.saturating_add(1).to_le_bytes().to_vec(),
        }])?;
        engine.flush()?;
        engine.close()?;
        drop(engine);
        Database::open(&restore_config)
    }

    fn run(
        &self,
        session: &Session,
        statement: &Statement,
        source: &str,
        positional: &[Value],
        named: &HashMap<String, Value>,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SonicResult<QueryResult> {
        let _backup = self.backup_lock.read();
        if written_collection(statement).is_some() {
            return self.run_autocommit_write(
                session,
                statement,
                source,
                positional,
                named,
                cancellation,
            );
        }
        let versioned = VersionedStore::new(&self.engine, &self.clock, u64::MAX);
        self.run_on_store(Execution {
            session,
            store: &versioned,
            statement,
            source,
            positional,
            named,
            cancellation,
            catalog: None,
            collection_locked: false,
        })
    }

    /// Run one write statement through a private overlay and the serialization
    /// graph, so an autocommit write is a one-statement serializable
    /// transaction rather than a path around SSI.
    fn run_autocommit_write(
        &self,
        session: &Session,
        statement: &Statement,
        source: &str,
        positional: &[Value],
        named: &HashMap<String, Value>,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SonicResult<QueryResult> {
        // Keep the catalog stable and follow the same lock order as DDL:
        // catalog, then collection, then the overlay commit.
        let _catalog = self.catalog_lock.lock();
        let Some(name) = written_collection(statement) else {
            return Err(SonicError::Internal(
                "an autocommit write has no collection".to_owned(),
            ));
        };
        let catalog = self.catalog.load_full();
        let Some(collection) = catalog.collection(&name.value) else {
            analyze(statement, &catalog, source)?;
            return Err(SonicError::Internal(
                "a missing collection was analyzed".to_owned(),
            ));
        };
        let lock = self.lock_of(collection.id);
        let _collection = lock.lock();
        let mut last_error = None;
        for _ in 0..64 {
            // The collection lock serializes writers of this collection, so
            // the snapshot is the latest committed state for every row this
            // statement can change.
            let snapshot = self.clock.current();
            let generation = self.catalog_generation.load(Ordering::Acquire);
            let id = self.next_transaction.fetch_add(1, Ordering::Relaxed);
            self.serialization.begin(id, snapshot);
            let overlay = crate::transaction::Overlay::new(
                &self.engine,
                &self.clock,
                snapshot,
                self.query_limits(session.tenant())
                    .0
                    .max(sonic_storage::MAX_BATCH_PAYLOAD.saturating_mul(2)),
                &self.serialization,
                id,
            );
            let result = self.run_on_store(Execution {
                session,
                store: &overlay,
                statement,
                source,
                positional,
                named,
                cancellation,
                catalog: Some(&catalog),
                collection_locked: true,
            });
            let result = match result {
                Ok(result) => result,
                Err(error) => {
                    self.serialization.abort(id);
                    return Err(error);
                }
            };
            match self.commit_transaction(
                overlay,
                id,
                (*catalog).clone(),
                generation,
                Vec::new(),
                false,
                true,
            ) {
                Ok(()) => return Ok(result),
                Err(error)
                    if error.to_string().contains("catalog changed")
                        || error.to_string().contains("after its snapshot")
                        || error.to_string().contains("cycle") =>
                {
                    self.serialization.abort(id);
                    last_error = Some(error);
                }
                Err(error) => {
                    self.serialization.abort(id);
                    return Err(error);
                }
            }
        }
        Err(last_error.expect("a serialization conflict was recorded"))
    }

    /// Run a statement against `store` without taking the session locks.
    /// Only a transaction calls this directly.
    pub(crate) fn run_on_store(&self, execution: Execution<'_>) -> SonicResult<QueryResult> {
        let Execution {
            session,
            statement,
            source,
            positional,
            named,
            cancellation,
            store,
            catalog,
            collection_locked,
        } = execution;
        let id = self.next_query.fetch_add(1, Ordering::Relaxed);
        let text: String = source[statement.span.start..statement.span.end]
            .chars()
            .take(256)
            .collect();
        self.active.lock().insert(
            id,
            Active {
                text: text.clone(),
                started: Instant::now(),
            },
        );
        let action = statement_action(statement);
        if let Err(error) = self.audit(session, action, &text, "started") {
            self.active.lock().remove(&id);
            return Err(error);
        }
        let result = self.dispatch(Execution {
            session,
            store,
            statement,
            source,
            positional,
            named,
            cancellation,
            catalog,
            collection_locked,
        });
        self.active.lock().remove(&id);
        let outcome = if result.is_ok() { "ok" } else { "error" };
        self.audit(session, action, &text, outcome)?;
        result
    }

    fn audit(
        &self,
        session: &Session,
        action: &str,
        target: &str,
        outcome: &str,
    ) -> SonicResult<()> {
        if !self.audit_enabled || session.is_system() {
            return Ok(());
        }
        let mut audit = self.audit.lock();
        if audit.is_none() {
            *audit = Some(AuditLog::open(&self.data_directory)?);
        }
        audit
            .as_mut()
            .expect("the audit log was opened")
            .append(session, action, target, outcome)
    }

    fn dispatch(&self, execution: Execution<'_>) -> SonicResult<QueryResult> {
        let Execution {
            session,
            store,
            statement,
            source,
            positional,
            named,
            cancellation,
            catalog: selected_catalog,
            collection_locked,
        } = execution;
        let live_catalog;
        let catalog: &Catalog = match selected_catalog {
            Some(catalog) => catalog,
            None => {
                live_catalog = self.catalog.load_full();
                &live_catalog
            }
        };
        if collection_locked {
            let Some(name) = written_collection(statement) else {
                return Err(SonicError::Internal(
                    "a locked execution has no collection".to_owned(),
                ));
            };
            if catalog.collection(&name.value).is_none() {
                analyze(statement, catalog, source)?;
                return Err(SonicError::Internal(
                    "a missing collection was analyzed".to_owned(),
                ));
            }
            let (bound, parameters) = analyze_as(statement, catalog, source, session)?;
            security::authorize(catalog, session, &bound)?;
            let values = bind(&parameters, positional, named)?;
            return self.execute_bound(&bound, catalog, &values, session, store, cancellation);
        }
        // A write locks its collection before it reads the catalog, and
        // tries again when the collection moved while it waited. A
        // transaction reads its private catalog, which another DDL cannot
        // move; its commit checks the catalog generation instead.
        if let Some(name) = written_collection(statement) {
            loop {
                let live;
                let current: &Catalog = match selected_catalog {
                    Some(catalog) => catalog,
                    None => {
                        live = self.catalog.load_full();
                        &live
                    }
                };
                let Some(collection) = current.collection(&name.value) else {
                    // The analyzer reports the missing collection where it
                    // is named.
                    analyze(statement, current, source)?;
                    return Err(SonicError::Internal(
                        "a missing collection was analyzed".to_owned(),
                    ));
                };
                let lock = self.lock_of(collection.id);
                let _guard = lock.lock();
                if selected_catalog.is_none() {
                    let current = self.catalog.load_full();
                    if current
                        .collection(&name.value)
                        .map(|collection| collection.id)
                        != Some(collection.id)
                    {
                        continue;
                    }
                    let (bound, parameters) = analyze_as(statement, &current, source, session)?;
                    security::authorize(&current, session, &bound)?;
                    let values = bind(&parameters, positional, named)?;
                    return self.execute_bound(
                        &bound,
                        &current,
                        &values,
                        session,
                        store,
                        cancellation,
                    );
                }
                let (bound, parameters) = analyze_as(statement, catalog, source, session)?;
                security::authorize(catalog, session, &bound)?;
                let values = bind(&parameters, positional, named)?;
                return self.execute_bound(&bound, catalog, &values, session, store, cancellation);
            }
        }
        let (bound, parameters) = analyze_as(statement, catalog, source, session)?;
        security::authorize(catalog, session, &bound)?;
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
                match self.reclaim_collection(&collection) {
                    Ok(()) => {
                        if let Err(error) = self.clear_pending_reclaim() {
                            log::error!(
                                "the reclaim marker of the dropped collection {} could not be cleared: {error}",
                                name.value
                            );
                        }
                    }
                    Err(error) => log::error!(
                        "the rows of the dropped collection {} were not freed: {error}",
                        name.value
                    ),
                }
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
            Bound::CreateRole(role) => {
                let _catalog = self.catalog_lock.lock();
                let catalog = self.catalog.load_full();
                let change = catalog
                    .create_role(role, source)?
                    .expect("a new role produces a change");
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created role {}",
                    role.name.value
                )))
            }
            Bound::CreatePolicy(policy) => {
                let _catalog = self.catalog_lock.lock();
                let catalog = self.catalog.load_full();
                let change = catalog
                    .create_policy(policy, source)?
                    .expect("a new policy produces a change");
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created policy {}",
                    policy.name.value
                )))
            }
            Bound::AlterCollection(alter) => self.alter(alter, source),
            _ => self.execute_bound(&bound, catalog, &values, session, store, cancellation),
        }
    }

    fn now() -> i64 {
        now_micros()
    }

    fn execute_bound(
        &self,
        bound: &Bound,
        catalog: &Catalog,
        values: &[Value],
        session: &Session,
        store: &dyn crate::store::Store,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SonicResult<QueryResult> {
        if self.multi_tenant
            && matches!(
                bound,
                Bound::Query(_) | Bound::Insert(_) | Bound::Update(_) | Bound::Delete(_)
            )
            && session.tenant().is_none()
        {
            return Err(QueryError::PermissionDenied(
                "multi-tenant mode requires a session with a tenant identifier".to_owned(),
            )
            .into());
        }
        let (query_memory, query_time, max_result_rows) = self.query_limits(session.tenant());
        let mut budget = Budget::new(query_memory);
        budget.set_cancellation(cancellation.cloned());
        if let Some(time) = query_time {
            budget.set_deadline(Some(Instant::now() + time));
        }
        let runtime = Runtime {
            engine: store,
            context: Context {
                parameters: values,
                now: Database::now(),
            },
            budget: &budget,
            keyring: self.keyring(),
            tenant: self.multi_tenant.then(|| session.tenant()).flatten(),
            tenant_max_bytes: self.tenant_limits(session.tenant()).0,
            tenant_max_rows: self.tenant_limits(session.tenant()).1,
        };
        match bound {
            Bound::Query(plan) => {
                let plan = self.optimize(plan.clone());
                let plan = crate::subquery::resolve(plan, &runtime)?;
                let rows = collect(&plan, &runtime, max_result_rows)?;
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
                let plan = crate::subquery::resolve(plan, &runtime)?;
                let mut lines: Vec<String> = plan.to_string().lines().map(str::to_owned).collect();
                if *analyze {
                    let started = Instant::now();
                    let rows = collect(&plan, &runtime, max_result_rows)?;
                    lines.push(format!(
                        "returned {} rows in {:.3} ms",
                        rows.len(),
                        started.elapsed().as_secs_f64() * 1_000.0
                    ));
                }
                let column = Column {
                    name: "plan".to_owned(),
                    qualifier: None,
                    encrypted: false,
                    ty: crate::types::Type::Data(DataType::Text),
                };
                let rows = lines
                    .into_iter()
                    .map(|line| vec![Value::Text(Arc::from(line))])
                    .collect();
                Ok(QueryResult::of_rows(&[column], rows))
            }
            Bound::Insert(insert) => {
                let mut insert = insert.clone();
                crate::subquery::resolve_insert(&mut insert, &runtime)?;
                let collection = insert.collection.id;
                self.write(collection, catalog, &runtime, session, store, |writer| {
                    writer.insert(&insert)
                })
            }
            Bound::Update(update) => {
                let mut update = update.clone();
                crate::subquery::resolve_update(&mut update, &runtime)?;
                let collection = update.collection.id;
                self.write(collection, catalog, &runtime, session, store, |writer| {
                    writer.update(&update)
                })
            }
            Bound::Delete(delete) => {
                let mut delete = delete.clone();
                crate::subquery::resolve_delete(&mut delete, &runtime)?;
                let collection = delete.collection.id;
                self.write(collection, catalog, &runtime, session, store, |writer| {
                    writer.delete(&delete)
                })
            }
            Bound::System(report) => self.report(report, catalog),
            Bound::CreateCollection(_)
            | Bound::DropCollection { .. }
            | Bound::TruncateCollection { .. }
            | Bound::CreateIndex { .. }
            | Bound::DropIndex { .. }
            | Bound::AlterCollection(_)
            | Bound::CreateRole(_)
            | Bound::CreatePolicy(_) => Err(SonicError::Internal(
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
        session: &Session,
        store: &dyn crate::store::Store,
        run: impl FnOnce(&mut Writer<'_>) -> SonicResult<crate::write::Written>,
    ) -> SonicResult<QueryResult> {
        let mut sequence = match self.sequences.lock().get(&collection) {
            Some(sequence) => *sequence,
            None => Sequence::load(store, collection)?,
        };
        let mut writer = Writer {
            runtime,
            catalog,
            session: Some(session),
            sequence: &mut sequence,
            max_rows: self.limits.max_write_rows,
            access_paths: self.access_paths,
            segment: None,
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

    /// Commit a transaction's data and catalog as one atomic batch.
    ///
    /// The catalog generation is the serialisation point for schema changes.
    /// A transaction that wrote data or catalog entries aborts if another
    /// schema change committed after its snapshot. Reclamation of dropped
    /// objects runs only after the commit; the pending marker makes it
    /// idempotent if the process stops in between.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn commit_transaction(
        &self,
        overlay: crate::transaction::Overlay<'_>,
        id: u64,
        catalog: Catalog,
        base_generation: u64,
        pending: Vec<crate::transaction::PendingReclaim>,
        catalog_changed: bool,
        catalog_locked: bool,
    ) -> SonicResult<()> {
        let writes = overlay.has_writes();
        let _catalog = (!catalog_locked).then(|| self.catalog_lock.lock());
        if (catalog_changed || writes)
            && self.catalog_generation.load(Ordering::Acquire) != base_generation
        {
            return Err(QueryError::SerializationConflict(
                "the catalog changed after this transaction began; roll it back and retry"
                    .to_owned(),
            )
            .into());
        }
        self.serialization.commit(id, || {
            overlay.commit_with_image(catalog_changed.then_some(&catalog))
        })?;
        if catalog_changed {
            self.catalog.store(Arc::new(catalog));
            self.catalog_generation.fetch_add(1, Ordering::Release);
        }

        let mut reclaimed = true;
        for work in pending {
            match work {
                crate::transaction::PendingReclaim::Collection(collection) => {
                    if let Err(error) = self.reclaim_collection(&collection) {
                        log::error!(
                            "the rows of the dropped collection {} were not freed: {error}",
                            collection.name
                        );
                        reclaimed = false;
                    }
                }
                crate::transaction::PendingReclaim::Index { collection, index } => {
                    if let Err(error) = self.reclaim_index(collection, index) {
                        log::error!("the entries of a dropped index were not freed: {error}");
                        reclaimed = false;
                    }
                }
                crate::transaction::PendingReclaim::ForgetSequence(collection) => {
                    self.sequences.lock().remove(&collection);
                }
            }
        }
        if reclaimed
            && catalog_changed
            && let Err(error) = self.clear_pending_reclaim()
        {
            log::error!("the reclaim marker could not be cleared: {error}");
        }
        Ok(())
    }

    /// Apply a DDL statement against a transaction's private catalog and
    /// overlay. Nothing reaches the live catalog until commit.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn transaction_ddl(
        &self,
        session: &Session,
        store: &dyn crate::store::Store,
        statement: &Statement,
        source: &str,
        catalog: &mut Catalog,
        pending: &mut Vec<crate::transaction::PendingReclaim>,
        changed: &mut bool,
    ) -> SonicResult<QueryResult> {
        let text: String = source[statement.span.start..statement.span.end]
            .chars()
            .take(256)
            .collect();
        let action = statement_action(statement);
        self.audit(session, action, &text, "started")?;
        let result = self
            .transaction_ddl_inner(session, store, statement, source, catalog, pending, changed);
        let outcome = if result.is_ok() { "ok" } else { "error" };
        self.audit(session, action, &text, outcome)?;
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn transaction_ddl_inner(
        &self,
        session: &Session,
        store: &dyn crate::store::Store,
        statement: &Statement,
        source: &str,
        catalog: &mut Catalog,
        pending: &mut Vec<crate::transaction::PendingReclaim>,
        changed: &mut bool,
    ) -> SonicResult<QueryResult> {
        let (bound, parameters) = analyze_as(statement, catalog, source, session)?;
        security::authorize(catalog, session, &bound)?;
        if parameters.count() > 0 {
            return Err(QueryError::TypeError(
                "a catalog statement may not use a parameter".to_owned(),
            )
            .into());
        }
        match &bound {
            Bound::CreateCollection(definition) => {
                match catalog.create_collection(definition, source)? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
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
                let previous = catalog.collection(&name.value).cloned();
                match catalog.drop_collection(name, *if_exists, source)? {
                    Some(change) => {
                        if let Some(previous) = previous {
                            pending.push(crate::transaction::PendingReclaim::ForgetSequence(
                                previous.id,
                            ));
                            pending.push(crate::transaction::PendingReclaim::Collection(previous));
                        }
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped collection {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "collection {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::TruncateCollection { name } => {
                let Some(previous) = catalog.collection(&name.value).cloned() else {
                    return Err(catalog
                        .truncate_collection(name, source, None)
                        .err()
                        .expect("the collection is missing"));
                };
                let sequence = Sequence::load(store, previous.id)?;
                let stored = (sequence.reserved > 0 || sequence.next > 1).then(|| {
                    sequence
                        .next
                        .saturating_sub(1)
                        .max(sequence.reserved)
                        .to_le_bytes()
                        .to_vec()
                });
                let change = catalog.truncate_collection(name, source, stored)?;
                let moved = change
                    .catalog
                    .collection(&name.value)
                    .expect("the collection moved")
                    .id;
                pending.push(crate::transaction::PendingReclaim::ForgetSequence(
                    previous.id,
                ));
                pending.push(crate::transaction::PendingReclaim::ForgetSequence(moved));
                pending.push(crate::transaction::PendingReclaim::Collection(previous));
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "truncated collection {}",
                    name.value
                )))
            }
            Bound::CreateIndex { collection, index } => {
                self.build_index_in_transaction(
                    store, catalog, collection, index, source, pending, changed,
                )?;
                Ok(QueryResult::of_message(format!(
                    "created index {} on {}",
                    index.name.value, collection.value
                )))
            }
            Bound::DropIndex {
                name,
                collection,
                if_exists,
            } => {
                let current = catalog
                    .collection(&collection.value)
                    .cloned()
                    .ok_or_else(|| {
                        semantic_error(
                            source,
                            collection.span,
                            format!("there is no collection `{}`", collection.value),
                        )
                    })?;
                if current.index(&name.value).is_none() && *if_exists {
                    return Ok(QueryResult::of_message(format!(
                        "index {} does not exist",
                        name.value
                    )));
                }
                let index = current.index(&name.value).map(|index| index.id);
                let mut dropped = CollectionSchema::clone(&current);
                dropped.drop_index(name, source)?;
                dropped.version += 1;
                let change = match index {
                    Some(_) => catalog.replace_collection_marking_reclaim(dropped)?,
                    None => catalog.replace_collection(dropped)?,
                };
                self.write_catalog_change(store, catalog, change, changed)?;
                if let Some(index) = index {
                    pending.push(crate::transaction::PendingReclaim::Index {
                        collection: current.id,
                        index,
                    });
                }
                Ok(QueryResult::of_message(format!(
                    "dropped index {} on {}",
                    name.value, collection.value
                )))
            }
            Bound::CreateRole(role) => {
                let change = catalog
                    .create_role(role, source)?
                    .expect("a new role produces a change");
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "created role {}",
                    role.name.value
                )))
            }
            Bound::CreatePolicy(policy) => {
                let change = catalog
                    .create_policy(policy, source)?
                    .expect("a new policy produces a change");
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "created policy {}",
                    policy.name.value
                )))
            }
            Bound::AlterCollection(alter) => {
                self.alter_in_transaction(store, catalog, alter, source, pending, changed)?;
                Ok(QueryResult::of_message(format!(
                    "altered collection {}",
                    alter.name.value
                )))
            }
            _ => Err(SonicError::Internal(
                "a non-catalog statement reached the DDL path".to_owned(),
            )),
        }
    }

    fn write_catalog_change(
        &self,
        store: &dyn crate::store::Store,
        catalog: &mut Catalog,
        change: CatalogChange,
        changed: &mut bool,
    ) -> SonicResult<()> {
        store.write_batch(&change.operations)?;
        *catalog = change.catalog;
        *changed = true;
        Ok(())
    }

    fn alter_in_transaction(
        &self,
        store: &dyn crate::store::Store,
        catalog: &mut Catalog,
        alter: &crate::ast::AlterCollection,
        source: &str,
        pending: &mut Vec<crate::transaction::PendingReclaim>,
        changed: &mut bool,
    ) -> SonicResult<()> {
        use crate::ast::CollectionChange;
        for change in &alter.changes {
            if let CollectionChange::AddIndex(index) = change {
                self.build_index_in_transaction(
                    store,
                    catalog,
                    &alter.name,
                    index,
                    source,
                    pending,
                    changed,
                )?;
                continue;
            }
            let collection = catalog
                .collection(&alter.name.value)
                .cloned()
                .ok_or_else(|| {
                    semantic_error(
                        source,
                        alter.name.span,
                        format!("there is no collection `{}`", alter.name.value),
                    )
                })?;
            let mut changed_schema = CollectionSchema::clone(&collection);
            let mut reclaimed_index = None;
            match change {
                CollectionChange::AddField(field) => {
                    changed_schema.add_field(field, source)?;
                    let added = changed_schema
                        .fields
                        .last_mut()
                        .expect("the field was added");
                    if let Some(text) = added.default.clone() {
                        let expr =
                            crate::analyzer::default_expression(&text, &added.data_type, catalog)?;
                        let context = Context {
                            parameters: &[],
                            now: Database::now(),
                        };
                        let value =
                            crate::types::coerce(&expr.eval(&[], &context)?, &added.data_type)?;
                        added.missing = (!matches!(value, Value::Null)).then_some(value);
                    }
                }
                CollectionChange::DropField(name) => changed_schema.drop_field(name, source)?,
                CollectionChange::RenameField { from, to } => {
                    changed_schema.rename_field(from, to, source)?;
                }
                CollectionChange::DropIndex(name) => {
                    reclaimed_index = changed_schema.index(&name.value).map(|index| index.id);
                    changed_schema.drop_index(name, source)?;
                }
                CollectionChange::AddIndex(_) => unreachable!("handled above"),
            }
            changed_schema.version += 1;
            let change = match reclaimed_index {
                Some(_) => catalog.replace_collection_marking_reclaim(changed_schema)?,
                None => catalog.replace_collection(changed_schema)?,
            };
            self.write_catalog_change(store, catalog, change, changed)?;
            if let Some(index) = reclaimed_index {
                pending.push(crate::transaction::PendingReclaim::Index {
                    collection: collection.id,
                    index,
                });
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn build_index_in_transaction(
        &self,
        store: &dyn crate::store::Store,
        catalog: &mut Catalog,
        collection_name: &Name,
        definition: &crate::ast::IndexDefinition,
        source: &str,
        pending: &mut Vec<crate::transaction::PendingReclaim>,
        changed: &mut bool,
    ) -> SonicResult<()> {
        if self.multi_tenant {
            return Err(QueryError::TypeError(
                "create index inside a transaction is not available with physical tenant isolation; create it outside the transaction"
                    .to_owned(),
            )
            .into());
        }
        let collection = catalog
            .collection(&collection_name.value)
            .cloned()
            .ok_or_else(|| {
                semantic_error(
                    source,
                    collection_name.span,
                    format!("there is no collection `{}`", collection_name.value),
                )
            })?;
        let mut building = CollectionSchema::clone(&collection);
        building.add_index(definition, source)?;
        building.version += 1;
        let index = {
            let index = building.indexes.last_mut().expect("the index was added");
            index.building = true;
            index.clone()
        };
        let staged = catalog.replace_collection(building.clone())?;
        self.write_catalog_change(store, catalog, staged, changed)?;
        if let Err(error) = self.fill_index_on(store, &collection, &index, &building) {
            let mut removed = building;
            removed.indexes.retain(|existing| existing.id != index.id);
            removed.version += 1;
            let change = catalog.replace_collection_marking_reclaim(removed)?;
            self.write_catalog_change(store, catalog, change, changed)?;
            pending.push(crate::transaction::PendingReclaim::Index {
                collection: collection.id,
                index: index.id,
            });
            return Err(error);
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
        let change = catalog.replace_collection(ready)?;
        self.write_catalog_change(store, catalog, change, changed)
    }

    fn fill_index_on(
        &self,
        store: &dyn crate::store::Store,
        collection: &Arc<CollectionSchema>,
        index: &crate::catalog::IndexSchema,
        schema: &CollectionSchema,
    ) -> SonicResult<()> {
        let codec = RowCodec::new(Arc::new(schema.clone())).with_keyring(self.keyring());
        let prefix = index_prefix(collection.id, crate::catalog::PRIMARY_INDEX);
        let end = prefix_end(&prefix);
        let mut batch: Vec<BatchOperation> = Vec::new();
        let mut used = 0usize;
        let mut pending: HashSet<Vec<u8>> = HashSet::new();
        let mut start = prefix.clone();
        loop {
            let scanned = store.scan_batch(&start, end.as_deref(), 512)?;
            for (key, value) in &scanned.entries {
                let row = codec.decode_stored(store, key, value, None)?;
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
                    let stored = store.scan_batch(&values, values_end.as_deref(), 1)?;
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
                    store.write_batch(&batch)?;
                    batch.clear();
                    pending.clear();
                    used = 0;
                }
            }
            match scanned.resume {
                Some(next) => start = next,
                None => break,
            }
        }
        if !batch.is_empty() {
            store.write_batch(&batch)?;
        }
        Ok(())
    }

    /// Write the catalog image at sequence zero when the store has none.
    ///
    /// This gives a PITR target before the first DDL an explicit baseline.
    /// It is written as an ordinary value, not a version chain, so it is
    /// visible from sequence zero. Later images are sequence-keyed and win
    /// over it.
    fn ensure_baseline_catalog_image(&self) -> SonicResult<()> {
        if self
            .engine
            .get(&crate::catalog_image::manifest_key(0))?
            .is_some()
        {
            return Ok(());
        }
        let catalog = self.catalog.load_full();
        let operations = crate::catalog_image::operations(&catalog, 0)?;
        self.engine.write_batch(&operations)
    }

    /// Remove a transaction that rolled back or was dropped.
    pub(crate) fn abort_transaction(&self, id: u64) {
        self.serialization.abort(id);
    }

    /// Store a change of the catalog, then install it.
    fn apply(&self, change: CatalogChange) -> SonicResult<()> {
        let catalog = change.catalog;
        VersionedStore::latest(&self.engine, &self.clock).commit_with_extra(
            &change.operations,
            None,
            &[],
            |sequence| crate::catalog_image::operations(&catalog, sequence),
        )?;
        self.catalog.store(Arc::new(catalog));
        self.catalog_generation.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// Free the room that the rows and the index entries of a collection
    /// take.
    ///
    /// The rows of a collection live under the prefix of its primary index,
    /// and the entries of an index under the prefix of that index. A
    /// collection that is truncated or dropped leaves both behind otherwise,
    /// and they hold the room of the store for as long as the store lives.
    ///
    /// The reclaim runs after the change of the catalog, so that the rows are
    /// already out of sight when it begins. A reclaim that fails leaves the
    /// room occupied, which the log reports, but it never takes a row that a
    /// reader can still see.
    #[allow(clippy::manual_flatten)]
    fn reclaim_collection(&self, collection: &CollectionSchema) -> SonicResult<()> {
        for tenant in self.tenants()? {
            self.reclaim_prefix(crate::catalog::index_prefix_for(
                tenant,
                collection.id,
                PRIMARY_INDEX,
            ))?;
            for index in &collection.indexes {
                self.reclaim_prefix(crate::catalog::index_prefix_for(
                    tenant,
                    collection.id,
                    index.id,
                ))?;
            }
            self.reclaim_prefix(crate::columnar::collection_prefix(tenant, collection.id))?;
            self.reclaim_prefix(crate::columnar::counter_key(tenant, collection.id))?;
            if let Some(tenant) = tenant {
                self.refresh_tenant_usage(tenant)?;
            }
        }

        // A row that is deleted does not release its page: the page is
        // released when the tree merges the leaves that became empty, and a
        // merge happens when the deletions reach the tree. The checkpoint
        // moves them into it, and the pages they release join the free list.
        self.engine.flush()?;

        Ok(())
    }

    /// Remove every entry under `prefix` in bounded batches.
    fn reclaim_prefix(&self, prefix: Vec<u8>) -> SonicResult<()> {
        let end = prefix_end(&prefix);
        let mut batch = Vec::new();
        for entry in self.engine.range(&prefix, end.as_deref(), 1_024) {
            let (key, _) = entry?;
            batch.push(BatchOperation::Delete { key });
            if batch.len() >= 1_024 {
                self.engine.write_batch(&batch)?;
                batch.clear();
            }
        }
        if !batch.is_empty() {
            self.engine.write_batch(&batch)?;
        }
        Ok(())
    }

    /// Remove the entries of one index, whose catalog entry is already gone.
    #[allow(clippy::manual_flatten)]
    fn reclaim_index(&self, collection: u32, index: u16) -> SonicResult<()> {
        for tenant in self.tenants()? {
            self.reclaim_prefix(crate::catalog::index_prefix_for(tenant, collection, index))?;
            if let Some(tenant) = tenant {
                self.refresh_tenant_usage(tenant)?;
            }
        }
        self.engine.flush()?;
        Ok(())
    }

    /// Clear the marker that says data is waiting to be removed.
    fn clear_pending_reclaim(&self) -> SonicResult<()> {
        let catalog = self.catalog.load_full();
        if !catalog.pending_reclaim() {
            return Ok(());
        }
        self.apply(catalog.clear_pending_reclaim()?)
    }

    /// Run the reclamation that a crash interrupted, if the catalog asks for
    /// one.
    ///
    /// It runs only when the marker is set, so opening a healthy store does
    /// not read its data. A failure is reported and leaves the marker in
    /// place; the next open tries again.
    fn recover_pending_reclaim(&self) {
        if !self.catalog.load().pending_reclaim() {
            return;
        }
        match self.reclaim_orphans() {
            Ok(()) => {
                if let Err(error) = self.clear_pending_reclaim() {
                    log::error!("the reclaim marker could not be cleared: {error}");
                }
            }
            Err(error) => {
                log::error!("the data of a removed collection could not be freed: {error}")
            }
        }
    }

    /// Remove every row and every index entry whose collection or index the
    /// catalog no longer names.
    ///
    /// The keys of the data carry the identifiers of their collection and
    /// their index, and identifiers are never handed out again, so a key that
    /// the catalog does not name can never become reachable. This is the
    /// recovery path for a drop or a truncate whose catalog change committed
    /// before the rows were removed.
    fn reclaim_orphans(&self) -> SonicResult<()> {
        let catalog = self.catalog.load_full();
        let mut live: HashMap<u32, HashSet<u16>> = HashMap::new();
        for collection in catalog.collections() {
            let mut indexes = HashSet::with_capacity(collection.indexes.len() + 1);
            indexes.insert(PRIMARY_INDEX);
            for index in &collection.indexes {
                indexes.insert(index.id);
            }
            live.insert(collection.id, indexes);
        }

        let start = vec![DATA_NAMESPACE];
        let end = vec![DATA_NAMESPACE + 1];
        let mut batch = Vec::new();
        let mut removed = 0usize;
        for entry in self.engine.range(&start, Some(&end), 1_024) {
            let (key, _) = entry?;
            let collection = if key.len() >= 7 && key[1..5] == [0, 0, 0, 0] {
                match key.get(5).copied() {
                    Some(
                        crate::catalog::TENANT_ROW_MARKER
                        | crate::catalog::TENANT_COLUMN_MARKER
                        | crate::catalog::TENANT_COUNTER_MARKER,
                    ) if key.len() >= 18 => Some(u32::from_be_bytes(
                        key[14..18]
                            .try_into()
                            .expect("the key holds a collection id"),
                    )),
                    // Columnar legacy, catalog image, and registry keys are
                    // not row/index orphans.
                    _ => None,
                }
            } else if key.len() >= 7 {
                Some(u32::from_be_bytes(
                    key[1..5].try_into().expect("the key holds a collection id"),
                ))
            } else {
                None
            };
            let index = (key.len() >= 20
                && key[..6]
                    == [
                        DATA_NAMESPACE,
                        0,
                        0,
                        0,
                        0,
                        crate::catalog::TENANT_ROW_MARKER,
                    ])
            .then(|| {
                u16::from_be_bytes(key[18..20].try_into().expect("the key holds an index id"))
            });
            let keep = match collection {
                Some(collection) => {
                    let indexes = live.get(&collection);
                    match indexes {
                        Some(indexes) => index.is_none_or(|index| indexes.contains(&index)),
                        None => false,
                    }
                }
                None => true,
            };
            if keep {
                continue;
            }
            batch.push(BatchOperation::Delete { key });
            removed += 1;
            if batch.len() >= 1_024 {
                self.engine.write_batch(&batch)?;
                batch.clear();
            }
        }
        if !batch.is_empty() {
            self.engine.write_batch(&batch)?;
        }
        if removed > 0 {
            self.engine.flush()?;
        }
        #[allow(clippy::manual_flatten)]
        for tenant in self.tenants()? {
            if let Some(tenant) = tenant {
                self.refresh_tenant_usage(tenant)?;
            }
        }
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
        match self.reclaim_collection(&collection) {
            Ok(()) => {
                if let Err(error) = self.clear_pending_reclaim() {
                    log::error!(
                        "the reclaim marker of the truncated collection {} could not be cleared: {error}",
                        name.value
                    );
                }
            }
            Err(error) => log::error!(
                "the rows of the truncated collection {} were not freed: {error}",
                name.value
            ),
        }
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
            // The index is removed again, and the entries that the failed
            // build wrote are freed. The marker travels with the catalog
            // change, so a crash before the removal finishes on the next open.
            let mut removed = building.clone();
            removed.indexes.retain(|existing| existing.id != index.id);
            removed.version += 1;
            let change = self
                .catalog
                .load()
                .replace_collection_marking_reclaim(removed)?;
            self.apply(change)?;
            match self.reclaim_index(collection.id, index.id) {
                Ok(()) => {
                    if let Err(error) = self.clear_pending_reclaim() {
                        log::error!(
                            "the reclaim marker of the failed index {} could not be cleared: {error}",
                            index.name
                        );
                    }
                }
                Err(error) => log::error!(
                    "the entries of the failed index {} were not freed: {error}",
                    index.name
                ),
            }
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
        let index = collection.index(&name.value).map(|index| index.id);
        let mut changed = CollectionSchema::clone(&collection);
        changed.drop_index(name, source)?;
        changed.version += 1;
        let change = match index {
            Some(_) => self
                .catalog
                .load()
                .replace_collection_marking_reclaim(changed)?,
            None => self.catalog.load().replace_collection(changed)?,
        };
        self.apply(change)?;
        if let Some(index) = index {
            match self.reclaim_index(collection.id, index) {
                Ok(()) => {
                    if let Err(error) = self.clear_pending_reclaim() {
                        log::error!(
                            "the reclaim marker of the dropped index {} could not be cleared: {error}",
                            name.value
                        );
                    }
                }
                Err(error) => log::error!(
                    "the entries of the dropped index {} were not freed: {error}",
                    name.value
                ),
            }
        }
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
            let mut reclaimed_index = None;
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
                CollectionChange::DropIndex(name) => {
                    reclaimed_index = changed.index(&name.value).map(|index| index.id);
                    changed.drop_index(name, source)?;
                }
                CollectionChange::AddIndex(_) => unreachable!("handled above"),
            }
            changed.version += 1;
            let change = match reclaimed_index {
                Some(_) => self
                    .catalog
                    .load()
                    .replace_collection_marking_reclaim(changed)?,
                None => self.catalog.load().replace_collection(changed)?,
            };
            self.apply(change)?;
            if let Some(index) = reclaimed_index {
                match self.reclaim_index(collection.id, index) {
                    Ok(()) => {
                        if let Err(error) = self.clear_pending_reclaim() {
                            log::error!(
                                "the reclaim marker of the dropped index could not be cleared: {error}"
                            );
                        }
                    }
                    Err(error) => {
                        log::error!("the entries of the dropped index were not freed: {error}")
                    }
                }
            }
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
        for tenant in self.tenants()? {
            self.fill_index_for(tenant, collection, index, schema)?;
        }
        Ok(())
    }

    fn fill_index_for(
        &self,
        tenant: Option<u64>,
        collection: &Arc<CollectionSchema>,
        index: &crate::catalog::IndexSchema,
        schema: &CollectionSchema,
    ) -> SonicResult<()> {
        let codec = RowCodec::new(Arc::new(schema.clone()))
            .with_keyring(self.keyring())
            .with_tenant(tenant);
        let prefix = codec.row_prefix();
        let end = prefix_end(&prefix);
        let store = VersionedStore::new(&self.engine, &self.clock, u64::MAX);
        let mut batch: Vec<BatchOperation> = Vec::new();
        let mut used = 0usize;
        let mut pending: HashSet<Vec<u8>> = HashSet::new();
        let mut start = prefix.clone();
        loop {
            let scanned = store.scan_batch(&start, end.as_deref(), 512)?;
            for (key, value) in &scanned.entries {
                let row = codec.decode_stored(&store, key, value, None)?;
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
                    let stored = store.scan_batch(&values, values_end.as_deref(), 1)?;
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
                    store.write_batch(&batch)?;
                    batch.clear();
                    pending.clear();
                    used = 0;
                }
            }
            match scanned.resume {
                Some(next) => start = next,
                None => break,
            }
        }
        if !batch.is_empty() {
            store.write_batch(&batch)?;
        }
        if let Some(tenant) = tenant {
            self.refresh_tenant_usage(tenant)?;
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
                let change = self
                    .catalog
                    .load()
                    .replace_collection_marking_reclaim(repaired)?;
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
                let codec = RowCodec::new(Arc::clone(&collection)).with_keyring(self.keyring());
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

fn copy_private_file(source: &Path, destination: &Path) -> SonicResult<()> {
    let mut input = std::fs::File::open(source)?;
    let mut output = sonic_storage::security::open_private_file(destination)?;
    std::io::copy(&mut input, &mut output)?;
    output.sync_all()?;
    Ok(())
}

fn copy_store_tree(source: &Path, destination: &Path) -> SonicResult<()> {
    for entry in std::fs::read_dir(source)
        .map_err(|error| SonicError::Internal(format!("the store cannot be read: {error}")))?
    {
        let entry = entry
            .map_err(|error| SonicError::Internal(format!("the store cannot be read: {error}")))?;
        let name = entry.file_name();
        if name == "LOCK" {
            continue;
        }
        let target = destination.join(&name);
        let kind = entry
            .file_type()
            .map_err(|error| SonicError::Internal(format!("the store cannot be read: {error}")))?;
        if kind.is_dir() {
            sonic_storage::security::create_private_directory(&target)?;
            copy_store_tree(&entry.path(), &target)?;
        } else if kind.is_file() {
            copy_private_file(&entry.path(), &target).map_err(|error| {
                SonicError::Internal(format!(
                    "the store file {} cannot be copied: {error}",
                    entry.path().display()
                ))
            })?;
        }
    }
    Ok(())
}

fn copy_wal_archive(source: &Path, destination: &Path) -> SonicResult<()> {
    sonic_storage::security::create_private_directory(destination)?;
    if !source.exists() {
        return Ok(());
    }
    for entry in std::fs::read_dir(source)
        .map_err(|error| SonicError::Internal(format!("the WAL archive cannot be read: {error}")))?
    {
        let entry = entry.map_err(|error| {
            SonicError::Internal(format!("the WAL archive cannot be read: {error}"))
        })?;
        if entry.file_name() == "wal.json"
            || !entry
                .file_type()
                .map_err(|error| {
                    SonicError::Internal(format!("the WAL archive cannot be read: {error}"))
                })?
                .is_file()
        {
            continue;
        }
        std::fs::copy(entry.path(), destination.join(entry.file_name())).map_err(|error| {
            SonicError::Internal(format!(
                "the WAL archive file {} cannot be copied: {error}",
                entry.path().display()
            ))
        })?;
    }
    Ok(())
}

fn copy_restore_tree(source: &Path, destination: &Path) -> SonicResult<()> {
    for entry in std::fs::read_dir(source)
        .map_err(|error| SonicError::Internal(format!("the backup cannot be read: {error}")))?
    {
        let entry = entry
            .map_err(|error| SonicError::Internal(format!("the backup cannot be read: {error}")))?;
        let name = entry.file_name();
        if name == "LOCK" || name == "wal" {
            continue;
        }
        let target = destination.join(&name);
        let kind = entry
            .file_type()
            .map_err(|error| SonicError::Internal(format!("the backup cannot be read: {error}")))?;
        if kind.is_dir() {
            sonic_storage::security::create_private_directory(&target)?;
            copy_restore_tree(&entry.path(), &target)?;
        } else if kind.is_file() {
            copy_private_file(&entry.path(), &target).map_err(|error| {
                SonicError::Internal(format!(
                    "the backup file {} cannot be copied: {error}",
                    entry.path().display()
                ))
            })?;
        }
    }
    Ok(())
}

pub(crate) fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_micros() as i64)
        .unwrap_or(0)
}

fn statement_action(statement: &Statement) -> &'static str {
    match &statement.kind {
        StatementKind::Query(_) => "query",
        StatementKind::Explain { .. } => "explain",
        StatementKind::CreateCollection(_) => "create_collection",
        StatementKind::AlterCollection(_) => "alter_collection",
        StatementKind::DropCollection { .. } => "drop_collection",
        StatementKind::TruncateCollection { .. } => "truncate_collection",
        StatementKind::CreateIndex { .. } => "create_index",
        StatementKind::DropIndex { .. } => "drop_index",
        StatementKind::CreateContinuousAggregate(_) => "create_continuous_aggregate",
        StatementKind::CreateRole(_) => "create_role",
        StatementKind::CreateRulePolicy(_) => "create_rule_policy",
        StatementKind::Policy(_) => "create_policy",
        StatementKind::Audit(_) => "audit",
        StatementKind::Begin => "begin",
        StatementKind::Commit => "commit",
        StatementKind::Rollback => "rollback",
    }
}

fn column(name: &str, data_type: DataType) -> Column {
    Column {
        name: name.to_owned(),
        qualifier: None,
        encrypted: false,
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
