//! The database: SpydQL statements against a store.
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

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Arc as SharedArc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use spyd_core::config::SpydConfig;
use spyd_core::error::QueryError;
use spyd_core::types::datum::{DataType, Value};
use spyd_core::{SpydError, SpydResult};
use spyd_storage::{BatchOperation, MAX_BATCH_PAYLOAD, StorageEngine};

use crate::analyzer::{
    Bound, BoundGlobalSearch, BoundSuggest, Parameters, SystemReport, TriggerBody, TriggerScope,
    analyze, analyze_as, analyze_trigger_body, bind,
};
use crate::ast::{Name, OperationKind, Source, Statement, StatementKind};
use crate::audit::{AuditLog, AuditOptions};
use crate::catalog::{
    AppendState, Catalog, CatalogChange, CollectionSchema, DATA_NAMESPACE, PRIMARY_INDEX,
    ProcedureDefiner, ProcedureSecurity, StoredColumn, TriggerEvent, TriggerLevel, TriggerTiming,
    prefix_end,
};
use crate::diagnostic::semantic_error;
use crate::encryption::Keyring;
use crate::exec::{Budget, Profile, Row, RowCodec, Runtime, collect, row_size};
use crate::expr::Context;
use crate::materialized::MaterializedBuilder;
use crate::parser::{parse, parse_statement};
use crate::plan::{Column, Plan};
use crate::security::{self, Session};
use crate::store::Store;
use crate::versioned::{CommitClock, VersionedStore};
use crate::write::{BeforeRows, Sequence, WriteCounters, Writer};

#[path = "tiering.rs"]
mod tiering;
pub use tiering::{
    EventTimeCutoff, MigrationBatch, MigrationCursor, MigrationPolicy, StorageTier,
    StorageTieringHandle,
};

#[path = "replica_state.rs"]
mod replica_state;

/// Memory, time, and result-row limits for one statement.
type QueryLimits = (usize, Option<std::time::Duration>, usize);

/// The deepest chain of trigger firings that one statement may start. A
/// direct self-trigger is refused when it is created; this bound stops a
/// cycle between triggers on different collections.
const MAX_TRIGGER_DEPTH: usize = 8;

/// The most iterations one `repeat` procedure body may run.
const MAX_PROCEDURE_LOOP_ITERATIONS: u64 = 10_000;

pub(crate) fn procedure_loop_count_value(value: &Value) -> SpydResult<u64> {
    procedure_loop_count(value)
}

pub(crate) fn value_data_type(value: &Value) -> DataType {
    value.data_type()
}

fn procedure_loop_count(value: &Value) -> SpydResult<u64> {
    match crate::types::Number::of(value) {
        Some(crate::types::Number::Integer(count))
            if count >= 0 && count <= MAX_PROCEDURE_LOOP_ITERATIONS as i128 =>
        {
            Ok(count as u64)
        }
        Some(crate::types::Number::Integer(count))
            if count > MAX_PROCEDURE_LOOP_ITERATIONS as i128 =>
        {
            Err(QueryError::ResourceBudgetExceeded(format!(
                "a repeat runs at most {MAX_PROCEDURE_LOOP_ITERATIONS} iterations, and this one \
                 asks for {count}"
            ))
            .into())
        }
        Some(crate::types::Number::Integer(_)) => Err(QueryError::TypeError(
            "the count of a repeat must not be negative".to_owned(),
        )
        .into()),
        _ => Err(
            QueryError::TypeError("the count of a repeat must be a whole number".to_owned()).into(),
        ),
    }
}

fn session_workload(session: &Session) -> Option<&str> {
    match session.attribute("workload") {
        Some(Value::Text(value) | Value::String(value)) => Some(value.as_ref()),
        _ => None,
    }
}

fn procedure_while_condition(value: &Value) -> SpydResult<bool> {
    match value {
        Value::Bool(value) => Ok(*value),
        Value::Null => Ok(false),
        _ => Err(QueryError::TypeError(
            "the condition of a while must be true or false".to_owned(),
        )
        .into()),
    }
}

fn procedure_named_values(
    parameters: &Parameters,
    values: &HashMap<String, Value>,
) -> SpydResult<Vec<Value>> {
    parameters
        .named
        .iter()
        .map(|name| {
            values.get(name).cloned().ok_or_else(|| {
                SpydError::Internal(format!(
                    "the procedure body names the undeclared parameter `${name}`"
                ))
            })
        })
        .collect()
}

fn procedure_definer(session: &Session, security: ProcedureSecurity) -> Option<ProcedureDefiner> {
    if security != ProcedureSecurity::Definer {
        return None;
    }
    Some(ProcedureDefiner {
        user_id: session.user_id(),
        roles: session.roles().to_vec(),
        attributes: session.attributes().clone(),
        system: session.is_system(),
    })
}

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
    /// How many times an autocommit statement may retry after a serialization
    /// conflict. Zero is treated as one attempt.
    pub retry_attempts: usize,
    /// Maximum hops permitted in a graph traversal or shortest-path search.
    pub max_graph_hops: usize,
    /// Maximum distinct nodes visited by one graph traversal or shortest-path search.
    pub max_graph_visited: usize,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            max_result_rows: 1_000_000,
            max_query_memory: 256 * 1024 * 1024,
            max_write_rows: 1_000_000,
            max_query_time: None,
            retry_attempts: 64,
            max_graph_hops: 64,
            max_graph_visited: 1_000_000,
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
    #[serde(default)]
    storage_encrypted: bool,
    #[serde(default)]
    column_encrypted: bool,
    /// The Raft index a cluster backup is consistent at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    consensus_index: Option<u64>,
}

fn write_backup_manifest(destination: &Path, manifest: &BackupManifest) -> SpydResult<()> {
    let mut manifest_file =
        spyd_storage::security::open_private_file(&destination.join("backup.json"))?;
    manifest_file
        .write_all(&serde_json::to_vec(manifest).map_err(|error| {
            SpydError::Internal(format!("the backup manifest cannot be written: {error}"))
        })?)
        .and_then(|()| manifest_file.sync_all())
        .map_err(|error| {
            SpydError::Internal(format!("the backup manifest cannot be written: {error}"))
        })
}

/// Persistent metadata key storing the last primary WAL LSN applied to a
/// promoted or incrementally followed replica.
const REPLICA_APPLIED_LSN_KEY: &[u8] = &[0x7F, b'R'];

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WalArchiveManifest {
    format: u32,
    last_lsn: u64,
    #[serde(default)]
    storage_encrypted: bool,
    #[serde(default)]
    column_encrypted: bool,
}

/// A column of a result.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultColumn {
    pub name: String,
    pub data_type: DataType,
}

/// A parsed and analyzed statement that can be executed repeatedly.
///
/// The plan embeds the row policies and masks compiled for one security
/// context. It is therefore usable only while the catalog generation and the
/// session security fingerprint are unchanged.
#[derive(Clone)]
pub struct PreparedStatement {
    database_identity: [u8; 16],
    source: String,
    statement: Statement,
    bound: Bound,
    parameters: Parameters,
    catalog_generation: u64,
    fingerprint: String,
    read_only: bool,
}

impl PreparedStatement {
    /// Whether the cached plan can serve repeated reads without re-analysis.
    pub fn read_only(&self) -> bool {
        self.read_only
    }

    /// The parameters that an execution must bind.
    pub fn parameters(&self) -> &Parameters {
        &self.parameters
    }

    /// The catalog generation that the plan was analyzed against.
    pub fn catalog_generation(&self) -> u64 {
        self.catalog_generation
    }

    /// The source statement text compiled into this prepared handle.
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Whether the prepared statement is a read-only query.
    pub fn is_query(&self) -> bool {
        self.read_only && matches!(self.bound, Bound::Query(_))
    }

    /// Columns returned by a prepared read, or an empty list for another kind
    /// of statement.
    pub fn columns(&self) -> Vec<ResultColumn> {
        match &self.bound {
            Bound::Query(plan) => plan
                .columns()
                .iter()
                .map(|column| ResultColumn {
                    name: column.name.clone(),
                    data_type: column.ty.data_type(),
                })
                .collect(),
            _ => Vec::new(),
        }
    }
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

/// Receives the columns and rows of a streaming read.
///
/// A sink is called once with the column description and then once for every
/// row. Returning an error stops the query and is reported to the caller.
pub trait QueryStreamSink {
    fn columns(&mut self, columns: &[ResultColumn]) -> SpydResult<()>;
    fn row(&mut self, row: &[Value]) -> SpydResult<()>;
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
    /// The snapshot and catalog generation that a read may cache under.
    pub(crate) cache_context: Option<(u64, u64)>,
}

/// A background materialized-view refresher. Dropping it stops and joins the
/// worker.
pub struct MaterializedRefreshHandle {
    stop: SharedArc<AtomicBool>,
    worker: std::thread::Thread,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for MaterializedRefreshHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.worker.unpark();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A background lifecycle worker. Dropping it stops and joins its thread.
pub struct LifecycleHandle {
    stop: SharedArc<AtomicBool>,
    worker: std::thread::Thread,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for LifecycleHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.worker.unpark();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A background WAL archiver. Dropping it stops and joins the archive thread.
pub struct WalArchiveHandle {
    stop: SharedArc<AtomicBool>,
    worker: std::thread::Thread,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// Stops the background version collector when dropped.
pub struct VersionGcHandle {
    stop: SharedArc<AtomicBool>,
    worker: std::thread::Thread,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for VersionGcHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.worker.unpark();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for WalArchiveHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.worker.unpark();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The bounded cache of read-only query results.
///
/// The key carries the statement, its bound values, the session's security
/// fingerprint, the commit sequence, and the catalog generation, so a write,
/// a policy change, a role change, or a different session cannot read a stale
/// answer. The cache is process-local and disappears on restart.
/// Analyzed plans, bounded like the result cache.
#[derive(Default)]
struct PlanCache {
    entries: HashMap<Vec<u8>, CachedPlan>,
    order: VecDeque<Vec<u8>>,
    hits: u64,
}

struct CachedPlan {
    bound: std::sync::Arc<crate::analyzer::Bound>,
    parameters: crate::analyzer::Parameters,
}

/// The most plans the cache holds.
const MAX_PLANS: usize = 256;

/// The statistics each collection's cost decision was made with.
///
/// The key is the tenant and the collection, because the same collection
/// identifier names different rows in different tenants. The value is the
/// collection's segment counter at the time the statistics were gathered and
/// the statistics themselves: a write allocates a segment and advances the
/// counter in the same atomic batch as the data, so a counter that still
/// matches describes the same segments.
type StatisticsCache = HashMap<(Option<u64>, u32), (u64, Arc<crate::cost::CollectionStatistics>)>;

struct QueryCache {
    entries: HashMap<Vec<u8>, CachedQuery>,
    order: VecDeque<Vec<u8>>,
    bytes: usize,
    hits: u64,
}

struct CachedQuery {
    result: QueryResult,
    bytes: usize,
}

impl QueryCache {
    fn get(&mut self, key: &[u8]) -> Option<QueryResult> {
        let result = self.entries.get(key).map(|entry| entry.result.clone());
        if result.is_some() {
            self.hits = self.hits.saturating_add(1);
        }
        result
    }

    fn insert(&mut self, key: Vec<u8>, result: QueryResult) {
        let bytes = result_size(&result);
        if bytes > QUERY_CACHE_BYTES {
            return;
        }
        if let Some(previous) = self.entries.remove(&key) {
            self.bytes = self.bytes.saturating_sub(previous.bytes);
            self.order.retain(|entry| entry != &key);
        }
        while !self.entries.is_empty()
            && (self.entries.len() >= QUERY_CACHE_ENTRIES
                || self.bytes.saturating_add(bytes) > QUERY_CACHE_BYTES)
        {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(previous) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(previous.bytes);
            }
        }
        self.order.push_back(key.clone());
        self.bytes = self.bytes.saturating_add(bytes);
        self.entries.insert(key, CachedQuery { result, bytes });
    }
}

const QUERY_CACHE_ENTRIES: usize = 256;
const QUERY_CACHE_BYTES: usize = 16 * 1024 * 1024;

fn result_size(result: &QueryResult) -> usize {
    let columns = result
        .columns
        .iter()
        .map(|column| column.name.len().saturating_add(16))
        .sum::<usize>();
    let rows = result.rows.iter().map(|row| row_size(row)).sum::<usize>();
    columns
        .saturating_add(rows)
        .saturating_add(result.message.as_ref().map_or(0, String::len))
        .saturating_add(64)
}

fn cacheable_source(source: &str) -> bool {
    let source = source.to_ascii_lowercase();
    !source.contains("now") && !source.contains("current_")
}

/// A SpydDB database.
/// Called after a statement on this node changes roles or policies.
pub type SecurityListener = Arc<dyn Fn() + Send + Sync>;

pub struct Database {
    /// Told about local security changes, so a server can share them with
    /// the nodes that synchronise security with this one.
    security_listener: parking_lot::RwLock<Option<SecurityListener>>,
    /// Fingerprint pieces of the current catalog, keyed by its generation.
    security_parts: parking_lot::Mutex<Option<(u64, Arc<crate::catalog::FingerprintParts>)>>,
    instance_identity: [u8; 16],
    engine: StorageEngine,
    replica_execution: RwLock<()>,
    replica_term: AtomicU64,
    replica_fault: AtomicU64,
    replica_epoch: AtomicU64,
    replica_recovery_pending: AtomicBool,
    catalog: ArcSwap<Catalog>,
    /// Read-shared by snapshots and non-DDL commits; write-locked by schema changes.
    catalog_lock: RwLock<()>,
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
    /// Per-workload query memory, time, and result-row limits.
    workload_query_limits: RwLock<HashMap<String, QueryLimits>>,
    /// The serialization graph of snapshot transactions.
    pub(crate) serialization: crate::serialization::SerializationGraph,
    columnar_zone_maps: bool,
    columnar_vectorized: bool,
    /// The next transaction identifier.
    next_transaction: AtomicU64,
    /// The lock of every collection, by identifier, held by its writes.
    collection_locks: Mutex<HashMap<u32, Arc<RwLock<()>>>>,
    sequences: Mutex<HashMap<u32, Sequence>>,
    active: Mutex<HashMap<u64, Active>>,
    next_query: AtomicU64,
    query_cache: Mutex<QueryCache>,
    /// Analyzed plans, by source and the catalog generation they were read at.
    ///
    /// Analysis is 0.59 ms of a statement that answers from **no row at all** —
    /// measured with `where id == 999999 | count` — and every statement paid it.
    /// The entry is valid only for the generation it was analyzed against, the
    /// same contract a `PreparedStatement` carries, so a schema change retires
    /// it rather than serving a plan that names a field that moved.
    plan_cache: Mutex<PlanCache>,
    /// The statistics each collection's cost decision was made with, keyed by
    /// collection identifier and versioned by the collection's segment counter.
    ///
    /// Gathering a collection's statistics reads one key per segment, and a
    /// plan is chosen for every statement, so the read happens once per change
    /// to the collection rather than once per statement. A write allocates a
    /// new segment and advances the counter in the same batch as the data, so
    /// the counter is the version: a reader can never see new rows under an old
    /// count.
    statistics_cache: Mutex<StatisticsCache>,
    /// How many statements have read each collection.
    ///
    /// A tiering policy that migrates by *age* alone cannot tell a table that
    /// is written once and read forever from one that is never read at all.
    /// This is the count that lets it: a statement that scans a collection
    /// adds one, and a policy may refuse to demote a collection that is read
    /// often or promote one that has become hot again.
    collection_reads: Mutex<HashMap<u32, u64>>,
    limits: Limits,
    clock: CommitClock,
    /// Serialises reading and writing distributed-transaction decisions, so
    /// a decision is written once and commit and abort cannot cross.
    decision_lock: Mutex<()>,
    data_directory: PathBuf,
    wal_directory: PathBuf,
    /// Whether the storage pages and log are encrypted at rest.
    storage_encrypted: bool,
    /// The configuration the store was opened with. A cluster backup opens
    /// its destination with it, so the copy has the same storage settings
    /// and encryption key.
    open_config: SpydConfig,
    keyring: RwLock<Option<Arc<Keyring>>>,
    /// Where the durable keyring lives, when column encryption is enabled.
    keyring_path: Option<PathBuf>,
    /// Statements hold this for reading; a backup holds it for writing, so a
    /// copy never catches a statement halfway through.
    backup_lock: RwLock<()>,
    audit_enabled: bool,
    audit: Mutex<Option<Arc<AuditLog>>>,
    audit_options: AuditOptions,
    /// Whether the optimizer may choose how rows are found; turned off only
    /// to check that its choices never change an answer.
    access_paths: bool,
    /// The logical change stream, opened lazily the first time a statement
    /// writes a row after a consumer asked for it. `None` means the expensive
    /// capture is not needed and no change is recorded.
    logical: OnceLock<Option<Arc<crate::logical::ChangeLog>>>,
    /// The committed byte budget of the logical stream.
    logical_bytes: u64,
    /// The age floor of the logical stream, in microseconds.
    logical_age: i64,
    /// The most threads that one scan may use. One makes every scan
    /// sequential.
    parallelism: usize,
    /// The connectors a deployment installed for `CREATE EXTERNAL TABLE`.
    ///
    /// A kind that needs something this binary does not hold — a Kafka broker,
    /// an object-store client — is installed here. Until one is, a declaration
    /// of that kind is refused when it is created rather than answering an
    /// error on every query.
    connectors: RwLock<spyd_connect::registry::Connectors>,
    /// The transports a deployment installed for `s3://` and `https://`.
    ///
    /// A chain, so a deployment adds one in front of the local one and every
    /// other location still resolves.
    transports: RwLock<Option<Arc<spyd_connect::transport::TransportChain>>>,
    /// The S3 credentials and endpoint, when a deployment configured them.
    ///
    /// Kept apart from the transport chain because a lake table needs an
    /// [`ObjectStore`](spyd_connect::ObjectStore) — listing, ranged reads —
    /// rather than a whole-object transport, and both are made from the same
    /// configuration.
    s3: RwLock<Option<spyd_connect::s3::S3Config>>,
    /// The broker handle a pipeline reads with, when one was installed.
    ///
    /// Kept beside the connector because a pipeline needs the [`Broker`] trait
    /// — partitions, subscribe, poll — rather than the connector's
    /// declaration-shaped interface.
    ///
    /// [`Broker`]: spyd_connect::stream::Broker
    kafka: RwLock<Option<Arc<spyd_connect::kafka_client::KafkaBroker>>>,
    /// An object store installed directly, instead of the S3 client.
    ///
    /// The S3 client is what a deployment uses; this is the seam a test uses,
    /// so an archive can be proved without a bucket. Every archive path takes
    /// its store from here, so the test exercises the same code a deployment
    /// does rather than a parallel one.
    object_store: RwLock<Option<Arc<dyn spyd_connect::ObjectStore>>>,
    /// A broker installed directly, instead of a real cluster.
    ///
    /// The Kafka client is what a deployment uses; this is the seam a test
    /// uses, so a pipeline is provable without a broker. Every pipeline read
    /// takes its broker from here.
    broker: RwLock<Option<Arc<dyn spyd_connect::stream::Broker>>>,
}

impl Database {
    /// Open the database stored as `config` describes, creating it when the
    /// store is new.
    pub fn open(config: &SpydConfig) -> SpydResult<Database> {
        Database::open_with(config, Limits::default())
    }

    /// Open the database with the given limits.
    pub fn open_with(config: &SpydConfig, limits: Limits) -> SpydResult<Database> {
        let engine = StorageEngine::open(config)?;
        crate::versioned::prepare_format(&engine)?;
        let clock = CommitClock::load(&engine)?;
        let keyring = if config.security.column_encryption_enabled {
            let path = config.security.master_key_path.as_deref().ok_or_else(|| {
                SpydError::InvalidArgument(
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
            .collect::<SpydResult<_>>()?;
        let catalog = Catalog::load(entries)?;
        let mut instance_identity = [0u8; 16];
        getrandom::getrandom(&mut instance_identity).map_err(|error| {
            SpydError::Internal(format!("cannot create database instance identity: {error}"))
        })?;
        let replica_bound = engine.replication_required();
        let database = Database {
            security_listener: parking_lot::RwLock::new(None),
            security_parts: parking_lot::Mutex::new(None),
            instance_identity,
            engine,
            replica_execution: RwLock::new(()),
            replica_term: AtomicU64::new(0),
            replica_fault: AtomicU64::new(0),
            replica_epoch: AtomicU64::new(0),
            replica_recovery_pending: AtomicBool::new(replica_bound),
            catalog: ArcSwap::from_pointee(catalog),
            catalog_lock: RwLock::new(()),
            catalog_generation: AtomicU64::new(0),
            multi_tenant: config.security.multi_tenant_enabled,
            tenant_max_bytes: config.security.tenant_max_bytes,
            tenant_max_rows: config.security.tenant_max_rows,
            tenant_quotas: RwLock::new(HashMap::new()),
            tenant_query_limits: RwLock::new(HashMap::new()),
            workload_query_limits: RwLock::new(HashMap::new()),
            serialization: crate::serialization::SerializationGraph::default(),
            columnar_zone_maps: config.storage.columnar_zone_maps,
            columnar_vectorized: config.storage.columnar_vectorized,
            next_transaction: AtomicU64::new(1),
            collection_locks: Mutex::new(HashMap::new()),
            sequences: Mutex::new(HashMap::new()),
            active: Mutex::new(HashMap::new()),
            next_query: AtomicU64::new(1),
            plan_cache: Mutex::new(PlanCache::default()),
            statistics_cache: Mutex::new(HashMap::new()),
            collection_reads: Mutex::new(HashMap::new()),
            query_cache: Mutex::new(QueryCache {
                entries: HashMap::new(),
                order: VecDeque::new(),
                bytes: 0,
                hits: 0,
            }),
            limits,
            clock,
            decision_lock: Mutex::new(()),
            data_directory: config.storage.data_dir.clone(),
            wal_directory: config
                .wal
                .wal_dir
                .clone()
                .unwrap_or_else(|| config.storage.data_dir.join("wal")),
            storage_encrypted: config.storage.encryption_key_path.is_some(),
            open_config: config.clone(),
            keyring: RwLock::new(keyring),
            keyring_path: config
                .security
                .column_encryption_enabled
                .then(|| config.security.master_key_path.clone())
                .flatten()
                .filter(|path| !path.starts_with("env:"))
                .map(PathBuf::from),
            backup_lock: RwLock::new(()),
            audit_enabled: config.security.audit_enabled && !config.storage.read_only,
            audit: Mutex::new(None),
            audit_options: AuditOptions {
                segment_bytes: config.security.audit_segment_bytes,
                retention: config.security.audit_retention,
                min_sealed_segments: config.security.audit_min_sealed_segments,
            },
            access_paths: true,
            logical: OnceLock::new(),
            logical_bytes: config.logical.max_bytes,
            logical_age: i64::try_from(config.logical.max_age.as_micros()).unwrap_or(i64::MAX),
            parallelism: execution_parallelism(config.execution.max_parallelism),
            connectors: RwLock::new(spyd_connect::registry::Connectors::new()),
            transports: RwLock::new(None),
            s3: RwLock::new(None),
            kafka: RwLock::new(None),
            object_store: RwLock::new(None),
            broker: RwLock::new(None),
        };
        if !replica_bound {
            database.remove_unfinished_indexes()?;
            database.recover_pending_reclaim();
            database.recover_materialized_builds();
            // Finish every distributed transaction a previous run left
            // prepared: a commit decision is applied, an abort is dropped, an
            // undecided intent of a coordinator in this process is aborted, and
            // an undecided intent of a remote coordinator is locked again until
            // that coordinator sends its decision.
            match crate::distributed::recover(&database) {
                Ok(recovered) if recovered.failed.is_empty() => {
                    if recovered.committed > 0 || recovered.aborted > 0 || recovered.in_doubt > 0 {
                        log::info!(
                            "finished {} committed and dropped {} distributed transaction(s); {} \
                             remain prepared for a remote coordinator",
                            recovered.committed,
                            recovered.aborted,
                            recovered.in_doubt
                        );
                    }
                }
                Ok(recovered) => {
                    for (transaction, participant, error) in &recovered.failed {
                        log::warn!(
                            "the distributed transaction {transaction} could not be applied to \
                             `{participant}`: {error}; it is retried when the database next opens"
                        );
                    }
                }
                Err(error) => log::warn!("the prepared transactions could not be read: {error}"),
            }
            if !config.storage.read_only {
                database.ensure_baseline_catalog_image()?;
            }
        }
        if database.audit_enabled {
            let log = AuditLog::open_with(&database.data_directory, database.audit_options)?;
            *database.audit.lock() = Some(Arc::new(log));
        }
        Ok(database)
    }

    /// Install a connector for an external table kind.
    ///
    /// This is how a deployment makes `USING kafka` readable: the connector
    /// reads the declaration and answers its rows, and the engine calls it the
    /// same way it calls the file readers. Until one is installed, a
    /// declaration of that kind is refused by `CREATE EXTERNAL TABLE` with the
    /// reason, rather than being stored and failing on every query.
    pub fn install_connector(&self, connector: Arc<dyn spyd_connect::Connector>) {
        self.connectors.write().install(connector);
    }

    /// The connectors installed for external tables.
    pub fn connectors(&self) -> spyd_connect::Connectors {
        self.connectors.read().clone()
    }

    /// Install the transports that read `s3://` and `https://`.
    ///
    /// The local transport is always the last one, so a deployment adds an
    /// object-store or HTTP transport in front of it and a `file://` location
    /// still resolves.
    pub fn install_transport(&self, transport: Arc<dyn spyd_connect::Transport>) {
        let mut transports = vec![transport];
        transports.push(Arc::new(spyd_connect::transport::LocalTransport::new(0)));
        *self.transports.write() = Some(Arc::new(spyd_connect::transport::TransportChain::new(
            transports,
        )));
    }

    /// Configure the Kafka cluster that `USING kafka` declarations read.
    ///
    /// This installs the connector, so one call makes a Kafka external table
    /// readable; the declaration's options name the topic and the group, and
    /// the configuration names the brokers.
    pub fn install_kafka(
        &self,
        config: spyd_connect::kafka_client::KafkaConfig,
    ) -> spyd_core::SpydResult<()> {
        let broker = Arc::new(
            spyd_connect::kafka_client::KafkaBroker::connect(config)
                .map_err(|error| SpydError::InvalidArgument(error.to_string()))?,
        );
        let as_broker: Arc<dyn spyd_connect::stream::Broker> = broker.clone();
        self.install_connector(Arc::new(
            spyd_connect::kafka_connector::KafkaConnector::new(as_broker),
        ));
        *self.kafka.write() = Some(broker);
        Ok(())
    }

    /// Configure the S3 store that `s3://` locations read through.
    ///
    /// This installs both what a lake table needs — an object store with
    /// listing and ranged reads — and the transport an external table uses, so
    /// one call makes `USING s3` and `USING lake` over a bucket work.
    pub fn install_s3(&self, config: spyd_connect::s3::S3Config) {
        // The bucket first, the local filesystem last: an `s3://` location is
        // answered by the S3 client, and a `file://` one still resolves.
        let transports: Vec<Arc<dyn spyd_connect::Transport>> = vec![
            Arc::new(spyd_connect::s3::S3Transport::new(config.clone())),
            Arc::new(spyd_connect::transport::LocalTransport::new(0)),
        ];
        *self.transports.write() = Some(Arc::new(spyd_connect::transport::TransportChain::new(
            transports,
        )));
        *self.s3.write() = Some(config);
    }

    /// Install an object store directly, instead of the S3 client.
    ///
    /// This is the seam a test uses: every archive path takes its store from
    /// here, so an archive, an ILM `archive` stage and a lake over a bucket are
    /// all provable without a bucket — and the code they exercise is the code a
    /// deployment runs.
    pub fn install_object_store(&self, store: Arc<dyn spyd_connect::ObjectStore>) {
        *self.object_store.write() = Some(store);
    }

    /// Install a broker directly, instead of a real cluster.
    pub fn install_broker(&self, broker: Arc<dyn spyd_connect::stream::Broker>) {
        *self.broker.write() = Some(broker);
    }

    /// The broker a pipeline reads through: the installed one, else the Kafka
    /// cluster's.
    pub fn pipeline_broker(&self) -> Option<Arc<dyn spyd_connect::stream::Broker>> {
        if let Some(broker) = self.broker.read().clone() {
            return Some(broker);
        }
        self.kafka
            .read()
            .clone()
            .map(|broker| broker as Arc<dyn spyd_connect::stream::Broker>)
    }

    /// The store installed directly, when one was.
    pub fn installed_store(&self) -> Option<Arc<dyn spyd_connect::ObjectStore>> {
        self.object_store.read().clone()
    }

    /// The store an archive reads and writes, when one is available.
    pub fn archive_store(&self, bucket: &str) -> Option<Arc<dyn spyd_connect::ObjectStore>> {
        if let Some(store) = self.object_store.read().clone() {
            return Some(store);
        }
        self.s3_config().map(|config| {
            Arc::new(spyd_connect::s3::S3ObjectStore::new(
                config.for_bucket(bucket),
            )) as Arc<dyn spyd_connect::ObjectStore>
        })
    }

    /// The Kafka broker a pipeline reads through, when one was installed.
    pub fn kafka_broker(&self) -> Option<Arc<spyd_connect::kafka_client::KafkaBroker>> {
        self.kafka.read().clone()
    }

    /// The S3 configuration, when one was installed.
    pub fn s3_config(&self) -> Option<spyd_connect::s3::S3Config> {
        self.s3.read().clone()
    }

    /// The transports a location is read through.
    ///
    /// A deployment that installed none gets the local one, which is what makes
    /// a `file://` external table work in a binary that has no network at all.
    pub(crate) fn transports(&self) -> Arc<spyd_connect::transport::TransportChain> {
        self.transports
            .read()
            .clone()
            .unwrap_or_else(|| Arc::new(spyd_connect::transport::TransportChain::local(0)))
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

    /// The recall at `k` of the HNSW graph of `index` against the exact
    /// entries of that index, measured without the recall guard. `None`
    /// means that the index holds no graph for `metric`.
    ///
    /// This is a diagnostic: it reads every exact entry, so it costs what an
    /// exact scan costs. It exists so that a test, an operator, or a rebuild
    /// can state the recall of a graph instead of assuming it.
    #[doc(hidden)]
    pub fn vector_recall(
        &self,
        tenant: Option<u64>,
        collection: &str,
        index: &str,
        query: &[f32],
        k: usize,
        metric: &str,
    ) -> SpydResult<Option<f64>> {
        let metric = crate::vector_index::VectorMetric::parse(metric).ok_or_else(|| {
            SpydError::InvalidArgument(format!("there is no distance metric `{metric}`"))
        })?;
        let catalog = self.catalog.load_full();
        let collection = catalog.collection_str(collection).ok_or_else(|| {
            SpydError::InvalidArgument(format!("there is no collection `{collection}`"))
        })?;
        let index = collection
            .index(index)
            .ok_or_else(|| SpydError::InvalidArgument(format!("there is no index `{index}`")))?;
        let codec = RowCodec::new(Arc::clone(collection))
            .with_keyring(self.keyring())
            .with_tenant(tenant);
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let budget = crate::exec::Budget::new(self.limits.max_query_memory);
        let exact =
            crate::vector_index::flat_search(&view, &codec, index, query, k, metric, &budget)?;
        let Some(mut table) =
            crate::hnsw::Table::search_table(&view, &codec, index, metric, &budget)?
        else {
            return Ok(None);
        };
        let Some(graph) = table.search(query, k)? else {
            return Ok(None);
        };
        Ok(Some(crate::hnsw::recall(&graph, &exact, k)))
    }

    /// The parameters and the root of one graph of `index`, or `None` when
    /// the index holds no graph for `metric`.
    #[doc(hidden)]
    pub fn vector_graph_stats(
        &self,
        tenant: Option<u64>,
        collection: &str,
        index: &str,
        metric: &str,
    ) -> SpydResult<Option<crate::vector_index::GraphStats>> {
        let metric = crate::vector_index::VectorMetric::parse(metric).ok_or_else(|| {
            SpydError::InvalidArgument(format!("there is no distance metric `{metric}`"))
        })?;
        let catalog = self.catalog.load_full();
        let collection = catalog.collection_str(collection).ok_or_else(|| {
            SpydError::InvalidArgument(format!("there is no collection `{collection}`"))
        })?;
        let index = collection
            .index(index)
            .ok_or_else(|| SpydError::InvalidArgument(format!("there is no index `{index}`")))?;
        let codec = RowCodec::new(Arc::clone(collection))
            .with_keyring(self.keyring())
            .with_tenant(tenant);
        let view = VersionedStore::latest(&self.engine, &self.clock);
        crate::vector_index::graph_stats(&view, &codec, index, metric)
    }

    /// The tenant namespaces that contain data, or `None` for a legacy
    /// single-tenant store.
    fn tenants(&self) -> SpydResult<Vec<Option<u64>>> {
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
    fn refresh_tenant_usage(&self, tenant: u64) -> SpydResult<()> {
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

    /// The tenant namespace that a statement of `session` uses, or `None`
    /// when the database is single-tenant.
    fn tenant_of(&self, session: &Session) -> Option<u64> {
        self.multi_tenant.then(|| session.tenant()).flatten()
    }

    /// The tenant namespace that a statement must use. A multi-tenant
    /// database requires a tenant; a single-tenant database uses `None`.
    fn required_tenant(&self, session: &Session) -> SpydResult<Option<u64>> {
        match self.tenant_of(session) {
            Some(tenant) => Ok(Some(tenant)),
            None if self.multi_tenant => Err(QueryError::PermissionDenied(
                "multi-tenant mode requires a session with a tenant identifier".to_owned(),
            )
            .into()),
            None => Ok(None),
        }
    }

    /// The limits of a statement, taking the stricter tenant and workload
    /// bounds when both apply.
    fn query_limits_for(&self, tenant: Option<u64>, workload: Option<&str>) -> QueryLimits {
        let base = tenant
            .and_then(|tenant| self.tenant_query_limits.read().get(&tenant).copied())
            .unwrap_or((
                self.limits.max_query_memory,
                self.limits.max_query_time,
                self.limits.max_result_rows,
            ));
        let Some(workload) = workload else {
            return base;
        };
        let Some(&(memory, time, rows)) = self.workload_query_limits.read().get(workload) else {
            return base;
        };
        (
            base.0.min(memory),
            match (base.1, time) {
                (Some(tenant), Some(workload)) => Some(tenant.min(workload)),
                (tenant, None) => tenant,
                (None, workload) => workload,
            },
            base.2.min(rows),
        )
    }

    fn graph_limits(&self) -> crate::ml::GraphLimits {
        crate::ml::GraphLimits {
            max_hops: self.limits.max_graph_hops,
            max_visited: self.limits.max_graph_visited,
        }
    }

    fn query_limits_of(&self, session: &Session) -> QueryLimits {
        self.query_limits_for(session.tenant(), session_workload(session))
    }

    /// Set per-workload query memory, wall-clock time, and result-row limits.
    /// A zero memory or row value and a zero time use the database defaults.
    pub fn set_workload_query_limits(
        &self,
        workload: &str,
        max_memory: usize,
        max_time_millis: u64,
        max_result_rows: usize,
    ) {
        let time = (max_time_millis > 0).then(|| std::time::Duration::from_millis(max_time_millis));
        self.workload_query_limits.write().insert(
            workload.to_owned(),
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

    fn tenant_limits(&self, tenant: Option<u64>) -> (u64, u64) {
        tenant
            .and_then(|tenant| self.tenant_quotas.read().get(&tenant).copied())
            .unwrap_or((self.tenant_max_bytes, self.tenant_max_rows))
    }

    /// The keyring currently used for new values, if encryption is enabled.
    pub fn keyring(&self) -> Option<Arc<Keyring>> {
        self.keyring.read().clone()
    }

    /// Re-read the catalog from the store.
    ///
    /// A database normally owns every write to its store, so its in-memory
    /// catalog is the truth. A **replica is the exception**: another process
    /// writes its store, so after applying what the primary sent, the catalog
    /// this process cached describes the state *before* the apply. Without this
    /// a replica that installed a collection answers "there is no collection",
    /// and one that installed a row answers from a collection it cannot see.
    ///
    /// The generation is bumped, so a prepared statement made against the old
    /// catalog is expired rather than run against a schema that has moved.
    pub fn reload_catalog(&self) -> SpydResult<()> {
        let _catalog = self.catalog_lock.write();
        let (start, end) = Catalog::key_range();
        let entries: Vec<(Vec<u8>, Vec<u8>)> = self
            .engine
            .range(&start, Some(&end), 1_024)
            .collect::<SpydResult<_>>()?;
        let catalog = Catalog::load(entries)?;
        self.catalog.store(Arc::new(catalog));
        self.catalog_generation.fetch_add(1, Ordering::Release);
        // The commit clock decides which versions a read can see: a version
        // whose sequence is above the snapshot is invisible. This store was
        // written by another process, so the clock in memory describes the
        // state before the apply, and without this every applied row would be
        // filtered out as "from the future" — the store holding the rows while
        // a query reads none of them.
        self.clock.reload(&self.engine)?;
        Ok(())
    }

    /// The catalog as it is now.
    pub fn catalog(&self) -> Arc<Catalog> {
        self.catalog.load_full()
    }

    /// Register the function told about local changes to roles and policies.
    /// It runs after the change is durable and every catalog lock is released.
    pub fn set_security_listener(&self, listener: Option<SecurityListener>) {
        *self.security_listener.write() = listener;
    }

    /// Whether a security listener is registered.
    pub fn has_security_listener(&self) -> bool {
        self.security_listener.read().is_some()
    }

    pub(crate) fn notify_security(&self) {
        let listener = self.security_listener.read().clone();
        if let Some(listener) = listener {
            listener();
        }
    }

    /// This node's roles and policies, with their version.
    pub fn security_snapshot(&self) -> crate::catalog::SecuritySnapshot {
        self.catalog().security_snapshot()
    }

    /// Install another node's roles and policies when they are newer than this
    /// node's. Returns whether anything changed. Never calls the listener, so
    /// an installed snapshot is not sent back out.
    pub fn install_security_snapshot(
        &self,
        snapshot: &crate::catalog::SecuritySnapshot,
    ) -> SpydResult<bool> {
        let _backup = self.backup_lock.read_recursive();
        let replica = self.enter_replica()?;
        let _catalog = self.catalog_lock.write();
        match self
            .catalog
            .load_full()
            .install_security_snapshot(snapshot)?
        {
            Some(change) => {
                self.finish_replica(&replica, self.apply(change))?;
                Ok(true)
            }
            None => {
                self.finish_replica(&replica, Ok(()))?;
                Ok(false)
            }
        }
    }

    /// The fingerprint of the rules that decide a statement: every role and
    /// rule policy, and the row policies on collections the statement names.
    /// Names are matched as words, which may include an unrelated collection
    /// but never misses one the statement reads.
    pub fn security_fingerprint_for(&self, source: &str) -> String {
        let words: std::collections::BTreeSet<String> = source
            .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.'))
            .flat_map(|word| {
                let mut out = vec![word.to_owned()];
                if let Some((_, last)) = word.rsplit_once('.') {
                    out.push(last.to_owned());
                }
                out
            })
            .filter(|word| !word.is_empty())
            .collect();
        let (catalog, generation) = self.catalog_snapshot();
        let parts = {
            let mut cache = self.security_parts.lock();
            match cache.as_ref() {
                Some((cached, parts)) if *cached == generation => Arc::clone(parts),
                _ => {
                    let parts = Arc::new(catalog.security().fingerprint_parts());
                    *cache = Some((generation, Arc::clone(&parts)));
                    parts
                }
            }
        };
        parts.fingerprint(Some(&words))
    }

    /// Copy the roles of `source` into this database, keeping this database's
    /// objects. A newly created logical database uses this to inherit the
    /// cluster's role names.
    pub fn copy_roles_from(&self, source: &Database) -> SpydResult<()> {
        source.synchronize_replication()?;
        let before = self.catalog().security().security_version;
        let outcome = {
            let _backup = self.backup_lock.read_recursive();
            let replica = self.enter_replica()?;
            let _catalog = self.catalog_lock.write();
            let roles = source.catalog().security().roles.clone();
            let change = self.catalog.load_full().replace_roles(roles)?;
            self.finish_replica(&replica, self.apply(change))
        };
        if outcome.is_ok() && self.catalog().security().security_version != before {
            self.notify_security();
        }
        outcome
    }

    /// Restore the value that the next call to `nextval` returns for a named
    /// sequence. Used by the logical dump restore path.
    pub fn restore_sequence_value(&self, schema: &str, name: &str, value: u64) -> SpydResult<()> {
        let _backup = self.backup_lock.read_recursive();
        let replica = self.enter_replica()?;
        let _catalog = self.catalog_lock.write();
        let catalog = self.catalog.load_full();
        let change = catalog.set_sequence_value(schema, name, value)?;
        self.finish_replica(&replica, self.apply(change))
    }

    /// Whether `session` may create or drop databases.
    pub fn may_manage_security(&self, session: &Session) -> bool {
        if session.is_system() {
            return true;
        }
        let catalog = self.catalog.load_full();
        security::allowed(&catalog, session, "manage", "database", "security")
    }

    /// The generation that increments after every committed schema or policy
    /// change. A prepared plan is valid only for the generation it analyzed.
    pub fn catalog_generation(&self) -> u64 {
        self.catalog_generation.load(Ordering::Acquire)
    }

    /// The number of read-only executions served from the result cache.
    pub fn query_cache_hits(&self) -> u64 {
        self.query_cache.lock().hits
    }

    /// How many statements have read `collection`.
    ///
    /// A tiering policy that demotes by age alone cannot tell a table that was
    /// written once and read every day from one nobody reads. This is the count
    /// that lets it: every read-only statement adds one to each collection it
    /// scans, once per statement rather than once per scan, so a self-join does
    /// not count a collection twice for one query.
    pub fn collection_reads(&self, collection: u32) -> u64 {
        self.collection_reads
            .lock()
            .get(&collection)
            .copied()
            .unwrap_or(0)
    }

    /// Every collection's read count, for an operator that reports them.
    pub fn read_counts(&self) -> HashMap<u32, u64> {
        self.collection_reads.lock().clone()
    }

    /// Add one read to each collection `plan` scans, once each.
    fn count_reads(&self, plan: &Plan) {
        let mut seen: Vec<u32> = Vec::new();
        plan.visit_scans(&mut |scan| {
            if !seen.contains(&scan.collection.id) {
                seen.push(scan.collection.id);
            }
        });
        if seen.is_empty() {
            return;
        }
        let mut counts = self.collection_reads.lock();
        for id in seen {
            let entry = counts.entry(id).or_insert(0);
            *entry = entry.saturating_add(1);
        }
    }

    /// The key under which a plan for `source` is cached.
    ///
    /// A plan embeds the row policies and masks compiled from the session, so it
    /// is keyed by the session's security fingerprint as well as by its source
    /// and the catalog generation it was analyzed against.
    fn plan_cache_key(&self, session: &Session, source: &str, catalog_generation: u64) -> Vec<u8> {
        let mut hasher = Sha256::new();
        hasher.update(source.as_bytes());
        hasher.update([0]);
        hasher.update(session.security_fingerprint().as_bytes());
        hasher.update([0]);
        hasher.update(session.database_name().as_bytes());
        hasher.update(catalog_generation.to_le_bytes());
        hasher.finalize().to_vec()
    }

    /// The plan of `source`, from the cache or from the analyzer.
    ///
    /// Analysis is 0.59 ms of a statement that answers from no row at all, and
    /// every statement paid it; the plan depends only on the source, the session
    /// and the catalog generation, so it is reused until one of those moves. The
    /// caller holds a catalog that belongs to `catalog_generation`, so a plan
    /// served here was analyzed against the same schema.
    #[allow(clippy::type_complexity)]
    fn cached_plan(
        &self,
        session: &Session,
        source: &str,
        statement: &crate::ast::Statement,
        catalog: &Catalog,
        catalog_generation: u64,
    ) -> SpydResult<(
        std::sync::Arc<crate::analyzer::Bound>,
        crate::analyzer::Parameters,
    )> {
        let key = self.plan_cache_key(session, source, catalog_generation);
        {
            let mut cache = self.plan_cache.lock();
            let hit = cache.entries.get(&key).map(|entry| {
                (
                    std::sync::Arc::clone(&entry.bound),
                    entry.parameters.clone(),
                )
            });
            if let Some((bound, parameters)) = hit {
                cache.hits += 1;
                return Ok((bound, parameters));
            }
        }
        let (bound, parameters) =
            analyze_as(statement, catalog, source, session, self.tenant_of(session))?;
        {
            let mut cache = self.plan_cache.lock();
            if !cache.entries.contains_key(&key) {
                if cache.entries.len() >= MAX_PLANS
                    && let Some(oldest) = cache.order.pop_front()
                {
                    cache.entries.remove(&oldest);
                }
                cache.order.push_back(key.clone());
                cache.entries.insert(
                    key,
                    CachedPlan {
                        bound: std::sync::Arc::new(bound.clone()),
                        parameters: parameters.clone(),
                    },
                );
            }
        }
        Ok((std::sync::Arc::new(bound), parameters))
    }

    fn query_cache_key(
        &self,
        session: &Session,
        source: &str,
        values: &[Value],
        snapshot: u64,
        catalog_generation: u64,
    ) -> Option<Vec<u8>> {
        if !cacheable_source(source) {
            return None;
        }
        let values = serde_json::to_vec(values).ok()?;
        let mut hasher = Sha256::new();
        hasher.update(source.as_bytes());
        hasher.update([0]);
        hasher.update(session.security_fingerprint().as_bytes());
        hasher.update([0]);
        hasher.update(session.database_name().as_bytes());
        hasher.update(snapshot.to_le_bytes());
        hasher.update(catalog_generation.to_le_bytes());
        hasher.update(&values);
        Some(hasher.finalize().to_vec())
    }

    /// A catalog and generation pair that belong together.
    ///
    /// `apply` stores the new catalog and then bumps the generation. A reader
    /// that observes the same generation before and after loading the catalog
    /// has a consistent pair; otherwise it retries. This keeps the prepared
    /// path lock-free while avoiding an old catalog paired with a new
    /// generation.
    fn catalog_snapshot(&self) -> (Arc<Catalog>, u64) {
        loop {
            let before = self.catalog_generation.load(Ordering::Acquire);
            let catalog = self.catalog.load_full();
            let after = self.catalog_generation.load(Ordering::Acquire);
            if before == after {
                return (catalog, after);
            }
        }
    }

    /// Parse and analyze a statement once for `session`.
    ///
    /// A read keeps the analyzed plan and its parameter contract. A write or
    /// DDL statement keeps the parsed statement; execution re-analyzes it
    /// against the current catalog, so schema changes cannot leave a write
    /// using a stale collection.
    pub fn prepare_as(&self, session: &Session, source: &str) -> SpydResult<PreparedStatement> {
        let _backup = self.backup_lock.read_recursive();
        let replica = self.enter_replica()?;
        let statement = parse_statement(source)?;
        let (catalog, catalog_generation) = self.catalog_snapshot();
        let (bound, parameters) = analyze_as(
            &statement,
            &catalog,
            source,
            session,
            self.tenant_of(session),
        )?;
        security::authorize(&catalog, session, &bound)?;
        let read_only = match &bound {
            Bound::CallProcedure {
                transaction, block, ..
            } => {
                transaction
                    .as_ref()
                    .is_none_or(|transaction| !transaction.has_writes())
                    && block.as_ref().is_none_or(|block| !block.has_writes())
            }
            Bound::Query(_)
            | Bound::Explain { .. }
            | Bound::System(_)
            | Bound::GlobalSearch(_)
            | Bound::Suggest(_)
            | Bound::GraphMatch(_) => true,
            _ => false,
        } && written_collection(&statement).is_none()
            && !matches!(&statement.kind, StatementKind::Query(query) if query.has_row_locks());
        self.finish_replica(
            &replica,
            Ok(PreparedStatement {
                database_identity: self.instance_identity,
                source: source.to_owned(),
                statement,
                bound,
                parameters,
                catalog_generation,
                fingerprint: session.security_fingerprint(),
                read_only,
            }),
        )
    }

    /// Run a prepared statement for `session`.
    ///
    /// A read reuses the analyzed plan after checking the catalog generation
    /// and the session security fingerprint, then authorizes again against the
    /// current catalog. A write or DDL statement reuses the parsed syntax and
    /// re-analyzes against the current catalog.
    pub fn execute_prepared_as(
        &self,
        session: &Session,
        prepared: &PreparedStatement,
        positional: &[Value],
        named: &HashMap<String, Value>,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<QueryResult> {
        if prepared.database_identity != self.instance_identity {
            return Err(QueryError::PreparedStatementExpired.into());
        }
        if prepared.fingerprint != session.security_fingerprint() {
            return Err(QueryError::PermissionDenied(
                "this prepared statement belongs to another session".to_owned(),
            )
            .into());
        }
        if prepared.catalog_generation != self.catalog_generation.load(Ordering::Acquire) {
            return Err(QueryError::PreparedStatementExpired.into());
        }
        if !prepared.read_only {
            return self.run(
                session,
                &prepared.statement,
                &prepared.source,
                positional,
                named,
                cancellation,
            );
        }
        let text: String = prepared.source
            [prepared.statement.span.start..prepared.statement.span.end]
            .chars()
            .take(256)
            .collect();
        let action = statement_action(&prepared.statement);
        let _backup = self.backup_lock.read_recursive();
        let replica = self.enter_replica_read()?;
        let (catalog, current_generation) = self.catalog_snapshot();
        if current_generation != prepared.catalog_generation {
            return Err(QueryError::PreparedStatementExpired.into());
        }
        self.audit(session, action, &text, "started", false)?;
        let result = (|| -> SpydResult<QueryResult> {
            security::authorize(&catalog, session, &prepared.bound)?;
            let values = bind(&prepared.parameters, positional, named)?;
            let snapshot = self.clock.current();
            let versioned = VersionedStore::new(&self.engine, &self.clock, snapshot);
            self.execute_bound(
                &prepared.bound,
                &catalog,
                &prepared.source,
                &values,
                session,
                &versioned,
                cancellation,
                Some((snapshot, prepared.catalog_generation)),
            )
        })();
        let outcome = if result.is_ok() { "ok" } else { "error" };
        self.audit(session, action, &text, outcome, false)?;
        self.finish_replica(&replica, result)
    }

    /// Run a prepared read and hand its columns and rows to `sink` as they are
    /// produced. The query is not materialized as a [`QueryResult`]; the
    /// returned result carries the column description and row count.
    ///
    /// This is intentionally limited to a read-only [`Bound::Query`]. Writes,
    /// procedures, EXPLAIN, and transactions keep the materialized path.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_prepared_query_stream_as(
        &self,
        session: &Session,
        prepared: &PreparedStatement,
        positional: &[Value],
        named: &HashMap<String, Value>,
        cancellation: Option<&crate::CancellationToken>,
        sink: &mut dyn QueryStreamSink,
    ) -> SpydResult<QueryResult> {
        if prepared.database_identity != self.instance_identity {
            return Err(QueryError::PreparedStatementExpired.into());
        }
        if prepared.fingerprint != session.security_fingerprint() {
            return Err(QueryError::PermissionDenied(
                "this prepared statement belongs to another session".to_owned(),
            )
            .into());
        }
        if prepared.catalog_generation != self.catalog_generation.load(Ordering::Acquire) {
            return Err(QueryError::PreparedStatementExpired.into());
        }
        if !prepared.is_query() {
            return Err(
                QueryError::Execution("only a read-only query can be streamed".into()).into(),
            );
        }
        let Bound::Query(query) = &prepared.bound else {
            return Err(
                QueryError::TypeError("only a read-only query can be streamed".to_owned()).into(),
            );
        };
        let text: String = prepared.source
            [prepared.statement.span.start..prepared.statement.span.end]
            .chars()
            .take(256)
            .collect();
        let action = statement_action(&prepared.statement);
        let _backup = self.backup_lock.read_recursive();
        let replica = self.enter_replica_read()?;
        let (catalog, current_generation) = self.catalog_snapshot();
        if current_generation != prepared.catalog_generation {
            return Err(QueryError::PreparedStatementExpired.into());
        }
        self.audit(session, action, &text, "started", false)?;
        let result = (|| -> SpydResult<QueryResult> {
            security::authorize(&catalog, session, &prepared.bound)?;
            let values = bind(&prepared.parameters, positional, named)?;
            let snapshot = self.clock.current();
            let versioned = VersionedStore::new(&self.engine, &self.clock, snapshot);
            self.execute_query_stream(
                query.clone(),
                &values,
                session,
                &versioned,
                cancellation,
                sink,
            )
        })();
        let outcome = if result.is_ok() { "ok" } else { "error" };
        self.audit(session, action, &text, outcome, false)?;
        self.finish_replica(&replica, result)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_query_stream(
        &self,
        query: Plan,
        values: &[Value],
        session: &Session,
        store: &dyn crate::store::Store,
        cancellation: Option<&crate::CancellationToken>,
        sink: &mut dyn QueryStreamSink,
    ) -> SpydResult<QueryResult> {
        if self.multi_tenant && session.tenant().is_none() {
            return Err(QueryError::PermissionDenied(
                "multi-tenant mode requires a session with a tenant identifier".to_owned(),
            )
            .into());
        }
        let (query_memory, query_time, max_result_rows) = self.query_limits_of(session);
        let mut budget = Budget::new(query_memory);
        budget.set_cancellation(cancellation.cloned());
        if let Some(time) = query_time {
            budget.set_deadline(Some(Instant::now() + time));
        }
        let connectors = self.connectors();
        let transports = self.transports();
        let s3 = self.s3_config();
        // The installed store serves every bucket; the S3 configuration does
        // not, because a bucket is part of it. The runtime carries the
        // installed one and the configuration, and resolves the rest per
        // archive.
        let object_store = self.installed_store();
        let runtime = Runtime {
            engine: store,
            context: Context {
                parameters: values,
                now: Database::now(),
                token_key: self
                    .keyring()
                    .as_ref()
                    .map(|keyring| keyring.tokenization_key()),
                tenant: self.tenant_of(session),
                outer: &[],
                subqueries: None,
            },
            budget: &budget,
            keyring: self.keyring(),
            tenant: self.tenant_of(session),
            tenant_max_bytes: self.tenant_limits(session.tenant()).0,
            tenant_max_rows: self.tenant_limits(session.tenant()).1,
            columnar_zone_maps: self.columnar_zone_maps,
            columnar_vectorized: self.columnar_vectorized,
            policy_audit: true,
            profile: None,
            parallelism: self.parallelism,
            connectors: Some(&connectors),
            transports: Some(&transports),
            s3: s3.as_ref(),
            object_store: object_store.as_ref(),
            graph_limits: self.graph_limits(),
        };
        let subqueries = crate::subquery::Engine::new(runtime);
        let runtime = subqueries.statement_runtime();
        let plan = self.optimize(query);
        let plan = crate::subquery::resolve(plan, &runtime)?;
        self.count_reads(&plan);
        let columns = plan
            .columns()
            .iter()
            .map(|column| ResultColumn {
                name: column.name.clone(),
                data_type: column.ty.data_type(),
            })
            .collect::<Vec<_>>();
        sink.columns(&columns)?;
        let mut operator = crate::exec::open(&plan, &runtime)?;
        let mut rows = 0usize;
        while let Some(row) = operator.next()? {
            runtime.budget.check_deadline()?;
            if rows == max_result_rows {
                return Err(QueryError::ResourceBudgetExceeded(format!(
                    "the query returns more than {max_result_rows} rows; page through it with \
                     `take` and `skip`, or narrow it with `where`"
                ))
                .into());
            }
            sink.row(&row)?;
            rows += 1;
        }
        self.audit_policy_decisions(session, "stream", &plan)?;
        Ok(QueryResult {
            columns,
            rows: Vec::new(),
            affected: rows as u64,
            message: Some(format!("SELECT {rows}")),
        })
    }

    /// Run one statement without parameters as the system session.
    pub fn execute(&self, source: &str) -> SpydResult<QueryResult> {
        self.execute_with(source, &[])
    }

    /// Run one statement with the values of its numbered parameters, `$1`
    /// first, as the system session.
    pub fn execute_with(&self, source: &str, parameters: &[Value]) -> SpydResult<QueryResult> {
        self.execute_with_as(&Session::system(), source, parameters)
    }

    /// Run one statement with the values of its named parameters as the
    /// system session.
    pub fn execute_named(
        &self,
        source: &str,
        parameters: &HashMap<String, Value>,
    ) -> SpydResult<QueryResult> {
        self.execute_named_as(&Session::system(), source, parameters)
    }

    /// Begin a concurrent MVCC snapshot transaction.
    ///
    /// Multiple snapshot transactions run in parallel over consistent store
    /// snapshots merged with private write overlays, with serializable (SSI)
    /// conflict detection enforced at commit time.
    pub fn begin(&self) -> crate::transaction::Transaction<'_> {
        let backup = self.backup_lock.read_recursive();
        let (_replica, begin_error) = match self.enter_replica_read() {
            Ok(guard) => (guard, None),
            Err(error) => (None, Some(error)),
        };
        let (catalog, generation) = {
            let _catalog = self.catalog_lock.read();
            (
                (*self.catalog.load_full()).clone(),
                self.catalog_generation.load(Ordering::Acquire),
            )
        };
        let id = self.next_transaction.fetch_add(1, Ordering::Relaxed);
        let snapshot = self.serialization.begin_current(id, &self.clock);
        let overlay = crate::transaction::Overlay::new(
            &self.engine,
            &self.clock,
            snapshot,
            self.limits.max_query_memory,
            &self.serialization,
            id,
        );
        crate::transaction::Transaction::new(self, backup, overlay, catalog, generation, id)
            .with_replica_begin_error(begin_error)
    }

    /// Run one statement for `session` without parameters.
    pub fn execute_as(&self, session: &Session, source: &str) -> SpydResult<QueryResult> {
        self.execute_with_as(session, source, &[])
    }

    /// Run one statement for `session` with numbered parameters.
    pub fn execute_with_as(
        &self,
        session: &Session,
        source: &str,
        parameters: &[Value],
    ) -> SpydResult<QueryResult> {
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

    /// Run one PostgreSQL-compatible SQL statement for `session`.
    ///
    /// This is the engine-level SQL entry point. It uses the same translator
    /// as the pgwire listener, so SQL behavior does not depend on a transport.
    /// A multi-statement or transaction-control message must use the wire
    /// listener, which keeps the session state.
    pub fn execute_sql_as(&self, session: &Session, sql: &str) -> SpydResult<QueryResult> {
        self.execute_sql_with_as(session, sql, &[])
    }

    /// Run one SQL statement for `session` with numbered `$n` parameters.
    pub fn execute_sql_with_as(
        &self,
        session: &Session,
        sql: &str,
        parameters: &[Value],
    ) -> SpydResult<QueryResult> {
        let mut commands = crate::sql::translate(self, session, sql)
            .map_err(|error| QueryError::TypeError(error.message))?;
        if commands.len() != 1 {
            return Err(QueryError::TypeError(
                "execute_sql runs one statement; use the wire listener for a script".to_owned(),
            )
            .into());
        }
        self.execute_sql_command(session, commands.remove(0), parameters)
    }

    fn execute_sql_command(
        &self,
        session: &Session,
        command: crate::sql::Command,
        parameters: &[Value],
    ) -> SpydResult<QueryResult> {
        match command {
            crate::sql::Command::Spyd(source) => self.execute_with_as(session, &source, parameters),
            crate::sql::Command::Catalog(sql) => {
                match crate::sql::catalog_rows(self, session, &sql, parameters)
                    .map_err(|error| QueryError::TypeError(error.message))?
                {
                    crate::sql::Command::Rows { columns, rows, tag } => Ok(QueryResult {
                        columns: columns
                            .into_iter()
                            .map(|column| ResultColumn {
                                name: column.name,
                                data_type: column.data_type,
                            })
                            .collect(),
                        rows,
                        affected: 0,
                        message: Some(tag),
                    }),
                    _ => Ok(QueryResult::of_message("SELECT")),
                }
            }
            crate::sql::Command::Rows { columns, rows, tag } => Ok(QueryResult {
                columns: columns
                    .into_iter()
                    .map(|column| ResultColumn {
                        name: column.name,
                        data_type: column.data_type,
                    })
                    .collect(),
                rows,
                affected: 0,
                message: Some(tag),
            }),
            crate::sql::Command::Begin { .. } => Ok(QueryResult::of_message("BEGIN")),
            crate::sql::Command::Commit => Ok(QueryResult::of_message("COMMIT")),
            crate::sql::Command::Rollback => Ok(QueryResult::of_message("ROLLBACK")),
            crate::sql::Command::Savepoint(_)
            | crate::sql::Command::RollbackToSavepoint(_)
            | crate::sql::Command::ReleaseSavepoint(_) => Err(QueryError::Execution(
                "savepoints can only be used in a transaction block".to_owned(),
            )
            .into()),
            crate::sql::Command::Set | crate::sql::Command::SetTransaction { .. } => {
                Ok(QueryResult::of_message("SET"))
            }
            crate::sql::Command::SetSearchPath(_) => Ok(QueryResult::of_message("SET")),
            crate::sql::Command::CopyOut { .. }
            | crate::sql::Command::CopyOutFile { .. }
            | crate::sql::Command::CopyOutQuery { .. }
            | crate::sql::Command::CopyIn { .. }
            | crate::sql::Command::CopyInFile { .. } => Err(QueryError::Execution(
                "COPY is available through the PostgreSQL wire listener".to_owned(),
            )
            .into()),
            crate::sql::Command::DeclareCursor { .. }
            | crate::sql::Command::FetchCursor { .. }
            | crate::sql::Command::CloseCursor { .. } => Err(QueryError::Execution(
                "cursors are available through the PostgreSQL wire listener".to_owned(),
            )
            .into()),
            crate::sql::Command::CreateDatabase { .. }
            | crate::sql::Command::DropDatabase { .. } => Err(QueryError::PermissionDenied(
                "database changes require the server database registry".to_owned(),
            )
            .into()),
            crate::sql::Command::Empty(tag) => Ok(QueryResult::of_message(tag)),
        }
    }

    /// Run one PostgreSQL-compatible SQL statement as the system session.
    pub fn execute_sql(&self, sql: &str) -> SpydResult<QueryResult> {
        self.execute_sql_as(&Session::system(), sql)
    }

    /// Run one statement for `session` with a cancellation token.
    pub fn execute_as_cancellable(
        &self,
        session: &Session,
        source: &str,
        cancellation: &crate::CancellationToken,
    ) -> SpydResult<QueryResult> {
        self.execute_with_as_cancellable(session, source, &[], cancellation)
    }

    /// Run one statement with numbered parameters and a cancellation token.
    pub fn execute_with_as_cancellable(
        &self,
        session: &Session,
        source: &str,
        parameters: &[Value],
        cancellation: &crate::CancellationToken,
    ) -> SpydResult<QueryResult> {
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
    ) -> SpydResult<QueryResult> {
        let statement = parse_statement(source)?;
        self.run(session, &statement, source, &[], parameters, None)
    }

    /// Run every statement of `source` in order as the system session,
    /// stopping at the first that fails.
    pub fn execute_script(&self, source: &str) -> SpydResult<Vec<QueryResult>> {
        self.execute_script_as(&Session::system(), source)
    }

    /// Run every statement of `source` in order for `session`.
    pub fn execute_script_as(
        &self,
        session: &Session,
        source: &str,
    ) -> SpydResult<Vec<QueryResult>> {
        let script = parse(source)?;
        let mut results = Vec::with_capacity(script.statements.len());
        for statement in &script.statements {
            results.push(self.run(session, statement, source, &[], &HashMap::new(), None)?);
        }
        Ok(results)
    }

    /// The data directory of this database.
    pub fn data_directory(&self) -> &Path {
        &self.data_directory
    }

    /// Checkpoint every committed write while excluding open transactions.
    ///
    /// The backup guard is shared by statements and held for the lifetime of a
    /// transaction, so this method waits for every overlay to finish. That is
    /// the checkpoint barrier: a transaction's private writes cannot reach the
    /// store before the transaction commits, and the checkpoint can never
    /// capture an uncommitted version.
    pub fn checkpoint(&self) -> SpydResult<()> {
        let _backup = self.backup_lock.write();
        let replica = self.enter_replica()?;
        self.engine.flush()?;
        self.finish_replica(&replica, self.engine.sync())
    }

    /// Collect old versions that no live snapshot can need.
    ///
    /// The backup lock excludes statements and open transactions, so the
    /// current commit sequence is a safe horizon. For every data key the
    /// collector keeps the newest version at or below the horizon and every
    /// newer version; the visible value is therefore unchanged for every
    /// snapshot that can still exist.
    pub fn collect_versions(&self) -> SpydResult<u64> {
        let _backup = self.backup_lock.write();
        let replica = self.enter_replica()?;
        let result = self.collect_versions_through_unlocked(self.clock.current());
        self.finish_replica(&replica, result)
    }

    /// Run the collector while the caller already holds the backup lock for
    /// reading, as a statement execution does.
    fn collect_versions_unlocked(&self) -> SpydResult<u64> {
        self.collect_versions_through_unlocked(self.clock.current())
    }

    /// Collect versions below an explicit horizon. The horizon is clamped to
    /// the live commit sequence and to the existing floor, which never moves
    /// backwards. A backup taken after this call records the new floor and
    /// refuses restores below it.
    pub fn collect_versions_through(&self, requested: u64) -> SpydResult<u64> {
        let _backup = self.backup_lock.write();
        let replica = self.enter_replica()?;
        let result = self.collect_versions_through_unlocked(requested);
        self.finish_replica(&replica, result)
    }

    fn collect_versions_through_unlocked(&self, requested: u64) -> SpydResult<u64> {
        let horizon = requested.min(self.clock.current()).max(self.clock.floor());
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
        changed = changed.saturating_add(crate::versioned::collect_history(&self.engine, horizon)?);
        changed = changed.saturating_add(self.collect_obsolete_segments(horizon)?);
        changed = changed.saturating_add(self.collect_old_catalog_images(horizon)?);
        changed = changed.saturating_add(crate::versioned::collect_values(&self.engine)?);
        changed = changed.saturating_add(crate::versioned::collect_checkpoints(
            &self.engine,
            horizon,
        )?);
        Ok(changed)
    }

    /// Record a sequence/time anchor used by automatic time-based retention.
    pub fn record_version_checkpoint(&self) -> SpydResult<()> {
        let _backup = self.backup_lock.read_recursive();
        let replica = self.enter_replica()?;
        let result =
            crate::versioned::record_checkpoint(&self.engine, self.clock.current(), now_micros());
        self.finish_replica(&replica, result)
    }

    /// Collect history older than the newest checkpoint at or before
    /// `cutoff_time`. No checkpoint means nothing is collected, so a fresh
    /// server never deletes history before its retention window exists.
    pub fn collect_versions_before(&self, cutoff_time: i64) -> SpydResult<u64> {
        let Some((sequence, _)) =
            crate::versioned::latest_checkpoint_at_time(&self.engine, cutoff_time)?
        else {
            return Ok(0);
        };
        self.collect_versions_through(sequence)
    }

    /// Remove catalog images older than the one image that still covers the
    /// retention floor. The floor is the oldest sequence a restore may target,
    /// so an older image can never be selected again.
    fn collect_old_catalog_images(&self, floor: u64) -> SpydResult<u64> {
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
    fn collect_obsolete_segments(&self, horizon: u64) -> SpydResult<u64> {
        let catalog = self.catalog.load_full();
        let view = crate::versioned::VersionedStore::new(&self.engine, &self.clock, horizon);
        let latest = crate::versioned::VersionedStore::latest(&self.engine, &self.clock);
        let mut removed: u64 = 0;
        for collection in catalog.collections() {
            for tenant in self.tenants()? {
                let codec = RowCodec::new(Arc::clone(collection))
                    .with_keyring(self.keyring())
                    .with_tenant(tenant);
                let prefix = crate::columnar::collection_prefix(tenant, collection.id);
                let end = prefix_end(&prefix);
                let counter_key = crate::columnar::counter_key(tenant, collection.id);
                let mut next_segment = match latest.get(&counter_key)? {
                    Some(bytes) => crate::columnar::decode_counter(&bytes)?,
                    None => 0,
                };
                let mut resume = None;
                loop {
                    let batch =
                        view.scan_batch(resume.as_deref().unwrap_or(&prefix), end.as_deref(), 64)?;
                    let mut obsolete = Vec::new();
                    for (key, value) in batch.entries {
                        let latest =
                            crate::versioned::VersionedStore::latest(&self.engine, &self.clock);
                        let segment = crate::columnar::segment_number(&key)?;
                        let rows = crate::columnar::decode(&codec.columnar_layout(), &value)?;
                        let mut live_at_horizon = false;
                        let mut live_at_latest = false;
                        let mut live_rows = Vec::new();
                        for (ordinal, row) in rows.iter().enumerate() {
                            let pointer =
                                crate::columnar::encode_pointer(crate::columnar::Pointer {
                                    segment,
                                    ordinal: ordinal as u32,
                                });
                            let row_key = codec.row_key(row)?;
                            live_at_horizon |=
                                view.get(&row_key)?.as_deref() == Some(pointer.as_slice());
                            if latest.get(&row_key)?.as_deref() == Some(pointer.as_slice()) {
                                live_at_latest = true;
                                live_rows.push((row_key, row.clone()));
                            }
                        }
                        // A segment written after the retention horizon is not
                        // visible there, but the latest snapshot may still need
                        // it. It is only obsolete when both views have no row
                        // pointing at it.
                        if !live_at_horizon && !live_at_latest {
                            obsolete.push(BatchOperation::Delete { key: key.clone() });
                            obsolete.push(BatchOperation::Delete {
                                key: crate::columnar::stats_key(tenant, collection.id, segment),
                            });
                        } else if live_at_latest && live_rows.len() < rows.len() {
                            // Rewrite only the rows that are current. The old
                            // segment stays until the floor passes the rewrite,
                            // because a PITR target below it still resolves the
                            // old pointer to this segment.
                            if self.compact_columnar_segment(
                                tenant,
                                &codec,
                                &live_rows,
                                &mut next_segment,
                                !crate::columnar::has_row_group(&value)?,
                            )? {
                                removed = removed.saturating_add(1);
                            }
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

    /// Rewrite the current rows of one partially obsolete segment into new
    /// immutable segments, without deleting the old segment.
    ///
    /// The rewrite is committed at a sequence above the retention horizon. A
    /// PITR target below that sequence still resolves the old pointers to the
    /// old segment, so the segment stays until the floor passes the rewrite.
    /// At that point [`Self::collect_obsolete_segments`] sees no pointer to it
    /// and deletes it normally.
    fn compact_columnar_segment(
        &self,
        tenant: Option<u64>,
        codec: &RowCodec,
        live_rows: &[(Vec<u8>, Vec<Value>)],
        next_segment: &mut u64,
        columns_only: bool,
    ) -> SpydResult<bool> {
        if live_rows.is_empty() {
            return Ok(false);
        }
        let mut encoded = Vec::new();
        let mut start = 0;
        let mut allocated = *next_segment;
        while start < live_rows.len() {
            let mut end = (start + 4_096).min(live_rows.len());
            let (value, stats) = loop {
                let rows: Vec<Vec<Value>> = live_rows[start..end]
                    .iter()
                    .map(|(_, row)| row.clone())
                    .collect();
                let mut layout = codec.columnar_layout();
                if columns_only {
                    layout.row_oriented = &[];
                }
                match crate::columnar::encode_with_stats(&layout, &rows) {
                    Ok(encoded) => break encoded,
                    Err(error) if crate::columnar::segment_too_large(&error) && end - start > 1 => {
                        end = start + (end - start) / 2;
                    }
                    Err(error) => return Err(error),
                }
            };
            let segment = allocated.checked_add(1).ok_or_else(|| {
                SpydError::Internal("the columnar segment counter is exhausted".to_owned())
            })?;
            allocated = segment;
            let keys: Vec<Vec<u8>> = live_rows[start..end]
                .iter()
                .map(|(key, _)| key.clone())
                .collect();
            encoded.push((segment, value, stats, keys));
            start = end;
        }

        let mut operations = Vec::new();
        for (segment, _, _, keys) in &encoded {
            for (ordinal, key) in keys.iter().enumerate() {
                operations.push(BatchOperation::Put {
                    key: key.clone(),
                    value: crate::columnar::encode_pointer(crate::columnar::Pointer {
                        segment: *segment,
                        ordinal: ordinal as u32,
                    }),
                });
            }
        }
        operations.push(BatchOperation::Put {
            key: crate::columnar::counter_key(tenant, codec.collection.id),
            value: crate::columnar::encode_counter(allocated),
        });
        let size: usize = operations.iter().map(BatchOperation::encoded_len).sum();
        if size > MAX_BATCH_PAYLOAD.saturating_sub(4) {
            return Ok(false);
        }

        for (segment, value, stats, _) in &encoded {
            self.engine.write_batch(&[
                BatchOperation::Put {
                    key: crate::columnar::stats_key(tenant, codec.collection.id, *segment),
                    value: stats.clone(),
                },
                BatchOperation::Put {
                    key: crate::columnar::segment_key(tenant, codec.collection.id, *segment),
                    value: value.clone(),
                },
            ])?;
        }
        crate::versioned::VersionedStore::latest(&self.engine, &self.clock)
            .commit(&operations, None)?;
        *next_segment = allocated;
        Ok(true)
    }

    /// Verify a base backup without modifying it.
    ///
    /// A temporary copy is opened read-only, its catalog is loaded, every row
    /// is decoded, and every columnar segment is decoded and checksum-verified.
    /// The copy is deleted whether verification succeeds or fails.
    pub fn verify_backup(source: &Path, config: &SpydConfig) -> SpydResult<BackupVerification> {
        let manifest: BackupManifest = serde_json::from_slice(
            &read_backup_metadata(&source.join("backup.json")).map_err(|error| {
                SpydError::Internal(format!("the backup manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| SpydError::Internal(format!("the backup manifest is damaged: {error}")))?;
        if manifest.format != 1 && manifest.format != 2 {
            return Err(SpydError::Internal(format!(
                "the backup format {} is not supported",
                manifest.format
            )));
        }
        require_backup_keys(&manifest, config)?;
        verify_backup_checksum(source, &manifest)?;
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let temporary =
            std::env::temp_dir().join(format!("spyddb-verify-{}-{stamp}", std::process::id()));
        let _ = std::fs::remove_dir_all(&temporary);
        spyd_storage::security::create_private_directory(&temporary)?;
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

    fn verify_rows(&self) -> SpydResult<u64> {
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
    ///
    /// On a member of a Raft group the backup runs on the leader. A quorum
    /// read barrier first proves every acknowledged write applied here; the
    /// application state is then copied at one applied index, without the
    /// node's consensus log, so the backup restores as a standalone store.
    pub fn backup_to(&self, destination: &Path) -> SpydResult<()> {
        if self.engine.replication_required() {
            return self.backup_replicated(destination);
        }
        let _backup = self.backup_lock.write();
        self.check_backup_destination(destination)?;
        self.engine.flush()?;
        self.engine.sync()?;
        spyd_storage::security::create_private_directory(destination)?;
        copy_store_tree(&self.data_directory, destination)?;
        let manifest = BackupManifest {
            format: 2,
            sequence: self.clock.current(),
            time: now_micros(),
            floor: self.clock.floor(),
            lsn: self.engine.stats().last_lsn,
            storage_encrypted: self.storage_encrypted,
            column_encrypted: self.keyring().is_some(),
            consensus_index: None,
        };
        write_backup_manifest(destination, &manifest)?;
        write_backup_checksum(destination)
    }

    /// A Raft member's log holds its consensus entries and binding, and its
    /// positions are not those of a cluster backup, so it is not archived;
    /// the Raft log itself is the group's history.
    fn refuse_cluster_wal_archive(&self) -> SpydResult<()> {
        if self.engine.replication_required() {
            return Err(SpydError::InvalidArgument(
                "a Raft group member's WAL is not archived; take base backups on the leader"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    /// The backup of a Raft group member, taken on the leader.
    fn backup_replicated(&self, destination: &Path) -> SpydResult<()> {
        self.engine.replication_read_barrier().map_err(|error| {
            SpydError::InvalidArgument(format!(
                "a cluster backup runs on the group leader, after a quorum read barrier: {error}"
            ))
        })?;
        let _backup = self.backup_lock.write();
        self.check_backup_destination(destination)?;
        spyd_storage::security::create_private_directory(destination)?;
        let mut config = self.open_config.clone();
        config.storage.data_dir = destination.to_path_buf();
        config.storage.read_only = false;
        config.wal.wal_dir = None;
        let (mut copy, consensus_index) = self.engine.export_application(&config)?;
        let clock = CommitClock::load(&copy)?;
        let manifest = BackupManifest {
            format: 2,
            sequence: clock.current(),
            time: now_micros(),
            floor: clock.floor(),
            lsn: copy.stats().last_lsn,
            storage_encrypted: self.storage_encrypted,
            column_encrypted: self.keyring().is_some(),
            consensus_index: Some(consensus_index),
        };
        copy.close()?;
        drop(copy);
        let _ = std::fs::remove_file(destination.join("LOCK"));
        // The audit chain is this node's, as in a standalone backup.
        copy_audit_files(&self.data_directory, destination)?;
        write_backup_manifest(destination, &manifest)?;
        write_backup_checksum(destination)
    }

    /// A backup destination must be new or empty, and outside the store.
    fn check_backup_destination(&self, destination: &Path) -> SpydResult<()> {
        if paths_overlap(destination, &self.data_directory)? {
            return Err(SpydError::Internal(
                "a backup destination cannot contain or be inside the store".to_owned(),
            ));
        }
        if destination.exists() {
            if !destination.is_dir() {
                return Err(SpydError::Internal(
                    "the backup destination is not a directory".to_owned(),
                ));
            }
            if std::fs::read_dir(destination)
                .map_err(|error| SpydError::Internal(error.to_string()))?
                .next()
                .is_some()
            {
                return Err(SpydError::Internal(
                    "the backup destination is not empty".to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Verify the tamper-evident audit chain of this database, read-only.
    ///
    /// The sink keeps appending while this runs. A segment that is sealed or
    /// retired between reading the manifest and reading the segment makes one
    /// pass disagree with the files, so a failing pass is repeated once
    /// against a fresh manifest before corruption is reported.
    /// The most recent audit records, newest first. Each carries `seq`,
    /// `time` (µs), `user`, `roles`, `tenant`, `action`, `target`, and
    /// `outcome`, exactly as the tamper-evident log stores them.
    pub fn recent_audit(&self, limit: usize) -> SpydResult<Vec<serde_json::Value>> {
        crate::audit::read_recent(&self.data_directory, limit.min(2000))
    }

    pub fn verify_audit(&self) -> SpydResult<crate::audit::AuditVerification> {
        match crate::audit::verify_chain(&self.data_directory) {
            Ok(report) => Ok(report),
            Err(SpydError::Corruption(_)) => crate::audit::verify_chain(&self.data_directory),
            Err(error) => Err(error),
        }
    }

    /// Rotate the column-encryption key and re-encrypt every stored value.
    ///
    /// The new key is made durable before any value is rewritten, and old keys
    /// remain in the keyring for decryption. A crash during the pass therefore
    /// leaves a readable mix of old and new envelopes, not data that cannot be
    /// opened. Running the method again resumes and completes the rewrite.
    /// A blind-index token is independent of the encryption key, so indexes
    /// do not have to be rebuilt.
    pub fn rotate_keyring(&self) -> SpydResult<u32> {
        if self.engine.replication_required() {
            return Err(SpydError::InvalidArgument(
                "cluster key rotation requires coordinated key distribution".to_owned(),
            ));
        }
        let path = self.keyring_path.clone().ok_or_else(|| {
            SpydError::InvalidArgument(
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
    pub fn retire_old_keys(&self) -> SpydResult<usize> {
        if self.engine.replication_required() {
            return Err(SpydError::InvalidArgument(
                "cluster key retirement requires coordinated key distribution".to_owned(),
            ));
        }
        let path = self.keyring_path.clone().ok_or_else(|| {
            SpydError::InvalidArgument(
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
    fn verify_keyring_decrypts(&self, keyring: &Keyring) -> SpydResult<()> {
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
                                SpydError::InvalidArgument(format!(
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
                                SpydError::InvalidArgument(format!(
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
    fn reencrypt_all(&self, keyring: &Arc<Keyring>) -> SpydResult<u64> {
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
                    if bytes > spyd_storage::MAX_BATCH_PAYLOAD / 2 {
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
                    if bytes > spyd_storage::MAX_BATCH_PAYLOAD / 2 {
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

    /// Whether the storage engine can still serve statements.
    ///
    /// An engine that failed a durability or recovery operation stays out of
    /// service rather than acknowledging work it cannot keep.
    pub fn is_serviceable(&self) -> bool {
        self.engine.is_serviceable()
    }

    /// Archive the current WAL segments and a manifest of the last LSN.
    ///
    /// The data directory is not copied here; use [`Database::backup_to`] for
    /// the base image. The archive is written after the current log is synced
    /// and while the backup guard blocks new statements, so the segment copy
    /// is a consistent prefix of the log.
    pub fn archive_wal_to(&self, destination: &Path) -> SpydResult<u64> {
        self.archive_wal_snapshot(destination, false)
    }

    fn archive_wal_snapshot(&self, destination: &Path, refresh: bool) -> SpydResult<u64> {
        self.refuse_cluster_wal_archive()?;
        let _backup = self.backup_lock.write();
        if paths_overlap(destination, &self.data_directory)? {
            return Err(SpydError::Internal(
                "a WAL archive cannot contain or be inside the store".to_owned(),
            ));
        }
        if !refresh
            && destination.exists()
            && std::fs::read_dir(destination)
                .map_err(|error| SpydError::Internal(error.to_string()))?
                .next()
                .is_some()
        {
            return Err(SpydError::Internal(
                "the WAL archive destination is not empty".to_owned(),
            ));
        }
        self.engine.sync()?;
        spyd_storage::security::create_private_directory(destination)?;
        copy_wal_archive(&self.wal_directory, destination)?;
        let manifest = WalArchiveManifest {
            format: 2,
            last_lsn: self.engine.stats().last_lsn,
            storage_encrypted: self.storage_encrypted,
            column_encrypted: self.keyring().is_some(),
        };
        let bytes = serde_json::to_vec(&manifest).map_err(|error| {
            SpydError::Internal(format!("the WAL manifest cannot be written: {error}"))
        })?;
        let manifest_path = destination.join("wal.json");
        let temporary_path = destination.join("wal.json.tmp");
        let write_result = (|| -> std::io::Result<()> {
            let mut file = spyd_storage::security::open_private_file(&temporary_path)
                .map_err(std::io::Error::other)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            #[cfg(windows)]
            {
                let _ = std::fs::remove_file(&manifest_path);
            }
            std::fs::rename(&temporary_path, &manifest_path)?;
            #[cfg(unix)]
            {
                std::fs::File::open(destination)?.sync_all()?;
            }
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = std::fs::remove_file(&temporary_path);
            return Err(SpydError::Internal(format!(
                "the WAL manifest cannot be written: {error}"
            )));
        }
        Ok(manifest.last_lsn)
    }

    /// Start a background archiver that refreshes the WAL archive.
    pub fn start_wal_archiver(
        self: &SharedArc<Self>,
        destination: PathBuf,
        interval: std::time::Duration,
    ) -> SpydResult<WalArchiveHandle> {
        if interval.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the WAL archive interval must be positive".to_owned(),
            ));
        }
        self.refuse_cluster_wal_archive()?;
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("spyddb-wal-archiver".to_owned())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    std::thread::park_timeout(interval);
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
                SpydError::Internal(format!("the WAL archiver cannot start: {error}"))
            })?;
        let worker = thread.thread().clone();
        Ok(WalArchiveHandle {
            stop,
            worker,
            thread: Some(thread),
        })
    }

    /// Start a background worker that refreshes every materialized view on a
    /// fixed interval.
    ///
    /// The worker refreshes each build separately, using a system session for
    /// the base namespace or for the build's tenant. A failed refresh is logged
    /// and leaves the previous build in place; it does not stop the worker.
    pub fn start_materialized_refresh(
        self: &SharedArc<Self>,
        interval: std::time::Duration,
    ) -> SpydResult<MaterializedRefreshHandle> {
        if interval.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the materialized-view refresh interval must be positive".to_owned(),
            ));
        }
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("spyddb-materialized-refresh".to_owned())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    database.refresh_materialized_views();
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::park_timeout(interval);
                }
            })
            .map_err(|error| {
                SpydError::Internal(format!(
                    "the materialized-view refresher cannot start: {error}"
                ))
            })?;
        let worker = thread.thread().clone();
        Ok(MaterializedRefreshHandle {
            stop,
            worker,
            thread: Some(thread),
        })
    }

    fn refresh_materialized_views(&self) {
        let catalog = self.catalog();
        let now = now_micros();
        let mut requests = Vec::new();
        for view in catalog
            .security()
            .views
            .values()
            .filter(|view| view.materialized)
        {
            let Some(storage) = view.storage.as_ref() else {
                continue;
            };
            let name = crate::catalog::display_name(&view.schema, &view.name);
            for (tenant, build) in &storage.builds {
                if let Some(every) = storage.refresh_every_micros
                    && build.refreshed_at_micros.saturating_add(every) > now
                {
                    continue;
                }
                requests.push((name.clone(), tenant.parse::<u64>().ok()));
            }
        }
        for (name, tenant) in requests {
            let session = match tenant {
                Some(tenant) => Session::system().with_tenant(tenant),
                None => Session::system(),
            };
            let source = format!("refresh materialized view {name}");
            if let Err(error) = self.execute_as(&session, &source) {
                log::error!("the scheduled refresh of `{name}` failed: {error}");
            }
        }
    }

    /// Run one pass of every data stream's lifecycle policy.
    ///
    /// This is what the background worker calls and what a test calls directly,
    /// so the policy is exercised without a clock. It answers what each stream
    /// did, which `system | stats ilm` reports.
    pub fn run_lifecycle(&self, now: i64) -> SpydResult<Vec<(String, crate::ilm::TickOutcome)>> {
        let catalog = self.catalog.load_full();
        let mut streams: Vec<crate::catalog::DataStreamSchema> =
            catalog.data_streams().cloned().collect();
        streams.sort_by(|left, right| left.name.cmp(&right.name));
        // A tenant's rows are only ever aged by a statement run as that tenant:
        // the policy is per collection and the data is per namespace, so a
        // multi-tenant database runs every policy once per tenant that holds
        // data. A single-tenant store runs it once with the system session.
        //
        // Enumerating here rather than inside the policy engine is what keeps
        // the lifecycle from reaching a namespace it was not invoked for: the
        // session is the whole of the isolation.
        let sessions: Vec<Option<u64>> = self.tenants()?;
        let mut out = Vec::with_capacity(streams.len());
        for stream in streams {
            let stream_span = crate::token::Span::new(0, 0);
            let policy = stream.policy();
            let mut total = crate::ilm::TickOutcome::default();
            // The migration cursors are the stream's, so a bounded batch
            // continues where the last tick stopped instead of rescanning the
            // rows it already made cold.
            let mut cursors = stream.cursors.clone();
            let mut ran = false;
            for tenant in &sessions {
                let session = match tenant {
                    Some(tenant) => Session::system().with_tenant(*tenant),
                    None => Session::system(),
                };
                let outcome = crate::ilm::run_policy(
                    self,
                    &session,
                    &stream.collection,
                    &policy,
                    now,
                    &mut cursors,
                )?;
                ran = true;
                total.migrated_rows += outcome.migrated_rows;
                total.deleted_rows += outcome.deleted_rows;
                total.archived_rows += outcome.archived_rows;
                total.archived_to.extend(outcome.archived_to);
                total.actions += outcome.actions;
                total.failures.extend(outcome.failures);
            }
            if !ran {
                // A multi-tenant store with no namespace yet has nothing to age,
                // which is not a failure: the rows arrive when a tenant writes.
                continue;
            }
            // Record the run, so a report says how fresh the policy is. The
            // catalog is read fresh here because recording one stream's run
            // changes it, and a copy taken before the loop would write the
            // previous stream's state back.
            let catalog = self.catalog.load_full();
            if let Some(change) = catalog.mark_data_stream_run(
                &crate::ast::Name::new(stream.name.clone(), stream_span),
                now,
                &cursors,
                "lifecycle",
            )? {
                self.apply(change)?;
            }
            out.push((stream.display(), total));
        }
        Ok(out)
    }

    /// Run every stream job whose schedule is due.
    pub fn run_stream_jobs(
        &self,
        now: i64,
    ) -> SpydResult<Vec<(String, crate::streamjob::RunOutcome)>> {
        crate::streamjob::run_due(self, now)
    }

    /// Start a background worker that runs the stream jobs on their schedules.
    pub fn start_stream_jobs(
        self: &SharedArc<Self>,
        interval: std::time::Duration,
    ) -> SpydResult<LifecycleHandle> {
        if interval.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the stream job interval must be positive".to_owned(),
            ));
        }
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("spyddb-stream-jobs".to_owned())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    if let Err(error) = database.run_stream_jobs(now_micros()) {
                        log::error!("the stream job worker failed: {error}");
                    }
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::park_timeout(interval);
                }
            })
            .map_err(|error| {
                SpydError::Internal(format!("the stream job worker cannot start: {error}"))
            })?;
        let worker = thread.thread().clone();
        Ok(LifecycleHandle {
            stop,
            worker,
            thread: Some(thread),
        })
    }

    /// Register an archive an ILM stage wrote as a queryable table.
    ///
    /// The rows are in a bucket, so the table is an external table over them
    /// (`using archive`): the archive a stage produced is read by the same path
    /// `create archive` uses, which is what makes a remote tier a tier rather
    /// than a graveyard.
    pub fn register_archived_rows(
        &self,
        _session: &Session,
        name: &str,
        location: &str,
        fields: &[String],
        columns: &[crate::database::ResultColumn],
    ) -> SpydResult<()> {
        let catalog = self.catalog.load_full();
        let definition = crate::ast::ArchiveDefinition {
            name: crate::ast::Name::new(name.to_owned(), crate::token::Span::new(0, 0)),
            collection: crate::ast::Name::new(name.to_owned(), crate::token::Span::new(0, 0)),
            location: location.to_owned(),
            filter: None,
            if_not_exists: true,
            span: crate::token::Span::new(0, 0),
        };
        let declared: Vec<(String, spyd_core::types::datum::DataType)> = fields
            .iter()
            .zip(columns)
            .map(|(field, column)| (field.clone(), column.data_type.clone()))
            .collect();
        self.apply(catalog.register_archive(&definition, declared, "ilm")?)
    }

    /// Run every pipeline whose schedule is due.
    pub fn run_pipelines(
        &self,
        now: i64,
    ) -> SpydResult<Vec<(String, crate::pipeline::PollOutcome)>> {
        crate::pipeline::run_due(self, now)
    }

    /// Start a background worker that polls the pipelines on their schedules.
    pub fn start_pipelines(
        self: &SharedArc<Self>,
        interval: std::time::Duration,
    ) -> SpydResult<LifecycleHandle> {
        if interval.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the pipeline interval must be positive".to_owned(),
            ));
        }
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("spyddb-pipelines".to_owned())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    if let Err(error) = database.run_pipelines(now_micros()) {
                        log::error!("the pipeline worker failed: {error}");
                    }
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::park_timeout(interval);
                }
            })
            .map_err(|error| {
                SpydError::Internal(format!("the pipeline worker cannot start: {error}"))
            })?;
        let worker = thread.thread().clone();
        Ok(LifecycleHandle {
            stop,
            worker,
            thread: Some(thread),
        })
    }

    /// Run every transform whose schedule is due.
    pub fn run_transforms(
        &self,
        now: i64,
    ) -> SpydResult<Vec<(String, crate::transform::RunOutcome)>> {
        crate::transform::run_due(self, now)
    }

    /// Start a background worker that runs the transforms on their schedules.
    pub fn start_transforms(
        self: &SharedArc<Self>,
        interval: std::time::Duration,
    ) -> SpydResult<LifecycleHandle> {
        if interval.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the transform interval must be positive".to_owned(),
            ));
        }
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("spyddb-transforms".to_owned())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    if let Err(error) = database.run_transforms(now_micros()) {
                        log::error!("the transform worker failed: {error}");
                    }
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::park_timeout(interval);
                }
            })
            .map_err(|error| {
                SpydError::Internal(format!("the transform worker cannot start: {error}"))
            })?;
        let worker = thread.thread().clone();
        Ok(LifecycleHandle {
            stop,
            worker,
            thread: Some(thread),
        })
    }

    /// Start a background worker that runs every data stream's lifecycle.
    pub fn start_lifecycle(
        self: &SharedArc<Self>,
        interval: std::time::Duration,
    ) -> SpydResult<LifecycleHandle> {
        if interval.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the lifecycle interval must be positive".to_owned(),
            ));
        }
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("spyddb-lifecycle".to_owned())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    if let Err(error) = database.run_lifecycle(now_micros()) {
                        log::error!("the lifecycle worker failed: {error}");
                    }
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::park_timeout(interval);
                }
            })
            .map_err(|error| {
                SpydError::Internal(format!("the lifecycle worker cannot start: {error}"))
            })?;
        let worker = thread.thread().clone();
        Ok(LifecycleHandle {
            stop,
            worker,
            thread: Some(thread),
        })
    }

    /// Start a background collector that keeps a time-based retention window.
    ///
    /// One checkpoint is written at start and at every interval. Collection
    /// uses the newest checkpoint at or before `now - retention`, so a fresh
    /// server never deletes history before the window exists. The floor moves
    /// only to that checkpoint; PITR inside the window remains possible.
    pub fn start_version_gc(
        self: &SharedArc<Self>,
        interval: std::time::Duration,
        retention: std::time::Duration,
    ) -> SpydResult<VersionGcHandle> {
        if interval.is_zero() || retention.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the version GC interval and retention must be positive".to_owned(),
            ));
        }
        let retention_micros = retention.as_micros().min(i64::MAX as u128) as i64;
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("spyddb-version-gc".to_owned())
            .spawn(move || {
                if let Err(error) = database.record_version_checkpoint() {
                    log::error!("the initial version checkpoint failed: {error}");
                }
                while !thread_stop.load(Ordering::Acquire) {
                    std::thread::park_timeout(interval);
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    if let Err(error) = database.record_version_checkpoint() {
                        log::error!("the version checkpoint failed: {error}");
                    }
                    let cutoff = now_micros().saturating_sub(retention_micros);
                    if let Err(error) = database.collect_versions_before(cutoff) {
                        log::error!("the version collection failed: {error}");
                    }
                }
            })
            .map_err(|error| {
                SpydError::Internal(format!("the version collector cannot start: {error}"))
            })?;
        let worker = thread.thread().clone();
        Ok(VersionGcHandle {
            stop,
            worker,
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
        config: &SpydConfig,
    ) -> SpydResult<Database> {
        let base: BackupManifest = serde_json::from_slice(
            &read_backup_metadata(&base_backup.join("backup.json")).map_err(|error| {
                SpydError::Internal(format!("the backup manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| SpydError::Internal(format!("the backup manifest is damaged: {error}")))?;
        require_backup_keys(&base, config)?;
        verify_backup_checksum(base_backup, &base)?;
        let archive: WalArchiveManifest = serde_json::from_slice(
            &read_backup_metadata(&wal_archive.join("wal.json")).map_err(|error| {
                SpydError::Internal(format!("the WAL manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| SpydError::Internal(format!("the WAL manifest is damaged: {error}")))?;
        if archive.format != 1 && archive.format != 2 {
            return Err(SpydError::Internal(format!(
                "the WAL archive format {} is not supported",
                archive.format
            )));
        }
        require_encryption_keys(
            archive.storage_encrypted,
            archive.column_encrypted,
            "WAL archive",
            config,
        )?;
        if target_lsn > archive.last_lsn {
            return Err(SpydError::Internal(format!(
                "the WAL archive ends at LSN {}, before the requested {target_lsn}",
                archive.last_lsn
            )));
        }
        if base.lsn > 0 && target_lsn < base.lsn {
            return Err(SpydError::Internal(format!(
                "the base backup starts at LSN {}, after the requested {target_lsn}",
                base.lsn
            )));
        }
        if destination.exists()
            && std::fs::read_dir(destination)
                .map_err(|error| SpydError::Internal(error.to_string()))?
                .next()
                .is_some()
        {
            return Err(SpydError::Internal(
                "the restore destination is not empty".to_owned(),
            ));
        }
        spyd_storage::security::create_private_directory(destination)?;
        copy_restore_tree(base_backup, destination)?;
        let restored_wal = destination.join("wal");
        copy_wal_archive(wal_archive, &restored_wal)?;
        let mut restore_config = config.clone();
        restore_config.storage.data_dir = destination.to_path_buf();
        restore_config.storage.read_only = false;
        let mut engine = StorageEngine::open_until(&restore_config, target_lsn)?;
        engine.put(REPLICA_APPLIED_LSN_KEY, &target_lsn.to_be_bytes())?;
        engine.flush()?;
        engine.close()?;
        drop(engine);
        std::fs::remove_dir_all(&restored_wal).map_err(|error| {
            SpydError::Internal(format!(
                "the replayed WAL cannot be removed after checkpointing: {error}"
            ))
        })?;
        Database::open(&restore_config)
    }

    /// Last primary WAL LSN recorded in this store by `restore_to_lsn` or
    /// `apply_wal_archive`, if any.
    ///
    /// Distinct from [`Self::last_lsn`], which tracks this store's local WAL
    /// sequence number (reset to 0 after `restore_to_lsn` discards the
    /// replayed WAL and advancing at a different rate from the primary).
    pub fn replica_applied_lsn(&self) -> Option<u64> {
        self.engine
            .get(REPLICA_APPLIED_LSN_KEY)
            .ok()
            .flatten()
            .and_then(|bytes| bytes.try_into().ok().map(u64::from_be_bytes))
    }

    /// Incrementally apply archived WAL records in `(from_lsn_exclusive, target_lsn]`
    /// to this live database and refresh its catalog, commit clock, and caches.
    ///
    /// Cost scales with the delta WAL records rather than the store size.
    /// Returns [`spyd_storage::WalReplayOutcome::GapExceeded`] without mutating
    /// the store if the archive no longer retains `from_lsn_exclusive + 1`.
    pub fn apply_wal_archive(
        &self,
        wal_archive: &Path,
        from_lsn_exclusive: u64,
        target_lsn: u64,
        config: &SpydConfig,
    ) -> SpydResult<spyd_storage::WalReplayOutcome> {
        let archive: WalArchiveManifest = serde_json::from_slice(
            &read_backup_metadata(&wal_archive.join("wal.json")).map_err(|error| {
                SpydError::Internal(format!("the WAL manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| SpydError::Internal(format!("the WAL manifest is damaged: {error}")))?;
        if archive.format != 1 && archive.format != 2 {
            return Err(SpydError::Internal(format!(
                "the WAL archive format {} is not supported",
                archive.format
            )));
        }
        require_encryption_keys(
            archive.storage_encrypted,
            archive.column_encrypted,
            "WAL archive",
            config,
        )?;
        if target_lsn > archive.last_lsn {
            return Err(SpydError::Internal(format!(
                "the WAL archive ends at LSN {}, before the requested {target_lsn}",
                archive.last_lsn
            )));
        }
        let outcome =
            self.engine
                .apply_wal_archive_range(wal_archive, from_lsn_exclusive, target_lsn)?;
        if let spyd_storage::WalReplayOutcome::Applied {
            records_applied,
            last_lsn,
        } = outcome
            && records_applied > 0
        {
            self.engine
                .put(REPLICA_APPLIED_LSN_KEY, &last_lsn.to_be_bytes())?;
            self.refresh_after_external_apply()?;
        }
        Ok(outcome)
    }

    /// Export serialized, checksummed WAL frames strictly after `from_lsn_exclusive`
    /// from this database's live WAL directory.
    pub fn read_wal_frames(
        &self,
        from_lsn_exclusive: u64,
        max_frames: usize,
        max_bytes: usize,
    ) -> SpydResult<spyd_storage::WalStreamBatch> {
        self.engine.read_wal_frames(
            &self.wal_directory,
            from_lsn_exclusive,
            max_frames,
            max_bytes,
        )
    }

    /// Incrementally apply network-streamed WAL frames to this replica database
    /// and refresh catalog, commit clock, sequences, and caches.
    pub fn apply_wal_frames(
        &self,
        from_lsn_exclusive: u64,
        frames: &[spyd_storage::WalStreamFrame],
    ) -> SpydResult<spyd_storage::WalReplayOutcome> {
        let outcome = self.engine.apply_wal_frames(from_lsn_exclusive, frames)?;
        if let spyd_storage::WalReplayOutcome::Applied {
            records_applied,
            last_lsn,
        } = outcome
            && records_applied > 0
        {
            self.engine
                .put(REPLICA_APPLIED_LSN_KEY, &last_lsn.to_be_bytes())?;
            self.refresh_after_external_apply()?;
        }
        Ok(outcome)
    }

    fn refresh_after_external_apply(&self) -> SpydResult<()> {
        let _catalog = self.catalog_lock.write();
        let (start, end) = Catalog::key_range();
        let entries: Vec<(Vec<u8>, Vec<u8>)> = self
            .engine
            .range(&start, Some(&end), 1_024)
            .collect::<SpydResult<_>>()?;
        let catalog = Catalog::load(entries)?;
        // Reload the commit clock before or together with publishing the new
        // catalog so newly applied version chains become visible immediately.
        self.clock.reload(&self.engine)?;
        self.catalog.store(Arc::new(catalog));
        self.catalog_generation.fetch_add(1, Ordering::AcqRel);
        self.sequences.lock().clear();
        {
            let mut cache = self.query_cache.lock();
            cache.entries.clear();
            cache.order.clear();
            cache.bytes = 0;
        }
        {
            let mut plans = self.plan_cache.lock();
            plans.entries.clear();
            plans.order.clear();
        }
        self.statistics_cache.lock().clear();
        self.replica_epoch.fetch_add(1, Ordering::AcqRel);
        Ok(())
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
        config: &SpydConfig,
    ) -> SpydResult<Database> {
        let manifest: BackupManifest = serde_json::from_slice(
            &read_backup_metadata(&source.join("backup.json")).map_err(|error| {
                SpydError::Internal(format!("the backup manifest cannot be read: {error}"))
            })?,
        )
        .map_err(|error| SpydError::Internal(format!("the backup manifest is damaged: {error}")))?;
        if destination.exists()
            && std::fs::read_dir(destination)
                .map_err(|error| SpydError::Internal(error.to_string()))?
                .next()
                .is_some()
        {
            return Err(SpydError::Internal(
                "the restore destination is not empty".to_owned(),
            ));
        }
        match point {
            RestorePoint::Sequence(sequence) if sequence > manifest.sequence => {
                return Err(SpydError::Internal(format!(
                    "the backup ends at sequence {}, before the requested {sequence}",
                    manifest.sequence
                )));
            }
            RestorePoint::Sequence(sequence) if sequence < manifest.floor => {
                return Err(SpydError::Internal(format!(
                    "the requested sequence {sequence} is older than the version retention floor {}",
                    manifest.floor
                )));
            }
            RestorePoint::Timestamp(time) if time > manifest.time => {
                return Err(SpydError::Internal(format!(
                    "the backup ends at time {}, before the requested {time}",
                    manifest.time
                )));
            }
            _ => {}
        }
        spyd_storage::security::create_private_directory(destination)?;
        copy_restore_tree(source, destination)?;
        let mut restore_config = config.clone();
        restore_config.storage.data_dir = destination.to_path_buf();
        restore_config.storage.read_only = false;
        let mut engine = StorageEngine::open(&restore_config)?;
        let reader = crate::versioned::VersionReader::new(&engine);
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
                        reader.visible_at_sequence(&key, &value, sequence)?
                    }
                    RestorePoint::Timestamp(time) => {
                        clock = clock.max(reader.sequence_at_time(&key, &value, time)?);
                        reader.visible_at_time(&key, &value, time)?
                    }
                };
                match visible {
                    Some(value) => {
                        images.observe(&key, &value);
                        let value = if crate::catalog_image::sequence_of(&key).is_none() {
                            crate::versioned::single_version(&engine, &value)?.unwrap_or(value)
                        } else {
                            value
                        };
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
        crate::versioned::delete_history(&engine)?;
        crate::versioned::collect_values(&engine)?;
        let clock = match point {
            RestorePoint::Sequence(sequence) => sequence,
            RestorePoint::Timestamp(_) => {
                if clock < manifest.floor {
                    return Err(SpydError::Internal(format!(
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
    ) -> SpydResult<QueryResult> {
        let changes_security = matches!(
            statement.kind,
            StatementKind::CreateRole(_)
                | StatementKind::DropRole { .. }
                | StatementKind::DropPolicy { .. }
                | StatementKind::Policy(_)
                | StatementKind::CreateRulePolicy(_)
        );
        if !changes_security {
            return self.run_statement(session, statement, source, positional, named, cancellation);
        }
        let before = self.catalog().security().security_version;
        let result =
            self.run_statement(session, statement, source, positional, named, cancellation);
        // Every lock taken for the statement is released by now, so the
        // listener may call other nodes (which may call back) safely.
        if result.is_ok() && self.catalog().security().security_version != before {
            self.notify_security();
        }
        result
    }

    fn run_statement(
        &self,
        session: &Session,
        statement: &Statement,
        source: &str,
        positional: &[Value],
        named: &HashMap<String, Value>,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<QueryResult> {
        if matches!(&statement.kind, StatementKind::Query(query) if query.has_row_locks()) {
            let mut transaction = self.begin();
            let result = transaction.execute_locking(
                session,
                statement,
                source,
                positional,
                named,
                cancellation,
            )?;
            transaction.commit()?;
            return Ok(result);
        }
        let maintenance = matches!(statement.kind, StatementKind::Maintain);
        let _exclusive_backup = if maintenance {
            Some(self.backup_lock.try_write().ok_or_else(|| {
                QueryError::LockUnavailable("maintenance requires open snapshots to finish".into())
            })?)
        } else {
            None
        };
        let _backup = (!maintenance).then(|| self.backup_lock.read_recursive());
        let is_read_only = matches!(
            statement.kind,
            StatementKind::Query(_)
                | StatementKind::GlobalSearch(_)
                | StatementKind::Suggest(_)
                | StatementKind::GraphMatch(_)
        ) && written_collection(statement).is_none();
        let replica = if is_read_only {
            self.enter_replica_read()?
        } else {
            self.enter_replica()?
        };
        let result = (|| {
            if matches!(
                statement.kind,
                crate::ast::StatementKind::CallProcedure { .. }
            ) {
                return self.run_autocommit_procedure(
                    session,
                    statement,
                    source,
                    positional,
                    named,
                    cancellation,
                );
            }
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
            let snapshot = self.clock.current();
            let versioned = VersionedStore::new(&self.engine, &self.clock, snapshot);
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
                cache_context: Some((snapshot, self.catalog_generation())),
            })
        })();
        self.finish_replica(&replica, result)
    }

    /// Run a procedure call through a private overlay. A call whose body does
    /// not write commits nothing; a transaction block that writes commits as
    /// one serializable autocommit transaction, and any failure discards the
    /// whole overlay.
    fn run_autocommit_procedure(
        &self,
        session: &Session,
        statement: &Statement,
        source: &str,
        positional: &[Value],
        named: &HashMap<String, Value>,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<QueryResult> {
        let mut last_error = None;
        for _ in 0..self.limits.retry_attempts.max(1) {
            let (catalog, generation) = self.catalog_snapshot();
            let id = self.next_transaction.fetch_add(1, Ordering::Relaxed);
            let snapshot = self.serialization.begin_current(id, &self.clock);
            let overlay = crate::transaction::Overlay::new(
                &self.engine,
                &self.clock,
                snapshot,
                self.query_limits_of(session)
                    .0
                    .max(spyd_storage::MAX_BATCH_PAYLOAD.saturating_mul(2)),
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
                collection_locked: false,
                cache_context: None,
            });
            let result = match result {
                Ok(result) => result,
                Err(error) => {
                    self.serialization.abort(id);
                    return Err(error);
                }
            };
            if !overlay.has_writes() {
                self.serialization.abort(id);
                return Ok(result);
            }
            match self.commit_transaction(
                overlay,
                id,
                (*catalog).clone(),
                generation,
                Vec::new(),
                false,
                false,
                cancellation,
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

    /// Run one write statement through a private overlay and the serialization
    /// graph, so an autocommit write is a one-statement serializable
    /// transaction rather than a path around SSI.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn run_balance_update(
        &self,
        session: &Session,
        collection: &str,
        primary: &[Value],
        field: &str,
        delta: i64,
        lower: i64,
        upper: i64,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<bool> {
        let _backup = self.backup_lock.read_recursive();
        let replica = self.enter_replica()?;
        let result = (|| {
            let _catalog = self.catalog_lock.read_recursive();
            let catalog = self.catalog.load();
            let schema = catalog
                .collection_str(collection)
                .ok_or_else(|| QueryError::CollectionNotFound(collection.into()))?;
            if !catalog
                .triggers_for(
                    schema,
                    TriggerEvent::Update,
                    TriggerTiming::Before,
                    self.tenant_of(session),
                )
                .is_empty()
                || !catalog
                    .triggers_for(
                        schema,
                        TriggerEvent::Update,
                        TriggerTiming::After,
                        self.tenant_of(session),
                    )
                    .is_empty()
            {
                return Err(QueryError::TypeError(
                    "batched balance updates require a collection without update triggers".into(),
                )
                .into());
            }
            if catalog
                .policies_for(schema)
                .any(|policy| policy.masks.iter().any(|mask| mask.field == field))
            {
                return Err(QueryError::TypeError(
                    "a masked field cannot be adjusted as a balance".into(),
                )
                .into());
            }
            let source = crate::delta::update_source(schema, field, primary.len())?;
            let statement = parse_statement(&source)?;
            let mut parameters = primary.to_vec();
            parameters.extend([Value::I64(lower), Value::I64(upper), Value::I64(delta)]);
            let result = self.run_autocommit_write(
                session,
                &statement,
                &source,
                &parameters,
                &HashMap::new(),
                cancellation,
            )?;
            Ok(result.affected == 1)
        })();
        self.finish_replica(&replica, result)
    }

    fn run_autocommit_write(
        &self,
        session: &Session,
        statement: &Statement,
        source: &str,
        positional: &[Value],
        named: &HashMap<String, Value>,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<QueryResult> {
        // Keep the catalog stable (shared read lock against DDL) and follow the
        // same lock order as DDL: catalog, then collection, then the overlay commit.
        let _catalog = self.catalog_lock.read_recursive();
        let Some(name) = written_collection(statement) else {
            return Err(SpydError::Internal(
                "an autocommit write has no collection".to_owned(),
            ));
        };
        let catalog = self.catalog.load_full();
        let Some(collection) = catalog.collection(name) else {
            analyze(statement, &catalog, source)?;
            return Err(SpydError::Internal(
                "a missing collection was analyzed".to_owned(),
            ));
        };
        let planned = (|| {
            let (bound, parameters) = analyze_as(
                statement,
                &catalog,
                source,
                session,
                self.tenant_of(session),
            )?;
            security::authorize(&catalog, session, &bound)?;
            let values = bind(&parameters, positional, named)?;
            let point = self.autocommit_point_key(&bound, &values, session)?;
            Ok::<_, SpydError>((bound, values, point))
        })();
        let (bound, values, point) = match planned {
            Ok(plan) => plan,
            Err(error) => return self.run_audited(session, statement, source, || Err(error)),
        };
        let lock = self.lock_of(collection.id);
        // Broad writes and maintenance retain an exclusive collection gate.
        // Exact primary-key writes share it and queue only on their own row.
        let mut last_error = None;
        for _ in 0..self.limits.retry_attempts.max(1) {
            // Acquire the hot-row queue before choosing a snapshot, so a
            // waiter evaluates its update against the preceding durable value.
            let generation = self.catalog_generation.load(Ordering::Acquire);
            let id = self.next_transaction.fetch_add(1, Ordering::Relaxed);
            if let Some(key) = &point {
                self.serialization.row_locks.acquire(
                    id,
                    key,
                    crate::LockMode::Exclusive,
                    crate::LockPolicy::default(),
                    cancellation,
                )?;
            }
            let _point_gate = point.as_ref().map(|_| lock.read());
            let _broad_gate = point.is_none().then(|| lock.write());
            let snapshot = self.serialization.begin_current(id, &self.clock);
            let overlay = crate::transaction::Overlay::new(
                &self.engine,
                &self.clock,
                snapshot,
                self.query_limits_of(session)
                    .0
                    .max(spyd_storage::MAX_BATCH_PAYLOAD.saturating_mul(2)),
                &self.serialization,
                id,
            );
            let result = self.run_audited(session, statement, source, || {
                self.execute_bound(
                    &bound,
                    &catalog,
                    source,
                    &values,
                    session,
                    &overlay,
                    cancellation,
                    None,
                )
            });
            let result = match result {
                Ok(result) => result,
                Err(error) => {
                    self.serialization.abort(id);
                    return Err(error);
                }
            };
            // The overlay already holds the read and write footprint. Keep
            // the catalog stable but release the collection gate before a
            // row wait or WAL wait. A row owner may need the gate to finish
            // its next statement. Validation still detects concurrent changes
            // to shared counters, constraints, or scanned ranges.
            drop(_point_gate);
            drop(_broad_gate);
            match self.commit_transaction(
                overlay,
                id,
                (*catalog).clone(),
                generation,
                Vec::new(),
                false,
                true,
                cancellation,
            ) {
                Ok(()) => return Ok(result),
                Err(error @ SpydError::Query(QueryError::SerializationConflict(_))) => {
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

    fn autocommit_point_key(
        &self,
        bound: &Bound,
        values: &[Value],
        session: &Session,
    ) -> SpydResult<Option<Vec<u8>>> {
        let tenant = self.tenant_of(session);
        let context = Context {
            parameters: values,
            now: Self::now(),
            token_key: None,
            tenant,
            outer: &[],
            subqueries: None,
        };
        if let Bound::Insert(insert) = bound {
            let [crate::analyzer::RowSource::Fields(row)] = insert.rows.as_slice() else {
                return Ok(None);
            };
            if insert.upsert.is_some()
                || insert.collection.uses_segment_store()
                || insert
                    .collection
                    .live_fields()
                    .any(|field| field.auto_increment)
            {
                return Ok(None);
            }
            let codec = RowCodec::new(insert.collection.clone()).with_tenant(tenant);
            let mut primary = Vec::new();
            for position in &codec.key {
                let Some(expr @ (crate::expr::Expr::Literal(_) | crate::expr::Expr::Parameter(_))) =
                    &row[*position]
                else {
                    return Ok(None);
                };
                let ty = &codec.fields[*position].1;
                let Some(value) = crate::exec::exact_key_value(&expr.eval(&[], &context)?, ty)
                else {
                    return Ok(None);
                };
                crate::keys::encode_value(
                    &mut primary,
                    &value,
                    ty,
                    crate::keys::Direction::Ascending,
                )?;
            }
            return codec.row_key_from_primary(&primary).map(Some);
        }
        let target = match bound {
            Bound::Update(update) => update.target.clone(),
            Bound::Delete(delete) => delete.target.clone(),
            _ => return Ok(None),
        }
        .optimize();
        fn scan(plan: &Plan) -> Option<&crate::plan::Scan> {
            match plan {
                Plan::Scan(scan) => Some(scan),
                Plan::Filter { input, .. }
                | Plan::Sort { input, .. }
                | Plan::Limit { input, .. } => scan(input),
                _ => None,
            }
        }
        let Some(scan) = scan(&target) else {
            return Ok(None);
        };
        let crate::plan::Access::Primary(range) = &scan.access else {
            return Ok(None);
        };
        let codec = RowCodec::new(scan.collection.clone()).with_tenant(self.tenant_of(session));
        if range.equal.len() != codec.key.len()
            || range.equal.iter().any(|expr| {
                !matches!(
                    expr,
                    crate::expr::Expr::Literal(_) | crate::expr::Expr::Parameter(_)
                )
            })
        {
            return Ok(None);
        }
        let mut primary = Vec::new();
        for (expr, position) in range.equal.iter().zip(&codec.key) {
            let ty = &codec.fields[*position].1;
            let Some(value) = crate::exec::exact_key_value(&expr.eval(&[], &context)?, ty) else {
                return Ok(None);
            };
            crate::keys::encode_value(&mut primary, &value, ty, crate::keys::Direction::Ascending)?;
        }
        codec.row_key_from_primary(&primary).map(Some)
    }

    /// Run a statement against `store` without taking the session locks.
    /// Only a transaction calls this directly.
    pub(crate) fn run_on_store(&self, execution: Execution<'_>) -> SpydResult<QueryResult> {
        self.run_audited(
            execution.session,
            execution.statement,
            execution.source,
            || self.dispatch(execution),
        )
    }

    fn run_audited(
        &self,
        session: &Session,
        statement: &Statement,
        source: &str,
        execute: impl FnOnce() -> SpydResult<QueryResult>,
    ) -> SpydResult<QueryResult> {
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
        let durable = written_collection(statement).is_some()
            || matches!(statement.kind, StatementKind::CallProcedure { .. })
            || !matches!(
                statement.kind,
                StatementKind::Query(_)
                    | StatementKind::Explain { .. }
                    | StatementKind::CallProcedure { .. }
                    | StatementKind::GlobalSearch(_)
                    | StatementKind::Suggest(_)
                    | StatementKind::GraphMatch(_)
            );
        if let Err(error) = self.audit(session, action, &text, "started", durable) {
            self.active.lock().remove(&id);
            return Err(error);
        }
        let result = execute();
        self.active.lock().remove(&id);
        let outcome = if result.is_ok() { "ok" } else { "error" };
        self.audit(session, action, &text, outcome, durable)?;
        result
    }

    /// Run a read-only statement against `store` and hand its rows to `sink`.
    /// Non-query statements return `None` so the caller can use the
    /// materialized path.
    pub(crate) fn run_on_store_stream(
        &self,
        execution: Execution<'_>,
        sink: &mut dyn QueryStreamSink,
    ) -> SpydResult<Option<QueryResult>> {
        let Execution {
            session,
            statement,
            source,
            positional,
            named,
            cancellation,
            store,
            catalog: selected_catalog,
            collection_locked,
            cache_context: _,
        } = execution;
        if collection_locked || !matches!(statement.kind, StatementKind::Query(_)) {
            return Ok(None);
        }
        let live_catalog;
        let catalog: &Catalog = match selected_catalog {
            Some(catalog) => catalog,
            None => {
                live_catalog = self.catalog.load_full();
                &live_catalog
            }
        };
        let (bound, parameters) =
            match analyze_as(statement, catalog, source, session, self.tenant_of(session)) {
                Ok(analyzed) => analyzed,
                Err(_) => return Ok(None),
            };
        let Bound::Query(plan) = &bound else {
            return Ok(None);
        };
        if security::authorize(catalog, session, &bound).is_err() {
            return Ok(None);
        }
        let values = match bind(&parameters, positional, named) {
            Ok(values) => values,
            Err(_) => return Ok(None),
        };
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
        if let Err(error) = self.audit(session, action, &text, "started", false) {
            self.active.lock().remove(&id);
            return Err(error);
        }
        let result =
            self.execute_query_stream(plan.clone(), &values, session, store, cancellation, sink);
        self.active.lock().remove(&id);
        let outcome = if result.is_ok() { "ok" } else { "error" };
        self.audit(session, action, &text, outcome, false)?;
        result.map(Some)
    }

    fn audit(
        &self,
        session: &Session,
        action: &str,
        target: &str,
        outcome: &str,
        durable: bool,
    ) -> SpydResult<()> {
        if !self.audit_enabled || session.is_system() {
            return Ok(());
        }
        let audit = {
            let mut state = self.audit.lock();
            if state.is_none() {
                *state = Some(Arc::new(AuditLog::open_with(
                    &self.data_directory,
                    self.audit_options,
                )?));
            }
            Arc::clone(state.as_ref().expect("the audit log was opened"))
        };
        audit.append(session, action, target, outcome, durable)
    }

    fn dispatch(&self, execution: Execution<'_>) -> SpydResult<QueryResult> {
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
            cache_context,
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
                return Err(SpydError::Internal(
                    "a locked execution has no collection".to_owned(),
                ));
            };
            if catalog.collection(name).is_none() {
                analyze(statement, catalog, source)?;
                return Err(SpydError::Internal(
                    "a missing collection was analyzed".to_owned(),
                ));
            }
            let (bound, parameters) =
                analyze_as(statement, catalog, source, session, self.tenant_of(session))?;
            security::authorize(catalog, session, &bound)?;
            let values = bind(&parameters, positional, named)?;
            return self.execute_bound(
                &bound,
                catalog,
                source,
                &values,
                session,
                store,
                cancellation,
                cache_context,
            );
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
                let Some(collection) = current.collection(name) else {
                    // The analyzer reports the missing collection where it
                    // is named.
                    analyze(statement, current, source)?;
                    return Err(SpydError::Internal(
                        "a missing collection was analyzed".to_owned(),
                    ));
                };
                let lock = self.lock_of(collection.id);
                let _guard = lock.write();
                if selected_catalog.is_none() {
                    let current = self.catalog.load_full();
                    if current.collection(name).map(|collection| collection.id)
                        != Some(collection.id)
                    {
                        continue;
                    }
                    let (bound, parameters) = analyze_as(
                        statement,
                        &current,
                        source,
                        session,
                        self.tenant_of(session),
                    )?;
                    security::authorize(&current, session, &bound)?;
                    let values = bind(&parameters, positional, named)?;
                    return self.execute_bound(
                        &bound,
                        &current,
                        source,
                        &values,
                        session,
                        store,
                        cancellation,
                        cache_context,
                    );
                }
                let (bound, parameters) =
                    analyze_as(statement, catalog, source, session, self.tenant_of(session))?;
                security::authorize(catalog, session, &bound)?;
                let values = bind(&parameters, positional, named)?;
                return self.execute_bound(
                    &bound,
                    catalog,
                    source,
                    &values,
                    session,
                    store,
                    cancellation,
                    cache_context,
                );
            }
        }
        // A read's plan is reused until the catalog generation moves: analysis
        // is 0.59 ms of a statement that answers from no row at all, and every
        // statement paid it. A write is not cached, because its plan is a
        // description of a change rather than the shape of a read.
        let generation = self.catalog_generation();
        // Only a statement read against the **live** catalog may use the shared
        // plan cache. A transaction reads its own catalog, which holds changes
        // no other session has committed — a plan cached from it would be
        // handed to a statement that cannot see those changes, and a plan cached
        // by a plain read would hide them from the transaction. Measured: a
        // transactional drop was invisible to the next statement in its own
        // transaction.
        let analyzed = if selected_catalog.is_none()
            && written_collection(statement).is_none()
            && matches!(statement.kind, crate::ast::StatementKind::Query(_))
        {
            self.cached_plan(session, source, statement, catalog, generation)?
        } else {
            {
                let (bound, parameters) =
                    analyze_as(statement, catalog, source, session, self.tenant_of(session))?;
                (std::sync::Arc::new(bound), parameters)
            }
        };
        let (bound, parameters) = analyzed;
        let bound = bound.as_ref().clone();
        security::authorize(catalog, session, &bound)?;
        let values = bind(&parameters, positional, named)?;
        match &bound {
            Bound::CreateCollection(definition) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.create_collection(definition, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created collection {}",
                            definition.name.display()
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "collection {} exists",
                        definition.name.value
                    ))),
                }
            }
            Bound::DropCollection { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let Some(collection) = self.catalog.load().collection(name).cloned() else {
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
                let _collection = lock.write();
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
            Bound::Maintain => {
                let collected = self.collect_versions_unlocked()?;
                Ok(QueryResult::of_message(format!(
                    "maintenance collected {collected} entries"
                )))
            }
            Bound::CreateIndex { collection, index } => {
                self.create_index(collection, index, source)
            }
            Bound::ReindexIndex { name, collection } => {
                self.reindex_index(name, collection, source)
            }
            Bound::ReindexCollection { name } => self.reindex_collection(name, source),
            Bound::DropIndex {
                name,
                collection,
                if_exists,
            } => self.drop_index(name, collection, *if_exists, source),
            Bound::CreateSchema {
                name,
                if_not_exists,
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.create_schema(name, *if_not_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created schema {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "schema {} exists",
                        name.value
                    ))),
                }
            }
            Bound::DropSchema {
                name,
                if_exists,
                cascade,
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_schema(name, *if_exists, *cascade, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped schema {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "schema {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateExternalTable(definition) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let s3 = self.s3_config();
                match catalog.create_external_table(
                    definition,
                    source,
                    &self.connectors(),
                    &self.transports(),
                    s3.as_ref(),
                )? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created external table {}",
                            definition.name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "external table {} exists",
                        definition.name.value
                    ))),
                }
            }
            Bound::DropExternalTable { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_external_table(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped external table {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "external table {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateChangeStream(definition) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                // A new stream tails the database: its cursor is the log's
                // current position, so a consumer sees what happens next rather
                // than the collection's history. Reading history is what a
                // snapshot is for, and mixing the two would make a consumer
                // apply changes its target has already seen.
                let start = self
                    .logical_status()
                    .map(|status| status.last_sequence)
                    .unwrap_or(0);
                self.apply(catalog.create_change_stream(definition, source, start)?)?;
                Ok(QueryResult::of_message(format!(
                    "created change stream {}",
                    definition.name.value
                )))
            }
            Bound::ReadChangeStream { name, limit } => {
                let catalog = self.catalog.load_full();
                let stream = catalog
                    .change_stream(name, session.search_path())
                    .cloned()
                    .ok_or_else(|| {
                        SpydError::InvalidArgument(format!(
                            "the change stream `{}` does not exist",
                            name.value
                        ))
                    })?;
                crate::logical::require_replication_privilege(session)?;
                let log = self.open_logical_stream()?;
                let status = log.status();
                crate::changestream::check_retention(&stream, status.first_sequence)?;
                let filter = crate::changestream::Filter::compile(&stream)?;
                let wanted = limit.unwrap_or(1_000).min(10_000) as usize;
                // Read past changes until the limit is met; a stream narrowed
                // to one collection skips most of the log's records, so a
                // single batch would often answer nothing.
                let mut rows = Vec::new();
                let mut cursor = stream.cursor;
                let mut scanned = 0usize;
                while rows.len() < wanted && scanned < wanted.saturating_mul(64).max(1_024) {
                    let batch = log.read_after(cursor, 512)?;
                    if batch.is_empty() {
                        break;
                    }
                    for change in batch {
                        cursor = change.sequence;
                        scanned += 1;
                        if !stream.accepts(&change) {
                            continue;
                        }
                        let schema = catalog.collection_str(&change.collection).cloned();
                        if let Some(filter) = &filter
                            && !filter.accepts(&change, schema.as_deref())
                        {
                            continue;
                        }
                        rows.push(crate::changestream::row(&change, schema.as_deref()));
                        if rows.len() >= wanted {
                            break;
                        }
                    }
                }
                let columns = crate::changestream::columns();
                Ok(QueryResult {
                    columns,
                    rows,
                    affected: 0,
                    // The cursor the caller acks when it has applied the rows.
                    message: Some(format!("CHANGE STREAM {cursor}")),
                })
            }
            Bound::AckChangeStream { name, sequence } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.ack_change_stream(name, *sequence, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "change stream {} at {sequence}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "change stream {} at {sequence}",
                        name.value
                    ))),
                }
            }
            Bound::CreateDataStream(definition) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.create_data_stream(definition, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created data stream {}",
                            definition.name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "data stream {} exists",
                        definition.name.value
                    ))),
                }
            }
            Bound::CreateStreamJob(definition) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let Some(window) = crate::streamjob::WindowKind::parse(&definition.window) else {
                    return Err(SpydError::InvalidArgument(format!(
                        "`{}` is not a window; a stream job uses `tumbling` or `hopping`",
                        definition.window
                    )));
                };
                let job = crate::streamjob::StreamJobSchema {
                    schema: String::new(),
                    name: definition.name.value.clone(),
                    stream: definition.stream.value.clone(),
                    window,
                    window_micros: definition.window_micros as i64,
                    slide_micros: definition.slide_micros as i64,
                    time_field: definition.time_field.value.clone(),
                    aggregates: format!("agg {}", definition.aggregates),
                    allowed_lateness_micros: definition.allowed_lateness_micros as i64,
                    sink: definition.sink.value.clone(),
                    key: definition.key.value.clone(),
                    every_micros: definition.every_micros as i64,
                    cursor: 0,
                    watermark: 0,
                    pending: Vec::new(),
                    last_run_micros: 0,
                    last_rows: 0,
                    last_error: None,
                    created_micros: now_micros(),
                };
                match catalog.create_stream_job(job, source, definition.name.span)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created stream job {}",
                            definition.name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "stream job {} exists",
                        definition.name.value
                    ))),
                }
            }
            Bound::RunStreamJob { name } => {
                let catalog = self.catalog.load_full();
                let job = catalog
                    .stream_job(name, session.search_path())
                    .cloned()
                    .ok_or_else(|| {
                        SpydError::InvalidArgument(format!(
                            "the stream job `{}` does not exist",
                            name.value
                        ))
                    })?;
                let outcome = crate::streamjob::run_job(self, session, &job)?;
                let _catalog = self.catalog_lock.write();
                if let Some(change) = catalog.mark_stream_job_run(
                    name,
                    now_micros(),
                    outcome.cursor,
                    outcome.watermark,
                    outcome.windows,
                    &outcome.pending,
                    outcome.failure.clone(),
                    source,
                )? {
                    self.apply(change)?;
                }
                Ok(QueryResult::of_message(format!(
                    "stream job {} read {} changes and wrote {} windows",
                    name.value, outcome.changes, outcome.windows
                )))
            }
            Bound::DropStreamJob { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_stream_job(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped stream job {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "stream job {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreatePipeline(definition) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let on_error = match definition.on_error.as_deref() {
                    None => crate::pipeline::ErrorPolicy::Stop,
                    Some(policy) if policy.eq_ignore_ascii_case("stop") => {
                        crate::pipeline::ErrorPolicy::Stop
                    }
                    Some(policy) if policy.eq_ignore_ascii_case("retry") => {
                        crate::pipeline::ErrorPolicy::Retry
                    }
                    Some(policy) if policy.eq_ignore_ascii_case("dead letter") => {
                        let collection = definition
                            .dead_letter
                            .as_ref()
                            .map(|name| name.value.clone())
                            .ok_or_else(|| {
                                SpydError::InvalidArgument(
                                    "`dead letter` names no collection".to_owned(),
                                )
                            })?;
                        crate::pipeline::ErrorPolicy::DeadLetter(collection)
                    }
                    Some(other) => {
                        return Err(SpydError::InvalidArgument(format!(
                            "`{other}` is not an error policy; a pipeline stops, retries, or \
                             dead-letters"
                        )));
                    }
                };
                let pipeline = crate::pipeline::PipelineSchema {
                    schema: String::new(),
                    name: definition.name.value.clone(),
                    source_kind: definition.source_kind.clone(),
                    source_location: definition.source_location.clone(),
                    options: definition.options.clone(),
                    transform: definition.transform.clone(),
                    sink: definition.sink.value.clone(),
                    key: definition.key.value.clone(),
                    on_error,
                    every_micros: definition.every_micros as i64,
                    checkpoint: Default::default(),
                    source_token: None,
                    last_run_micros: 0,
                    last_rows: 0,
                    last_error: None,
                    created_micros: now_micros(),
                };
                match catalog.create_pipeline(pipeline, source, definition.name.span)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created pipeline {}",
                            definition.name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "pipeline {} exists",
                        definition.name.value
                    ))),
                }
            }
            Bound::RunPipeline { name } => {
                let catalog = self.catalog.load_full();
                let pipeline = catalog
                    .pipeline(name, session.search_path())
                    .cloned()
                    .ok_or_else(|| {
                        SpydError::InvalidArgument(format!(
                            "the pipeline `{}` does not exist",
                            name.value
                        ))
                    })?;
                let outcome = crate::pipeline::poll_once(self, session, &pipeline)?;
                let _catalog = self.catalog_lock.write();
                if let Some(change) = catalog.mark_pipeline_run(
                    name,
                    now_micros(),
                    &outcome.checkpoint,
                    outcome.rows,
                    outcome.failure.clone(),
                    source,
                )? {
                    self.apply(change)?;
                }
                if let Some(failure) = outcome.failure {
                    return Err(SpydError::InvalidArgument(failure));
                }
                Ok(QueryResult::of_message(format!(
                    "pipeline {} read {} records and wrote {} rows",
                    name.value, outcome.messages, outcome.rows
                )))
            }
            Bound::DropPipeline { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_pipeline(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped pipeline {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "pipeline {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateArchive(definition) => {
                // The store comes from the seam, so an archive written to a
                // configured bucket and one written to an installed store go
                // through the same code.
                if self.archive_store("").is_none() {
                    return Err(SpydError::InvalidArgument(
                        "an archive needs an object store, and none is configured: configure one \
                         with `install_s3` or `install_object_store`"
                            .to_owned(),
                    ));
                }
                let catalog = self.catalog.load_full();
                if catalog.collection(&definition.collection).is_none() {
                    return Err(SpydError::InvalidArgument(format!(
                        "the archive `{}` names the collection `{}`, which does not exist",
                        definition.name.value, definition.collection.value
                    )));
                }
                // The rows to archive: the whole collection, or the subset the
                // declaration's predicate selects. Read as a query, so a
                // filter is the engine's own and a row it excludes is never
                // copied.
                let source_text = match &definition.filter {
                    Some(filter) => format!("{} | where {}", definition.collection.value, filter),
                    None => definition.collection.value.clone(),
                };
                let read = self.execute_as(session, &source_text)?;
                let fields: Vec<String> = read
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect();
                let location = spyd_connect::transport::Location::parse(&definition.location)
                    .map_err(|error| SpydError::InvalidArgument(error.to_string()))?;
                let (bucket, prefix) = match &location {
                    spyd_connect::transport::Location::Object { bucket, key } => {
                        (bucket.clone(), key.clone())
                    }
                    other => {
                        return Err(SpydError::InvalidArgument(format!(
                            "the archive `{}` names `{other}`, which is not an s3:// location",
                            definition.name.value
                        )));
                    }
                };
                let store = self.archive_store(&bucket).ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "an archive needs an object store, and none is configured".to_owned(),
                    )
                })?;
                // The archive records the key range it covers, so a later
                // reader can tell which part of the collection is in it without
                // reading every row. The collection's primary key decides it.
                let key_range = read
                    .rows
                    .iter()
                    .filter_map(|row| row.first())
                    .filter(|value| !matches!(value, Value::Null))
                    .fold(None::<(String, String)>, |range, value| {
                        let text = value.to_string();
                        Some(match range {
                            None => (text.clone(), text),
                            Some((low, high)) => {
                                let low = if text < low { text.clone() } else { low };
                                let high = if text > high { text } else { high };
                                (low, high)
                            }
                        })
                    });
                let manifest = crate::archive::write(
                    store.as_ref(),
                    &prefix,
                    &definition.collection.value,
                    &fields,
                    &read.rows,
                    key_range.as_ref().map(|(low, _)| low.clone()),
                    key_range.as_ref().map(|(_, high)| high.clone()),
                )?;
                // The archive is registered as an external table over itself,
                // so a query is an ordinary query: the planner, the filters and
                // the security checks are the ones every table gets.
                debug_assert_eq!(manifest.rows, read.rows.len() as u64);
                let columns: Vec<(String, spyd_core::types::datum::DataType)> = fields
                    .iter()
                    .zip(&read.columns)
                    .map(|(name, column)| (name.clone(), column.data_type.clone()))
                    .collect();
                self.apply(catalog.register_archive(definition, columns, source)?)?;
                Ok(QueryResult::of_message(format!(
                    "archived {} rows of {} as {}",
                    manifest.rows, definition.collection.value, definition.name.value
                )))
            }
            Bound::DropArchive { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_external_table(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped archive {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "archive {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateTransform(definition) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let Some(mode) = crate::transform::WriteMode::parse(&definition.mode) else {
                    return Err(SpydError::InvalidArgument(format!(
                        "`{}` is not a write mode; a transform writes `upsert` or `replace`",
                        definition.mode
                    )));
                };
                let transform = crate::transform::TransformSchema {
                    schema: String::new(),
                    name: definition.name.value.clone(),
                    source: definition.source.clone(),
                    target: definition.target.value.clone(),
                    key: definition.key.value.clone(),
                    mode,
                    every_micros: definition.every_micros as i64,
                    last_run_micros: 0,
                    last_rows: 0,
                    last_error: None,
                    created_micros: now_micros(),
                };
                match catalog.create_transform(transform, source, definition.name.span)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created transform {}",
                            definition.name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "transform {} exists",
                        definition.name.value
                    ))),
                }
            }
            Bound::RunTransform { name } => {
                let catalog = self.catalog.load_full();
                let transform = catalog
                    .transform(name, session.search_path())
                    .cloned()
                    .ok_or_else(|| {
                        SpydError::InvalidArgument(format!(
                            "the transform `{}` does not exist",
                            name.value
                        ))
                    })?;
                let outcome = crate::transform::run_transform(self, session, &transform)?;
                let _catalog = self.catalog_lock.write();
                if let Some(change) =
                    catalog.mark_transform_run(name, now_micros(), outcome.rows, None, source)?
                {
                    self.apply(change)?;
                }
                Ok(QueryResult::of_message(format!(
                    "transform {} wrote {} rows and removed {}",
                    name.value, outcome.rows, outcome.removed
                )))
            }
            Bound::DropTransform { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_transform(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped transform {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "transform {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::DropDataStream { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_data_stream(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped data stream {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "data stream {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::DropChangeStream { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_change_stream(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped change stream {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "change stream {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateView {
                name,
                source: view_source,
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog.create_view(name, view_source, source)?;
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created view {}",
                    name.value
                )))
            }
            Bound::DropView { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_view(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped view {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "view {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateSequence { name } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog.create_sequence(name, source)?;
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created sequence {}",
                    name.value
                )))
            }
            Bound::DropSequence { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_sequence(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped sequence {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "sequence {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::NextVal { name } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let (change, value) = catalog.next_sequence(name, source)?;
                self.apply(change)?;
                Ok(QueryResult {
                    columns: vec![ResultColumn {
                        name: "nextval".to_owned(),
                        data_type: DataType::U64,
                    }],
                    rows: vec![vec![Value::U64(value)]],
                    affected: 0,
                    message: Some("NEXTVAL".to_owned()),
                })
            }
            Bound::CreateFunction {
                function,
                or_replace,
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog.create_function_full(
                    &function.name,
                    function.parameters.clone(),
                    function.return_type.clone(),
                    function.return_kind.clone(),
                    function.language,
                    &function.source,
                    function.wasm_bytes.clone(),
                    function.wasm_export.clone(),
                    *or_replace,
                    source,
                )?;
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created function {}",
                    function.name.value
                )))
            }
            Bound::DropFunction {
                name,
                parameter_types,
                if_exists,
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_function_overload(
                    name,
                    parameter_types.as_deref(),
                    *if_exists,
                    source,
                )? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped function {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "function {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateAggregate {
                aggregate,
                or_replace,
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog.create_aggregate(
                    &aggregate.name,
                    aggregate.input_type.clone(),
                    aggregate.state_type.clone(),
                    aggregate.return_type.clone(),
                    &aggregate.init_source,
                    &aggregate.step_source,
                    aggregate.combine_source.clone(),
                    aggregate.final_source.clone(),
                    *or_replace,
                    source,
                )?;
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created aggregate {}",
                    aggregate.name.value
                )))
            }
            Bound::DropAggregate { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_aggregate(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped aggregate {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "aggregate {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateProcedure {
                name,
                parameters,
                source: procedure_source,
                columns,
                security,
                or_replace,
                ..
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog.create_procedure(
                    name,
                    parameters.clone(),
                    procedure_source,
                    columns.clone(),
                    session.user(),
                    *security,
                    procedure_definer(session, *security),
                    *or_replace,
                    source,
                )?;
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created procedure {}",
                    name.display()
                )))
            }
            Bound::DropProcedure { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_procedure(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped procedure {}",
                            name.display()
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "procedure {} does not exist",
                        name.display()
                    ))),
                }
            }
            Bound::CreateType { name, fields } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog.create_composite_type(name, fields, source)?;
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created type {}",
                    name.display()
                )))
            }
            Bound::DropType { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_composite_type(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped type {}",
                            name.display()
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "type {} does not exist",
                        name.display()
                    ))),
                }
            }
            Bound::CreateTrigger {
                name,
                collection,
                source: trigger_source,
                event,
                timing,
                level,
                ..
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let tenant = self.required_tenant(session)?;
                let change = catalog.create_trigger(
                    name,
                    collection,
                    *event,
                    *timing,
                    *level,
                    trigger_source,
                    session.user(),
                    tenant,
                    source,
                )?;
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "created trigger {}",
                    name.display()
                )))
            }
            Bound::DropTrigger { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_trigger(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped trigger {}",
                            name.display()
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "trigger {} does not exist",
                        name.display()
                    ))),
                }
            }
            Bound::CreateRole(role) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog
                    .create_role(role, source)?
                    .expect("a new role produces a change");
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "{} role {}",
                    if role.replace { "replaced" } else { "created" },
                    role.name.value
                )))
            }
            Bound::DropRole { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_role(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped role {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "role {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::DropPolicy { name, if_exists } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_policy(name, *if_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped policy {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "policy {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreatePolicy(policy) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog
                    .create_policy(policy, source)?
                    .expect("a new policy produces a change");
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "{} policy {}",
                    if policy.replace {
                        "replaced"
                    } else {
                        "created"
                    },
                    policy.name.value
                )))
            }
            Bound::CreateRulePolicy(policy) => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                let change = catalog
                    .create_rule_policy(policy, source)?
                    .expect("a new rule policy produces a change");
                self.apply(change)?;
                Ok(QueryResult::of_message(format!(
                    "{} policy {}",
                    if policy.replace {
                        "replaced"
                    } else {
                        "created"
                    },
                    policy.name.value
                )))
            }
            Bound::AlterCollection(alter) => self.alter(alter, source),
            _ => self.execute_bound(
                &bound,
                catalog,
                source,
                &values,
                session,
                store,
                cancellation,
                cache_context,
            ),
        }
    }

    fn now() -> i64 {
        now_micros()
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_bound(
        &self,
        bound: &Bound,
        catalog: &Catalog,
        source: &str,
        values: &[Value],
        session: &Session,
        store: &dyn crate::store::Store,
        cancellation: Option<&crate::CancellationToken>,
        cache_context: Option<(u64, u64)>,
    ) -> SpydResult<QueryResult> {
        if cancellation.is_none()
            && matches!(
                bound,
                Bound::Query(plan)
                    if !plan.records_policy_decisions()
                        && !plan.reads_downsampled_collection()
                        // An external table's rows are not versioned by this
                        // database, so a cached answer would survive a change
                        // the engine cannot see.
                        && !plan.reads_external()
            )
            && let Some((snapshot, catalog_generation)) = cache_context
            && let Some(key) =
                self.query_cache_key(session, source, values, snapshot, catalog_generation)
        {
            if let Some(result) = self.query_cache.lock().get(&key) {
                return Ok(result);
            }
            let result = self.execute_bound_at(
                bound,
                catalog,
                source,
                values,
                session,
                store,
                cancellation,
                0,
            )?;
            self.query_cache.lock().insert(key, result.clone());
            return Ok(result);
        }
        let result = self.execute_bound_at(
            bound,
            catalog,
            source,
            values,
            session,
            store,
            cancellation,
            0,
        );
        if let Bound::Query(plan) = bound {
            self.audit_policy_decisions(session, source, plan)?;
        }
        result
    }

    fn audit_policy_decisions(
        &self,
        session: &Session,
        source: &str,
        plan: &Plan,
    ) -> SpydResult<()> {
        for decision in plan.policy_decisions() {
            let matched = decision.take_matched();
            if matched == 0 {
                continue;
            }
            let action = decision.action.name();
            let target = format!(
                "{} {} on {}; {} row(s); {}",
                decision.policy,
                action,
                decision.collection,
                matched,
                source.chars().take(256).collect::<String>()
            );
            self.audit(session, "policy", &target, action, false)?;
        }
        Ok(())
    }

    pub(crate) fn optimize_plan(&self, plan: Plan) -> Plan {
        self.optimize(plan)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn execute_bound_at(
        &self,
        bound: &Bound,
        catalog: &Catalog,
        source: &str,
        values: &[Value],
        session: &Session,
        store: &dyn crate::store::Store,
        cancellation: Option<&crate::CancellationToken>,
        trigger_depth: usize,
    ) -> SpydResult<QueryResult> {
        if self.multi_tenant
            && matches!(
                bound,
                Bound::Query(_)
                    | Bound::Insert(_)
                    | Bound::Update(_)
                    | Bound::Delete(_)
                    | Bound::Merge(_)
                    | Bound::CallProcedure { .. }
                    | Bound::GlobalSearch(_)
                    | Bound::Suggest(_)
                    | Bound::GraphMatch(_)
            )
            && session.tenant().is_none()
        {
            return Err(QueryError::PermissionDenied(
                "multi-tenant mode requires a session with a tenant identifier".to_owned(),
            )
            .into());
        }
        let (query_memory, query_time, max_result_rows) = self.query_limits_of(session);
        let mut budget = Budget::new(query_memory);
        budget.set_cancellation(cancellation.cloned());
        if let Some(time) = query_time {
            budget.set_deadline(Some(Instant::now() + time));
        }
        let connectors = self.connectors();
        let transports = self.transports();
        let s3 = self.s3_config();
        let object_store = self.installed_store();
        let runtime = Runtime {
            engine: store,
            context: Context {
                parameters: values,
                now: Database::now(),
                token_key: self
                    .keyring()
                    .as_ref()
                    .map(|keyring| keyring.tokenization_key()),
                tenant: self.tenant_of(session),
                outer: &[],
                subqueries: None,
            },
            budget: &budget,
            keyring: self.keyring(),
            tenant: self.tenant_of(session),
            tenant_max_bytes: self.tenant_limits(session.tenant()).0,
            tenant_max_rows: self.tenant_limits(session.tenant()).1,
            columnar_zone_maps: self.columnar_zone_maps,
            columnar_vectorized: self.columnar_vectorized,
            policy_audit: true,
            profile: matches!(&bound, Bound::Explain { analyze: true, .. })
                .then(|| Arc::new(Profile::default())),
            parallelism: self.parallelism,
            connectors: Some(&connectors),
            transports: Some(&transports),
            s3: s3.as_ref(),
            object_store: object_store.as_ref(),
            graph_limits: self.graph_limits(),
        };
        let subqueries = crate::subquery::Engine::new(runtime);
        let runtime = subqueries.statement_runtime();
        let capture = self.capture_logical();
        match bound {
            Bound::CreateMaterializedView {
                name,
                source: view_source,
                plan,
                columns,
                incremental,
                refresh_every,
            } => self.create_materialized_view(
                name,
                view_source,
                plan,
                columns,
                incremental.as_ref(),
                *refresh_every,
                source,
                session,
                &runtime,
            ),
            Bound::RefreshMaterializedView { name, plan, full } => {
                self.refresh_materialized_view(name, plan, *full, source, session, &runtime)
            }
            Bound::DropMaterializedView { name, if_exists } => {
                self.drop_materialized_view(name, *if_exists, source)
            }
            Bound::Query(plan) => {
                let plan = self.optimize(plan.clone());
                let plan = crate::subquery::resolve(plan, &runtime)?;
                // Counted here as well as on the streaming path: a statement
                // that is answered in one piece is still a read, and an access
                // policy that only saw streamed statements would demote exactly
                // the collection that is read most.
                self.count_reads(&plan);
                let rows = collect(&plan, &runtime, max_result_rows)?;
                Ok(QueryResult::of_rows(plan.columns(), rows))
            }
            Bound::CallProcedure {
                procedure,
                arguments,
                plan,
                parameters,
                variables,
                repeat,
                for_loop,
                while_loop,
                transaction,
                block,
            } => {
                let call_values: Vec<Value> = arguments
                    .iter()
                    .zip(&procedure.parameters)
                    .map(|(argument, parameter)| {
                        let value = argument.eval(&[], &runtime.context)?;
                        crate::types::coerce(&value, &parameter.data_type).map_err(|error| {
                            SpydError::from(QueryError::TypeError(format!(
                                "the argument for the parameter `{}` of the procedure `{}` is \
                                 not {}: {error}",
                                parameter.name,
                                procedure.display(),
                                parameter.data_type
                            )))
                        })
                    })
                    .collect::<SpydResult<_>>()?;
                if let Some(block) = &block {
                    let definer = if procedure.security == ProcedureSecurity::Definer {
                        Some(crate::security::definer_session(
                            procedure,
                            session.tenant(),
                        )?)
                    } else {
                        None
                    };
                    let body_session = definer.as_ref().unwrap_or(session);
                    return crate::procedure_exec::execute_procedure_block(
                        self,
                        catalog,
                        procedure,
                        parameters,
                        variables,
                        &call_values,
                        block,
                        body_session,
                        &runtime,
                        trigger_depth,
                        max_result_rows,
                    );
                }
                let declared = procedure.parameters.len();
                let mut values_by_name: HashMap<String, Value> = procedure
                    .parameters
                    .iter()
                    .zip(&call_values)
                    .map(|(parameter, value)| (parameter.name.clone(), value.clone()))
                    .collect();
                for (name, _) in variables {
                    values_by_name.insert(name.clone(), Value::Null);
                }
                let loop_name = for_loop
                    .as_ref()
                    .map(|for_loop| for_loop.variable.as_str())
                    .or_else(|| repeat.as_ref().map(|_| "iteration"));
                if let Some(name) = loop_name {
                    values_by_name.insert(name.to_owned(), Value::Null);
                }
                // Named parameters are indexed by first appearance; positional
                // parameters are the declared parameters, the variables, then
                // the loop counter. Variables are evaluated in that order.
                let mut combined = Vec::new();
                if parameters.positional > 0 {
                    combined = call_values.clone();
                    combined.resize(
                        declared + variables.len() + usize::from(loop_name.is_some()),
                        Value::Null,
                    );
                    for (offset, (name, expression)) in variables.iter().enumerate() {
                        runtime.budget.check_deadline()?;
                        let context = Context::new(&combined, runtime.context.now);
                        let value = expression.eval(&[], &context)?;
                        combined[declared + offset] = value.clone();
                        values_by_name.insert(name.clone(), value);
                    }
                } else {
                    for (name, expression) in variables {
                        runtime.budget.check_deadline()?;
                        let named_values = procedure_named_values(parameters, &values_by_name)?;
                        let context = Context::new(&named_values, runtime.context.now);
                        let value = expression.eval(&[], &context)?;
                        values_by_name.insert(name.clone(), value);
                    }
                }
                if let Some(transaction) = &transaction {
                    let body_values = if parameters.positional > 0 {
                        if parameters.positional > combined.len() {
                            return Err(SpydError::Internal(
                                "a procedure body names more parameters than the call supplies"
                                    .to_owned(),
                            ));
                        }
                        combined[..parameters.positional].to_vec()
                    } else {
                        procedure_named_values(parameters, &values_by_name)?
                    };
                    let definer = if procedure.security == ProcedureSecurity::Definer {
                        Some(crate::security::definer_session(
                            procedure,
                            session.tenant(),
                        )?)
                    } else {
                        None
                    };
                    let body_session = definer.as_ref().unwrap_or(session);
                    let mut result = None;
                    for statement in &transaction.statements {
                        runtime.budget.check_deadline()?;
                        let statement_result = match statement {
                            crate::analyzer::ProcedureTransactionStatement::Query(plan) => {
                                let bound = Bound::Query(plan.as_ref().clone());
                                self.execute_bound_at(
                                    &bound,
                                    catalog,
                                    &procedure.source,
                                    &body_values,
                                    body_session,
                                    store,
                                    cancellation,
                                    trigger_depth,
                                )?
                            }
                            crate::analyzer::ProcedureTransactionStatement::Write(bound) => self
                                .execute_bound_at(
                                    bound,
                                    catalog,
                                    &procedure.source,
                                    &body_values,
                                    body_session,
                                    store,
                                    cancellation,
                                    trigger_depth,
                                )?,
                        };
                        result = Some(statement_result);
                    }
                    return Ok(result.unwrap_or_else(|| QueryResult {
                        columns: Vec::new(),
                        rows: Vec::new(),
                        affected: 0,
                        message: None,
                    }));
                }
                // The count and the variables are evaluated once; a repeat
                // runs the body once per 1-based iteration and concatenates
                // its rows.
                let count = if let Some(count) = repeat {
                    runtime.budget.check_deadline()?;
                    let count_value = if parameters.positional > 0 {
                        let context = Context::new(&combined, runtime.context.now);
                        count.eval(&[], &context)?
                    } else {
                        let named_values = procedure_named_values(parameters, &values_by_name)?;
                        let context = Context::new(&named_values, runtime.context.now);
                        count.eval(&[], &context)?
                    };
                    Some(procedure_loop_count(&count_value)?)
                } else {
                    None
                };
                let optimized = self.optimize(plan.clone());
                if parameters.positional > 0 {
                    if let Some(while_loop) = &while_loop {
                        let mut rows = Vec::new();
                        let mut iterations = 0u64;
                        loop {
                            runtime.budget.check_deadline()?;
                            if parameters.positional > combined.len() {
                                return Err(SpydError::Internal(
                                    "a procedure body names more parameters than the call supplies"
                                        .to_owned(),
                                ));
                            }
                            let condition_values = combined[..parameters.positional].to_vec();
                            let context = Context::new(&condition_values, runtime.context.now);
                            let condition = while_loop.condition.eval(&[], &context)?;
                            if !procedure_while_condition(&condition)? {
                                break;
                            }
                            if iterations >= MAX_PROCEDURE_LOOP_ITERATIONS {
                                return Err(QueryError::ResourceBudgetExceeded(format!(
                                    "a while runs at most {MAX_PROCEDURE_LOOP_ITERATIONS} \
                                     iterations"
                                ))
                                .into());
                            }
                            for assignment in &while_loop.assignments {
                                if assignment.position >= combined.len() {
                                    return Err(SpydError::Internal(
                                        "a while assignment targets a missing variable".to_owned(),
                                    ));
                                }
                                let values = combined[..parameters.positional].to_vec();
                                let context = Context::new(&values, runtime.context.now);
                                let value = assignment.expression.eval(&[], &context)?;
                                combined[assignment.position] =
                                    crate::types::coerce(&value, &assignment.data_type)?;
                            }
                            if parameters.positional > combined.len() {
                                return Err(SpydError::Internal(
                                    "a procedure body names more parameters than the call supplies"
                                        .to_owned(),
                                ));
                            }
                            let body_values = combined[..parameters.positional].to_vec();
                            let body_runtime = runtime.with_parameters(&body_values);
                            let plan = crate::subquery::resolve(optimized.clone(), &body_runtime)?;
                            let remaining = max_result_rows.saturating_sub(rows.len());
                            let batch = collect(&plan, &body_runtime, remaining)?;
                            rows.extend(batch);
                            iterations += 1;
                        }
                        Ok(QueryResult::of_rows(optimized.columns(), rows))
                    } else if let Some(for_loop) = &for_loop {
                        if parameters.positional > combined.len() {
                            return Err(SpydError::Internal(
                                "a procedure body names more parameters than the call supplies"
                                    .to_owned(),
                            ));
                        }
                        let source_values = combined[..parameters.positional].to_vec();
                        let source_runtime = runtime.with_parameters(&source_values);
                        let source_plan = crate::subquery::resolve(
                            self.optimize(for_loop.source.clone()),
                            &source_runtime,
                        )?;
                        let source_rows = collect(
                            &source_plan,
                            &source_runtime,
                            MAX_PROCEDURE_LOOP_ITERATIONS as usize,
                        )?;
                        let slot = declared + variables.len();
                        let mut rows = Vec::new();
                        for source_row in source_rows {
                            runtime.budget.check_deadline()?;
                            if source_row.len() != 1 {
                                return Err(SpydError::Internal(
                                    "a for loop source returned a row that is not one column"
                                        .to_owned(),
                                ));
                            }
                            combined[slot] = source_row[0].clone();
                            if parameters.positional > combined.len() {
                                return Err(SpydError::Internal(
                                    "a procedure body names more parameters than the call supplies"
                                        .to_owned(),
                                ));
                            }
                            let body_values = combined[..parameters.positional].to_vec();
                            let row_runtime = runtime.with_parameters(&body_values);
                            let plan = crate::subquery::resolve(optimized.clone(), &row_runtime)?;
                            let remaining = max_result_rows.saturating_sub(rows.len());
                            let batch = collect(&plan, &row_runtime, remaining)?;
                            rows.extend(batch);
                        }
                        Ok(QueryResult::of_rows(optimized.columns(), rows))
                    } else if let Some(count) = count {
                        let slot = declared + variables.len();
                        let mut rows = Vec::new();
                        for iteration in 1..=count {
                            runtime.budget.check_deadline()?;
                            combined[slot] = Value::U64(iteration);
                            if parameters.positional > combined.len() {
                                return Err(SpydError::Internal(
                                    "a procedure body names more parameters than the call supplies"
                                        .to_owned(),
                                ));
                            }
                            let body_values = combined[..parameters.positional].to_vec();
                            let iteration_runtime = runtime.with_parameters(&body_values);
                            let plan =
                                crate::subquery::resolve(optimized.clone(), &iteration_runtime)?;
                            let remaining = max_result_rows.saturating_sub(rows.len());
                            let batch = collect(&plan, &iteration_runtime, remaining)?;
                            rows.extend(batch);
                        }
                        Ok(QueryResult::of_rows(optimized.columns(), rows))
                    } else {
                        if parameters.positional > combined.len() {
                            return Err(SpydError::Internal(
                                "a procedure body names more parameters than the call supplies"
                                    .to_owned(),
                            ));
                        }
                        let body_values = combined[..parameters.positional].to_vec();
                        let runtime = runtime.with_parameters(&body_values);
                        let plan = crate::subquery::resolve(optimized, &runtime)?;
                        let rows = collect(&plan, &runtime, max_result_rows)?;
                        Ok(QueryResult::of_rows(plan.columns(), rows))
                    }
                } else if let Some(while_loop) = &while_loop {
                    let mut rows = Vec::new();
                    let mut iterations = 0u64;
                    loop {
                        runtime.budget.check_deadline()?;
                        let condition_values = procedure_named_values(parameters, &values_by_name)?;
                        let context = Context::new(&condition_values, runtime.context.now);
                        let condition = while_loop.condition.eval(&[], &context)?;
                        if !procedure_while_condition(&condition)? {
                            break;
                        }
                        if iterations >= MAX_PROCEDURE_LOOP_ITERATIONS {
                            return Err(QueryError::ResourceBudgetExceeded(format!(
                                "a while runs at most {MAX_PROCEDURE_LOOP_ITERATIONS} iterations"
                            ))
                            .into());
                        }
                        for assignment in &while_loop.assignments {
                            let values = procedure_named_values(parameters, &values_by_name)?;
                            let context = Context::new(&values, runtime.context.now);
                            let value = assignment.expression.eval(&[], &context)?;
                            values_by_name.insert(
                                assignment.variable.clone(),
                                crate::types::coerce(&value, &assignment.data_type)?,
                            );
                        }
                        let body_values = procedure_named_values(parameters, &values_by_name)?;
                        let body_runtime = runtime.with_parameters(&body_values);
                        let plan = crate::subquery::resolve(optimized.clone(), &body_runtime)?;
                        let remaining = max_result_rows.saturating_sub(rows.len());
                        let batch = collect(&plan, &body_runtime, remaining)?;
                        rows.extend(batch);
                        iterations += 1;
                    }
                    Ok(QueryResult::of_rows(optimized.columns(), rows))
                } else if let Some(for_loop) = &for_loop {
                    let source_values = procedure_named_values(parameters, &values_by_name)?;
                    let source_runtime = runtime.with_parameters(&source_values);
                    let source_plan = crate::subquery::resolve(
                        self.optimize(for_loop.source.clone()),
                        &source_runtime,
                    )?;
                    let source_rows = collect(
                        &source_plan,
                        &source_runtime,
                        MAX_PROCEDURE_LOOP_ITERATIONS as usize,
                    )?;
                    let mut rows = Vec::new();
                    for source_row in source_rows {
                        runtime.budget.check_deadline()?;
                        if source_row.len() != 1 {
                            return Err(SpydError::Internal(
                                "a for loop source returned a row that is not one column"
                                    .to_owned(),
                            ));
                        }
                        values_by_name.insert(for_loop.variable.clone(), source_row[0].clone());
                        let body_values = procedure_named_values(parameters, &values_by_name)?;
                        let row_runtime = runtime.with_parameters(&body_values);
                        let plan = crate::subquery::resolve(optimized.clone(), &row_runtime)?;
                        let remaining = max_result_rows.saturating_sub(rows.len());
                        let batch = collect(&plan, &row_runtime, remaining)?;
                        rows.extend(batch);
                    }
                    Ok(QueryResult::of_rows(optimized.columns(), rows))
                } else if let Some(count) = count {
                    let mut rows = Vec::new();
                    for iteration in 1..=count {
                        runtime.budget.check_deadline()?;
                        values_by_name.insert("iteration".to_owned(), Value::U64(iteration));
                        let body_values = procedure_named_values(parameters, &values_by_name)?;
                        let iteration_runtime = runtime.with_parameters(&body_values);
                        let plan = crate::subquery::resolve(optimized.clone(), &iteration_runtime)?;
                        let remaining = max_result_rows.saturating_sub(rows.len());
                        let batch = collect(&plan, &iteration_runtime, remaining)?;
                        rows.extend(batch);
                    }
                    Ok(QueryResult::of_rows(optimized.columns(), rows))
                } else {
                    let body_values = procedure_named_values(parameters, &values_by_name)?;
                    let runtime = runtime.with_parameters(&body_values);
                    let plan = crate::subquery::resolve(optimized, &runtime)?;
                    let rows = collect(&plan, &runtime, max_result_rows)?;
                    Ok(QueryResult::of_rows(plan.columns(), rows))
                }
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
                // The numbers the path was chosen with, so a decision can be
                // read rather than guessed at. A collection with no segment
                // statistics contributes no line, which is itself the answer
                // to "why did this scan?" — there was nothing to decide with.
                if let Some(statistics) = self.statistics_for(&plan, runtime.tenant) {
                    lines.extend(crate::cost::explain_estimates(&plan, &statistics));
                }
                if *analyze {
                    let started = Instant::now();
                    let rows = collect(&plan, &runtime, max_result_rows)?;
                    lines.push(format!(
                        "returned {} rows in {:.3} ms",
                        rows.len(),
                        started.elapsed().as_secs_f64() * 1_000.0
                    ));
                    if let Some(profile) = runtime.profile.as_ref() {
                        lines.extend(profile.lines());
                    }
                }
                let column = Column {
                    name: "plan".to_owned(),
                    qualifier: None,
                    encrypted: false,
                    collation: crate::collation::Collation::Binary,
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
                self.fire_statement_triggers(
                    &insert.collection,
                    TriggerEvent::Insert,
                    TriggerTiming::Before,
                    catalog,
                    session,
                    &runtime,
                    store,
                    trigger_depth,
                    cancellation,
                )?;
                let mut before_rows = |bindings: &mut [Row]| -> SpydResult<()> {
                    self.fire_row_triggers(
                        &insert.collection,
                        TriggerEvent::Insert,
                        TriggerTiming::Before,
                        catalog,
                        session,
                        &runtime,
                        store,
                        bindings,
                        trigger_depth,
                        cancellation,
                    )
                };
                let before: Option<&mut BeforeRows<'_>> = if self.has_before_row_triggers(
                    catalog,
                    &insert.collection,
                    TriggerEvent::Insert,
                    &runtime,
                ) {
                    Some(&mut before_rows)
                } else {
                    None
                };
                let (result, mut written) = self.write_exec(
                    collection,
                    catalog,
                    &runtime,
                    session,
                    store,
                    before,
                    |writer| writer.insert(&insert),
                )?;
                let inserted = written.inserted.clone();
                self.fire_after_triggers(
                    &insert.collection,
                    TriggerEvent::Insert,
                    catalog,
                    session,
                    &runtime,
                    store,
                    &mut written.inserted,
                    trigger_depth,
                    cancellation,
                )?;
                if let Some(log) = await_capture(&capture)? {
                    self.record_changes(
                        &log,
                        &insert.collection,
                        &runtime,
                        session,
                        &inserted,
                        &[],
                        &[],
                    )?;
                }
                Ok(result)
            }
            Bound::Update(update) => {
                let mut update = update.clone();
                crate::subquery::resolve_update(&mut update, &runtime)?;
                let collection = update.collection.id;
                self.fire_statement_triggers(
                    &update.collection,
                    TriggerEvent::Update,
                    TriggerTiming::Before,
                    catalog,
                    session,
                    &runtime,
                    store,
                    trigger_depth,
                    cancellation,
                )?;
                let mut before_rows = |bindings: &mut [Row]| -> SpydResult<()> {
                    self.fire_row_triggers(
                        &update.collection,
                        TriggerEvent::Update,
                        TriggerTiming::Before,
                        catalog,
                        session,
                        &runtime,
                        store,
                        bindings,
                        trigger_depth,
                        cancellation,
                    )
                };
                let before: Option<&mut BeforeRows<'_>> = if self.has_before_row_triggers(
                    catalog,
                    &update.collection,
                    TriggerEvent::Update,
                    &runtime,
                ) {
                    Some(&mut before_rows)
                } else {
                    None
                };
                let (result, written) = self.write_exec(
                    collection,
                    catalog,
                    &runtime,
                    session,
                    store,
                    before,
                    |writer| writer.update(&update),
                )?;
                let changed = written.updated.clone();
                let mut bindings: Vec<Row> = written
                    .updated
                    .iter()
                    .map(|(old, new)| old.iter().chain(new.iter()).cloned().collect())
                    .collect();
                self.fire_after_triggers(
                    &update.collection,
                    TriggerEvent::Update,
                    catalog,
                    session,
                    &runtime,
                    store,
                    &mut bindings,
                    trigger_depth,
                    cancellation,
                )?;
                if let Some(log) = await_capture(&capture)? {
                    self.record_changes(
                        &log,
                        &update.collection,
                        &runtime,
                        session,
                        &[],
                        &changed,
                        &[],
                    )?;
                }
                Ok(result)
            }
            Bound::Delete(delete) => {
                let mut delete = delete.clone();
                crate::subquery::resolve_delete(&mut delete, &runtime)?;
                let collection = delete.collection.id;
                self.fire_statement_triggers(
                    &delete.collection,
                    TriggerEvent::Delete,
                    TriggerTiming::Before,
                    catalog,
                    session,
                    &runtime,
                    store,
                    trigger_depth,
                    cancellation,
                )?;
                let mut before_rows = |bindings: &mut [Row]| -> SpydResult<()> {
                    self.fire_row_triggers(
                        &delete.collection,
                        TriggerEvent::Delete,
                        TriggerTiming::Before,
                        catalog,
                        session,
                        &runtime,
                        store,
                        bindings,
                        trigger_depth,
                        cancellation,
                    )
                };
                let before: Option<&mut BeforeRows<'_>> = if self.has_before_row_triggers(
                    catalog,
                    &delete.collection,
                    TriggerEvent::Delete,
                    &runtime,
                ) {
                    Some(&mut before_rows)
                } else {
                    None
                };
                let (result, mut written) = self.write_exec(
                    collection,
                    catalog,
                    &runtime,
                    session,
                    store,
                    before,
                    |writer| writer.delete(&delete),
                )?;
                let removed = written.deleted.clone();
                self.fire_after_triggers(
                    &delete.collection,
                    TriggerEvent::Delete,
                    catalog,
                    session,
                    &runtime,
                    store,
                    &mut written.deleted,
                    trigger_depth,
                    cancellation,
                )?;
                if let Some(log) = await_capture(&capture)? {
                    self.record_changes(
                        &log,
                        &delete.collection,
                        &runtime,
                        session,
                        &[],
                        &[],
                        &removed,
                    )?;
                }
                Ok(result)
            }
            Bound::Merge(merge) => {
                let mut merge = merge.clone();
                crate::subquery::resolve_merge(&mut merge, &runtime)?;
                let collection = merge.collection.id;
                let (result, written) = self.write_exec(
                    collection,
                    catalog,
                    &runtime,
                    session,
                    store,
                    None,
                    |writer| writer.merge(&merge),
                )?;
                if let Some(log) = await_capture(&capture)? {
                    self.record_changes(
                        &log,
                        &merge.collection,
                        &runtime,
                        session,
                        &written.inserted,
                        &written.updated,
                        &written.deleted,
                    )?;
                }
                Ok(result)
            }
            Bound::System(report) => self.report(report, catalog, session),
            Bound::GlobalSearch(search) => self.execute_global_search(
                search,
                catalog,
                session,
                source,
                &runtime,
                max_result_rows,
            ),
            Bound::Suggest(suggest) => {
                self.execute_suggest(suggest, catalog, session, source, &runtime)
            }
            Bound::GraphMatch(m) => {
                crate::graph_match::execute_graph_match(m, &runtime, max_result_rows)
            }
            Bound::CreateCollection(_)
            | Bound::DropCollection { .. }
            | Bound::TruncateCollection { .. }
            | Bound::Maintain
            | Bound::CreateIndex { .. }
            | Bound::ReindexIndex { .. }
            | Bound::ReindexCollection { .. }
            | Bound::DropIndex { .. }
            | Bound::AlterCollection(_)
            | Bound::CreateRole(_)
            | Bound::DropRole { .. }
            | Bound::DropPolicy { .. }
            | Bound::CreatePolicy(_)
            | Bound::CreateRulePolicy(_)
            | Bound::CreateSchema { .. }
            | Bound::DropSchema { .. }
            | Bound::CreateView { .. }
            | Bound::CreateExternalTable(_)
            | Bound::DropExternalTable { .. }
            | Bound::CreateDataStream(_)
            | Bound::DropDataStream { .. }
            | Bound::CreateTransform(_)
            | Bound::RunTransform { .. }
            | Bound::DropTransform { .. }
            | Bound::CreateArchive(_)
            | Bound::DropArchive { .. }
            | Bound::CreatePipeline(_)
            | Bound::RunPipeline { .. }
            | Bound::DropPipeline { .. }
            | Bound::CreateStreamJob(_)
            | Bound::RunStreamJob { .. }
            | Bound::DropStreamJob { .. }
            | Bound::CreateChangeStream(_)
            | Bound::ReadChangeStream { .. }
            | Bound::AckChangeStream { .. }
            | Bound::DropChangeStream { .. }
            | Bound::DropView { .. }
            | Bound::CreateFunction { .. }
            | Bound::DropFunction { .. }
            | Bound::CreateAggregate { .. }
            | Bound::DropAggregate { .. }
            | Bound::CreateProcedure { .. }
            | Bound::DropProcedure { .. }
            | Bound::CreateType { .. }
            | Bound::DropType { .. }
            | Bound::CreateTrigger { .. }
            | Bound::DropTrigger { .. }
            | Bound::CreateSequence { .. }
            | Bound::DropSequence { .. }
            | Bound::NextVal { .. } => Err(SpydError::Internal(
                "a change of the catalog reached the executor".to_owned(),
            )),
        }
    }

    /// Whether `collection` has any row-level `before` trigger for `event` in
    /// the runtime's tenant.
    fn has_before_row_triggers(
        &self,
        catalog: &Catalog,
        collection: &CollectionSchema,
        event: TriggerEvent,
        runtime: &Runtime<'_>,
    ) -> bool {
        catalog
            .triggers_for(collection, event, TriggerTiming::Before, runtime.tenant)
            .into_iter()
            .any(|trigger| trigger.level == TriggerLevel::Row)
    }

    /// Fire the `after` triggers of `collection` for `event`, after its rows
    /// are visible in `store`: once per changed row, then once per statement.
    #[allow(clippy::too_many_arguments)]
    fn fire_after_triggers(
        &self,
        collection: &CollectionSchema,
        event: TriggerEvent,
        catalog: &Catalog,
        session: &Session,
        runtime: &Runtime<'_>,
        store: &dyn crate::store::Store,
        bindings: &mut [Row],
        trigger_depth: usize,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<()> {
        self.fire_row_triggers(
            collection,
            event,
            TriggerTiming::After,
            catalog,
            session,
            runtime,
            store,
            bindings,
            trigger_depth,
            cancellation,
        )?;
        self.fire_statement_triggers(
            collection,
            event,
            TriggerTiming::After,
            catalog,
            session,
            runtime,
            store,
            trigger_depth,
            cancellation,
        )
    }

    /// Fire the row-level triggers of `collection` for `event` and `timing`
    /// once per row of `bindings`, in trigger-name order.
    ///
    /// A row-level before trigger may be a write pipeline or `new | set`,
    /// which changes the pending part of its binding for the triggers that
    /// follow and for the write. The trigger bodies run against the same
    /// store as the statement: an autocommit write uses one overlay and a
    /// transaction uses its overlay, so a failure here discards the statement
    /// and every trigger write together. The body is analyzed under the
    /// calling session and tenant, and the trigger is selected by the tenant
    /// that created it.
    #[allow(clippy::too_many_arguments)]
    fn fire_row_triggers(
        &self,
        collection: &CollectionSchema,
        event: TriggerEvent,
        timing: TriggerTiming,
        catalog: &Catalog,
        session: &Session,
        runtime: &Runtime<'_>,
        store: &dyn crate::store::Store,
        bindings: &mut [Row],
        trigger_depth: usize,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<()> {
        let triggers: Vec<_> = catalog
            .triggers_for(collection, event, timing, runtime.tenant)
            .into_iter()
            .filter(|trigger| trigger.level == TriggerLevel::Row)
            .collect();
        if triggers.is_empty() || bindings.is_empty() {
            return Ok(());
        }
        if trigger_depth >= MAX_TRIGGER_DEPTH {
            return Err(QueryError::TypeError(format!(
                "trigger recursion exceeded the depth limit of {MAX_TRIGGER_DEPTH}"
            ))
            .into());
        }
        let mut bodies = Vec::with_capacity(triggers.len());
        for trigger in triggers {
            let body = analyze_trigger_body(
                catalog,
                &trigger.source,
                Some(session),
                runtime.tenant,
                TriggerScope::Row { event, collection },
            )?;
            security::authorize_trigger_body(catalog, session, &body)?;
            bodies.push((trigger, body));
        }
        let width = collection.live_fields().count();
        for row in bindings.iter_mut() {
            for (trigger, body) in &bodies {
                match body {
                    TriggerBody::Write(body) => {
                        self.execute_bound_at(
                            body,
                            catalog,
                            &trigger.source,
                            row.as_slice(),
                            session,
                            store,
                            cancellation,
                            trigger_depth + 1,
                        )?;
                    }
                    TriggerBody::Set { assignments } => {
                        if timing != TriggerTiming::Before || event == TriggerEvent::Delete {
                            return Err(QueryError::TypeError(
                                "a trigger body that changes `new` is only valid in a \
                                 `before insert` or `before update` row trigger"
                                    .to_owned(),
                            )
                            .into());
                        }
                        let new_offset = match event {
                            TriggerEvent::Insert => 0,
                            TriggerEvent::Update => width,
                            TriggerEvent::Delete => unreachable!("the delete case returned"),
                        };
                        if row.len() != new_offset + width {
                            return Err(SpydError::Internal(
                                "a trigger row has the wrong width".to_owned(),
                            ));
                        }
                        let current_new = row[new_offset..new_offset + width].to_vec();
                        let next = {
                            let context = Context::new(row.as_slice(), runtime.context.now);
                            let mut next = current_new.clone();
                            for (position, expression) in assignments {
                                next[*position] = expression.eval(&current_new, &context)?;
                            }
                            next
                        };
                        row[new_offset..new_offset + width].clone_from_slice(&next);
                    }
                }
            }
        }
        Ok(())
    }

    /// Fire the statement-level triggers of `collection` for `event` and
    /// `timing` once.
    #[allow(clippy::too_many_arguments)]
    fn fire_statement_triggers(
        &self,
        collection: &CollectionSchema,
        event: TriggerEvent,
        timing: TriggerTiming,
        catalog: &Catalog,
        session: &Session,
        runtime: &Runtime<'_>,
        store: &dyn crate::store::Store,
        trigger_depth: usize,
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<()> {
        let triggers: Vec<_> = catalog
            .triggers_for(collection, event, timing, runtime.tenant)
            .into_iter()
            .filter(|trigger| trigger.level == TriggerLevel::Statement)
            .collect();
        if triggers.is_empty() {
            return Ok(());
        }
        if trigger_depth >= MAX_TRIGGER_DEPTH {
            return Err(QueryError::TypeError(format!(
                "trigger recursion exceeded the depth limit of {MAX_TRIGGER_DEPTH}"
            ))
            .into());
        }
        for trigger in triggers {
            let body = analyze_trigger_body(
                catalog,
                &trigger.source,
                Some(session),
                runtime.tenant,
                TriggerScope::Statement,
            )?;
            security::authorize_trigger_body(catalog, session, &body)?;
            let TriggerBody::Write(body) = body else {
                return Err(QueryError::TypeError(
                    "a statement-level trigger body cannot change `new`".to_owned(),
                )
                .into());
            };
            self.execute_bound_at(
                &body,
                catalog,
                &trigger.source,
                &[],
                session,
                store,
                cancellation,
                trigger_depth + 1,
            )?;
        }
        Ok(())
    }

    /// Create a materialized view and store the rows of its first build.
    ///
    /// The identifier of the build is allocated first, the rows are written
    /// under it, and only then is the catalog change that names the view
    /// committed. A failure after the identifier is allocated frees its rows,
    /// because no catalog names them.
    #[allow(clippy::too_many_arguments)]
    fn create_materialized_view(
        &self,
        name: &Name,
        view_source: &str,
        plan: &Plan,
        columns: &[StoredColumn],
        incremental: Option<&crate::catalog::IncrementalSource>,
        refresh_every: Option<i64>,
        source: &str,
        session: &Session,
        runtime: &Runtime<'_>,
    ) -> SpydResult<QueryResult> {
        let tenant = self.required_tenant(session)?;
        let _catalog = self.catalog_lock.write();
        let catalog = self.catalog.load_full();
        let (change, storage) = catalog.create_materialized_view(
            name,
            view_source,
            columns.to_vec(),
            tenant,
            incremental.cloned(),
            refresh_every,
            now_micros(),
            source,
        )?;
        let built = {
            let view = change
                .catalog
                .view(name)
                .expect("the view was created in the change");
            let build = view
                .build(tenant)
                .expect("the first build was created with the view");
            let builder = MaterializedBuilder::new(
                runtime,
                &change.catalog,
                session,
                view,
                build,
                self.limits.max_write_rows,
                self.access_paths,
            );
            match incremental {
                Some(incremental) => {
                    let Some(scan) = crate::materialized::append_shape(plan) else {
                        return Err(SpydError::Internal(
                            "an incremental source has no append shape".to_owned(),
                        ));
                    };
                    let Some(position) = scan
                        .field_ids
                        .iter()
                        .position(|id| *id == incremental.field_id)
                    else {
                        return Err(SpydError::Internal(
                            "an incremental source does not read its watermark field".to_owned(),
                        ));
                    };
                    builder.build_incremental(plan.clone(), position, &incremental.data_type)
                }
                None => builder.build(plan.clone()).map(|rows| (rows, None)),
            }
        };
        let result = match built {
            Ok((rows, watermark)) => {
                let change = if let Some(incremental) = incremental {
                    let view = VersionedStore::latest(&self.engine, &self.clock);
                    let counters = WriteCounters::read(&view, tenant, incremental.collection)?;
                    change.catalog.finish_build(
                        name,
                        tenant,
                        Some(AppendState {
                            rows,
                            watermark,
                            appends: counters.appends,
                            mutations: counters.mutations,
                        }),
                        Some(incremental.clone()),
                        source,
                    )?
                } else {
                    change
                };
                self.apply(change).map(|()| {
                    QueryResult::of_message(format!("created materialized view {}", name.display()))
                })
            }
            Err(error) => Err(error),
        };
        if result.is_err() {
            self.reclaim_orphan_build(tenant, storage);
        }
        result
    }

    /// Try to take only the rows that an incremental view's source added.
    ///
    /// `None` means the proof failed and the caller must rebuild the view
    /// whole. The proof is deliberately conservative: any source mutation,
    /// any lost append, a different collection, or a filtered result whose
    /// count does not match the source counter falls back to a full build.
    #[allow(clippy::too_many_arguments)]
    fn try_incremental_refresh(
        &self,
        name: &Name,
        plan: &Plan,
        full: bool,
        source: &str,
        session: &Session,
        runtime: &Runtime<'_>,
        catalog: &Catalog,
        tenant: Option<u64>,
    ) -> SpydResult<Option<QueryResult>> {
        if full {
            return Ok(None);
        }
        let Some(view) = catalog.view(name) else {
            return Ok(None);
        };
        let Some(storage) = view.storage.as_ref() else {
            return Ok(None);
        };
        let Some(incremental) = storage.incremental.as_ref() else {
            return Ok(None);
        };
        let Some(build) = view.build(tenant) else {
            return Ok(None);
        };
        let Some(append) = build.append.as_ref() else {
            return Ok(None);
        };
        let Some(scan) = crate::materialized::append_shape(plan) else {
            return Ok(None);
        };
        if scan.collection.id != incremental.collection {
            return Ok(None);
        }
        let Some(position) = scan
            .field_ids
            .iter()
            .position(|id| *id == incremental.field_id)
        else {
            return Ok(None);
        };
        let store_view = VersionedStore::latest(&self.engine, &self.clock);
        let counters = WriteCounters::read(&store_view, tenant, incremental.collection)?;
        if counters.mutations != append.mutations || counters.appends < append.appends {
            return Ok(None);
        }
        if counters.appends == append.appends {
            let change = catalog.finish_build(
                name,
                tenant,
                Some(append.clone()),
                Some(incremental.clone()),
                source,
            )?;
            self.apply(change)?;
            return Ok(Some(QueryResult::of_message(format!(
                "refreshed materialized view {}",
                name.display()
            ))));
        }
        let builder = MaterializedBuilder::new(
            runtime,
            catalog,
            session,
            view,
            build,
            self.limits.max_write_rows,
            self.access_paths,
        );
        let (rows, watermark) = builder.rows_incremental(
            plan.clone(),
            position,
            append.watermark.as_ref(),
            &incremental.data_type,
        )?;
        if rows.len() as u64 != counters.appends.saturating_sub(append.appends) {
            return Ok(None);
        }
        let tail = crate::materialized::tail_of(
            &self.engine,
            tenant,
            build.storage,
            append.rows,
            self.limits.max_write_rows,
        )?;
        if !tail.is_empty() {
            let deletes: Vec<spyd_storage::BatchOperation> = tail
                .into_iter()
                .map(|key| spyd_storage::BatchOperation::Delete { key })
                .collect();
            self.engine.write_batch(&deletes)?;
        }
        let end = builder.append(rows, append.rows)?;
        let state = AppendState {
            rows: end,
            watermark: watermark.or_else(|| append.watermark.clone()),
            appends: counters.appends,
            mutations: counters.mutations,
        };
        let change =
            catalog.finish_build(name, tenant, Some(state), Some(incremental.clone()), source)?;
        self.apply(change)?;
        Ok(Some(QueryResult::of_message(format!(
            "refreshed materialized view {}",
            name.display()
        ))))
    }

    /// Rebuild the rows of a materialized view into a new build and swap it in.
    ///
    /// The new build is written before the catalog names it, so a failure
    /// leaves the old build in place. Once the swap is committed, the builds
    /// that it replaced are reclaimed; a build whose rows cannot be freed
    /// stays in the stale list and is tried again by the next refresh or open.
    fn refresh_materialized_view(
        &self,
        name: &Name,
        plan: &Plan,
        full: bool,
        source: &str,
        session: &Session,
        runtime: &Runtime<'_>,
    ) -> SpydResult<QueryResult> {
        let tenant = self.required_tenant(session)?;
        let _catalog = self.catalog_lock.write();
        let catalog = self.catalog.load_full();
        if let Some(result) = self
            .try_incremental_refresh(name, plan, full, source, session, runtime, &catalog, tenant)?
        {
            return Ok(result);
        }
        let (change, storage, stale) =
            catalog.refresh_materialized_view(name, tenant, now_micros(), source)?;
        let incremental = change
            .catalog
            .view(name)
            .and_then(|view| view.storage.as_ref())
            .and_then(|storage| storage.incremental.clone());
        let built = {
            let view = change
                .catalog
                .view(name)
                .expect("the view was refreshed in the change");
            let build = view
                .build(tenant)
                .expect("the refreshed build was created with the view");
            let builder = MaterializedBuilder::new(
                runtime,
                &change.catalog,
                session,
                view,
                build,
                self.limits.max_write_rows,
                self.access_paths,
            );
            match incremental.as_ref() {
                Some(incremental) => {
                    let Some(scan) = crate::materialized::append_shape(plan) else {
                        return Err(SpydError::Internal(
                            "an incremental source has no append shape".to_owned(),
                        ));
                    };
                    let Some(position) = scan
                        .field_ids
                        .iter()
                        .position(|id| *id == incremental.field_id)
                    else {
                        return Err(SpydError::Internal(
                            "an incremental source does not read its watermark field".to_owned(),
                        ));
                    };
                    builder.build_incremental(plan.clone(), position, &incremental.data_type)
                }
                None => builder.build(plan.clone()).map(|rows| (rows, None)),
            }
        };
        let (rows, watermark) = match built {
            Ok(built) => built,
            Err(error) => {
                self.reclaim_orphan_build(tenant, storage);
                return Err(error);
            }
        };
        let change = if let Some(incremental) = incremental {
            let view = VersionedStore::latest(&self.engine, &self.clock);
            let counters = WriteCounters::read(&view, tenant, incremental.collection)?;
            change.catalog.finish_build(
                name,
                tenant,
                Some(AppendState {
                    rows,
                    watermark,
                    appends: counters.appends,
                    mutations: counters.mutations,
                }),
                Some(incremental),
                source,
            )?
        } else {
            change
        };
        if let Err(error) = self.apply(change) {
            self.reclaim_orphan_build(tenant, storage);
            return Err(error);
        }
        let builds: Vec<(Option<u64>, u32)> =
            stale.iter().map(|&storage| (tenant, storage)).collect();
        let done = self.reclaim_materialized_builds(&builds);
        if !done.is_empty() {
            let done: Vec<u32> = done.into_iter().map(|(_, storage)| storage).collect();
            let current = self.catalog.load_full();
            match current.finish_materialized_reclaim(name, tenant, &done, source) {
                Ok(Some(change)) => {
                    if let Err(error) = self.apply(change) {
                        log::error!(
                            "the stale builds of the materialized view {} were reclaimed but \
                             remain listed: {error}",
                            name.display()
                        );
                    }
                }
                Ok(None) => {}
                Err(error) => log::error!(
                    "the stale builds of the materialized view {} could not be forgotten: {error}",
                    name.display()
                ),
            }
        }
        Ok(QueryResult::of_message(format!(
            "refreshed materialized view {}",
            name.display()
        )))
    }

    /// Drop a materialized view and free the rows of every build of it.
    fn drop_materialized_view(
        &self,
        name: &Name,
        if_exists: bool,
        source: &str,
    ) -> SpydResult<QueryResult> {
        let _catalog = self.catalog_lock.write();
        let catalog = self.catalog.load_full();
        let Some((change, builds)) = catalog.drop_materialized_view(name, if_exists, source)?
        else {
            return Ok(QueryResult::of_message(format!(
                "materialized view {} does not exist",
                name.value
            )));
        };
        self.apply(change)?;
        let done = self.reclaim_materialized_builds(&builds);
        if !done.is_empty() {
            let current = self.catalog.load_full();
            match current.clear_retired_builds(&done) {
                Ok(Some(change)) => {
                    if let Err(error) = self.apply(change) {
                        log::error!(
                            "the builds of the dropped materialized view {} were reclaimed but \
                             remain listed: {error}",
                            name.display()
                        );
                    }
                }
                Ok(None) => {}
                Err(error) => log::error!(
                    "the reclaimed builds of the materialized view {} could not be forgotten: \
                     {error}",
                    name.display()
                ),
            }
        }
        Ok(QueryResult::of_message(format!(
            "dropped materialized view {}",
            name.display()
        )))
    }

    /// Free the rows of a build that no catalog names.
    fn reclaim_orphan_build(&self, tenant: Option<u64>, storage: u32) {
        if let Err(error) = self.reclaim_build(tenant, storage) {
            log::error!("the rows of materialized view build {storage} were not freed: {error}");
        }
    }

    /// Free the rows of the builds that were reclaimed, returning the ones
    /// that were.
    fn reclaim_materialized_builds(
        &self,
        builds: &[(Option<u64>, u32)],
    ) -> Vec<(Option<u64>, u32)> {
        let mut done = Vec::new();
        for &(tenant, storage) in builds {
            match self.reclaim_build(tenant, storage) {
                Ok(()) => done.push((tenant, storage)),
                Err(error) => log::error!(
                    "the rows of materialized view build {storage} were not freed: {error}"
                ),
            }
        }
        if !done.is_empty()
            && let Err(error) = self.engine.flush()
        {
            log::error!("the reclaimed rows of a materialized view were not flushed: {error}");
        }
        done
    }

    /// Free the rows of one build, whose catalog entry is already gone.
    ///
    /// A build holds no indexes, so its rows lie under the primary prefix of
    /// its identifier, exactly as the rows of a collection do.
    fn reclaim_build(&self, tenant: Option<u64>, storage: u32) -> SpydResult<()> {
        self.reclaim_prefix(crate::catalog::row_prefix_for_format(
            tenant,
            storage,
            crate::catalog::PARTITION_FORMAT_LEGACY,
        ))?;
        self.reclaim_prefix(crate::columnar::collection_prefix(tenant, storage))?;
        self.reclaim_prefix(crate::columnar::stats_prefix(tenant, storage))?;
        self.reclaim_prefix(crate::columnar::counter_key(tenant, storage))?;
        if let Some(tenant) = tenant {
            self.refresh_tenant_usage(tenant)?;
        }
        Ok(())
    }

    /// Finish the reclaims that a crash interrupted: stale builds of a
    /// materialized view, and the builds recorded by a drop.
    fn recover_materialized_builds(&self) {
        let catalog = self.catalog.load_full();
        let mut stale: Vec<(String, String, Option<u64>, Vec<u32>)> = Vec::new();
        for view in catalog.security().views.values() {
            if !view.materialized {
                continue;
            }
            for (tenant, build) in view.builds() {
                if !build.stale.is_empty() {
                    stale.push((
                        view.schema.clone(),
                        view.name.clone(),
                        tenant,
                        build.stale.clone(),
                    ));
                }
            }
        }
        for (schema, name, tenant, builds) in stale {
            let builds: Vec<(Option<u64>, u32)> =
                builds.iter().map(|&storage| (tenant, storage)).collect();
            let done = self.reclaim_materialized_builds(&builds);
            if done.is_empty() {
                continue;
            }
            let done: Vec<u32> = done.into_iter().map(|(_, storage)| storage).collect();
            let name = Name::qualified(
                Name::new(schema, Default::default()),
                name,
                Default::default(),
            );
            let current = self.catalog.load_full();
            match current.finish_materialized_reclaim(&name, tenant, &done, "") {
                Ok(Some(change)) => {
                    if let Err(error) = self.apply(change) {
                        log::error!(
                            "the stale builds of the materialized view {} were reclaimed but \
                             remain listed: {error}",
                            name.display()
                        );
                    }
                }
                Ok(None) => {}
                Err(error) => log::error!(
                    "the stale builds of the materialized view {} could not be forgotten: {error}",
                    name.display()
                ),
            }
        }
        let retired = self.catalog.load_full().retired_builds().to_vec();
        if retired.is_empty() {
            return;
        }
        let builds: Vec<(Option<u64>, u32)> = retired
            .iter()
            .map(|retired| (retired.tenant, retired.storage))
            .collect();
        let done = self.reclaim_materialized_builds(&builds);
        if done.is_empty() {
            return;
        }
        let current = self.catalog.load_full();
        match current.clear_retired_builds(&done) {
            Ok(Some(change)) => {
                if let Err(error) = self.apply(change) {
                    log::error!(
                        "the retired builds of a materialized view were reclaimed but remain \
                         listed: {error}"
                    );
                }
            }
            Ok(None) => {}
            Err(error) => log::error!(
                "the retired builds of a materialized view could not be forgotten: {error}"
            ),
        }
    }

    fn optimize(&self, plan: Plan) -> Plan {
        self.optimize_for(plan, None)
    }

    /// Optimize a plan with the statistics of `tenant`'s segments.
    ///
    /// The tenant is a parameter rather than a field of the planner because the
    /// same plan shape is the same question in every tenant and the rows are
    /// not: a multi-tenant statement must weigh its paths against its own
    /// namespace's segments, and a single-tenant one has none.
    fn optimize_for(&self, plan: Plan, tenant: Option<u64>) -> Plan {
        if self.access_paths {
            let statistics = self.statistics_for(&plan, tenant);
            plan.optimize_with(statistics.as_ref())
        } else {
            plan.optimize_without_access_paths()
        }
    }

    /// The statistics that a cost decision over `plan` needs.
    ///
    /// `None` when nothing can be gathered — a store that refuses the read, a
    /// collection with no columnar segments — in which case the planner keeps
    /// the shape-based choice. A version mismatch between the counter a
    /// statistics entry was gathered at and the counter now means a write has
    /// landed, and the entry is replaced.
    fn statistics_for(&self, plan: &Plan, tenant: Option<u64>) -> Option<crate::cost::Statistics> {
        let keyring = self.keyring();
        let mut keys: Vec<u32> = Vec::new();
        plan.visit_scans(&mut |scan| {
            if !keys.contains(&scan.collection.id) {
                keys.push(scan.collection.id);
            }
        });
        if keys.is_empty() {
            return None;
        }
        // The segment counter and the statistics are data keys, so they are
        // stored in a versioned envelope: reading them through the raw engine
        // hands `decode_stats` an envelope rather than the statistics, which it
        // reads as no statistics at all. The same view the executor reads rows
        // through is the one that answers them.
        let view = crate::versioned::VersionedStore::latest(&self.engine, &self.clock);
        let mut out = crate::cost::Statistics::new();
        for id in keys {
            let counter = match view.get(&crate::columnar::counter_key(tenant, id)) {
                Ok(Some(bytes)) => crate::columnar::decode_counter(&bytes).unwrap_or(0),
                // A collection whose counter cannot be read is left out: the
                // planner then chooses by shape, which is always correct.
                _ => continue,
            };
            let cached = self
                .statistics_cache
                .lock()
                .get(&(tenant, id))
                .filter(|(version, _)| *version == counter)
                .map(|(_, statistics)| statistics.clone());
            if let Some(statistics) = cached {
                out.insert(id, statistics);
                continue;
            }
            let Some(collection) = Self::plan_collection_of(plan, id) else {
                continue;
            };
            let codec = RowCodec::new(collection)
                .with_keyring(keyring.clone())
                .with_tenant(tenant);
            let Ok(statistics) = crate::cost::gather(&view, &codec.columnar_layout(), tenant)
            else {
                continue;
            };
            let statistics = Arc::new(statistics);
            self.statistics_cache
                .lock()
                .insert((tenant, id), (counter, statistics.clone()));
            out.insert(id, statistics);
        }
        if out.is_empty() { None } else { Some(out) }
    }

    /// The collection that a plan scans by identifier, when it scans one.
    fn plan_collection_of(plan: &Plan, id: u32) -> Option<Arc<CollectionSchema>> {
        let mut found = None;
        plan.visit_scans(&mut |scan| {
            if found.is_none() && scan.collection.id == id {
                found = Some(scan.collection.clone());
            }
        });
        found
    }

    /// Run a write and return both its result and the rows that it wrote.
    #[allow(clippy::too_many_arguments)]
    fn write_exec<'b>(
        &self,
        collection: u32,
        catalog: &Catalog,
        runtime: &Runtime<'_>,
        session: &Session,
        store: &dyn crate::store::Store,
        before: Option<&'b mut BeforeRows<'b>>,
        run: impl FnOnce(&mut Writer<'_, '_>) -> SpydResult<crate::write::Written>,
    ) -> SpydResult<(QueryResult, crate::write::Written)> {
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
            mutations: HashMap::new(),
            corpus: HashMap::new(),
            vectors: crate::hnsw::GraphUpdates::default(),
            before,
        };
        let mut written = run(&mut writer)?;
        {
            let mut cache = self.sequences.lock();
            match cache.get_mut(&collection) {
                Some(entry) => {
                    entry.next = entry.next.max(sequence.next);
                    entry.reserved = entry.reserved.max(sequence.reserved);
                }
                None => {
                    cache.insert(collection, sequence);
                }
            }
        }
        let mut result = QueryResult {
            affected: written.affected,
            ..QueryResult::default()
        };
        if let Some(rows) = written.returned.take() {
            result.rows = rows;
        }
        if let Some(columns) = written.columns.take() {
            result.columns = columns;
        }
        Ok((result, written))
    }

    // ------------------------------------------------------ logical stream

    /// Start recording changes, and return the log.
    ///
    /// The capture is opt-in on purpose: a database that no consumer reads
    /// records nothing and pays nothing. Calling this (or any of the
    /// replication methods below) turns capture on for the lifetime of the
    /// process, starting with the next write.
    pub fn start_logical_replication(&self) -> SpydResult<Arc<crate::logical::ChangeLog>> {
        self.open_logical_stream()
    }

    /// The change log, when a consumer has asked for it. A database that no
    /// consumer reads records no change, so the capture costs nothing until
    /// it is wanted.
    pub(crate) fn open_logical_stream(&self) -> SpydResult<Arc<crate::logical::ChangeLog>> {
        let log = self
            .logical
            .get_or_init(|| {
                match crate::logical::ChangeLog::open(
                    &self.data_directory,
                    &self.instance_name(),
                    self.logical_bytes,
                    self.logical_age,
                ) {
                    Ok(log) => Some(Arc::new(log)),
                    Err(error) => {
                        log::error!("the logical change stream cannot be opened: {error}");
                        None
                    }
                }
            })
            .clone();
        log.ok_or_else(|| {
            SpydError::Internal("the logical change stream could not be opened".to_owned())
        })
    }

    /// The change stream, if a consumer has opened it.
    fn capture_logical(&self) -> Option<Arc<crate::logical::ChangeLog>> {
        self.logical.get().and_then(|log| log.clone())
    }

    /// The name of this database in the change stream: its data directory's
    /// final component, so a consumer can tell two instances apart.
    fn instance_name(&self) -> String {
        self.data_directory
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "spyddb".to_owned())
    }

    /// Record the changes that one statement made, after its write is
    /// durable. A capture failure is fatal for the statement: a stream with
    /// a hole in it is worse than a refused write.
    #[allow(clippy::too_many_arguments)]
    fn record_changes(
        &self,
        log: &crate::logical::ChangeLog,
        collection: &crate::catalog::CollectionSchema,
        runtime: &Runtime<'_>,
        session: &Session,
        inserted: &[Row],
        updated: &[(Row, Row)],
        deleted: &[Row],
    ) -> SpydResult<()> {
        let _ = session;
        let codec = RowCodec::new(Arc::new(collection.clone()))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        let time = Database::now();
        let tenant = runtime.tenant;
        let record = |kind: crate::logical::ChangeKind,
                      before: Option<&Row>,
                      after: Option<&Row>|
         -> SpydResult<()> {
            let row = after.or(before).ok_or_else(|| {
                SpydError::Internal("a logical change names neither row".to_owned())
            })?;
            let mut key = Vec::new();
            codec.encode_primary(&mut key, row)?;
            let mut change = crate::logical::Change {
                sequence: 0,
                time,
                collection_id: collection.id,
                collection: collection.name.clone(),
                tenant,
                kind,
                key,
                before: before.cloned(),
                after: after.cloned(),
                transaction: None,
            };
            log.append(&mut change)?;
            Ok(())
        };
        for row in inserted {
            record(crate::logical::ChangeKind::Insert, None, Some(row))?;
        }
        for (old, new) in updated {
            record(crate::logical::ChangeKind::Update, Some(old), Some(new))?;
        }
        for row in deleted {
            record(crate::logical::ChangeKind::Delete, Some(row), None)?;
        }
        Ok(())
    }

    /// The current state of the change stream.
    pub fn logical_status(&self) -> SpydResult<crate::logical::LogStatus> {
        Ok(self.open_logical_stream()?.status())
    }

    /// Read the changes after `after`, up to `limit`.
    pub fn read_logical_changes(
        &self,
        session: &Session,
        after: u64,
        limit: usize,
    ) -> SpydResult<Vec<crate::logical::Change>> {
        crate::logical::require_replication_privilege(session)?;
        self.open_logical_stream()?.read_after(after, limit)
    }

    /// Create a replication slot that starts after `start`.
    pub fn create_replication_slot(
        &self,
        session: &Session,
        name: &str,
        start: u64,
    ) -> SpydResult<crate::logical::Slot> {
        crate::logical::require_replication_privilege(session)?;
        self.open_logical_stream()?.create_slot(name, start)
    }

    /// Confirm that a consumer applied every change through `sequence`.
    pub fn confirm_replication_slot(
        &self,
        session: &Session,
        name: &str,
        sequence: u64,
    ) -> SpydResult<crate::logical::Slot> {
        crate::logical::require_replication_privilege(session)?;
        self.open_logical_stream()?.confirm(name, sequence)
    }

    /// Drop a replication slot.
    pub fn drop_replication_slot(&self, session: &Session, name: &str) -> SpydResult<()> {
        crate::logical::require_replication_privilege(session)?;
        self.open_logical_stream()?.drop_slot(name)
    }

    /// Every replication slot.
    pub fn replication_slots(&self, session: &Session) -> SpydResult<Vec<crate::logical::Slot>> {
        crate::logical::require_replication_privilege(session)?;
        Ok(self.open_logical_stream()?.slots())
    }

    /// Report how a statement's full scan would be split, and how many rows
    /// each range holds.
    ///
    /// This is a diagnostic for the *balance* of the split, which no
    /// differential test can see: an unbalanced split returns the right
    /// answer while making parallelism worthless.
    /// Whether `source`'s scan would be read by the parallel operator.
    ///
    /// This is the operator's own decision, not the planner's split report: a
    /// shape can be reported as splittable and still be read on one thread.
    pub fn scan_is_parallel(
        &self,
        session: &Session,
        source: &str,
        workers: usize,
    ) -> SpydResult<bool> {
        let catalog = self.catalog.load_full();
        let statement = crate::parser::parse_statement(source)?;
        let (bound, _) = crate::analyzer::analyze_as(
            &statement,
            &catalog,
            source,
            session,
            self.tenant_of(session),
        )?;
        let crate::analyzer::Bound::Query(plan) = bound else {
            return Ok(false);
        };
        let budget = Budget::new(self.limits.max_query_memory);
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let connectors = self.connectors();
        let transports = self.transports();
        let s3 = self.s3_config();
        let object_store = self.installed_store();
        let runtime = Runtime {
            engine: &view,
            context: Context {
                parameters: &[],
                now: Database::now(),
                token_key: self.keyring().as_ref().map(|key| key.tokenization_key()),
                tenant: self.tenant_of(session),
                outer: &[],
                subqueries: None,
            },
            budget: &budget,
            keyring: self.keyring(),
            tenant: self.tenant_of(session),
            tenant_max_bytes: self.tenant_limits(session.tenant()).0,
            tenant_max_rows: self.tenant_limits(session.tenant()).1,
            columnar_zone_maps: self.columnar_zone_maps,
            columnar_vectorized: self.columnar_vectorized,
            policy_audit: false,
            profile: None,
            parallelism: self.parallelism,
            connectors: Some(&connectors),
            transports: Some(&transports),
            s3: s3.as_ref(),
            object_store: object_store.as_ref(),
            graph_limits: self.graph_limits(),
        };
        let plan = self.optimize(plan);
        let plan = crate::subquery::resolve(plan, &runtime)?;
        // The scan is wherever the plan put it: a `pick` above it is a
        // projection, and a `where` is a filter the scan already holds.
        let mut found = false;
        plan.visit_scans(&mut |scan| {
            found |= crate::exec::scan_is_parallel(scan, &runtime, workers).unwrap_or(false);
        });
        Ok(found)
    }

    pub fn scan_split_report(
        &self,
        session: &Session,
        source: &str,
        workers: usize,
    ) -> SpydResult<Option<Vec<crate::exec::SplitRange>>> {
        let catalog = self.catalog.load_full();
        let statement = crate::parser::parse_statement(source)?;
        let (bound, _) = crate::analyzer::analyze_as(
            &statement,
            &catalog,
            source,
            session,
            self.tenant_of(session),
        )?;
        let crate::analyzer::Bound::Query(plan) = bound else {
            return Ok(None);
        };
        let budget = Budget::new(self.limits.max_query_memory);
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let connectors = self.connectors();
        let transports = self.transports();
        let s3 = self.s3_config();
        let object_store = self.installed_store();
        let runtime = Runtime {
            engine: &view,
            context: Context {
                parameters: &[],
                now: Database::now(),
                token_key: self.keyring().as_ref().map(|key| key.tokenization_key()),
                tenant: self.tenant_of(session),
                outer: &[],
                subqueries: None,
            },
            budget: &budget,
            keyring: self.keyring(),
            tenant: self.tenant_of(session),
            tenant_max_bytes: self.tenant_limits(session.tenant()).0,
            tenant_max_rows: self.tenant_limits(session.tenant()).1,
            columnar_zone_maps: self.columnar_zone_maps,
            columnar_vectorized: self.columnar_vectorized,
            policy_audit: false,
            profile: None,
            parallelism: self.parallelism,
            connectors: Some(&connectors),
            transports: Some(&transports),
            s3: s3.as_ref(),
            object_store: object_store.as_ref(),
            graph_limits: self.graph_limits(),
        };
        let plan = self.optimize(plan);
        let plan = crate::subquery::resolve(plan, &runtime)?;
        crate::exec::split_report(&plan, &runtime, workers)
    }

    /// Export a consistent snapshot of every collection to `destination`.
    ///
    /// The snapshot records the change sequence it corresponds to, so a
    /// consumer can restore it and start a slot there without a gap.
    pub fn export_snapshot(
        &self,
        session: &Session,
        destination: &std::path::Path,
    ) -> SpydResult<crate::logical::SnapshotHeader> {
        crate::logical::require_replication_privilege(session)?;
        let log = self.open_logical_stream()?;
        let sequence = log.status().last_sequence;
        let catalog = self.catalog.load_full();
        let collections: Vec<Arc<crate::catalog::CollectionSchema>> =
            catalog.collections().map(Arc::clone).collect();
        let budget = Budget::new(self.limits.max_query_memory);
        let view = VersionedStore::latest(&self.engine, &self.clock);
        let connectors = self.connectors();
        let transports = self.transports();
        let s3 = self.s3_config();
        let object_store = self.installed_store();
        let runtime = Runtime {
            engine: &view,
            context: Context {
                parameters: &[],
                now: Database::now(),
                token_key: self.keyring().as_ref().map(|key| key.tokenization_key()),
                tenant: self.tenant_of(session),
                outer: &[],
                subqueries: None,
            },
            budget: &budget,
            keyring: self.keyring(),
            tenant: self.tenant_of(session),
            tenant_max_bytes: self.tenant_limits(session.tenant()).0,
            tenant_max_rows: self.tenant_limits(session.tenant()).1,
            columnar_zone_maps: self.columnar_zone_maps,
            columnar_vectorized: self.columnar_vectorized,
            policy_audit: false,
            profile: None,
            parallelism: self.parallelism,
            connectors: Some(&connectors),
            transports: Some(&transports),
            s3: s3.as_ref(),
            object_store: object_store.as_ref(),
            graph_limits: self.graph_limits(),
        };
        crate::logical::export_snapshot(
            destination,
            &self.instance_name(),
            sequence,
            &collections,
            &runtime,
        )
    }

    // ------------------------------------------------------------ locking

    fn lock_of(&self, collection: u32) -> Arc<RwLock<()>> {
        Arc::clone(
            self.collection_locks
                .lock()
                .entry(collection)
                .or_insert_with(|| Arc::new(RwLock::new(()))),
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
        cancellation: Option<&crate::CancellationToken>,
    ) -> SpydResult<()> {
        let writes = overlay.has_writes();
        let _catalog_read =
            (!catalog_locked && !catalog_changed).then(|| self.catalog_lock.read_recursive());
        let _catalog_write =
            (!catalog_locked && catalog_changed).then(|| self.catalog_lock.write());
        if (catalog_changed || writes)
            && self.catalog_generation.load(Ordering::Acquire) != base_generation
        {
            return Err(QueryError::SerializationConflict(
                "the catalog changed after this transaction began; roll it back and retry"
                    .to_owned(),
            )
            .into());
        }
        let commit_parts = overlay.into_commit_parts();
        let reads = commit_parts.reads.clone();
        let ranges = commit_parts.ranges.clone();
        let write_keys = commit_parts.writes.clone();
        let mut ordered_keys: Vec<_> = write_keys.iter().collect();
        ordered_keys.sort();
        for key in ordered_keys {
            self.serialization.row_locks.acquire(
                id,
                key,
                crate::LockMode::Exclusive,
                if catalog_changed {
                    crate::LockPolicy::NoWait
                } else {
                    crate::LockPolicy::default()
                },
                cancellation,
            )?;
        }
        let completion =
            self.serialization
                .publish_with_sets(id, reads, ranges, write_keys, || {
                    crate::failpoints::hit("before-wal-commit");
                    let completion =
                        commit_parts.publish_with_image(catalog_changed.then_some(&catalog))?;
                    Ok((completion.sequence, completion))
                })?;
        let durable = completion.wait();
        self.serialization.finish(id);
        durable?;
        crate::failpoints::hit("after-wal-commit");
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
    ) -> SpydResult<QueryResult> {
        let text: String = source[statement.span.start..statement.span.end]
            .chars()
            .take(256)
            .collect();
        let action = statement_action(statement);
        self.audit(session, action, &text, "started", true)?;
        let result = self
            .transaction_ddl_inner(session, store, statement, source, catalog, pending, changed);
        let outcome = if result.is_ok() { "ok" } else { "error" };
        self.audit(session, action, &text, outcome, true)?;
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
    ) -> SpydResult<QueryResult> {
        let (bound, parameters) =
            analyze_as(statement, catalog, source, session, self.tenant_of(session))?;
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
                let previous = catalog.collection(name).cloned();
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
                let Some(previous) = catalog.collection(name).cloned() else {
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
                    .collection(name)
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
            Bound::Maintain => Err(QueryError::Execution(
                "maintenance cannot run inside a transaction".to_owned(),
            )
            .into()),
            Bound::ReindexIndex { .. } | Bound::ReindexCollection { .. } => Err(
                QueryError::Execution("reindex cannot run inside a transaction".to_owned()).into(),
            ),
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
                let current = catalog.collection(collection).cloned().ok_or_else(|| {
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
                if let Some(index) = current.index(&name.value) {
                    catalog.check_index_not_referenced(&current, index, source, name.span)?;
                    current.check_index_not_excluded(index, source, name.span)?;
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
            Bound::CreateSchema {
                name,
                if_not_exists,
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.create_schema(name, *if_not_exists, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "created schema {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "schema {} exists",
                        name.value
                    ))),
                }
            }
            Bound::DropSchema {
                name,
                if_exists,
                cascade,
            } => {
                let _catalog = self.catalog_lock.write();
                let catalog = self.catalog.load_full();
                match catalog.drop_schema(name, *if_exists, *cascade, source)? {
                    Some(change) => {
                        self.apply(change)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped schema {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "schema {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateView {
                name,
                source: view_source,
            } => {
                let change = catalog.create_view(name, view_source, source)?;
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "created view {}",
                    name.value
                )))
            }
            Bound::DropView { name, if_exists } => {
                match catalog.drop_view(name, *if_exists, source)? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped view {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "view {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateFunction {
                function,
                or_replace,
            } => {
                let change = catalog.create_function_full(
                    &function.name,
                    function.parameters.clone(),
                    function.return_type.clone(),
                    function.return_kind.clone(),
                    function.language,
                    &function.source,
                    function.wasm_bytes.clone(),
                    function.wasm_export.clone(),
                    *or_replace,
                    source,
                )?;
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "created function {}",
                    function.name.value
                )))
            }
            Bound::DropFunction {
                name,
                parameter_types,
                if_exists,
            } => {
                match catalog.drop_function_overload(
                    name,
                    parameter_types.as_deref(),
                    *if_exists,
                    source,
                )? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped function {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "function {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateAggregate {
                aggregate,
                or_replace,
            } => {
                let change = catalog.create_aggregate(
                    &aggregate.name,
                    aggregate.input_type.clone(),
                    aggregate.state_type.clone(),
                    aggregate.return_type.clone(),
                    &aggregate.init_source,
                    &aggregate.step_source,
                    aggregate.combine_source.clone(),
                    aggregate.final_source.clone(),
                    *or_replace,
                    source,
                )?;
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "created aggregate {}",
                    aggregate.name.value
                )))
            }
            Bound::DropAggregate { name, if_exists } => {
                match catalog.drop_aggregate(name, *if_exists, source)? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped aggregate {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "aggregate {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreateProcedure {
                name,
                parameters,
                source: procedure_source,
                columns,
                security,
                or_replace,
                ..
            } => {
                let change = catalog.create_procedure(
                    name,
                    parameters.clone(),
                    procedure_source,
                    columns.clone(),
                    session.user(),
                    *security,
                    procedure_definer(session, *security),
                    *or_replace,
                    source,
                )?;
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "created procedure {}",
                    name.display()
                )))
            }
            Bound::DropProcedure { name, if_exists } => {
                match catalog.drop_procedure(name, *if_exists, source)? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped procedure {}",
                            name.display()
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "procedure {} does not exist",
                        name.display()
                    ))),
                }
            }
            Bound::CreateType { name, fields } => {
                let change = catalog.create_composite_type(name, fields, source)?;
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "created type {}",
                    name.display()
                )))
            }
            Bound::DropType { name, if_exists } => {
                match catalog.drop_composite_type(name, *if_exists, source)? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped type {}",
                            name.display()
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "type {} does not exist",
                        name.display()
                    ))),
                }
            }
            Bound::CreateTrigger {
                name,
                collection,
                source: trigger_source,
                event,
                timing,
                level,
                ..
            } => {
                let tenant = self.required_tenant(session)?;
                let change = catalog.create_trigger(
                    name,
                    collection,
                    *event,
                    *timing,
                    *level,
                    trigger_source,
                    session.user(),
                    tenant,
                    source,
                )?;
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "created trigger {}",
                    name.display()
                )))
            }
            Bound::DropTrigger { name, if_exists } => {
                match catalog.drop_trigger(name, *if_exists, source)? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped trigger {}",
                            name.display()
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "trigger {} does not exist",
                        name.display()
                    ))),
                }
            }
            Bound::CreateRole(role) => {
                let change = catalog
                    .create_role(role, source)?
                    .expect("a new role produces a change");
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "{} role {}",
                    if role.replace { "replaced" } else { "created" },
                    role.name.value
                )))
            }
            Bound::DropRole { name, if_exists } => {
                match catalog.drop_role(name, *if_exists, source)? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped role {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "role {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::DropPolicy { name, if_exists } => {
                match catalog.drop_policy(name, *if_exists, source)? {
                    Some(change) => {
                        self.write_catalog_change(store, catalog, change, changed)?;
                        Ok(QueryResult::of_message(format!(
                            "dropped policy {}",
                            name.value
                        )))
                    }
                    None => Ok(QueryResult::of_message(format!(
                        "policy {} does not exist",
                        name.value
                    ))),
                }
            }
            Bound::CreatePolicy(policy) => {
                let change = catalog
                    .create_policy(policy, source)?
                    .expect("a new policy produces a change");
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "{} policy {}",
                    if policy.replace {
                        "replaced"
                    } else {
                        "created"
                    },
                    policy.name.value
                )))
            }
            Bound::CreateRulePolicy(policy) => {
                let change = catalog
                    .create_rule_policy(policy, source)?
                    .expect("a new rule policy produces a change");
                self.write_catalog_change(store, catalog, change, changed)?;
                Ok(QueryResult::of_message(format!(
                    "{} policy {}",
                    if policy.replace {
                        "replaced"
                    } else {
                        "created"
                    },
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
            _ => Err(SpydError::Internal(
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
    ) -> SpydResult<()> {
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
    ) -> SpydResult<()> {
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
            let collection = catalog.collection(&alter.name).cloned().ok_or_else(|| {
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
                    changed_schema.add_field(catalog, field, source)?;
                    let added = changed_schema
                        .fields
                        .last_mut()
                        .expect("the field was added");
                    if let Some(text) = added.default.clone() {
                        let expr =
                            crate::analyzer::default_expression(&text, &added.data_type, catalog)?;
                        let context = Context::new(&[], Database::now());
                        let value =
                            crate::types::coerce(&expr.eval(&[], &context)?, &added.data_type)?;
                        added.missing = (!matches!(value, Value::Null)).then_some(value);
                    }
                }
                CollectionChange::DropField(name) => {
                    catalog.check_field_not_masked(
                        &changed_schema,
                        &name.value,
                        source,
                        name.span,
                    )?;
                    if let Some(field) = changed_schema.field(&name.value) {
                        catalog.check_field_not_referenced(
                            &changed_schema,
                            field.id,
                            source,
                            name.span,
                        )?;
                    }
                    changed_schema.drop_field(name, source)?;
                }
                CollectionChange::RenameField { from, to } => {
                    changed_schema.rename_field(from, to, source)?;
                }
                CollectionChange::DropIndex(name) => {
                    if let Some(index) = changed_schema.index(&name.value) {
                        catalog.check_index_not_referenced(
                            &changed_schema,
                            index,
                            source,
                            name.span,
                        )?;
                        changed_schema.check_index_not_excluded(index, source, name.span)?;
                    }
                    reclaimed_index = changed_schema.index(&name.value).map(|index| index.id);
                    changed_schema.drop_index(name, source)?;
                }
                CollectionChange::AddForeignKey(definition) => {
                    changed_schema.add_foreign_key(definition, catalog, source)?;
                    let constraint = changed_schema
                        .foreign_keys
                        .last()
                        .expect("the constraint was added");
                    self.verify_foreign_key(
                        store,
                        &changed_schema,
                        constraint,
                        source,
                        definition.span,
                    )?;
                }
                CollectionChange::DropForeignKey(name) => {
                    changed_schema.drop_foreign_key(name, source)?;
                }
                CollectionChange::AddExclusion(definition) => {
                    changed_schema.add_exclusion(definition, source)?;
                    let constraint = changed_schema
                        .exclusion_constraints
                        .last()
                        .expect("the constraint was added");
                    self.verify_exclusion(
                        store,
                        &changed_schema,
                        constraint,
                        source,
                        definition.span,
                    )?;
                }
                CollectionChange::DropExclusion(name) => {
                    changed_schema.drop_exclusion(name, source)?;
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
    ) -> SpydResult<()> {
        if self.multi_tenant {
            return Err(QueryError::TypeError(
                "create index inside a transaction is not available with physical tenant isolation; create it outside the transaction"
                    .to_owned(),
            )
            .into());
        }
        let collection = catalog
            .collection(collection_name)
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
    ) -> SpydResult<()> {
        let codec = RowCodec::new(Arc::new(schema.clone())).with_keyring(self.keyring());
        self.fill_index_rows(store, &codec, collection, index)
    }

    /// Write the catalog image at sequence zero when the store has none.
    ///
    /// This gives a PITR target before the first DDL an explicit baseline.
    /// It is written as an ordinary value, not a version chain, so it is
    /// visible from sequence zero. Later images are sequence-keyed and win
    /// over it.
    fn ensure_baseline_catalog_image(&self) -> SpydResult<()> {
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

    // ------------------------------------------------ two-phase commit

    /// Verify that `session` holds cluster/database management privileges
    /// required for two-phase commit control frames.
    pub fn authorize_manage(&self, session: &Session) -> SpydResult<()> {
        let (catalog, _) = self.catalog_snapshot();
        security::authorize_manage(&catalog, session)
    }

    /// Prepare a distributed transaction on this participant.
    ///
    /// The intent's footprint (the keys it writes and reads, the ranges it
    /// scanned, and the catalog when it changes the schema) is validated
    /// against the intent's snapshot, persisted, and locked in one step ordered
    /// with every commit. From then on no other commit can touch the footprint,
    /// so the commit this participant promised cannot fail on a conflict.
    ///
    /// Preparing is idempotent: a retry of the same intent answers again. A
    /// transaction that already has a decision is never prepared again, so a
    /// prepare delayed in the network cannot resurrect it.
    pub fn prepare_distributed(
        &self,
        transaction: u64,
        intent: &crate::distributed::PreparedIntent,
    ) -> SpydResult<PrepareOutcome> {
        // Lock order: decision, then catalog, then the commit clock. Holding
        // the decision lock across the check and the prepare means an abort
        // cannot slip in between, so a late prepare never locks keys under an
        // abort decision.
        let _guard = self.decision_lock.lock();
        if let Some(record) = self.decision_record(transaction)? {
            return match record.decision {
                crate::distributed::Decision::Commit => Ok(PrepareOutcome::AlreadyCommitted),
                crate::distributed::Decision::Abort { reason } => {
                    Err(QueryError::SerializationConflict(format!(
                        "the distributed transaction {transaction} was already aborted: {reason}"
                    ))
                    .into())
                }
            };
        }
        let bytes = intent.encode();
        let persist = [BatchOperation::Put {
            key: crate::distributed::intent_key(transaction),
            value: bytes,
        }];
        let footprint = intent.footprint();
        let owner = self.next_transaction.fetch_add(1, Ordering::Relaxed);
        let row_locks = &self.serialization.row_locks;
        let _reservation = row_locks.reserve(owner);
        for key in &footprint.writes {
            row_locks.acquire(
                owner,
                key,
                crate::LockMode::Exclusive,
                crate::LockPolicy::NoWait,
                None,
            )?;
        }
        let view = VersionedStore::latest(&self.engine, &self.clock);
        if intent.catalog_changed {
            // The schema the intent was built against must still be current,
            // and it stays current: the footprint holds the catalog.
            let _catalog = self.catalog_lock.write();
            if self.catalog_generation.load(Ordering::Acquire) != intent.base_catalog_generation {
                return Err(QueryError::SerializationConflict(
                    "the catalog changed after the distributed transaction began; roll it back \
                     and retry"
                        .to_owned(),
                )
                .into());
            }
            view.prepare(transaction, footprint, intent.snapshot, &persist)?;
        } else {
            let _catalog = self.catalog_lock.read();
            view.prepare(transaction, footprint, intent.snapshot, &persist)?;
        }
        Ok(PrepareOutcome::Prepared)
    }

    /// Record the coordinator's decision without applying it yet.
    ///
    /// A decision is written once. The same decision again is accepted, so a
    /// coordinator may retry; the opposite decision is refused, because a
    /// participant that has been told "commit" must never be told "abort".
    /// An abort is carried out at once: the intent and its locks are released
    /// in the same batch that records it.
    pub fn decide_distributed(
        &self,
        transaction: u64,
        record: &crate::distributed::DecisionRecord,
    ) -> SpydResult<()> {
        if record.transaction != transaction {
            return Err(SpydError::InvalidArgument(format!(
                "the decision names transaction {}, not {transaction}",
                record.transaction
            )));
        }
        match &record.decision {
            crate::distributed::Decision::Abort { reason } => {
                self.abort_distributed(transaction, &record.participants, reason)
            }
            crate::distributed::Decision::Commit => {
                let _guard = self.decision_lock.lock();
                match self.decision_record(transaction)? {
                    Some(existing) if existing.decision == record.decision => Ok(()),
                    Some(_) => Err(already_decided(transaction, "aborted")),
                    None => self.engine.write_batch(&[BatchOperation::Put {
                        key: crate::distributed::decision_key(transaction),
                        value: record.encode(),
                    }]),
                }
            }
        }
    }

    /// Commit a prepared distributed transaction on this participant.
    ///
    /// The rows, the commit decision, and the removal of the intent are one
    /// storage batch, and the footprint is released in the same critical
    /// section, so a crash leaves either the prepared intent or the committed
    /// rows, never both and never neither. Committing again after success is a
    /// no-op that reports [`CommitOutcome::AlreadyCommitted`].
    pub fn commit_distributed(
        &self,
        transaction: u64,
        participants: &[String],
    ) -> SpydResult<CommitOutcome> {
        let _guard = self.decision_lock.lock();
        let existing = self.decision_record(transaction)?;
        if let Some(record) = &existing
            && let crate::distributed::Decision::Abort { .. } = record.decision
        {
            return Err(already_decided(transaction, "aborted"));
        }
        let Some(raw) = self.prepared_intent(transaction)? else {
            return if existing.is_some() {
                Ok(CommitOutcome::AlreadyCommitted)
            } else {
                Err(SpydError::InvalidArgument(format!(
                    "the distributed transaction {transaction} is not prepared here"
                )))
            };
        };
        if !crate::distributed::PreparedIntent::is_binary(&raw) {
            return Err(SpydError::Corruption(format!(
                "the prepared intent of transaction {transaction} is not in a format this \
                 engine can apply"
            )));
        }
        let intent = crate::distributed::PreparedIntent::decode(&raw)?;
        let decision = existing.unwrap_or_else(|| crate::distributed::DecisionRecord {
            transaction,
            participants: participants.to_vec(),
            decision: crate::distributed::Decision::Commit,
        });
        let settle = vec![
            BatchOperation::Put {
                key: crate::distributed::decision_key(transaction),
                value: decision.encode(),
            },
            BatchOperation::Delete {
                key: crate::distributed::intent_key(transaction),
            },
        ];
        let view = VersionedStore::latest(&self.engine, &self.clock);
        if intent.catalog_changed {
            let _catalog = self.catalog_lock.write();
            let raw_snapshot = intent.catalog_snapshot.as_ref().ok_or_else(|| {
                SpydError::Corruption(
                    "a prepared DDL intent is missing its catalog snapshot".to_owned(),
                )
            })?;
            let entries = crate::distributed::decode_catalog_snapshot(raw_snapshot)?;
            let new_catalog = Catalog::load(entries)?;
            view.commit_as(
                &intent.operations,
                Some(intent.snapshot),
                &intent.reads,
                |sequence| {
                    let mut extra = crate::catalog_image::operations(&new_catalog, sequence)?;
                    extra.extend(settle);
                    Ok(extra)
                },
                Some(transaction),
            )?;
            self.catalog.store(Arc::new(new_catalog));
            self.catalog_generation.fetch_add(1, Ordering::Release);
            self.sequences.lock().clear();
            self.statistics_cache.lock().clear();
            drop(_catalog);
            self.recover_pending_reclaim();
            return Ok(CommitOutcome::Committed);
        }
        let _catalog = self.catalog_lock.read();
        if intent.operations.is_empty() {
            view.release(transaction, &settle)?;
        } else {
            view.commit_as(
                &intent.operations,
                Some(intent.snapshot),
                &intent.reads,
                |_| Ok(settle),
                Some(transaction),
            )?;
        }
        Ok(CommitOutcome::Committed)
    }

    /// Abort a distributed transaction on this participant.
    ///
    /// The abort decision and the removal of any intent are one batch, and the
    /// footprint is released with it. An abort of a transaction this
    /// participant never prepared is still recorded, so a prepare that arrives
    /// late is refused. A transaction already committed is never aborted.
    pub fn abort_distributed(
        &self,
        transaction: u64,
        participants: &[String],
        reason: &str,
    ) -> SpydResult<()> {
        let _guard = self.decision_lock.lock();
        let record = match self.decision_record(transaction)? {
            Some(existing) => match existing.decision {
                crate::distributed::Decision::Commit => {
                    return Err(already_decided(transaction, "committed"));
                }
                crate::distributed::Decision::Abort { .. } => existing,
            },
            None => crate::distributed::DecisionRecord {
                transaction,
                participants: participants.to_vec(),
                decision: crate::distributed::Decision::Abort {
                    reason: reason.to_owned(),
                },
            },
        };
        VersionedStore::latest(&self.engine, &self.clock).release(
            transaction,
            &[
                BatchOperation::Put {
                    key: crate::distributed::decision_key(transaction),
                    value: record.encode(),
                },
                BatchOperation::Delete {
                    key: crate::distributed::intent_key(transaction),
                },
            ],
        )
    }

    /// Forget the decision of a finished transaction.
    ///
    /// Only a transaction with no intent left may be forgotten: an intent
    /// still waiting for its decision would otherwise lose it.
    pub fn forget_decision(&self, transaction: u64) -> SpydResult<bool> {
        let _guard = self.decision_lock.lock();
        if self.prepared_intent(transaction)?.is_some() {
            return Ok(false);
        }
        self.engine.write_batch(&[BatchOperation::Delete {
            key: crate::distributed::decision_key(transaction),
        }])?;
        Ok(true)
    }

    /// Lock the footprint of an intent that was prepared before a restart.
    pub(crate) fn restore_prepared_footprint(
        &self,
        transaction: u64,
        intent: &crate::distributed::PreparedIntent,
    ) {
        self.clock.restore_prepared(transaction, intent.footprint());
    }

    /// How many distributed transactions are prepared and undecided here.
    pub fn prepared_transaction_count(&self) -> usize {
        self.clock.prepared_count()
    }

    /// Drop an intent in a format the engine cannot apply (the retired JSON
    /// layout), with an abort decision, in one batch.
    pub(crate) fn discard_legacy_intent(&self, transaction: u64) -> SpydResult<()> {
        self.abort_distributed(transaction, &[], "the intent uses a retired format")
    }

    /// One prepared intent, by its transaction.
    pub fn prepared_intent(&self, transaction: u64) -> SpydResult<Option<Vec<u8>>> {
        self.engine
            .get(&crate::distributed::intent_key(transaction))
    }

    /// The decision a distributed transaction was settled with, if one exists.
    pub fn decision_record(
        &self,
        transaction: u64,
    ) -> SpydResult<Option<crate::distributed::DecisionRecord>> {
        let Some(bytes) = self
            .engine
            .get(&crate::distributed::decision_key(transaction))?
        else {
            return Ok(None);
        };
        crate::distributed::DecisionRecord::decode(&bytes).map(Some)
    }

    /// Every prepared intent in this database, with its transaction.
    pub fn prepared_intents(&self) -> SpydResult<Vec<(u64, Vec<u8>)>> {
        let prefix = crate::distributed::intent_prefix();
        let end = crate::catalog::prefix_end(&prefix);
        let mut out = Vec::new();
        let mut next = Some(prefix);
        while let Some(start) = next {
            let batch = self.engine.scan_batch(&start, end.as_deref(), 64)?;
            next = batch.resume;
            for (key, value) in batch.entries {
                // The transaction is the last eight bytes of the key.
                let Some(at) = key.len().checked_sub(8) else {
                    continue;
                };
                let transaction = u64::from_be_bytes(key[at..].try_into().expect("eight bytes"));
                out.push((transaction, value));
            }
        }
        Ok(out)
    }

    /// Store a change of the catalog, then install it.
    pub(crate) fn apply(&self, change: CatalogChange) -> SpydResult<()> {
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
    fn reclaim_collection(&self, collection: &CollectionSchema) -> SpydResult<()> {
        for tenant in self.tenants()? {
            self.reclaim_prefix(crate::catalog::row_prefix_for_format(
                tenant,
                collection.id,
                collection.partition_format,
            ))?;
            for index in &collection.indexes {
                self.reclaim_prefix(crate::catalog::index_prefix_for(
                    tenant,
                    collection.id,
                    index.id,
                ))?;
            }
            self.reclaim_prefix(crate::columnar::collection_prefix(tenant, collection.id))?;
            self.reclaim_prefix(crate::columnar::stats_prefix(tenant, collection.id))?;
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
    fn reclaim_prefix(&self, prefix: Vec<u8>) -> SpydResult<()> {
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
    fn reclaim_index(&self, collection: u32, index: u16) -> SpydResult<()> {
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
    fn clear_pending_reclaim(&self) -> SpydResult<()> {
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
    fn reclaim_orphans(&self) -> SpydResult<()> {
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
        for view in catalog.security().views.values() {
            for (_tenant, build) in view.builds() {
                live.entry(build.storage).or_default().insert(PRIMARY_INDEX);
            }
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
            .then(|| u16::from_be_bytes(key[18..20].try_into().expect("the key holds an index id")))
            // The rows of a partitioned collection carry the partitioned
            // primary marker where an index identifier would be; they are the
            // rows of the collection, not orphans of an index.
            .map(|index| {
                if index == crate::catalog::PARTITIONED_PRIMARY {
                    PRIMARY_INDEX
                } else {
                    index
                }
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

    fn truncate(&self, name: &Name, source: &str) -> SpydResult<QueryResult> {
        let _catalog = self.catalog_lock.write();
        let catalog = self.catalog.load_full();
        let Some(collection) = catalog.collection(name).cloned() else {
            return Err(catalog
                .truncate_collection(name, source, None)
                .err()
                .expect("the collection is missing"));
        };
        let lock = self.lock_of(collection.id);
        let _collection = lock.write();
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
            .collection(name)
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

    /// Rebuild one secondary index without taking the collection offline.
    ///
    /// The replacement is built under a temporary name while the old index
    /// remains queryable, then the catalog swaps the new entries into the old
    /// name. A crash before the swap leaves the old index intact; a crash
    /// after it leaves the old entries for the next orphan reclamation.
    fn reindex_index(
        &self,
        index_name: &Name,
        collection_name: &Name,
        source: &str,
    ) -> SpydResult<QueryResult> {
        let _catalog = self.catalog_lock.write();
        let collection = self.existing(collection_name, source)?;
        let lock = self.lock_of(collection.id);
        let _collection = lock.write();

        let catalog = self.catalog.load_full();
        let current = catalog
            .collection(collection_name)
            .cloned()
            .ok_or_else(|| {
                semantic_error(
                    source,
                    collection_name.span,
                    format!("there is no collection `{}`", collection_name.value),
                )
            })?;
        let old = current.index(&index_name.value).cloned().ok_or_else(|| {
            semantic_error(
                source,
                index_name.span,
                format!(
                    "`{}` has no index `{}`",
                    collection_name.value, index_name.value
                ),
            )
        })?;
        if old.building {
            return Err(QueryError::Execution(format!(
                "the index `{}` is still being built",
                index_name.value
            ))
            .into());
        }
        let mut fields = Vec::with_capacity(old.fields.len());
        for id in &old.fields {
            let field = current.field_by_id(*id).ok_or_else(|| {
                SpydError::Internal(format!(
                    "the index `{}` names a field that the collection does not hold",
                    index_name.value
                ))
            })?;
            fields.push(Name::new(field.name.clone(), index_name.span));
        }
        let mut suffix = 0u32;
        let temporary = loop {
            let candidate = format!("__reindex_{}_{}", old.id, suffix);
            if current.index(&candidate).is_none() {
                break candidate;
            }
            suffix += 1;
        };
        let definition = crate::ast::IndexDefinition {
            name: Name::new(temporary.clone(), index_name.span),
            fields,
            directions: old.directions.clone(),
            using: Some(Name::new(old.kind.as_str(), index_name.span)),
            unique: old.unique,
            span: index_name.span,
        };
        self.build_index(collection_name, &definition, source)?;

        let catalog = self.catalog.load_full();
        let current = catalog
            .collection(collection_name)
            .cloned()
            .ok_or_else(|| {
                SpydError::Internal("the collection vanished during reindex".to_owned())
            })?;
        let replacement_index = current.index(&temporary).cloned().ok_or_else(|| {
            SpydError::Internal("the replacement index vanished during reindex".to_owned())
        })?;
        let mut replacement = CollectionSchema::clone(&current);
        replacement
            .indexes
            .retain(|index| index.id != old.id && index.id != replacement_index.id);
        let mut renamed = replacement_index;
        renamed.name = old.name.clone();
        replacement.indexes.push(renamed);
        replacement.version += 1;
        let change = catalog.replace_collection_marking_reclaim(replacement)?;
        self.apply(change)?;
        match self.reclaim_index(collection.id, old.id) {
            Ok(()) => {
                if let Err(error) = self.clear_pending_reclaim() {
                    log::error!(
                        "the reclaimed entries of the reindexed `{}` remain marked: {error}",
                        index_name.value
                    );
                }
            }
            Err(error) => log::error!(
                "the old entries of the reindexed `{}` were not freed: {error}",
                index_name.value
            ),
        }
        Ok(QueryResult::of_message(format!(
            "reindexed index {} on {}",
            index_name.value, collection_name.value
        )))
    }

    fn reindex_collection(&self, collection_name: &Name, source: &str) -> SpydResult<QueryResult> {
        let collection = self.existing(collection_name, source)?;
        let indexes: Vec<String> = collection
            .indexes
            .iter()
            .map(|index| index.name.clone())
            .collect();
        for index in &indexes {
            self.reindex_index(
                &Name::new(index.clone(), collection_name.span),
                collection_name,
                source,
            )?;
        }
        Ok(QueryResult::of_message(format!(
            "reindexed {} indexes on {}",
            indexes.len(),
            collection_name.value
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
    ) -> SpydResult<QueryResult> {
        let _catalog = self.catalog_lock.write();
        let collection = self.existing(collection_name, source)?;
        let lock = self.lock_of(collection.id);
        let _collection = lock.write();
        self.build_index(collection_name, definition, source)?;
        Ok(QueryResult::of_message(format!(
            "created index {} on {}",
            definition.name.value, collection_name.value
        )))
    }

    /// The collection called `name`, or the error that it does not exist.
    fn existing(&self, name: &Name, source: &str) -> SpydResult<Arc<CollectionSchema>> {
        self.catalog
            .load()
            .collection(name)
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
    ) -> SpydResult<()> {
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
                SpydError::Query(QueryError::TypeError(message)) => {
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
    ) -> SpydResult<QueryResult> {
        let _catalog = self.catalog_lock.write();
        let collection = self.existing(collection_name, source)?;
        let lock = self.lock_of(collection.id);
        let _collection = lock.write();
        if collection.index(&name.value).is_none() && if_exists {
            return Ok(QueryResult::of_message(format!(
                "index {} does not exist",
                name.value
            )));
        }
        if let Some(index) = collection.index(&name.value) {
            self.catalog.load().check_index_not_referenced(
                &collection,
                index,
                source,
                name.span,
            )?;
            collection.check_index_not_excluded(index, source, name.span)?;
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
    fn alter(&self, alter: &crate::ast::AlterCollection, source: &str) -> SpydResult<QueryResult> {
        use crate::ast::CollectionChange;
        let _catalog = self.catalog_lock.write();
        let collection = self.existing(&alter.name, source)?;
        let lock = self.lock_of(collection.id);
        let _collection = lock.write();
        for change in &alter.changes {
            if let CollectionChange::AddIndex(index) = change {
                self.build_index(&alter.name, index, source)?;
                continue;
            }
            let mut changed = CollectionSchema::clone(&*self.existing(&alter.name, source)?);
            let mut reclaimed_index = None;
            match change {
                CollectionChange::AddField(field) => {
                    let catalog = self.catalog.load();
                    changed.add_field(&catalog, field, source)?;
                    let added = changed.fields.last_mut().expect("the field was added");
                    // The rows that exist hold the default, computed now.
                    if let Some(text) = added.default.clone() {
                        let expr =
                            crate::analyzer::default_expression(&text, &added.data_type, &catalog)?;
                        let context = Context::new(&[], Database::now());
                        let value =
                            crate::types::coerce(&expr.eval(&[], &context)?, &added.data_type)?;
                        added.missing = (!matches!(value, Value::Null)).then_some(value);
                    }
                }
                CollectionChange::DropField(name) => {
                    self.catalog.load().check_field_not_masked(
                        &changed,
                        &name.value,
                        source,
                        name.span,
                    )?;
                    if let Some(field) = changed.field(&name.value) {
                        self.catalog
                            .load()
                            .check_field_not_referenced(&changed, field.id, source, name.span)?;
                    }
                    changed.drop_field(name, source)?;
                }
                CollectionChange::RenameField { from, to } => {
                    changed.rename_field(from, to, source)?;
                }
                CollectionChange::DropIndex(name) => {
                    if let Some(index) = changed.index(&name.value) {
                        self.catalog
                            .load()
                            .check_index_not_referenced(&changed, index, source, name.span)?;
                        changed.check_index_not_excluded(index, source, name.span)?;
                    }
                    reclaimed_index = changed.index(&name.value).map(|index| index.id);
                    changed.drop_index(name, source)?;
                }
                CollectionChange::AddForeignKey(definition) => {
                    let catalog = self.catalog.load();
                    changed.add_foreign_key(definition, &catalog, source)?;
                    let constraint = changed
                        .foreign_keys
                        .last()
                        .expect("the constraint was added");
                    self.verify_foreign_key(
                        &self.engine,
                        &changed,
                        constraint,
                        source,
                        definition.span,
                    )?;
                }
                CollectionChange::DropForeignKey(name) => {
                    changed.drop_foreign_key(name, source)?;
                }
                CollectionChange::AddExclusion(definition) => {
                    changed.add_exclusion(definition, source)?;
                    let constraint = changed
                        .exclusion_constraints
                        .last()
                        .expect("the constraint was added");
                    self.verify_exclusion(
                        &self.engine,
                        &changed,
                        constraint,
                        source,
                        definition.span,
                    )?;
                }
                CollectionChange::DropExclusion(name) => {
                    changed.drop_exclusion(name, source)?;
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

    /// Check that every row of `collection` names a parent row of
    /// `constraint`, which is about to be added to it.
    ///
    /// A constraint that is added to a collection that holds rows promises
    /// something about rows that it did not write, so the rows are read. The
    /// rows of every tenant are read, because the constraint holds for all of
    /// them; a check that cannot finish inside the budget of a statement
    /// refuses the change instead of installing a constraint that some rows
    /// do not satisfy.
    fn verify_foreign_key(
        &self,
        store: &dyn crate::store::Store,
        collection: &CollectionSchema,
        constraint: &crate::catalog::ForeignKeySchema,
        source: &str,
        span: crate::token::Span,
    ) -> SpydResult<()> {
        let catalog = self.catalog.load();
        let budget = Budget::new(self.limits.max_query_memory);
        for tenant in self.tenants()? {
            let resolved = crate::foreign::ForeignKey::resolve(&catalog, collection, constraint)?
                .with_context(self.keyring(), tenant);
            let codec = RowCodec::new(Arc::new(collection.clone()))
                .with_keyring(self.keyring())
                .with_tenant(tenant);
            let prefix = codec.row_prefix();
            let end = prefix_end(&prefix);
            let mut start = prefix;
            loop {
                budget.check_deadline()?;
                let batch = store.scan_batch(&start, end.as_deref(), 256)?;
                for (key, value) in &batch.entries {
                    let row = codec.decode_stored(store, key, value, None)?;
                    if let Err(error) = crate::foreign::check_row(
                        store,
                        &codec,
                        std::slice::from_ref(&resolved),
                        &row,
                    ) {
                        return Err(semantic_error(
                            source,
                            span,
                            format!(
                                "the rows that `{}` holds already do not satisfy the constraint: \
                                 {}",
                                collection.name,
                                crate::write::plain(&error)
                            ),
                        ));
                    }
                }
                match batch.resume {
                    Some(next) => start = next,
                    None => break,
                }
            }
        }
        Ok(())
    }

    /// Check that the rows of every tenant satisfy `constraint`, which is
    /// about to be added to `collection`.
    ///
    /// A constraint that is added to a collection that holds rows promises
    /// something about rows that it did not write, so the rows are read. The
    /// rows of every tenant are read, because the constraint holds for all of
    /// them. A check that cannot finish inside the budget of a statement
    /// refuses the change instead of installing a constraint that some rows do
    /// not satisfy.
    fn verify_exclusion(
        &self,
        store: &dyn crate::store::Store,
        collection: &CollectionSchema,
        constraint: &crate::catalog::ExclusionSchema,
        source: &str,
        span: crate::token::Span,
    ) -> SpydResult<()> {
        let budget = Budget::new(self.limits.max_query_memory);
        for tenant in self.tenants()? {
            let codec = RowCodec::new(Arc::new(collection.clone()))
                .with_keyring(self.keyring())
                .with_tenant(tenant);
            let exclusion = crate::exclusion::Exclusion::resolve(constraint, &codec)?;
            let mut needed = vec![false; codec.fields.len()];
            for &id in &constraint.fields {
                needed[codec.position(id)] = true;
            }
            let mut seen: HashSet<Vec<u8>> = HashSet::new();
            let prefix = codec.row_prefix();
            let end = prefix_end(&prefix);
            let mut start = prefix;
            let mut read = 0usize;
            loop {
                budget.check_deadline()?;
                let batch = store.scan_batch(&start, end.as_deref(), 256)?;
                for (key, value) in &batch.entries {
                    read += 1;
                    if read > crate::exclusion::MAX_SCAN_ROWS {
                        return Err(semantic_error(
                            source,
                            span,
                            format!(
                                "the rows that `{}` holds cannot be checked against the exclusion \
                                 constraint `{}`: more than {} rows had to be read",
                                collection.name,
                                constraint.name,
                                crate::exclusion::MAX_SCAN_ROWS
                            ),
                        ));
                    }
                    let row = codec.decode_stored(store, key, value, Some(&needed))?;
                    let Some(values) = exclusion.key(&codec, &row)? else {
                        continue;
                    };
                    budget.take(values.len() + 48)?;
                    if !seen.insert(values) {
                        return Err(semantic_error(
                            source,
                            span,
                            format!(
                                "the rows that `{}` holds already agree on the fields that the \
                                 exclusion constraint `{}` spans; change or remove one of them \
                                 before you add the constraint",
                                collection.name, constraint.name
                            ),
                        ));
                    }
                }
                match batch.resume {
                    Some(next) => start = next,
                    None => break,
                }
            }
        }
        Ok(())
    }

    fn fill_index(
        &self,
        collection: &Arc<CollectionSchema>,
        index: &crate::catalog::IndexSchema,
        schema: &CollectionSchema,
    ) -> SpydResult<()> {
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
    ) -> SpydResult<()> {
        let codec = RowCodec::new(Arc::new(schema.clone()))
            .with_keyring(self.keyring())
            .with_tenant(tenant);
        let store = VersionedStore::new(&self.engine, &self.clock, u64::MAX);
        self.fill_index_rows(&store, &codec, collection, index)?;
        if let Some(tenant) = tenant {
            self.refresh_tenant_usage(tenant)?;
        }
        Ok(())
    }

    /// Write the entries of `index` for every row that `codec` reads through
    /// `store`, and, for a full-text index, the corpus that its score needs.
    ///
    /// An index of a key writes one entry for each row. A full-text index
    /// writes one posting for each word of a row; its corpus is written last,
    /// in the same pass. The index is marked building in the catalog while
    /// this runs, so no reader uses it before it is whole.
    fn fill_index_rows(
        &self,
        store: &dyn crate::store::Store,
        codec: &RowCodec,
        collection: &CollectionSchema,
        index: &crate::catalog::IndexSchema,
    ) -> SpydResult<()> {
        let prefix = codec.row_prefix();
        let end = prefix_end(&prefix);
        let mut batch: Vec<BatchOperation> = Vec::new();
        let mut used = 0usize;
        let mut pending: HashSet<Vec<u8>> = HashSet::new();
        let mut ft_deltas: HashMap<Option<u8>, crate::fulltext::CorpusDelta> = HashMap::new();
        let mut vectors: Vec<(Vec<u8>, Vec<f32>)> = Vec::new();
        let mut start = prefix.clone();
        loop {
            let scanned = store.scan_batch(&start, end.as_deref(), 512)?;
            for (key, value) in &scanned.entries {
                let row = codec.decode_stored(store, key, value, None)?;
                if index.kind.is_vector() {
                    let Some((entry, value)) =
                        crate::vector_index::entry_for_row(codec, index, &row)?
                    else {
                        continue;
                    };
                    crate::write::check_entry(
                        &entry,
                        &value,
                        &format!("an entry of the vector index `{}`", index.name),
                    )?;
                    let vector_prefix = crate::vector_index::entries_prefix(codec, index);
                    let primary =
                        crate::vector_index::entry_primary(&entry, &vector_prefix)?.to_vec();
                    vectors.push((primary, crate::vector_index::decode_vector(&value)?));
                    if vectors.len() > crate::vector_index::MAX_CANDIDATES {
                        return Err(QueryError::ResourceBudgetExceeded(format!(
                            "the vector index `{}` holds more than the {} vectors that one build \
                             may hold; build it from fewer rows",
                            index.name,
                            crate::vector_index::MAX_CANDIDATES
                        ))
                        .into());
                    }
                    used += entry.len() + value.len() + 9;
                    batch.push(BatchOperation::Put { key: entry, value });
                    if used > spyd_storage::MAX_BATCH_PAYLOAD / 2 {
                        store.write_batch(&batch)?;
                        batch.clear();
                        used = 0;
                    }
                    continue;
                }
                if index.kind.is_graph() {
                    for (key, value) in crate::graph_index::entries_for_row(codec, index, &row)? {
                        crate::write::check_entry(
                            &key,
                            &value,
                            &format!("an entry of the graph index `{}`", index.name),
                        )?;
                        used += key.len() + value.len() + 9;
                        batch.push(BatchOperation::Put { key, value });
                        if used > spyd_storage::MAX_BATCH_PAYLOAD / 2 {
                            store.write_batch(&batch)?;
                            batch.clear();
                            used = 0;
                        }
                    }
                    continue;
                }
                if index.kind.is_fulltext() {
                    let (entries, analyses) =
                        crate::fulltext::postings_and_analyses(codec, index, &row)?;
                    for (slot, analyzed) in analyses {
                        ft_deltas.entry(slot).or_default().merge(
                            crate::fulltext::CorpusDelta::between(None, analyzed.as_ref()),
                        );
                    }
                    for (key, value) in entries {
                        crate::write::check_entry(
                            &key,
                            &value,
                            &format!("an entry of the full-text index `{}`", index.name),
                        )?;
                        used += key.len() + value.len() + 9;
                        batch.push(BatchOperation::Put { key, value });
                        if used > spyd_storage::MAX_BATCH_PAYLOAD / 2 {
                            store.write_batch(&batch)?;
                            batch.clear();
                            used = 0;
                        }
                    }
                    continue;
                }
                let entry = codec.index_key(index, &row)?;
                if entry.len() > spyd_storage::MAX_KEY_SIZE {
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
                if used > spyd_storage::MAX_BATCH_PAYLOAD / 2 {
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
        if index.kind.is_fulltext() {
            for (slot, delta) in ft_deltas {
                crate::fulltext::apply_corpus_delta_for(
                    store, codec, index, slot, delta, &mut batch,
                )?;
            }
            batch.push(BatchOperation::Put {
                key: crate::fulltext::natural_ready_key(codec, index),
                value: Vec::new(),
            });
        }
        if index.kind.is_vector() {
            // The graph is built from the vectors that the rows hold, in the
            // order of their primary keys, so a rebuild of the index from
            // the same rows produces the same graph. The flat entries were
            // already written above; the graph reaches the store in batches
            // of its own, before the index is marked ready.
            let dimensions = crate::vector_index::expected_dimensions(codec, index)?;
            let prefix = codec.index_prefix_of(index.id);
            for metric in crate::hnsw::METRICS {
                let mut builder = crate::hnsw::Builder::new(prefix.clone(), dimensions, metric);
                for (primary, vector) in &vectors {
                    builder.insert(primary.clone(), vector.clone())?;
                }
                let (_, operations) = builder.finish()?;
                for operation in operations {
                    if let BatchOperation::Put { key, value } = &operation {
                        crate::write::check_entry(
                            key,
                            value,
                            &format!("a node of the vector index `{}`", index.name),
                        )?;
                    }
                    used += operation.encoded_len();
                    batch.push(operation);
                    if used > spyd_storage::MAX_BATCH_PAYLOAD / 2 {
                        store.write_batch(&batch)?;
                        batch.clear();
                        used = 0;
                    }
                }
            }
        }
        if !batch.is_empty() {
            store.write_batch(&batch)?;
        }
        Ok(())
    }

    /// Remove the indexes that a crash left building.
    fn remove_unfinished_indexes(&self) -> SpydResult<()> {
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

    fn partition_report(&self, catalog: &Catalog, tenant: Option<u64>) -> SpydResult<QueryResult> {
        let columns = [
            column("schema", DataType::Text),
            column("collection", DataType::Text),
            column("format", DataType::Text),
            column("partition_field", DataType::Text),
            column("buckets", DataType::U64),
            column("populated_buckets", DataType::U64),
            column("rows", DataType::U64),
        ];
        let mut collections: Vec<&Arc<CollectionSchema>> = catalog.collections().collect();
        collections
            .sort_by(|left, right| (&left.schema, &left.name).cmp(&(&right.schema, &right.name)));
        let mut rows = Vec::with_capacity(collections.len());
        for collection in collections {
            let partitioned =
                collection.partition_format != crate::catalog::PARTITION_FORMAT_LEGACY;
            let range = collection.partition_format == crate::catalog::PARTITION_FORMAT_RANGE;
            let list = collection.partition_format == crate::catalog::PARTITION_FORMAT_LIST;
            let buckets = if range {
                collection.partition_bounds.len() as u64 + 1
            } else if list {
                collection.partition_values.len() as u64 + 1
            } else if partitioned {
                u64::from(crate::partition::PARTITION_BUCKETS)
            } else {
                1
            };
            let partition_field = collection
                .partition_by
                .and_then(|id| collection.field_by_id(id))
                .map(|field| field.name.clone())
                .unwrap_or_default();
            let codec = RowCodec::new(Arc::clone(collection)).with_tenant(tenant);
            let mut count = 0u64;
            let mut populated = 0u64;
            for bucket in 0..buckets {
                let prefix = codec.row_prefix_for(bucket as u32);
                let bucket_rows = self.count_prefix(&prefix)?;
                if bucket_rows > 0 {
                    populated += 1;
                }
                count = count.saturating_add(bucket_rows);
            }
            rows.push(vec![
                Value::Text(Arc::from(collection.schema.as_str())),
                Value::Text(Arc::from(collection.name.as_str())),
                Value::Text(Arc::from(if range {
                    "range"
                } else if list {
                    "list"
                } else if partitioned {
                    "hash"
                } else {
                    "legacy"
                })),
                Value::Text(Arc::from(partition_field)),
                Value::U64(buckets),
                Value::U64(populated),
                Value::U64(count),
            ]);
        }
        Ok(QueryResult::of_rows(&columns, rows))
    }

    fn count_prefix(&self, prefix: &[u8]) -> SpydResult<u64> {
        let end = prefix_end(prefix);
        let mut count = 0;
        for entry in self.engine.range(prefix, end.as_deref(), 1_024) {
            entry?;
            count += 1;
        }
        Ok(count)
    }

    fn report(
        &self,
        report: &SystemReport,
        catalog: &Catalog,
        session: &Session,
    ) -> SpydResult<QueryResult> {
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
            SystemReport::Catalog => catalog_metrics(catalog),
            SystemReport::Security => security_metrics(catalog),
            SystemReport::All => {
                let mut all = vec![
                    metric("buffer_pool.hits", stats.pool_hits),
                    metric("buffer_pool.misses", stats.pool_misses),
                    metric("wal.last_lsn", stats.last_lsn),
                    metric("wal.segments", stats.wal_segments as u64),
                    metric("storage.allocated_pages", stats.allocated_pages),
                    metric("storage.free_pages", stats.free_pages),
                ];
                let access = self.engine.access_stats();
                all.push(metric("access.tracked_pages", access.len() as u64));
                all.push(metric(
                    "access.hot_pages",
                    access.iter().filter(|page| page.hot).count() as u64,
                ));
                all.extend(catalog_metrics(catalog));
                all.extend(security_metrics(catalog));
                all
            }
            SystemReport::Indexes => return Ok(index_report(catalog)),
            SystemReport::Access => {
                let columns = [
                    column("page", DataType::U64),
                    column("reads", DataType::U64),
                    column("writes", DataType::U64),
                    column("last_access_micros", DataType::U64),
                    column("class", DataType::Text),
                ];
                let rows = self
                    .engine
                    .access_stats()
                    .into_iter()
                    .map(|page| {
                        vec![
                            Value::U64(page.page_id),
                            Value::U64(page.reads),
                            Value::U64(page.writes),
                            Value::U64(page.last_access_micros),
                            text(if page.hot { "hot" } else { "cold" }),
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
            }
            SystemReport::Partitions => {
                return self.partition_report(catalog, self.tenant_of(session));
            }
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
            SystemReport::Collations => {
                let columns = [
                    column("name", DataType::Text),
                    column("case_insensitive", DataType::Bool),
                    column("key_capable", DataType::Bool),
                    column("rules", DataType::Text),
                ];
                let rows = crate::collation::Collation::catalog()
                    .into_iter()
                    .map(|collation| {
                        vec![
                            text(collation.as_str()),
                            Value::Bool(collation.is_nocase()),
                            Value::Bool(collation.is_key_capable()),
                            text(collation.rules()),
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
            }
            SystemReport::Collection { schema, name } => {
                let collection = catalog
                    .collection_in(schema, name)
                    .cloned()
                    .ok_or_else(|| SpydError::from(QueryError::CollectionNotFound(name.clone())))?;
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
            SystemReport::StreamJobs => {
                let columns = [
                    column("name", DataType::Text),
                    column("stream", DataType::Text),
                    column("window", DataType::Text),
                    column("sink", DataType::Text),
                    column("every_s", DataType::U64),
                    column("cursor", DataType::U64),
                    column("watermark", DataType::Timestamp),
                    column("last_run", DataType::Timestamp),
                    column("last_windows", DataType::U64),
                    column("last_error", DataType::Text),
                ];
                let mut jobs: Vec<&crate::streamjob::StreamJobSchema> =
                    catalog.stream_jobs().collect();
                jobs.sort_by(|left, right| left.name.cmp(&right.name));
                let rows = jobs
                    .into_iter()
                    .map(|job| {
                        vec![
                            text(&job.display()),
                            text(&job.stream),
                            text(&match job.window {
                                // A session's gap is its length and it has no
                                // slide, so reporting one would be a number the
                                // declaration never had.
                                crate::streamjob::WindowKind::Session => {
                                    format!("session {}s", job.window_micros / 1_000_000)
                                }
                                _ => format!(
                                    "{} {}s/{}s",
                                    job.window.as_str(),
                                    job.window_micros / 1_000_000,
                                    job.slide_micros / 1_000_000
                                ),
                            }),
                            text(&job.sink),
                            Value::U64((job.every_micros / 1_000_000).max(0) as u64),
                            Value::U64(job.cursor),
                            if job.watermark == 0 {
                                Value::Null
                            } else {
                                Value::Timestamp(job.watermark)
                            },
                            if job.last_run_micros == 0 {
                                Value::Null
                            } else {
                                Value::Timestamp(job.last_run_micros)
                            },
                            Value::U64(job.last_rows),
                            job.last_error.as_deref().map(text).unwrap_or(Value::Null),
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
            }
            SystemReport::Pipelines => {
                let columns = [
                    column("name", DataType::Text),
                    column("source", DataType::Text),
                    column("sink", DataType::Text),
                    column("on_error", DataType::Text),
                    column("every_s", DataType::U64),
                    column("checkpoint", DataType::Text),
                    column("last_run", DataType::Timestamp),
                    column("last_rows", DataType::U64),
                    column("last_error", DataType::Text),
                ];
                let mut pipelines: Vec<&crate::pipeline::PipelineSchema> =
                    catalog.pipelines().collect();
                pipelines.sort_by(|left, right| left.name.cmp(&right.name));
                let rows = pipelines
                    .into_iter()
                    .map(|pipeline| {
                        let checkpoint = pipeline
                            .checkpoint
                            .iter()
                            .map(|(partition, offset)| format!("{partition}:{offset}"))
                            .collect::<Vec<_>>()
                            .join(",");
                        vec![
                            text(&pipeline.display()),
                            text(&format!(
                                "{} {}",
                                pipeline.source_kind, pipeline.source_location
                            )),
                            text(&pipeline.sink),
                            text(pipeline.on_error.as_str()),
                            Value::U64((pipeline.every_micros / 1_000_000).max(0) as u64),
                            text(&checkpoint),
                            if pipeline.last_run_micros == 0 {
                                Value::Null
                            } else {
                                Value::Timestamp(pipeline.last_run_micros)
                            },
                            Value::U64(pipeline.last_rows),
                            pipeline
                                .last_error
                                .as_deref()
                                .map(text)
                                .unwrap_or(Value::Null),
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
            }
            SystemReport::Transforms => {
                let columns = [
                    column("name", DataType::Text),
                    column("source", DataType::Text),
                    column("target", DataType::Text),
                    column("mode", DataType::Text),
                    column("every_s", DataType::U64),
                    column("last_run", DataType::Timestamp),
                    column("last_rows", DataType::U64),
                    column("last_error", DataType::Text),
                ];
                let mut transforms: Vec<&crate::transform::TransformSchema> =
                    catalog.transforms().collect();
                transforms.sort_by(|left, right| left.name.cmp(&right.name));
                let rows = transforms
                    .into_iter()
                    .map(|transform| {
                        vec![
                            text(&transform.display()),
                            text(&transform.source),
                            text(&transform.target),
                            text(transform.mode.as_str()),
                            Value::U64((transform.every_micros / 1_000_000).max(0) as u64),
                            if transform.last_run_micros == 0 {
                                Value::Null
                            } else {
                                Value::Timestamp(transform.last_run_micros)
                            },
                            Value::U64(transform.last_rows),
                            transform
                                .last_error
                                .as_deref()
                                .map(text)
                                .unwrap_or(Value::Null),
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
            }
            SystemReport::DataStreams => {
                let columns = [
                    column("name", DataType::Text),
                    column("collection", DataType::Text),
                    column("time_field", DataType::Text),
                    column("stages", DataType::Text),
                    column("last_run", DataType::Timestamp),
                ];
                let mut streams: Vec<&crate::catalog::DataStreamSchema> =
                    catalog.data_streams().collect();
                streams.sort_by(|left, right| left.name.cmp(&right.name));
                let rows = streams
                    .into_iter()
                    .map(|stream| {
                        vec![
                            text(&stream.display()),
                            text(&stream.collection),
                            text(&stream.time_field),
                            text(
                                &stream
                                    .stages
                                    .iter()
                                    .map(|stage| match stage.after_micros {
                                        Some(after) => {
                                            format!("{} after {}s", stage.name, after / 1_000_000)
                                        }
                                        None => stage.name.clone(),
                                    })
                                    .collect::<Vec<_>>()
                                    .join(", "),
                            ),
                            if stream.last_run_micros == 0 {
                                Value::Null
                            } else {
                                Value::Timestamp(stream.last_run_micros)
                            },
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
            }
            SystemReport::ChangeStreams => {
                let columns = [
                    column("name", DataType::Text),
                    column("collection", DataType::Text),
                    column("kinds", DataType::Text),
                    column("cursor", DataType::U64),
                    column("lag", DataType::U64),
                ];
                let log = self.open_logical_stream().ok();
                let last = log
                    .as_ref()
                    .map(|log| log.status().last_sequence)
                    .unwrap_or(0);
                let mut streams: Vec<&crate::catalog::ChangeStreamSchema> =
                    catalog.change_streams().collect();
                streams.sort_by(|left, right| left.name.cmp(&right.name));
                let rows = streams
                    .into_iter()
                    .map(|stream| {
                        vec![
                            text(&stream.display()),
                            text(stream.collection.as_deref().unwrap_or("*")),
                            text(&if stream.kinds.is_empty() {
                                "insert, update, delete".to_owned()
                            } else {
                                stream.kinds.join(", ")
                            }),
                            Value::U64(stream.cursor),
                            // How many committed changes this consumer has not
                            // read yet, which is the number that says whether
                            // it is keeping up.
                            Value::U64(last.saturating_sub(stream.cursor)),
                        ]
                    })
                    .collect();
                return Ok(QueryResult::of_rows(&columns, rows));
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

fn report_metric(name: &str, value: u64) -> Vec<Value> {
    vec![Value::Text(Arc::from(name)), Value::U64(value)]
}

fn catalog_metrics(catalog: &Catalog) -> Vec<Vec<Value>> {
    let security = catalog.security();
    let mut fields = 0u64;
    let mut indexes = 0u64;
    for collection in catalog.collections() {
        fields += collection.live_fields().count() as u64;
        indexes += collection.indexes.len() as u64;
    }
    vec![
        report_metric("schemas", catalog.schemas().count() as u64),
        report_metric("collections", catalog.collections().count() as u64),
        report_metric("fields", fields),
        report_metric("indexes", indexes),
        report_metric("types", catalog.composite_types().count() as u64),
        report_metric("views", security.views.len() as u64),
        report_metric(
            "materialized_views",
            security
                .views
                .values()
                .filter(|view| view.materialized)
                .count() as u64,
        ),
        report_metric("functions", security.functions.len() as u64),
        report_metric("procedures", security.procedures.len() as u64),
        report_metric("triggers", security.triggers.len() as u64),
        report_metric("sequences", security.sequences.len() as u64),
    ]
}

fn security_metrics(catalog: &Catalog) -> Vec<Vec<Value>> {
    let security = catalog.security();
    let masked_fields: usize = security
        .policies
        .values()
        .map(|policy| policy.masks.len())
        .sum();
    let encrypted_fields: usize = catalog
        .collections()
        .flat_map(|collection| collection.live_fields())
        .filter(|field| field.encrypted)
        .count();
    let field_grants: usize = security
        .roles
        .values()
        .flat_map(|role| &role.rules)
        .flat_map(|rule| rule.fields.values())
        .map(Vec::len)
        .sum();
    vec![
        report_metric("roles", security.roles.len() as u64),
        report_metric("policies", security.policies.len() as u64),
        report_metric("masked_fields", masked_fields as u64),
        report_metric("encrypted_fields", encrypted_fields as u64),
        report_metric("field_grants", field_grants as u64),
    ]
}

fn index_report(catalog: &Catalog) -> QueryResult {
    let columns = [
        column("collection", DataType::Text),
        column("schema", DataType::Text),
        column("index", DataType::Text),
        column("kind", DataType::Text),
        column("fields", DataType::Text),
        column("unique", DataType::Bool),
        column("building", DataType::Bool),
    ];
    let mut collections: Vec<&Arc<CollectionSchema>> = catalog.collections().collect();
    collections
        .sort_by(|left, right| (&left.schema, &left.name).cmp(&(&right.schema, &right.name)));
    let mut rows = Vec::new();
    for collection in collections {
        for index in &collection.indexes {
            let fields = index
                .fields
                .iter()
                .filter_map(|id| collection.field_by_id(*id).map(|field| field.name.clone()))
                .collect::<Vec<_>>()
                .join(",");
            rows.push(vec![
                Value::Text(Arc::from(collection.name.as_str())),
                Value::Text(Arc::from(collection.schema.as_str())),
                Value::Text(Arc::from(index.name.as_str())),
                Value::Text(Arc::from(index.kind.as_str())),
                Value::Text(Arc::from(fields)),
                Value::Bool(index.unique),
                Value::Bool(index.building),
            ]);
        }
    }
    QueryResult::of_rows(&columns, rows)
}

// Resolve aliases and relative configuration before comparing paths. A new
// target may not exist yet, so resolve its nearest existing ancestor.
fn resolved_path(path: &Path) -> std::io::Result<PathBuf> {
    match path.canonicalize() {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let name = path.file_name().ok_or(error)?;
            let parent = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            Ok(resolved_path(parent)?.join(name))
        }
        Err(error) => Err(error),
    }
}

fn paths_overlap(first: &Path, second: &Path) -> SpydResult<bool> {
    let first = resolved_path(first)?;
    let second = resolved_path(second)?;
    Ok(first.starts_with(&second) || second.starts_with(&first))
}

fn read_backup_metadata(path: &Path) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    const MAX_METADATA: usize = 1024 * 1024;
    let mut bytes = Vec::new();
    spyd_storage::security::open_regular_file(path)?
        .take((MAX_METADATA + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_METADATA {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "backup metadata exceeds 1 MiB",
        ));
    }
    Ok(bytes)
}

fn copy_private_file(source: &Path, destination: &Path) -> SpydResult<()> {
    let mut input = spyd_storage::security::open_regular_file(source)?;
    let mut output = spyd_storage::security::open_private_file(destination)?;
    std::io::copy(&mut input, &mut output)?;
    output.sync_all()?;
    Ok(())
}

const BACKUP_CHECKSUM_FILE: &str = "backup.sha256";

fn require_backup_keys(manifest: &BackupManifest, config: &SpydConfig) -> SpydResult<()> {
    require_encryption_keys(
        manifest.storage_encrypted,
        manifest.column_encrypted,
        "backup",
        config,
    )
}

fn require_encryption_keys(
    storage_encrypted: bool,
    column_encrypted: bool,
    what: &str,
    config: &SpydConfig,
) -> SpydResult<()> {
    if storage_encrypted && config.storage.encryption_key_path.is_none() {
        return Err(SpydError::InvalidArgument(format!(
            "the {what} is storage-encrypted; configure storage.encryption_key_path before opening it"
        )));
    }
    if column_encrypted
        && (!config.security.column_encryption_enabled || config.security.master_key_path.is_none())
    {
        return Err(SpydError::InvalidArgument(format!(
            "the {what} has encrypted columns; configure security.master_key_path and \
             security.column_encryption_enabled before opening it"
        )));
    }
    Ok(())
}

/// The digest of every file in a backup except the checksum file itself.
///
/// The digest covers the relative path and length of each file as well as its
/// bytes, so renaming a file, truncating one, and changing one are all
/// detected. It is an integrity check, not a keyed signature; encrypted
/// backups still require their keyring.
fn backup_digest(root: &Path) -> SpydResult<String> {
    let mut files = Vec::new();
    collect_backup_files(root, Path::new(""), &mut files)?;
    files.sort_by(|left, right| left.0.cmp(&right.0));
    let mut digest = Sha256::new();
    for (relative, path) in files {
        let bytes = std::fs::read(&path).map_err(|error| {
            SpydError::Internal(format!(
                "the backup file {} cannot be read: {error}",
                path.display()
            ))
        })?;
        digest.update(relative.as_bytes());
        digest.update([0]);
        digest.update((bytes.len() as u64).to_le_bytes());
        digest.update(&bytes);
    }
    let digest = digest.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok(hex)
}

fn collect_backup_files(
    root: &Path,
    relative: &Path,
    files: &mut Vec<(String, PathBuf)>,
) -> SpydResult<()> {
    let path = root.join(relative);
    let mut entries: Vec<_> = std::fs::read_dir(&path)
        .map_err(|error| {
            SpydError::Internal(format!(
                "the backup {} cannot be read: {error}",
                path.display()
            ))
        })?
        .collect::<Result<_, _>>()
        .map_err(|error| SpydError::Internal(format!("the backup cannot be read: {error}")))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name();
        let child = relative.join(&name);
        let kind = entry.file_type().map_err(|error| {
            SpydError::Internal(format!(
                "the backup {} cannot be read: {error}",
                child.display()
            ))
        })?;
        if kind.is_dir() {
            collect_backup_files(root, &child, files)?;
        } else if kind.is_file() && name != BACKUP_CHECKSUM_FILE {
            files.push((child.to_string_lossy().replace('\\', "/"), entry.path()));
        }
    }
    Ok(())
}

fn write_backup_checksum(root: &Path) -> SpydResult<()> {
    let digest = backup_digest(root)?;
    let mut file = spyd_storage::security::open_private_file(&root.join(BACKUP_CHECKSUM_FILE))?;
    file.write_all(digest.as_bytes())
        .and_then(|()| file.write_all(b"\n"))
        .and_then(|()| file.sync_all())
        .map_err(SpydError::Io)
}

fn verify_backup_checksum(source: &Path, manifest: &BackupManifest) -> SpydResult<()> {
    if manifest.format < 2 {
        return Ok(());
    }
    let expected = read_backup_metadata(&source.join(BACKUP_CHECKSUM_FILE)).map_err(|error| {
        SpydError::Internal(format!(
            "the backup checksum {} cannot be read: {error}",
            source.join(BACKUP_CHECKSUM_FILE).display()
        ))
    })?;
    let expected = std::str::from_utf8(&expected)
        .map_err(|_| SpydError::Internal("the backup checksum is not text".to_owned()))?
        .trim();
    let actual = backup_digest(source)?;
    if expected != actual {
        return Err(SpydError::Internal(
            "the backup checksum does not match its files".to_owned(),
        ));
    }
    Ok(())
}

fn copy_store_tree(source: &Path, destination: &Path) -> SpydResult<()> {
    for entry in std::fs::read_dir(source)
        .map_err(|error| SpydError::Internal(format!("the store cannot be read: {error}")))?
    {
        let entry = entry
            .map_err(|error| SpydError::Internal(format!("the store cannot be read: {error}")))?;
        let name = entry.file_name();
        if name == "LOCK" {
            continue;
        }
        let target = destination.join(&name);
        let kind = entry
            .file_type()
            .map_err(|error| SpydError::Internal(format!("the store cannot be read: {error}")))?;
        if kind.is_dir() {
            spyd_storage::security::create_private_directory(&target)?;
            copy_store_tree(&entry.path(), &target)?;
        } else if kind.is_file() {
            copy_private_file(&entry.path(), &target).map_err(|error| {
                SpydError::Internal(format!(
                    "the store file {} cannot be copied: {error}",
                    entry.path().display()
                ))
            })?;
        }
    }
    Ok(())
}

fn copy_wal_archive(source: &Path, destination: &Path) -> SpydResult<()> {
    spyd_storage::security::create_private_directory(destination)?;
    if !source.exists() {
        return Ok(());
    }
    let mut copied_any = false;
    for entry in std::fs::read_dir(source)
        .map_err(|error| SpydError::Internal(format!("the WAL archive cannot be read: {error}")))?
    {
        let entry = entry.map_err(|error| {
            SpydError::Internal(format!("the WAL archive cannot be read: {error}"))
        })?;
        let file_name = entry.file_name();
        if file_name
            .to_str()
            .is_some_and(|name| name == "wal.json" || name.ends_with(".tmp"))
        {
            continue;
        }
        if !entry
            .file_type()
            .map_err(|error| {
                SpydError::Internal(format!("the WAL archive cannot be read: {error}"))
            })?
            .is_file()
        {
            continue;
        }
        let target_path = destination.join(&file_name);
        let mut temp_name = file_name.clone();
        temp_name.push(".tmp");
        let temporary_path = destination.join(temp_name);
        let copy_result = (|| -> std::io::Result<()> {
            let mut reader = spyd_storage::security::open_regular_file(&entry.path())?;
            let mut writer = spyd_storage::security::open_private_file(&temporary_path)
                .map_err(std::io::Error::other)?;
            std::io::copy(&mut reader, &mut writer)?;
            writer.sync_all()?;
            drop(writer);
            #[cfg(windows)]
            {
                let _ = std::fs::remove_file(&target_path);
            }
            std::fs::rename(&temporary_path, &target_path)?;
            Ok(())
        })();
        if let Err(error) = copy_result {
            let _ = std::fs::remove_file(&temporary_path);
            return Err(SpydError::Internal(format!(
                "the WAL archive file {} cannot be copied: {error}",
                entry.path().display()
            )));
        }
        copied_any = true;
    }
    #[cfg(unix)]
    if copied_any {
        std::fs::File::open(destination)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| {
                SpydError::Internal(format!(
                    "the WAL archive directory cannot be synced: {error}"
                ))
            })?;
    }
    let _ = copied_any;
    Ok(())
}

/// Copy the audit manifest and segments (`audit*` files) of a store.
fn copy_audit_files(source: &Path, destination: &Path) -> SpydResult<()> {
    for entry in std::fs::read_dir(source)
        .map_err(|error| SpydError::Internal(format!("the store cannot be read: {error}")))?
    {
        let entry = entry
            .map_err(|error| SpydError::Internal(format!("the store cannot be read: {error}")))?;
        let is_audit = entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("audit"));
        let is_file = entry.file_type().is_ok_and(|kind| kind.is_file());
        if is_audit && is_file {
            copy_private_file(&entry.path(), &destination.join(entry.file_name())).map_err(
                |error| {
                    SpydError::Internal(format!(
                        "the audit file {} cannot be copied: {error}",
                        entry.path().display()
                    ))
                },
            )?;
        }
    }
    Ok(())
}

fn copy_restore_tree(source: &Path, destination: &Path) -> SpydResult<()> {
    for entry in std::fs::read_dir(source)
        .map_err(|error| SpydError::Internal(format!("the backup cannot be read: {error}")))?
    {
        let entry = entry
            .map_err(|error| SpydError::Internal(format!("the backup cannot be read: {error}")))?;
        let name = entry.file_name();
        if name == "LOCK" || name == "wal" {
            continue;
        }
        let target = destination.join(&name);
        let kind = entry
            .file_type()
            .map_err(|error| SpydError::Internal(format!("the backup cannot be read: {error}")))?;
        if kind.is_dir() {
            spyd_storage::security::create_private_directory(&target)?;
            copy_restore_tree(&entry.path(), &target)?;
        } else if kind.is_file() {
            copy_private_file(&entry.path(), &target).map_err(|error| {
                SpydError::Internal(format!(
                    "the backup file {} cannot be copied: {error}",
                    entry.path().display()
                ))
            })?;
        }
    }
    Ok(())
}

/// What [`Database::prepare_distributed`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareOutcome {
    /// The intent is durable and its footprint is locked.
    Prepared,
    /// The transaction was already committed here; nothing was written.
    AlreadyCommitted,
}

/// What [`Database::commit_distributed`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    /// The rows were applied now.
    Committed,
    /// The rows were applied by an earlier call.
    AlreadyCommitted,
}

fn already_decided(transaction: u64, how: &str) -> SpydError {
    QueryError::SerializationConflict(format!(
        "the distributed transaction {transaction} was already {how}; a decision is final"
    ))
    .into()
}

pub(crate) fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_micros() as i64)
        .unwrap_or(0)
}

fn statement_action(statement: &Statement) -> &'static str {
    match &statement.kind {
        StatementKind::CreateMaterializedView { .. } => "create_materialized_view",
        StatementKind::RefreshMaterializedView { .. } => "refresh_materialized_view",
        StatementKind::DropMaterializedView { .. } => "drop_materialized_view",
        StatementKind::Query(_) => "query",
        StatementKind::Explain { .. } => "explain",
        StatementKind::CreateCollection(_) => "create_collection",
        StatementKind::CreateExternalTable(_) => "create_external_table",
        StatementKind::DropExternalTable { .. } => "drop_external_table",
        StatementKind::CreateChangeStream(_) => "create_change_stream",
        StatementKind::ReadChangeStream { .. } => "read_change_stream",
        StatementKind::AckChangeStream { .. } => "ack_change_stream",
        StatementKind::DropChangeStream { .. } => "drop_change_stream",
        StatementKind::CreateDataStream(_) => "create_data_stream",
        StatementKind::DropDataStream { .. } => "drop_data_stream",
        StatementKind::CreateTransform(_) => "create_transform",
        StatementKind::RunTransform { .. } => "run_transform",
        StatementKind::DropTransform { .. } => "drop_transform",
        StatementKind::CreateArchive(_) => "create_archive",
        StatementKind::DropArchive { .. } => "drop_archive",
        StatementKind::CreatePipeline(_) => "create_pipeline",
        StatementKind::RunPipeline { .. } => "run_pipeline",
        StatementKind::DropPipeline { .. } => "drop_pipeline",
        StatementKind::CreateStreamJob(_) => "create_stream_job",
        StatementKind::RunStreamJob { .. } => "run_stream_job",
        StatementKind::DropStreamJob { .. } => "drop_stream_job",
        StatementKind::AlterCollection(_) => "alter_collection",
        StatementKind::DropCollection { .. } => "drop_collection",
        StatementKind::TruncateCollection { .. } => "truncate_collection",
        StatementKind::Maintain => "maintain",
        StatementKind::CreateIndex { .. } => "create_index",
        StatementKind::DropIndex { .. } => "drop_index",
        StatementKind::ReindexIndex { .. } => "reindex_index",
        StatementKind::ReindexCollection { .. } => "reindex_collection",
        StatementKind::CreateSchema { .. } => "create_schema",
        StatementKind::DropSchema { .. } => "drop_schema",
        StatementKind::CreateView { .. } => "create_view",
        StatementKind::DropView { .. } => "drop_view",
        StatementKind::CreateFunction { .. } => "create_function",
        StatementKind::DropFunction { .. } => "drop_function",
        StatementKind::CreateAggregate { .. } => "create_aggregate",
        StatementKind::DropAggregate { .. } => "drop_aggregate",
        StatementKind::CreateProcedure { .. } => "create_procedure",
        StatementKind::CallProcedure { .. } => "call_procedure",
        StatementKind::DropProcedure { .. } => "drop_procedure",
        StatementKind::CreateType { .. } => "create_type",
        StatementKind::DropType { .. } => "drop_type",
        StatementKind::CreateTrigger { .. } => "create_trigger",
        StatementKind::DropTrigger { .. } => "drop_trigger",
        StatementKind::CreateSequence { .. } => "create_sequence",
        StatementKind::DropSequence { .. } => "drop_sequence",
        StatementKind::NextVal { .. } => "nextval",
        StatementKind::Merge(_) => "merge",
        StatementKind::CreateContinuousAggregate(_) => "create_continuous_aggregate",
        StatementKind::CreateRole(_) => "create_role",
        StatementKind::DropRole { .. } => "drop_role",
        StatementKind::DropPolicy { .. } => "drop_policy",
        StatementKind::CreateRulePolicy(_) => "create_rule_policy",
        StatementKind::Policy(_) => "create_policy",
        StatementKind::Audit(_) => "audit",
        StatementKind::GlobalSearch(_) => "global_search",
        StatementKind::Suggest(_) => "suggest",
        StatementKind::GraphMatch(_) => "graph_match",
        StatementKind::Begin => "begin",
        StatementKind::Commit => "commit",
        StatementKind::Rollback => "rollback",
    }
}

impl Database {
    #[allow(clippy::too_many_arguments)]
    fn execute_global_search(
        &self,
        search: &BoundGlobalSearch,
        catalog: &Catalog,
        session: &Session,
        source: &str,
        runtime: &Runtime<'_>,
        max_result_rows: usize,
    ) -> SpydResult<QueryResult> {
        let take: usize = match &search.take {
            None => 20,
            Some(expr) => match crate::types::Number::of(&expr.eval(&[], &runtime.context)?) {
                Some(crate::types::Number::Integer(n)) if (1..=1000).contains(&n) => n as usize,
                _ => {
                    return Err(QueryError::TypeError(
                        "`take` in `search` must be an integer between 1 and 1000".to_owned(),
                    )
                    .into());
                }
            },
        };
        let skip: usize = match &search.skip {
            None => 0,
            Some(expr) => match crate::types::Number::of(&expr.eval(&[], &runtime.context)?) {
                Some(crate::types::Number::Integer(n)) if (0..=100_000).contains(&n) => n as usize,
                _ => {
                    return Err(QueryError::TypeError(
                        "`skip` in `search` must be an integer between 0 and 100000".to_owned(),
                    )
                    .into());
                }
            },
        };
        let min_match: Option<usize> = match &search.min_match {
            None => None,
            Some(expr) => match crate::types::Number::of(&expr.eval(&[], &runtime.context)?) {
                Some(crate::types::Number::Integer(n))
                    if n >= 1 && n <= crate::fulltext::MAX_QUERY_CLAUSES as i128 =>
                {
                    Some(n as usize)
                }
                _ => {
                    return Err(QueryError::TypeError(format!(
                        "`min_match` must be an integer between 1 and {}",
                        crate::fulltext::MAX_QUERY_CLAUSES
                    ))
                    .into());
                }
            },
        };
        let mut boost_map: HashMap<String, f64> = HashMap::with_capacity(search.boosts.len());
        for (name, expr) in &search.boosts {
            let val = expr.eval(&[], &runtime.context)?;
            let Some(num) = crate::types::Number::of(&val).map(|n| n.to_f64()) else {
                return Err(QueryError::TypeError(format!(
                    "boost weight for `{name}` must be a number"
                ))
                .into());
            };
            if !num.is_finite() || num <= 0.0 || num > 1000.0 {
                return Err(QueryError::TypeError(
                    "field boost weights must be finite and in (0, 1000]".to_owned(),
                )
                .into());
            }
            boost_map.insert(name.clone(), num);
        }

        let columns = [
            column("collection", DataType::Text),
            column("id", DataType::Text),
            column("field", DataType::Text),
            column("score", DataType::F64),
            column("snippet", DataType::Text),
            column("document", DataType::Text),
        ];
        let query_val = search.query.eval(&[], &runtime.context)?;
        if matches!(query_val, Value::Null) {
            return Ok(QueryResult::of_rows(&columns, Vec::new()));
        }
        let Some(query_str) = crate::fulltext::text_of(&query_val) else {
            return Err(QueryError::TypeError("the `search` query must be text".to_owned()).into());
        };
        let Some(parsed_query) =
            crate::fulltext::parse_partial_query_with_min_match(query_str, min_match)?
        else {
            return Ok(QueryResult::of_rows(&columns, Vec::new()));
        };

        struct SearchHitRow {
            collection: String,
            id: String,
            field: String,
            score: f64,
            snippet: String,
            document: String,
        }
        let mut all_hits: Vec<SearchHitRow> = Vec::new();

        for entry in &search.collections {
            runtime.budget.check_deadline()?;
            let coll = &entry.collection;
            let mut permitted_fields: Vec<(usize, String)> = Vec::new();
            let mut searchable_fields: Vec<(usize, String, crate::collation::Collation, f64)> =
                Vec::new();
            for (pos, col) in entry.scan.columns.iter().enumerate() {
                if !col.encrypted
                    && security::may_select_field(catalog, session, &coll.name, &col.name)
                {
                    permitted_fields.push((pos, col.name.clone()));
                    if matches!(
                        col.ty,
                        crate::types::Type::Data(DataType::String { .. } | DataType::Text)
                    ) {
                        let boost = boost_map.get(&col.name).copied().unwrap_or(1.0);
                        searchable_fields.push((pos, col.name.clone(), col.collation, boost));
                    }
                }
            }
            if searchable_fields.is_empty() {
                continue;
            }
            let pk_positions: Vec<usize> = coll
                .primary_key
                .iter()
                .filter_map(|pk_id| {
                    let pos = entry.scan.field_ids.iter().position(|id| id == pk_id)?;
                    let col = entry.scan.columns.get(pos)?;
                    (!col.encrypted
                        && security::may_select_field(catalog, session, &coll.name, &col.name))
                    .then_some(pos)
                })
                .collect();

            // When no RLS, dynamic mask, or audit rule applies and every searchable field
            // has a full-text index, narrow to exact/trigram candidate primary keys via
            // cross-field index evaluation before decoding rows through `ScanOperator`.
            // Otherwise run the full secured `Plan::Scan` pipeline.
            let mut indexed_slots: Vec<(crate::catalog::IndexSchema, Option<u8>)> =
                Vec::with_capacity(searchable_fields.len());
            let mut all_indexed = entry.scan.security_filter.is_none()
                && entry.scan.masks.is_empty()
                && entry.scan.audit_rules.is_empty();
            if all_indexed {
                for &(pos, _, _, _) in &searchable_fields {
                    let Some(&field_id) = entry.scan.field_ids.get(pos) else {
                        all_indexed = false;
                        break;
                    };
                    let Some(found) = crate::plan::find_fulltext_index(coll, field_id) else {
                        all_indexed = false;
                        break;
                    };
                    indexed_slots.push(found);
                }
            }
            let mut narrowed_pks: Option<Vec<Vec<u8>>> = None;
            if all_indexed {
                let slot_refs: Vec<(&crate::catalog::IndexSchema, Option<u8>)> =
                    indexed_slots.iter().map(|(idx, ord)| (idx, *ord)).collect();
                let codec = crate::exec::RowCodec::new(Arc::clone(&entry.scan.collection))
                    .with_keyring(runtime.keyring.clone())
                    .with_tenant(runtime.tenant);
                narrowed_pks = crate::exec::eval_cross_field_index_candidates(
                    runtime,
                    &codec,
                    &slot_refs,
                    &parsed_query,
                )?;
            }

            let rows = if let Some(pks) = narrowed_pks {
                crate::exec::collect_scan_by_primary_keys(
                    &entry.scan,
                    runtime,
                    pks,
                    max_result_rows,
                )?
            } else {
                let plan = self.optimize(Plan::Scan(Box::new(entry.scan.clone())));
                let rows = collect(&plan, runtime, usize::MAX)?;
                self.audit_policy_decisions(session, source, &plan)?;
                rows
            };
            if rows.is_empty() {
                continue;
            }
            let coll_display = if coll.schema == crate::catalog::DEFAULT_SCHEMA {
                coll.name.clone()
            } else {
                coll.qualified_name()
            };

            for row in &rows {
                runtime.budget.check_deadline()?;
                let mut analyzed_fields = Vec::with_capacity(searchable_fields.len());
                for (idx, &(pos, _, _, _)) in searchable_fields.iter().enumerate() {
                    if let Some(text_val) = crate::fulltext::text_of(&row[pos]) {
                        analyzed_fields.push((
                            idx,
                            crate::fulltext::analyze_rich(text_val),
                            text_val,
                        ));
                    }
                }
                if analyzed_fields.is_empty() {
                    continue;
                }
                let eval_refs: Vec<(&crate::fulltext::RichAnalyzed, f64)> = analyzed_fields
                    .iter()
                    .map(|&(idx, ref analyzed, _)| (analyzed, searchable_fields[idx].3))
                    .collect();
                let Some((total_score, best_slot)) =
                    crate::fulltext::eval_cross_field_rich(&eval_refs, &parsed_query)
                else {
                    continue;
                };
                let (best_field_idx, _, best_field_text) = analyzed_fields[best_slot];
                let best_field = searchable_fields[best_field_idx].1.clone();
                let snippet = crate::search::snippet_partial(best_field_text, query_str, 160)?;
                let id = format_primary_key_value(row, &pk_positions);
                let document = format_permitted_document_json(row, &permitted_fields);
                all_hits.push(SearchHitRow {
                    collection: coll_display.clone(),
                    id,
                    field: best_field,
                    score: total_score,
                    snippet,
                    document,
                });
            }
        }

        all_hits.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.collection.cmp(&b.collection))
                .then_with(|| a.id.cmp(&b.id))
        });
        let paged: Vec<Row> = all_hits
            .into_iter()
            .skip(skip)
            .take(take)
            .map(|hit| {
                vec![
                    Value::Text(Arc::from(hit.collection)),
                    Value::Text(Arc::from(hit.id)),
                    Value::Text(Arc::from(hit.field)),
                    Value::F64(hit.score),
                    Value::Text(Arc::from(hit.snippet)),
                    Value::Text(Arc::from(hit.document)),
                ]
            })
            .collect();
        Ok(QueryResult::of_rows(&columns, paged))
    }

    fn execute_suggest(
        &self,
        suggest: &BoundSuggest,
        catalog: &Catalog,
        session: &Session,
        source: &str,
        runtime: &Runtime<'_>,
    ) -> SpydResult<QueryResult> {
        let take: usize = match &suggest.take {
            None => 10,
            Some(expr) => match crate::types::Number::of(&expr.eval(&[], &runtime.context)?) {
                Some(crate::types::Number::Integer(n)) if (1..=100).contains(&n) => n as usize,
                _ => {
                    return Err(QueryError::TypeError(
                        "`take` in `suggest` must be an integer between 1 and 100".to_owned(),
                    )
                    .into());
                }
            },
        };
        let columns = [
            column("term", DataType::Text),
            column("collection", DataType::Text),
            column("documents", DataType::U64),
            column("frequency", DataType::U64),
        ];
        let prefix_val = suggest.prefix.eval(&[], &runtime.context)?;
        if matches!(prefix_val, Value::Null) {
            return Ok(QueryResult::of_rows(&columns, Vec::new()));
        }
        let Some(raw_prefix) = crate::fulltext::text_of(&prefix_val) else {
            return Err(
                QueryError::TypeError("the `suggest` prefix must be text".to_owned()).into(),
            );
        };
        let folded_prefix = crate::text_analysis::normalize_folded(raw_prefix);
        if folded_prefix.is_empty() {
            return Ok(QueryResult::of_rows(&columns, Vec::new()));
        }

        struct SuggestRow {
            term: String,
            collection: String,
            documents: u64,
            frequency: u64,
        }
        let mut out: Vec<SuggestRow> = Vec::new();
        let mut read_budget = 0usize;

        for entry in &suggest.collections {
            runtime.budget.check_deadline()?;
            let coll = &entry.collection;
            let mut searchable: Vec<(usize, u16)> = Vec::new();
            for (pos, col) in entry.scan.columns.iter().enumerate() {
                if !col.encrypted
                    && security::may_select_field(catalog, session, &coll.name, &col.name)
                    && matches!(
                        col.ty,
                        crate::types::Type::Data(DataType::String { .. } | DataType::Text)
                    )
                {
                    searchable.push((pos, entry.scan.field_ids[pos]));
                }
            }
            if searchable.is_empty() {
                continue;
            }
            let coll_display = if coll.schema == crate::catalog::DEFAULT_SCHEMA {
                coll.name.clone()
            } else {
                coll.qualified_name()
            };

            let no_row_policy = entry.scan.security_filter.is_none()
                && entry.scan.masks.is_empty()
                && entry.scan.audit_rules.is_empty();
            let codec = RowCodec::new(Arc::clone(coll)).with_tenant(runtime.tenant);
            let mut indexed_slots = Vec::with_capacity(searchable.len());
            let mut all_indexed = no_row_policy;
            if all_indexed {
                for &(_, fid) in &searchable {
                    let Some((idx, ord)) = crate::plan::find_fulltext_index(coll, fid) else {
                        all_indexed = false;
                        break;
                    };
                    if !crate::fulltext::has_natural_postings(runtime.engine, &codec, &idx)? {
                        // Distinguish genuinely empty index vs un-backfilled legacy index cleanly.
                        all_indexed = false;
                        break;
                    }
                    indexed_slots.push((idx, ord));
                }
            }

            let mut term_counts: HashMap<String, (u64, u64)> = HashMap::new();
            if all_indexed {
                for (idx, ord) in &indexed_slots {
                    let slot_counts = crate::exec::prefix_term_counts_from_index(
                        runtime,
                        &codec,
                        idx,
                        *ord,
                        &folded_prefix,
                        &mut read_budget,
                    )?;
                    for (term, (docs, freq)) in slot_counts {
                        term_counts
                            .entry(term)
                            .and_modify(|(d, f)| {
                                *d = d.saturating_add(docs);
                                *f = f.saturating_add(freq);
                            })
                            .or_insert((docs, freq));
                    }
                }
            } else {
                let plan = self.optimize(Plan::Scan(Box::new(entry.scan.clone())));
                let rows = collect(&plan, runtime, usize::MAX)?;
                self.audit_policy_decisions(session, source, &plan)?;
                for row in &rows {
                    runtime.budget.check_deadline()?;
                    let mut doc_terms: HashSet<String> = HashSet::new();
                    for &(pos, _) in &searchable {
                        let Some(text_val) = crate::fulltext::text_of(&row[pos]) else {
                            continue;
                        };
                        for tok in crate::fulltext::tokenize(text_val) {
                            let folded = crate::text_analysis::normalize_folded(&tok.term);
                            if !folded.is_empty() && folded.starts_with(&folded_prefix) {
                                let entry = term_counts.entry(folded.clone()).or_insert((0, 0));
                                entry.1 = entry.1.saturating_add(1);
                                if doc_terms.insert(folded) {
                                    entry.0 = entry.0.saturating_add(1);
                                }
                            }
                        }
                    }
                }
            }

            for (term, (documents, frequency)) in term_counts {
                out.push(SuggestRow {
                    term,
                    collection: coll_display.clone(),
                    documents,
                    frequency,
                });
            }
        }

        out.sort_by(|a, b| {
            b.documents
                .cmp(&a.documents)
                .then_with(|| b.frequency.cmp(&a.frequency))
                .then_with(|| a.term.cmp(&b.term))
                .then_with(|| a.collection.cmp(&b.collection))
        });
        out.truncate(take);
        let rows = out
            .into_iter()
            .map(|r| {
                vec![
                    Value::Text(Arc::from(r.term)),
                    Value::Text(Arc::from(r.collection)),
                    Value::U64(r.documents),
                    Value::U64(r.frequency),
                ]
            })
            .collect();
        Ok(QueryResult::of_rows(&columns, rows))
    }
}

fn format_primary_key_value(row: &[Value], pk_positions: &[usize]) -> String {
    if pk_positions.is_empty() {
        return "[restricted]".to_owned();
    }
    if pk_positions.len() == 1 {
        return crate::types::display(&row[pk_positions[0]]);
    }
    pk_positions
        .iter()
        .map(|&pos| crate::types::display(&row[pos]))
        .collect::<Vec<_>>()
        .join(":")
}

fn format_permitted_document_json(row: &[Value], permitted_fields: &[(usize, String)]) -> String {
    let mut map = serde_json::Map::with_capacity(permitted_fields.len());
    for (pos, name) in permitted_fields {
        map.insert(name.clone(), crate::types::to_json(&row[*pos]));
    }
    serde_json::Value::Object(map).to_string()
}

fn column(name: &str, data_type: DataType) -> Column {
    Column {
        name: name.to_owned(),
        qualifier: None,
        encrypted: false,
        collation: crate::collation::Collation::Binary,
        ty: crate::types::Type::Data(data_type),
    }
}

/// The collection that a statement writes rows of, if it writes rows.
fn written_collection(statement: &Statement) -> Option<&Name> {
    if matches!(
        statement.kind,
        StatementKind::CreateExternalTable(_) | StatementKind::DropExternalTable { .. }
    ) {
        // An external table declares a location; it writes no row of any
        // collection.
        return None;
    }
    let StatementKind::Query(query) = &statement.kind else {
        if let StatementKind::Merge(merge) = &statement.kind {
            return Some(&merge.target);
        }
        return None;
    };
    let writes = query.operations.iter().any(|operation| {
        matches!(
            operation.kind,
            OperationKind::Insert { .. }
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

/// What a statement needs from the server that receives it.
///
/// This is the classification a router uses: a server that is a replica can
/// answer a read from its own state, but a write or a read that demands the
/// primary's latest commit has to go elsewhere. It is derived from the same
/// rules the engine applies — [`written_collection`] decides what a write is —
/// so a router and the engine cannot disagree about what a statement does.
///
/// The consistency level is read from the statement rather than assumed: a
/// pipeline that says `consistency eventual` is asking for a replica read, and
/// one that says nothing is asking for the primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementNeed {
    /// A statement that changes state.
    Write,
    /// A read that must reflect the primary's latest committed state.
    CurrentRead,
    /// A read that accepts whatever a local replica has applied.
    EventualRead,
}

/// Classify a parsed statement.
///
/// An unparseable statement is a [`StatementNeed::Write`]: refusing to route
/// something the server does not understand is safe on every role, while
/// treating it as a read would answer a typo from stale state on a replica.
pub fn statement_need(statement: &crate::ast::Statement) -> StatementNeed {
    use crate::ast::{OperationKind, StatementKind};

    // Anything that changes the catalog or the data is a write.
    if written_collection(statement).is_some() {
        return StatementNeed::Write;
    }
    let StatementKind::Query(query) = &statement.kind else {
        // `explain` and the system source read; every other statement kind
        // creates, drops or maintains something.
        return match &statement.kind {
            StatementKind::Query(_) => StatementNeed::CurrentRead,
            StatementKind::Explain { .. } => StatementNeed::CurrentRead,
            StatementKind::GlobalSearch(_) => StatementNeed::CurrentRead,
            StatementKind::Suggest(_) => StatementNeed::CurrentRead,
            StatementKind::GraphMatch(_) => StatementNeed::CurrentRead,
            _ => StatementNeed::Write,
        };
    };
    // A pipeline that writes is a write even though its source is a collection.
    let writes = query.operations.iter().any(|operation| {
        matches!(
            operation.kind,
            OperationKind::Insert { .. }
                | OperationKind::Upsert { .. }
                | OperationKind::Set(_)
                | OperationKind::Delete
                | OperationKind::LockRows(_)
        )
    });
    if writes {
        return StatementNeed::Write;
    }
    // `consistency eventual` is the statement asking to be answered from a
    // replica. Any other level, or none, wants the primary.
    let eventual = query.operations.iter().any(|operation| {
        matches!(
            operation.kind,
            OperationKind::Consistency(crate::ast::ConsistencyLevel::Eventual)
        )
    });
    if eventual {
        StatementNeed::EventualRead
    } else {
        StatementNeed::CurrentRead
    }
}

/// The number of threads that one scan may use, from the configured cap.
///
/// Zero asks for one thread per available core, bounded by the executor's
/// ceiling. One is the sequential path, and a host that reports no core gets
/// one thread rather than zero.
fn execution_parallelism(configured: usize) -> usize {
    let available = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    if configured == 0 {
        available.clamp(1, crate::exec::MAX_PARALLEL_WORKERS)
    } else {
        configured.clamp(1, crate::exec::MAX_PARALLEL_WORKERS)
    }
}

/// Wait for the capture decision that another statement made, if this
/// statement runs while the stream is being opened.
fn await_capture(
    capture: &Option<Arc<crate::logical::ChangeLog>>,
) -> SpydResult<Option<Arc<crate::logical::ChangeLog>>> {
    Ok(capture.clone())
}

#[cfg(test)]
mod geo_legacy_tests {
    //! Rows that earlier builds indexed by every grid cell of a polygon's box.
    use super::*;
    use crate::exec::RowCodec;

    const SQUARE: &str = r#"{"type":"Polygon","coordinates":[[[10.0,10.0],[12.0,10.0],[12.0,12.0],[10.0,12.0],[10.0,10.0]]]}"#;

    fn count(database: &Database, query: &str) -> u64 {
        match database.execute(query).unwrap().rows[0][0] {
            Value::U64(count) => count,
            ref other => panic!("{query}: {other:?}"),
        }
    }

    /// Turn the row `id` into one that an earlier build wrote: its cover
    /// entries replaced by one entry per grid cell of its box. Returns how
    /// many entries that is.
    fn make_legacy(database: &Database, id: u64) -> usize {
        let catalog = database.catalog();
        let collection = catalog
            .collections()
            .find(|collection| collection.name == "places")
            .unwrap();
        let codec = RowCodec::new(Arc::clone(collection));
        let index = &collection.indexes[0];
        let mut row = vec![Value::Null; collection.fields.len()];
        for field in &collection.fields {
            row[codec.position(field.id)] = match field.name.as_str() {
                "id" => Value::U64(id),
                _ => Value::Json(serde_json::from_str(SQUARE).unwrap()),
            };
        }
        let polygon =
            crate::geo::Polygon::from_json(&serde_json::from_str(SQUARE).unwrap()).unwrap();
        let mut primary = Vec::new();
        codec.encode_primary(&mut primary, &row).unwrap();
        let mut operations: Vec<BatchOperation> = crate::geo::entries_for_row(&codec, index, &row)
            .unwrap()
            .into_iter()
            .map(|entry| BatchOperation::Delete { key: entry.key })
            .collect();
        let prefix = crate::geo::entries_prefix(&codec, index);
        let cells = polygon.legacy_cells().unwrap();
        operations.extend(cells.iter().map(|cell| BatchOperation::Put {
            key: crate::geo::entry_key(&prefix, *cell, &primary),
            value: Vec::new(),
        }));
        VersionedStore::latest(&database.engine, &database.clock)
            .commit(&operations, None)
            .unwrap();
        cells.len()
    }

    /// Every key of `index` under the format-1 tag.
    fn legacy_entries(database: &Database) -> usize {
        let catalog = database.catalog();
        let collection = catalog
            .collections()
            .find(|collection| collection.name == "places")
            .unwrap();
        let codec = RowCodec::new(Arc::clone(collection));
        let prefix = crate::geo::entries_prefix(&codec, &collection.indexes[0]);
        let end = prefix_end(&prefix);
        let view = VersionedStore::latest(&database.engine, &database.clock);
        let mut found = 0;
        let mut next = Some(prefix);
        while let Some(at) = next {
            let batch = view.scan_batch(&at, end.as_deref(), 1_024).unwrap();
            found += batch.entries.len();
            next = batch.resume;
        }
        found
    }

    #[test]
    fn rows_of_the_cell_format_are_found_and_their_entries_removed() {
        let directory = tempfile::TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = directory.path().to_path_buf();
        let database = Database::open(&config).unwrap();
        database
            .execute(
                "create collection places { id: u64 primary, area: geo_polygon, \
                 index by_area on area using rtree }",
            )
            .unwrap();
        for id in 1..=3u64 {
            database
                .execute_with(
                    "places | insert { id: $1, area: $2 }",
                    &[
                        Value::U64(id),
                        Value::Json(serde_json::from_str(SQUARE).unwrap()),
                    ],
                )
                .unwrap();
        }
        let per_row = make_legacy(&database, 2);
        make_legacy(&database, 3);
        assert!(per_row > 1_000, "a 2 by 2 degree box is thousands of cells");
        assert_eq!(legacy_entries(&database), 2 * per_row);

        // A legacy row is found through its cell entries, a new one through
        // its cover.
        assert_eq!(
            count(
                &database,
                "places | where geo_contains(area, 11, 11) | count"
            ),
            3
        );

        // Deleting and changing a legacy row remove its cell entries.
        database.execute("places | where id == 2 | delete").unwrap();
        assert_eq!(legacy_entries(&database), per_row);
        database
            .execute_with(
                "places | where id == 3 | set { area: $1 }",
                &[Value::Json(serde_json::json!({
                    "type": "Polygon",
                    "coordinates": [[[40.0, 40.0], [41.0, 40.0], [41.0, 41.0], [40.0, 41.0], [40.0, 40.0]]]
                }))],
            )
            .unwrap();
        assert_eq!(legacy_entries(&database), 0);
        assert_eq!(
            count(
                &database,
                "places | where geo_contains(area, 11, 11) | count"
            ),
            1
        );
        assert_eq!(
            count(
                &database,
                "places | where geo_contains(area, 40.5, 40.5) | count"
            ),
            1
        );
    }

    #[test]
    fn transactional_security_ddl_and_copy_roles_bump_version_and_notify_listener() {
        let dir1 = tempfile::TempDir::new().unwrap();
        let mut cfg1 = SpydConfig::default();
        cfg1.storage.data_dir = dir1.path().join("db1");
        let db1 = Database::open(&cfg1).unwrap();

        let notifications = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&notifications);
        db1.set_security_listener(Some(Arc::new(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        })));

        // Security DDL inside an explicit transaction must fire the listener on commit.
        let mut tx = db1.begin();
        tx.execute(
            &Session::system(),
            "create role tx_reader { grant select on database(*) }",
        )
        .unwrap();
        assert_eq!(
            notifications.load(std::sync::atomic::Ordering::Acquire),
            0,
            "listener must not fire before commit"
        );
        tx.commit().unwrap();
        assert_eq!(
            notifications.load(std::sync::atomic::Ordering::Acquire),
            1,
            "listener must fire once on commit"
        );
        assert!(db1.security_snapshot().version >= 1);

        // copy_roles_from must bump security_version and fire the target listener.
        let dir2 = tempfile::TempDir::new().unwrap();
        let mut cfg2 = SpydConfig::default();
        cfg2.storage.data_dir = dir2.path().join("db2");
        let db2 = Database::open(&cfg2).unwrap();
        let copy_notifications = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let copy_counter = Arc::clone(&copy_notifications);
        db2.set_security_listener(Some(Arc::new(move || {
            copy_counter.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        })));
        assert_eq!(db2.security_snapshot().version, 0);
        db2.copy_roles_from(&db1).unwrap();
        assert!(db2.security_snapshot().version >= 1);
        assert_eq!(
            copy_notifications.load(std::sync::atomic::Ordering::Acquire),
            1
        );
    }
}
